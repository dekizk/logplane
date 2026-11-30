"""Large fan-out trial: many tasks in one workflow, on a real bus and coordinator.

    python scripts/fanout_trial.py --tasks 1000

One root task, ``--tasks`` leaves that depend on it, joins that each collect
``--join-size`` leaves, and a final task that depends on every join. All of it
is submitted before any worker starts, so the coordinator plans against the
whole backlog from the first assignment. Workers are stand-ins (no agents, no
model calls) that take ``--work-seconds`` per task.

Prints PASS when every task completed exactly once, nothing expired or failed,
and the final task's result accounts for every leaf. It also reports how long
the run took, how quickly the coordinator refilled a free slot, and what one
planning pass costs against this run's own event log.
"""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(REPO_ROOT / "src"))

from logplane.client import BusClient  # noqa: E402
from logplane.executors import Completed, PermanentFailure  # noqa: E402
from logplane.limits import MAX_TASK_DEPENDENCIES  # noqa: E402

CAPABILITY = "fanout-trial"
LEASE_SECONDS = 20.0
ENDING_TOPICS = ("task.completed", "task.blocked", "task.attempt_failed",
                 "task.assignment_expired", "task.failed", "task.cancelled")
BAD_TOPICS = ("task.assignment_expired", "task.attempt_failed", "task.failed",
              "task.dependency_failed", "task.blocked")


class FanoutExecutor:
    """Leaves report themselves; joins and the final task add up what they were given."""

    def __init__(self, work_seconds: float):
        self.work_seconds = work_seconds

    def execute(self, assignment):
        time.sleep(self.work_seconds)
        kind = assignment.context.get("kind")
        if kind == "root":
            return Completed("root", {"count": 0, "total": 0})
        if kind == "leaf":
            return Completed("leaf", {"count": 1, "total": assignment.context["n"]})
        if kind in ("join", "final"):
            results = [dependency["result"] for dependency in assignment.dependencies]
            return Completed(kind, {"count": sum(r["count"] for r in results),
                                    "total": sum(r["total"] for r in results)})
        return PermanentFailure("fanout_unknown_kind", f"unknown task kind {kind!r}")


def run_worker(args) -> int:
    from logplane.runtime import WorkerRuntime

    bus = BusClient(args.url, actor=args.name, offset_dir=Path(args.offsets))
    runtime = WorkerRuntime(bus, name=args.name, executor=FanoutExecutor(args.work_seconds),
                            capabilities=[CAPABILITY], capacity=args.capacity,
                            heartbeat_seconds=args.heartbeat, log=lambda message: None)
    try:
        runtime.run()
    except KeyboardInterrupt:
        pass
    return runtime.exit_code


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def refill_gaps(events: list[dict], leaves: set[int]) -> list[float]:
    """Seconds from each completion to the next assignment, while leaves wait.

    Every leaf is ready once the root has completed, so as long as one is
    still unassigned a completion frees a slot that has work waiting for it.
    The gap to the next assignment is then the coordinator's reaction: reading
    the event, planning, and recording the assignment. Completions with no
    leaf left to assign are not counted: a join waits for its own leaves.
    """
    gaps: list[float] = []
    waiting: list[float] = []
    unassigned = set(leaves)
    for event in events:
        task_id = (event.get("payload") or {}).get("task_id")
        if event["topic"] == "task.completed" and unassigned:
            waiting.append(event["ts"])
        elif event["topic"] == "task.assigned":
            if waiting:
                gaps.append(max(0.0, event["ts"] - waiting.pop(0)))
            unassigned.discard(task_id)
            if not unassigned:
                waiting.clear()
    return gaps


def planning_cost(events: list[dict], pool: int, repeats: int = 20) -> dict:
    """Time the real planner against this run's log, at its busiest moment.

    ``busiest_ms`` is one pass when the most slots were taken (all of them, if
    the pool filled) with the backlog still open: the pass every heartbeat
    pays. ``after_next_completion_ms`` is the pass that follows, which has a
    free slot and an assignment to find.
    """
    from logplane.pm_agent import plan_next_emission
    from logplane.projection import PMState, apply_event

    def measure(state, now):
        samples = []
        for _ in range(repeats):
            started = time.perf_counter()
            plan_next_emission(state, now, LEASE_SECONDS)
            samples.append((time.perf_counter() - started) * 1000)
        return round(statistics.median(samples), 3)

    def active_after_each_event():
        active: set = set()
        for event in events:
            task_id = (event.get("payload") or {}).get("task_id")
            if event["topic"] == "task.assigned":
                active.add(task_id)
            elif event["topic"] in ENDING_TOPICS:
                active.discard(task_id)
            yield len(active)

    counts = list(active_after_each_event())
    if not counts or max(counts) == 0:
        return {}
    busiest = counts.index(max(counts))
    state, result = PMState(), {}
    for index, event in enumerate(events):
        apply_event(state, event)
        if index == busiest:
            result = {"slots_busy": counts[index], "slots": pool,
                      "open_tasks": sum(task.status == "open" for task in state.tasks.values()),
                      "busiest_ms": measure(state, event["ts"])}
        elif index > busiest and event["topic"] == "task.completed":
            result["after_next_completion_ms"] = measure(state, event["ts"])
            break
    return result


def verify_fanout(events: list[dict], task_ids: list[int], final_task: int,
                  leaves: int) -> dict[str, bool]:
    wanted = set(task_ids)

    def count(topic):
        totals: dict[int, int] = {}
        for event in events:
            task_id = (event.get("payload") or {}).get("task_id")
            if event["topic"] == topic and task_id in wanted:
                totals[task_id] = totals.get(task_id, 0) + 1
        return totals

    assigned, completed = count("task.assigned"), count("task.completed")
    final = [e for e in events if e["topic"] == "task.completed"
             and e["payload"].get("task_id") == final_task]
    return {
        "every_task_completed": set(completed) == wanted,
        "each_task_ran_exactly_once": (set(assigned) == wanted
                                       and all(n == 1 for n in assigned.values())
                                       and all(n == 1 for n in completed.values())),
        "nothing_expired_failed_or_blocked": not any(
            e["topic"] in BAD_TOPICS and (e.get("payload") or {}).get("task_id") in wanted
            for e in events),
        "final_result_accounts_for_every_leaf": (
            len(final) == 1 and final[0]["payload"].get("result")
            == {"count": leaves, "total": leaves * (leaves + 1) // 2}),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command")
    worker = commands.add_parser("_worker")  # started by the trial itself
    for name, kind in (("--url", str), ("--name", str), ("--offsets", str),
                       ("--capacity", int), ("--heartbeat", float), ("--work-seconds", float)):
        worker.add_argument(name, type=kind, required=True)
    parser.add_argument("--tasks", type=int, default=1000, help="leaf tasks (default 1000)")
    parser.add_argument("--join-size", type=int, default=50,
                        help="leaves each join collects (default 50)")
    parser.add_argument("--workers", type=int, default=4, help="worker processes (default 4)")
    parser.add_argument("--capacity", type=int, default=4,
                        help="tasks each worker runs at once (default 4)")
    parser.add_argument("--work-seconds", type=float, default=0.2,
                        help="how long a stand-in takes over one task (default 0.2)")
    parser.add_argument("--timeout", type=float,
                        help="seconds allowed for the run after submission "
                             "(default: 300, or more for a large --tasks)")
    parser.add_argument("--max-refill-seconds", type=float,
                        help="also fail if the 95th-percentile refill gap exceeds this")
    parser.add_argument("--output", type=Path, help="new directory for retained trial evidence")
    args = parser.parse_args(argv)
    if args.command == "_worker":
        return run_worker(args)

    from logplane.demo import DemoError, Harness

    joins = -(-args.tasks // args.join_size) if args.join_size > 0 else 0
    if args.tasks < 1 or args.workers < 1 or args.capacity < 1 or args.work_seconds < 0:
        parser.error("--tasks, --workers and --capacity must be positive; --work-seconds not negative")
    if not 1 <= args.join_size <= MAX_TASK_DEPENDENCIES or joins > MAX_TASK_DEPENDENCIES:
        parser.error(f"a task may depend on at most {MAX_TASK_DEPENDENCIES} others: keep "
                     f"--join-size and tasks/join-size within that")
    pool = args.workers * args.capacity
    total = args.tasks + joins + 2
    timeout = args.timeout if args.timeout is not None else max(300.0, total * 1.5)

    if args.output:
        root = args.output.expanduser().resolve()
        root.mkdir(parents=True, exist_ok=False)
    else:
        root = Path(tempfile.mkdtemp(prefix="logplane-fanout-trial-"))
    harness = Harness(root, out=sys.stdout, lease_seconds=LEASE_SECONDS)
    harness._start_tail = lambda: None  # thousands of events: do not echo them
    evidence: dict = {"passed": False, "leaves": args.tasks, "joins": joins, "tasks": total,
                      "workers": args.workers, "capacity": args.capacity, "slots": pool,
                      "work_seconds": args.work_seconds, "python": platform.python_version(),
                      "platform": platform.platform()}
    events: list[dict] = []
    try:
        harness.start_bus()
        harness.start_pm()
        bus = BusClient(harness.url, actor="human", offset_dir=root / "offsets")

        def submit(kind, depends_on=(), n=None):
            payload = {"title": f"{kind} {n}" if n is not None else kind, "goal": kind,
                       "context": {"kind": kind, **({"n": n} if n is not None else {})},
                       "required_capabilities": [CAPABILITY], "priority": "normal",
                       "retry_policy": {"max_retries": 0}}
            if depends_on:
                payload["depends_on"] = list(depends_on)
            event = bus.publish("task.created", payload, correlation_id=submit.workflow,
                                idempotency_key=f"fanout:{kind}:{n}")
            submit.workflow = event["correlation_id"]
            return event["payload"]["task_id"]

        submit.workflow = None
        started = time.monotonic()
        root_task = submit("root")
        bus.set_workflow_policy(submit.workflow, max_active_assignments=pool,
                                reason="fan-out trial: use every worker slot")
        leaves = [submit("leaf", [root_task], n) for n in range(1, args.tasks + 1)]
        join_tasks = [submit("join", leaves[start:start + args.join_size], index)
                      for index, start in enumerate(range(0, args.tasks, args.join_size))]
        final_task = submit("final", join_tasks)
        task_ids = [root_task, *leaves, *join_tasks, final_task]
        submit_seconds = time.monotonic() - started
        evidence.update(workflow=submit.workflow, final_task_id=final_task,
                        submit_seconds=round(submit_seconds, 2),
                        submitted_per_second=round(total / submit_seconds, 1))
        print(f"Submitted {total} tasks in {submit_seconds:.1f}s "
              f"({args.tasks} leaves, {joins} joins). Starting {args.workers} workers.", flush=True)

        environment = dict(harness.environment)
        for index in range(args.workers):
            name = f"fanout-{index}"
            log = (harness.logs / f"{name}.log").open("a", encoding="utf-8")
            harness.processes[name] = subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), "_worker", "--url", harness.url,
                 "--name", name, "--offsets", str(root / "offsets"),
                 "--capacity", str(args.capacity), "--heartbeat", str(harness.heartbeat_seconds),
                 "--work-seconds", str(args.work_seconds)],
                cwd=root, env=environment, stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL)
            log.close()

        run_started = time.monotonic()
        deadline = run_started + timeout
        last_report = run_started
        while True:
            state = harness.task_state(final_task)["status"]
            if state != "open" and state not in ("assigned", "started"):
                break
            if time.monotonic() >= deadline:
                raise DemoError(f"the workflow did not finish within {timeout:g}s; "
                                f"logs are in {harness.logs}")
            if time.monotonic() - last_report >= 15:
                last_report = time.monotonic()
                done = len(harness.events(["task.completed"]))
                print(f"  {done}/{total} tasks completed after "
                      f"{last_report - run_started:.0f}s", flush=True)
            time.sleep(1.0)
        events = harness.events()
        assignments = [e for e in events if e["topic"] == "task.assigned"]
        completions = [e for e in events if e["topic"] == "task.completed"]
        run_seconds = (completions[-1]["ts"] - assignments[0]["ts"]) if completions and assignments else 0.0
        gaps = refill_gaps(events, set(leaves))
        checks = verify_fanout(events, task_ids, final_task, args.tasks)
        timings = {
            "run_seconds": round(run_seconds, 2),
            "tasks_per_second": round(total / run_seconds, 1) if run_seconds else None,
            "events": len(events),
            "refill_gap_seconds": {
                "median": round(statistics.median(gaps), 3),
                "p95": round(percentile(gaps, 0.95), 3),
                "max": round(max(gaps), 3)} if gaps else None,
            "planning_pass": planning_cost(events, pool),
        }
        if args.max_refill_seconds is not None:
            checks["refill_gap_within_limit"] = bool(
                gaps and percentile(gaps, 0.95) <= args.max_refill_seconds)
        evidence.update(checks=checks, timings=timings, passed=all(checks.values()))
    except Exception as exc:
        evidence["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if not events and "bus" in harness.processes:
                events = harness.events()
        except Exception:
            pass
        harness.stop_all()
        (root / "events.json").write_text(json.dumps(events) + "\n")
        (root / "summary.json").write_text(json.dumps(evidence, indent=2) + "\n")

    print()
    for name, passed in evidence.get("checks", {}).items():
        print(f"  {'pass' if passed else 'FAIL'}  {name.replace('_', ' ')}")
    timings = evidence.get("timings")
    if timings:
        gap, plan = timings["refill_gap_seconds"], timings["planning_pass"]
        print(f"  ran {total} tasks in {timings['run_seconds']}s "
              f"({timings['tasks_per_second']} tasks/s) on {pool} slots, {timings['events']} events")
        if gap:
            print(f"  completion to next assignment: median {gap['median']}s, "
                  f"p95 {gap['p95']}s, max {gap['max']}s")
        if plan:
            print(f"  one planning pass with {plan['open_tasks']} tasks open: "
                  f"{plan['busiest_ms']} ms with {plan['slots_busy']} of {plan['slots']} "
                  "slots busy"
                  + (f", {plan['after_next_completion_ms']} ms after the next completion"
                     if "after_next_completion_ms" in plan else ""))
    if "error" in evidence:
        print(f"  error: {evidence['error']}")
    print(f"Evidence: {root}")
    print(f"FAN-OUT TRIAL: {'PASS' if evidence['passed'] else 'FAIL'}")
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
