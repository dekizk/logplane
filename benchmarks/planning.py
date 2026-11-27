"""Isolated measurements of one coordinator planning pass.

Run from a checkout: .venv/bin/python benchmarks/planning.py
The coordinator plans after every event it reads, heartbeats included, so the
cost of a pass that finds nothing to do is paid continuously. Fixtures are
built in memory with the real reducer and planner (not measured). No server,
agent, credentials, or database is used.
"""
import argparse
import json
import platform
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from logplane.pm_agent import plan_next_emission
from logplane.projection import PMState, apply_event

LEASE_SECONDS = 20.0
NOW = 1_000.0
# The coordinator's own deployment defaults: four active assignments a workflow.
DEFAULTS = {"default_workflow_max_active_assignments": 4,
            "default_agent_max_active_assignments": None}


class Fixture:
    def __init__(self):
        self.state = PMState()
        self.next_id = 1

    def record(self, topic, actor, payload, correlation_id=None, caused_by=None):
        event = {"id": self.next_id, "ts": NOW, "topic": topic, "actor": actor,
                 "payload": payload, "correlation_id": correlation_id,
                 "caused_by": caused_by, "schema_version": 2}
        self.next_id += 1
        if not apply_event(self.state, event):
            raise RuntimeError(f"fixture event rejected: {topic} {payload}")
        return event

    def plan(self):
        return plan_next_emission(self.state, NOW + 1, LEASE_SECONDS, **DEFAULTS)

    def settle(self):
        """Let the planner act until it has nothing left to do."""
        while True:
            planned = self.plan()
            if planned is None:
                return
            self.record(planned["topic"], "pm", planned["payload"],
                        planned.get("correlation_id"), planned.get("caused_by"))


def build(open_tasks, workers, capacity, workflows):
    fixture = Fixture()
    for index in range(workers):
        name = f"worker-{index}"
        fixture.record("agent.registered", name, {
            "name": name, "instance_id": f"{name}-1", "capacity": capacity,
            "capabilities": []})
    # Enough work to fill every slot, plus the backlog being measured.
    total = open_tasks + workers * capacity
    for task_id in range(1, total + 1):
        fixture.record("task.created", "human", {
            "task_id": task_id, "title": f"task {task_id}", "goal": f"task {task_id}",
            "context": {}, "required_capabilities": [], "priority": "normal",
            "retry_policy": {"max_retries": 2}, "lease_policy": {"max_expiries": 3},
        }, correlation_id=f"workflow-{task_id % workflows}")
    fixture.settle()
    active = sum(task.status == "assigned" for task in fixture.state.tasks.values())
    waiting = sum(task.status == "open" for task in fixture.state.tasks.values())
    if active != workers * capacity or waiting != open_tasks:
        raise RuntimeError(f"fixture did not saturate: {active} active, {waiting} open")
    return fixture


def build_unplanned(tasks):
    """A burst of submissions the planner has not looked at yet.

    Each `logplane submit` starts a workflow of its own, and the planner
    records a default policy for every new workflow before assigning in it.
    """
    fixture = Fixture()
    fixture.record("agent.registered", "worker-0", {
        "name": "worker-0", "instance_id": "worker-0-1", "capacity": 1, "capabilities": []})
    for task_id in range(1, tasks + 1):
        fixture.record("task.created", "human", {
            "task_id": task_id, "title": f"task {task_id}", "goal": f"task {task_id}",
            "context": {}, "required_capabilities": [], "priority": "normal",
            "retry_policy": {"max_retries": 2}, "lease_policy": {"max_expiries": 3},
        }, correlation_id=f"submission-{task_id}")
    return fixture


def measure(fn, repeats):
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000)
    return round(statistics.median(samples), 3)


def run(open_tasks, repeats, workers, capacity, workflows):
    fixture = build(open_tasks, workers, capacity, workflows)
    # 1. Every worker is busy: the pass a heartbeat triggers, which finds
    #    nothing to do however long the backlog is.
    if fixture.plan() is not None:
        raise RuntimeError("saturated fixture still had something to plan")
    saturated = measure(fixture.plan, repeats)
    # 2. One slot has just come free: the pass that picks the next task.
    running = next(task for task in fixture.state.tasks.values() if task.status == "assigned")
    fixture.record("task.completed", running.assignee, {
        "task_id": running.task_id, "assignment_id": running.assignment_id,
        "worker_instance_id": running.worker_instance_id, "summary": "done"},
        correlation_id=running.correlation_id)
    planned = fixture.plan()
    if planned is None or planned["topic"] != "task.assigned":
        raise RuntimeError(f"expected an assignment, planned {planned and planned['topic']}")
    one_free = measure(fixture.plan, repeats)
    # 3. The same number of tasks just submitted, one workflow each: the pass
    #    that records the first of their default policies.
    unplanned = build_unplanned(open_tasks)
    planned = unplanned.plan()
    if planned is None or planned["topic"] != "workflow.policy_set":
        raise RuntimeError(f"expected a policy, planned {planned and planned['topic']}")
    new_workflows = measure(unplanned.plan, repeats)
    return {"open_tasks": open_tasks, "workers": workers, "capacity": capacity,
            "workflows": workflows, "all_workers_busy_ms": saturated,
            "one_slot_free_ms": one_free, "new_workflows_ms": new_workflows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", nargs="+", type=int, default=[200, 1000, 3000])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--workflows", type=int, default=10)
    args = parser.parse_args()
    print(json.dumps({
        "python": platform.python_version(), "platform": platform.platform(),
        "results": [run(size, args.repeats, args.workers, args.capacity, args.workflows)
                    for size in args.sizes],
    }, indent=2))
