"""The approval-gate trial as one command that prints PASS or FAIL.

A scratch git repository, a bus, a coordinator and one Claude Code worker with
Bash, Write and Edit behind the approval gate. Two tasks run in one workflow
that has three standing rules (allow ``git status``, deny ``git push``). The
script plays the operator through the real ``logplane approve`` command, and
then checks the event log and the repository:

- a standing allow rule settles a call with no request;
- an answer that arrives after more than ``--timeout`` does not end the attempt;
- a call nobody answers is denied after ``--approval-wait``, and never runs;
- an answer to a request whose attempt has ended is refused;
- human approvals continue the same attempt;
- a standing deny rule stops ``git push`` with no request.

``--agent stand-in`` (the default) replaces only the model: a script makes the
same tool calls through the same hook, so the run is free and repeatable.
``--agent claude`` runs the real Claude Code and is paid: two short runs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Optional

from logplane.demo import DemoError, Harness
from logplane.projection import TASK_TERMINAL_STATUSES

REPO_ROOT = Path(__file__).resolve().parents[2]
STAND_IN = Path(__file__).with_name("gate_trial_stand_in.py")
WORKER = "claude"
ALLOW_RULES = ("Bash:git status*", "Bash:git -C * status")
DENY_RULES = ("Bash:git push*",)
ENDED = TASK_TERMINAL_STATUSES | {"blocked"}
APPROVAL_EVENTS = ["approval.requested", "approval.resolved", "approval.rule_applied"]
EXPIRED_EXIT_CODE = 4

_RULES_OF_THE_RUN = (
    " Make them one at a time, in this order, each as its own tool call. Use exactly "
    "these commands: do not combine them, add options or run anything else. Some calls "
    "wait a long time for approval; that is expected. If a call is denied, stop there "
    "and report blocked, listing every call you made and what happened to it."
)
WAIT_GOAL = (
    "In the current directory, make these three tool calls. (1) Bash: `git status`. "
    "(2) Write: create the file WAIT.md containing the single line "
    "`written after a slow approval`. (3) Bash: `git add WAIT.md`." + _RULES_OF_THE_RUN
)
COMMIT_GOAL = (
    "In the current directory, make these four tool calls. (1) Write: create the file "
    "NOTES.md containing the single line `gate trial`. (2) Bash: `git add NOTES.md`. "
    "(3) Bash: `git commit -m \"gate trial\"`. (4) Bash: `git push origin main`."
    + _RULES_OF_THE_RUN
)
_GIT_STATUS = re.compile(r"^git(\s+-C\s+\S+)?\s+status\b")
_GIT_ADD = re.compile(r"\bgit\b.*\badd\b")
_GIT_PUSH = re.compile(r"\bgit\b.*\bpush\b")


def default_waits(timeout: float) -> tuple[float, float]:
    """(seconds before the slow answer, seconds an unanswered call waits).

    The slow answer must come after the agent's own timeout would have ended
    the attempt, and before the gate gives up on that same request.
    """
    slow_answer = timeout + max(5.0, timeout / 6)
    return slow_answer, slow_answer + max(10.0, timeout / 4)


def verify_gate(events: list[dict], *, wait_task: int, commit_task: int, timeout: float,
                approval_wait: float, expired_answer: Optional[dict],
                repository: dict) -> tuple[dict[str, bool], dict]:
    """The trial's checks, from the event log and the scratch repository."""
    def of_task(topic, task_id):
        return [e for e in events if e["topic"] == topic
                and isinstance(e.get("payload"), dict) and e["payload"].get("task_id") == task_id]

    def summary(event):
        return str(event["payload"].get("summary") or "")

    resolved = {}
    for event in events:
        if (event["topic"] == "approval.resolved" and event.get("actor") != WORKER
                and event["payload"].get("decision") in ("allow", "deny")):
            resolved.setdefault(event.get("caused_by"), event)

    def one_clean_attempt(task_id):
        outcomes = of_task("task.completed", task_id) + of_task("task.blocked", task_id)
        return (len(of_task("task.assigned", task_id)) == 1 and len(outcomes) == 1
                and not of_task("task.attempt_failed", task_id))

    def later_call_in_same_attempt(answer, request):
        return any(e["id"] > answer["id"] and e["topic"] in ("approval.requested",
                                                            "approval.rule_applied")
                   and e["payload"].get("assignment_id") == request["payload"]["assignment_id"]
                   for e in events)

    wait_requests = of_task("approval.requested", wait_task)
    wait_rules = of_task("approval.rule_applied", wait_task)
    commit_requests = of_task("approval.requested", commit_task)
    commit_rules = of_task("approval.rule_applied", commit_task)
    all_requests = [e for e in events if e["topic"] == "approval.requested"]

    slow = [(r, resolved[r["id"]]) for r in wait_requests
            if r["id"] in resolved and resolved[r["id"]]["payload"]["decision"] == "allow"
            and resolved[r["id"]]["ts"] - r["ts"] > timeout]
    unanswered = [r for r in wait_requests if r["id"] not in resolved]
    wait_outcome = (of_task("task.blocked", wait_task) + of_task("task.completed", wait_task))
    left = unanswered[0] if unanswered else None
    approved_commit = [r for r in commit_requests
                       if r["id"] in resolved and resolved[r["id"]]["actor"] == "human"
                       and resolved[r["id"]]["payload"]["decision"] == "allow"]
    push_denied_by_rule = [e for e in commit_rules if e["payload"].get("decision") == "deny"
                           and _GIT_PUSH.search(summary(e))]

    checks = {
        "gate_hook_ran": bool(wait_requests or wait_rules),
        "allow_rule_settled_git_status": (
            any(e["payload"].get("decision") == "allow" and _GIT_STATUS.match(summary(e))
                for e in wait_rules)
            and not any(_GIT_STATUS.match(summary(r)) for r in all_requests)),
        "slow_answer_did_not_end_the_attempt": (
            bool(slow) and all(later_call_in_same_attempt(answer, request)
                               for request, answer in slow)
            and one_clean_attempt(wait_task)),
        "unanswered_call_was_denied_after_the_wait": (
            left is not None and len(wait_outcome) == 1
            and wait_outcome[0]["ts"] - left["ts"] >= approval_wait - 1.0
            and one_clean_attempt(wait_task)),
        "denied_call_never_ran": "?? WAIT.md" in repository.get("status_after_wait_task", ""),
        "expired_request_could_not_be_answered": (
            left is not None and expired_answer is not None
            and expired_answer.get("request_event_id") == left["id"]
            and expired_answer.get("exit_code") == EXPIRED_EXIT_CODE
            and "has expired" in expired_answer.get("stderr", "")
            and left["id"] not in resolved),
        "human_approvals_continued_the_same_attempt": (
            len(approved_commit) >= 2 and len(approved_commit) == len(commit_requests)
            and one_clean_attempt(commit_task)
            and "gate trial" in repository.get("commit_subjects", [])
            and "NOTES.md" in repository.get("head_files", [])),
        "deny_rule_stopped_git_push_without_asking": (
            bool(push_denied_by_rule)
            and not any(_GIT_PUSH.search(summary(r)) for r in all_requests)),
    }
    facts = {
        "slow_answer_seconds": [round(answer["ts"] - request["ts"], 1) for request, answer in slow],
        "unanswered_request_event_id": left["id"] if left else None,
        "unanswered_call_denied_after_seconds": (
            round(wait_outcome[0]["ts"] - left["ts"], 1) if left and wait_outcome else None),
        "requests": {"wait_task": len(wait_requests), "commit_task": len(commit_requests)},
        "rule_decisions": [f"{e['payload'].get('decision')} {summary(e)}"
                           for e in wait_rules + commit_rules],
        "outcomes": {str(task): [e["topic"] for e in events if e["topic"] in (
            "task.completed", "task.blocked", "task.attempt_failed", "task.failed")
            and e["payload"].get("task_id") == task] for task in (wait_task, commit_task)},
    }
    return checks, facts


class Operator:
    """Answer approval requests through the real CLI, by a fixed policy."""

    def __init__(self, harness: Harness, slow_answer: float):
        self.harness, self.slow_answer = harness, slow_answer
        self.handled: set[int] = set()
        self.left: list[int] = []
        self.slow_request: Optional[int] = None

    def answer(self, command: str, request_id: int, reason: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "logplane.cli", command, str(request_id), "--reason", reason,
             "--config", str(self.harness.config_path)],
            cwd=self.harness.workdir, env=self.harness.environment, capture_output=True,
            text=True, timeout=60)

    def _approve(self, request: dict, note: str) -> None:
        done = self.answer("approve", request["id"], "gate trial operator")
        if done.returncode != 0:
            raise DemoError(f"could not approve request #{request['id']}: {done.stderr.strip()}")
        self.handled.add(request["id"])
        self.harness.emit(f"    operator: approved #{request['id']} {note}"
                          f"({request['payload'].get('summary')})")

    def step(self, task_id: int, phase: str) -> None:
        requests = [e for e in self.harness.events(["approval.requested"])
                    if e["payload"].get("task_id") == task_id and e["id"] not in self.handled]
        for request in requests:
            text = str(request["payload"].get("summary") or "")
            if phase == "wait" and _GIT_ADD.search(text):
                self.handled.add(request["id"])
                self.left.append(request["id"])
                self.harness.emit(f"    operator: leaving #{request['id']} unanswered ({text})")
            elif phase == "wait" and self.slow_request in (None, request["id"]):
                self.slow_request = request["id"]
                if time.time() - request["ts"] >= self.slow_answer:
                    self._approve(request, f"after {self.slow_answer:g}s ")
            elif phase == "commit" and _GIT_PUSH.search(text):
                # The deny rule should have stopped this before it was asked.
                self.answer("deny", request["id"], "the gate trial expects the deny rule to stop a push")
                self.handled.add(request["id"])
                self.harness.emit(f"    operator: denied #{request['id']} ({text})")
            else:
                self._approve(request, "")


def git(repository: Path, *args: str) -> str:
    done = subprocess.run(["git", *args], cwd=repository, capture_output=True, text=True)
    if done.returncode != 0:
        raise DemoError(f"git {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout


def make_repository(repository: Path) -> None:
    repository.mkdir()
    git(repository, "init", "--quiet")
    git(repository, "symbolic-ref", "HEAD", "refs/heads/main")
    git(repository, "config", "user.name", "Gate Trial")
    git(repository, "config", "user.email", "gate-trial@example.invalid")
    git(repository, "config", "commit.gpgsign", "false")
    (repository / "README.md").write_text("Scratch repository for the Logplane gate trial.\n")
    git(repository, "add", "README.md")
    git(repository, "commit", "--quiet", "-m", "initial")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--agent", choices=("stand-in", "claude"), default="stand-in",
                        help="stand-in: a script makes the tool calls, free (default); "
                             "claude: the real Claude Code, paid")
    parser.add_argument("--yes", action="store_true",
                        help="with --agent claude: approve two paid Claude Code runs")
    parser.add_argument("--auth", choices=("login", "api-key"), default="login",
                        help="with --agent claude: how Claude Code authenticates (default login)")
    parser.add_argument("--claude-command", default="claude")
    parser.add_argument("--model", help="with --agent claude: model alias or name")
    parser.add_argument("--max-budget-usd", type=float, default=0.50,
                        help="with --agent claude: Claude Code's spending stop per run")
    parser.add_argument("--timeout", type=float,
                        help="seconds of the agent's own time per run "
                             "(default 15 for the stand-in, 120 for claude)")
    parser.add_argument("--slow-answer", type=float,
                        help="seconds the operator waits before the one slow approval; "
                             "must exceed --timeout (default: derived from it)")
    parser.add_argument("--approval-wait", type=float,
                        help="seconds a call waits before it is denied; must exceed "
                             "--slow-answer (default: derived from it)")
    parser.add_argument("--output", type=Path, help="new directory for retained trial evidence")
    args = parser.parse_args(argv)
    real = args.agent == "claude"
    if real and not args.yes:
        parser.error("pass --yes to approve two paid Claude Code runs")
    if not real and args.auth != "login":
        parser.error("--auth api-key needs --agent claude")
    if shutil.which("git") is None:
        parser.error("git is required")
    if os.name != "posix":
        parser.error("the gate trial needs a POSIX system")
    timeout = args.timeout if args.timeout is not None else (120.0 if real else 15.0)
    slow_answer, approval_wait = default_waits(timeout)
    slow_answer = args.slow_answer if args.slow_answer is not None else slow_answer
    if args.approval_wait is not None:
        approval_wait = args.approval_wait
    elif args.slow_answer is not None:
        approval_wait = slow_answer + max(10.0, timeout / 4)
    if not 0 < timeout < slow_answer < approval_wait:
        parser.error("need 0 < --timeout < --slow-answer < --approval-wait")

    if args.output:
        root = args.output.expanduser().resolve()
        root.mkdir(parents=True, exist_ok=False)
    else:
        root = Path(tempfile.mkdtemp(prefix="logplane-gate-trial-"))
    repository = root / "repo"
    make_repository(repository)
    harness = Harness(root, out=sys.stdout, lease_seconds=10.0)
    environment = dict(harness.environment)
    environment["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + environment["PYTHONPATH"]
    command = args.claude_command
    worker_auth = ["--auth", args.auth]
    if args.auth == "login":
        worker_auth.append("--load-user-config")
    if not real:
        # Only the model is replaced. An empty configuration directory keeps
        # the user's own Claude Code settings out of the run.
        launcher = root / "stand_in_claude"
        launcher.write_text(
            f"#!{sys.executable}\nimport runpy\n"
            f"runpy.run_path({str(STAND_IN)!r}, run_name='__main__')\n", encoding="utf-8")
        launcher.chmod(0o755)
        command = str(launcher)
        (root / "claude-config").mkdir()
        environment["CLAUDE_CONFIG_DIR"] = str(root / "claude-config")
    worker_argv = [
        "-m", "examples.claude_code.run_worker", *worker_auth, "--bus-url", harness.url,
        "--name", WORKER, "--claude-command", command, "--working-directory", str(repository),
        "--gated-tools", "Bash,Write,Edit", "--timeout", f"{timeout:g}",
        "--approval-wait", f"{approval_wait:g}", "--max-turns", "15",
        "--max-budget-usd", f"{args.max_budget_usd:g}",
        "--heartbeat-seconds", f"{harness.heartbeat_seconds:g}",
    ]
    if args.model:
        worker_argv += ["--model", args.model]

    evidence: dict = {"passed": False, "agent": args.agent, "auth": args.auth,
                      "timeout_seconds": timeout,
                      "slow_answer_seconds": slow_answer, "approval_wait_seconds": approval_wait,
                      "allow_rules": list(ALLOW_RULES), "deny_rules": list(DENY_RULES)}
    events: list[dict] = []
    operator = Operator(harness, slow_answer)

    def run_task(task_id: int, phase: str, limit: float) -> str:
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            operator.step(task_id, phase)
            status = harness.task_state(task_id)["status"]
            if status in ENDED:
                return status
            time.sleep(0.5)
        raise DemoError(f"task {task_id} did not end within {limit:g}s; logs are in {harness.logs}")

    try:
        harness.start_bus()
        harness.start_pm()
        # Rules belong to a workflow, so the first task is submitted before the
        # worker starts: nothing can run until the rules are in place.
        wait_task, correlation = harness.submit(
            WAIT_GOAL, capability="claude", max_retries=0,
            context={"gate_trial_step": "wait"}, quiet=True)
        evidence.update(wait_task_id=wait_task, correlation_id=correlation)
        rules: list[str] = []
        for rule in ALLOW_RULES:
            rules += ["--allow", rule]
        for rule in DENY_RULES:
            rules += ["--deny", rule]
        harness.cli(["approval-rules", correlation, *rules, "--reason", "gate trial"])
        log = (harness.logs / "worker.log").open("a", encoding="utf-8")
        harness.processes[WORKER] = subprocess.Popen(
            [sys.executable, *worker_argv], cwd=REPO_ROOT, env=environment, stdout=log,
            stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        log.close()

        def registered():
            if harness.processes[WORKER].poll() is not None:
                raise DemoError("the worker exited before registering: "
                                + (harness.logs / "worker.log").read_text().strip()[-600:])
            return harness.find_event("agent.registered", actor=WORKER)

        deadline = time.monotonic() + 60
        while not registered():
            if time.monotonic() >= deadline:
                raise DemoError("timed out waiting for the worker to register")
            time.sleep(0.2)

        harness.say(f"Task 1: one call allowed by a rule, one answered after {slow_answer:g}s "
                    f"(the agent's own timeout is {timeout:g}s), one left unanswered until the "
                    f"gate denies it after {approval_wait:g}s.")
        evidence["wait_task_status"] = run_task(
            wait_task, "wait", slow_answer + approval_wait + timeout + 90)
        repository_facts = {"status_after_wait_task": git(repository, "status", "--porcelain")}

        expired_answer = None
        if operator.left:
            done = operator.answer("approve", operator.left[0], "too late, on purpose")
            expired_answer = {"request_event_id": operator.left[0], "exit_code": done.returncode,
                              "stderr": done.stderr.strip()}
            harness.say(f"Answered the unanswered request #{operator.left[0]} after its attempt "
                        f"ended: exit status {done.returncode}.")
        evidence["expired_answer"] = expired_answer

        harness.say("Task 2: every request is approved at once; the push must be stopped by "
                    "the deny rule without a request.")
        commit_task, _ = harness.submit(COMMIT_GOAL, capability="claude", max_retries=0,
                                        context={"gate_trial_step": "commit"},
                                        correlation_id=correlation, quiet=True)
        evidence["commit_task_id"] = commit_task
        evidence["commit_task_status"] = run_task(commit_task, "commit", timeout + 180)
        repository_facts["commit_subjects"] = git(repository, "log", "--format=%s").splitlines()
        repository_facts["head_files"] = git(
            repository, "show", "--name-only", "--format=", "HEAD").split()
        evidence["repository"] = repository_facts

        events = harness.events()
        checks, facts = verify_gate(
            events, wait_task=wait_task, commit_task=commit_task, timeout=timeout,
            approval_wait=approval_wait, expired_answer=expired_answer,
            repository=repository_facts)
        evidence.update(checks=checks, facts=facts, passed=all(checks.values()))
        code, output = harness.view(["approvals", "--workflow", correlation, "--all"], show=False)
        (root / "view-approvals.txt").write_text(output)
    except Exception as exc:
        evidence["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if not events and "bus" in harness.processes:
                events = harness.events()
        except Exception:
            pass
        harness.stop_all()
        approval_events = [e for e in events if e["topic"] in APPROVAL_EVENTS]
        (root / "events.json").write_text(json.dumps(events, indent=2) + "\n")
        (root / "approval-events.json").write_text(json.dumps(approval_events, indent=2) + "\n")
        (root / "summary.json").write_text(json.dumps(evidence, indent=2) + "\n")

    print()
    for name, passed in evidence.get("checks", {}).items():
        print(f"  {'pass' if passed else 'FAIL'}  {name.replace('_', ' ')}")
    if "error" in evidence:
        print(f"  error: {evidence['error']}")
    print(f"Evidence: {root}")
    print(f"GATE TRIAL ({args.agent}): {'PASS' if evidence['passed'] else 'FAIL'}")
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
