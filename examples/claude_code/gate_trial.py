"""The approval-gate trial as one command that prints PASS or FAIL.

A scratch git repository, a bus, a coordinator and one Claude Code worker with
Bash, Write and Edit behind the approval gate. Two tasks run in one workflow
that has two standing rules (allow ``git status``, deny ``git push``). The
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
``--agent claude`` runs the real Claude Code through your Claude login and is
paid: two short runs. The gate is a hook, so there is no API-key variant: the
worker refuses gated tools where Claude Code runs no hooks.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from logplane.approvals import input_digest
from logplane.demo import DemoError, Harness
from logplane.projection import TASK_TERMINAL_STATUSES

REPO_ROOT = Path(__file__).resolve().parents[2]
STAND_IN = Path(__file__).with_name("gate_trial_stand_in.py")
WORKER = "claude"
ALLOW_RULES = ("Bash:git status",)
DENY_RULES = ("Bash:git push*",)
ENDED = TASK_TERMINAL_STATUSES | {"blocked"}
END_TOPICS = tuple(f"task.{status}" for status in sorted(ENDED))
APPROVAL_EVENTS = ["approval.requested", "approval.resolved", "approval.rule_applied"]
REQUEST, ANSWER, RULE = APPROVAL_EVENTS
EXPIRED_EXIT_CODE = 4

_RULES_OF_THE_RUN = (
    " Make them one at a time, in this order, each as its own tool call. Use exactly "
    "these commands from the current directory: do not combine them, add options or run "
    "anything else. For Write send only the absolute file_path and the specified "
    "content. Some calls "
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


@dataclass(frozen=True)
class Call:
    name: str
    action: str
    tool: str
    summary: str
    content: Optional[str] = None

    def mismatch(self, payload: dict) -> Optional[str]:
        """Why this recorded call is not the planned one, or None when it is."""
        if payload.get("tool_name") != self.tool or payload.get("summary") != self.summary:
            return (f"expected {self.tool} {self.summary!r}, got "
                    f"{payload.get('tool_name')} {payload.get('summary')!r}")
        if self.content is None:
            # For Bash the summary is the whole command, so it already says
            # what would run. The other arguments are not compared: Claude Code
            # adds a description of its own wording to most Bash calls.
            return None
        # A path alone does not identify a write: check the digest of the whole
        # input, which covers the content.
        inputs = [{"file_path": self.summary, "content": self.content + end} for end in ("", "\n")]
        if any(payload.get("input_digest") == input_digest(value) for value in inputs):
            return None
        return (f"{self.tool} {self.summary!r} does not carry exactly the expected content "
                f"{self.content!r} and no other argument")


def trial_calls(repository: Path) -> dict[str, tuple[Call, ...]]:
    return {
        "wait": (
            Call("status", "rule_allow", "Bash", "git status"),
            Call("wait_write", "slow", "Write", str(repository / "WAIT.md"), "written after a slow approval"),
            Call("wait_add", "unanswered", "Bash", "git add WAIT.md"),
        ),
        "commit": (
            Call("notes", "approve", "Write", str(repository / "NOTES.md"), "gate trial"),
            Call("stage", "approve", "Bash", "git add NOTES.md"),
            Call("commit", "approve", "Bash", 'git commit -m "gate trial"'),
            Call("push", "rule_deny", "Bash", "git push origin main"),
        ),
    }


def task_events(events: list[dict], task_id: int, *topics: str) -> list[dict]:
    return [e for e in events if e["topic"] in topics and e["payload"].get("task_id") == task_id]


def check_trace(
    events: list[dict], task_id: int, calls: tuple[Call, ...],
) -> tuple[dict[tuple[str, str], dict], Optional[dict], Optional[str]]:
    """Return the verified prefix, the first out-of-plan event, and why it is one.

    Used before answering a live request and again on retained evidence. A
    second request before the first human answer is not the same sequence.
    """
    trace = task_events(events, task_id, *APPROVAL_EVENTS)
    if not trace:
        return {}, None, None
    assigned = task_events(events, task_id, "task.assigned")
    started = task_events(events, task_id, "task.started")
    not_one_attempt = "the task was not assigned and started exactly once by the trial's worker"
    if len(assigned) != 1 or len(started) != 1:
        return {}, trace[0], not_one_attempt
    assignment, start = assigned[0], started[0]
    owner = assignment["payload"]
    if not (assignment["actor"] == "pm" and owner.get("assignee") == WORKER
            and owner.get("assignment_id") and owner.get("worker_instance_id")
            and start["actor"] == WORKER and start.get("caused_by") == assignment["id"]
            and assignment["id"] < start["id"]
            and start["payload"].get("worker_instance_id") == owner["worker_instance_id"]
            and start["payload"].get("assignment_id") == owner["assignment_id"]):
        return {}, trace[0], not_one_attempt

    expected = []
    for call in calls:
        expected.append((RULE if call.action.startswith("rule_") else REQUEST, call))
        if call.action in ("slow", "approve"):
            expected.append((ANSWER, call))
    matched = {}
    previous_id = start["id"]
    for index, event in enumerate(trace):
        if index >= len(expected):
            return matched, event, "every planned call had already been made"
        topic, call = expected[index]
        p = event["payload"]
        wanted = f"{topic} for {call.tool} {call.summary!r}"
        if event["topic"] != topic:
            got = event["topic"] + (f" for {p.get('tool_name')} {p.get('summary')!r}"
                                    if event["topic"] != ANSWER else "")
            return matched, event, f"expected {wanted} next, got {got}"
        if not (event["id"] > previous_id
                and p.get("assignment_id") == owner["assignment_id"]
                and event.get("correlation_id") == assignment.get("correlation_id")):
            return matched, event, f"{wanted} is not on the trial's attempt and workflow"
        reason = None
        if topic == ANSWER:
            request = matched[REQUEST, call.name]
            if not (event["actor"] == "human" and p.get("decision") == "allow"
                    and event.get("caused_by") == request["id"]
                    and p.get("approval_id") == request["payload"]["approval_id"]):
                reason = f"it is not a human approval of request #{request['id']}"
        else:
            reason = call.mismatch(p)
            if reason is None and not (
                    event["actor"] == WORKER and bool(p.get("approval_id"))
                    and p.get("worker_instance_id") == owner["worker_instance_id"]):
                reason = f"{wanted} was not recorded by the trial's worker"
            elif reason is None and topic == RULE:
                decision = {"rule_allow": "allow", "rule_deny": "deny"}[call.action]
                if not (p.get("decision") == decision
                        and p.get("rule") in (ALLOW_RULES if decision == "allow" else DENY_RULES)
                        and p.get("rules_event_id") is not None
                        and event.get("caused_by") == p["rules_event_id"]):
                    reason = (f"expected the trial's {decision} rule to settle {call.summary!r}, "
                              f"got {p.get('decision')} by rule {p.get('rule')!r}")
            elif reason is None and event.get("caused_by") != assignment["id"]:
                reason = f"{wanted} was not caused by the trial's assignment"
        if reason is not None:
            return matched, event, reason
        matched[topic, call.name] = event
        previous_id = event["id"]
    return matched, None, None


def agent_report(events: list[dict], task_id: int) -> Optional[str]:
    """What the agent said when its attempt ended, for a run that needs explaining."""
    for event in reversed(task_events(events, task_id, "task.blocked", "task.completed",
                                      "task.attempt_failed")):
        payload = event["payload"]
        text = payload.get("reason") or payload.get("summary")
        if text:
            return f"{event['topic']}: {' '.join(str(text).split())}"
    return None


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
    """Require the promised calls, in order, on the same attempt, not just their count."""
    phases = trial_calls(Path(repository["path"]))
    wait, wait_error, wait_reason = check_trace(events, wait_task, phases["wait"])
    commit, commit_error, commit_reason = check_trace(events, commit_task, phases["commit"])

    def blocked_after(task_id, last):
        outcomes = task_events(events, task_id, *END_TOPICS, "task.attempt_failed", "task.assignment_expired")
        if not last or len(outcomes) != 1:
            return None
        outcome = outcomes[0]
        p = outcome["payload"]
        if (outcome["topic"] == "task.blocked" and outcome["actor"] == WORKER
                and p.get("assignment_id") == last["payload"]["assignment_id"]
                and p.get("worker_instance_id") == last["payload"]["worker_instance_id"]
                and outcome["id"] > last["id"]):
            return outcome
        return None

    slow_request = wait.get((REQUEST, "wait_write"))
    slow_answer = wait.get((ANSWER, "wait_write"))
    delay = slow_answer["ts"] - slow_request["ts"] if slow_answer else None
    left = wait.get((REQUEST, "wait_add"))
    wait_outcome = blocked_after(wait_task, left)
    wait_elapsed = wait_outcome["ts"] - left["ts"] if wait_outcome else None
    # A blocked task alone does not prove the live hook closed its request.
    expired = left is not None and wait_outcome is not None and any(
        e["actor"] == WORKER and e.get("caused_by") == left["id"]
        and left["id"] < e["id"] < wait_outcome["id"]
        and e["payload"].get("approval_id") == left["payload"]["approval_id"]
        and e["payload"].get("reason") == "timeout"
        for e in task_events(events, wait_task, "approval.expired"))
    push = commit.get((RULE, "push"))
    # A late answer may be observed after the valid prefix; never count it as an expiry.
    answered = left is not None and any(
        e["topic"] == ANSWER and e.get("caused_by") == left["id"] for e in events)
    checks = {
        "gate_hook_ran": bool(task_events(events, wait_task, RULE, REQUEST)),
        "allow_rule_settled_git_status": (RULE, "status") in wait and wait_error is None,
        "slow_answer_did_not_end_the_attempt": (
            delay is not None and delay > timeout and left is not None and wait_outcome is not None),
        "unanswered_call_was_denied_after_the_wait": (
            wait_error is None and wait_elapsed is not None and wait_elapsed >= approval_wait - 1
            and expired and not answered),
        "denied_call_never_ran": "?? WAIT.md" in repository.get("status_after_wait_task", "").splitlines(),
        "expired_request_could_not_be_answered": (
            left is not None and not answered and expired_answer is not None
            and expired_answer.get("request_event_id") == left["id"]
            and expired_answer.get("exit_code") == EXPIRED_EXIT_CODE
            and "has expired" in expired_answer.get("stderr", "")),
        "human_approvals_continued_the_same_attempt": (
            (ANSWER, "commit") in commit and blocked_after(commit_task, push) is not None
            and repository.get("commit_subjects") == ["gate trial", "initial"]
            and repository.get("head_files") == ["NOTES.md"]),
        "deny_rule_stopped_git_push_without_asking": (
            commit_error is None and blocked_after(commit_task, push) is not None),
    }
    facts = {
        "slow_answer_seconds": [round(delay, 1)] if delay is not None else [],
        "unanswered_request_event_id": left["id"] if left else None,
        "unanswered_call_denied_after_seconds": round(wait_elapsed, 1) if wait_elapsed is not None else None,
        "requests": {"wait_task": len(task_events(events, wait_task, REQUEST)),
                     "commit_task": len(task_events(events, commit_task, REQUEST))},
        "rule_decisions": [f"{e['payload'].get('decision')} {e['payload'].get('summary')}"
                           for e in events if e["topic"] == RULE],
        "outcomes": {str(task): [e["topic"] for e in task_events(events, task, *END_TOPICS, "task.attempt_failed")]
                     for task in (wait_task, commit_task)},
        "unexpected_event_ids": [e["id"] for e in (wait_error, commit_error) if e is not None],
        "unexpected_event_reasons": [r for r in (wait_reason, commit_reason) if r is not None],
    }
    return checks, facts


class Operator:
    """Answer approval requests through the real CLI, by a fixed policy."""

    def __init__(self, harness: Harness, slow_answer: float, repository: Path):
        self.harness, self.slow_answer = harness, slow_answer
        self.calls = trial_calls(repository)
        self.handled: set[int] = set()
        self.left: list[int] = []

    def answer(self, command: str, request_id: int, reason: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "logplane.cli", command, str(request_id), "--reason", reason,
             "--config", str(self.harness.config_path)],
            cwd=self.harness.workdir, env=self.harness.environment, capture_output=True,
            text=True, timeout=60)

    def _reject(self, request: dict, reason: str) -> None:
        done = self.answer("deny", request["id"], "unexpected gate trial request")
        if done.returncode != 0:
            raise DemoError(f"could not deny unexpected request #{request['id']}: {done.stderr.strip()}")
        raise DemoError(f"out-of-plan gate request #{request['id']}: {reason}; "
                        "denied and stopped the trial")

    def _approve(self, request: dict, call: Call, note: str) -> None:
        if call.tool == "Write":
            target = Path(call.summary)
            # These are creations, not overwrites. Recheck when the slow answer
            # is due too: a matching path must not refer to an existing link.
            if os.path.lexists(target) or target.parent.resolve() != target.parent:
                self._reject(request, f"{target} already exists or is reached through a link")
        done = self.answer("approve", request["id"], "gate trial operator")
        if done.returncode != 0:
            raise DemoError(f"could not approve request #{request['id']}: {done.stderr.strip()}")
        self.handled.add(request["id"])
        self.harness.emit(f"    operator: approved #{request['id']} {note}"
                          f"({request['payload'].get('summary')})")

    def step(self, task_id: int, phase: str) -> None:
        calls = self.calls[phase]
        events = self.harness.events(["task.assigned", "task.started", *END_TOPICS, *APPROVAL_EVENTS])
        matched, bad, reason = check_trace(events, task_id, calls)
        if bad is not None:
            if bad["topic"] == REQUEST:
                self._reject(bad, reason or "unexpected request")
            raise DemoError(f"out-of-plan gate event #{bad['id']} ({bad['topic']}): {reason}; "
                            "stopping the trial")
        if task_events(events, task_id, *END_TOPICS):
            return
        for call in calls:
            request = matched.get((REQUEST, call.name))
            if not request or request["id"] in self.handled or (ANSWER, call.name) in matched:
                continue
            if call.action == "unanswered":
                self.handled.add(request["id"])
                self.left.append(request["id"])
                self.harness.emit(f"    operator: leaving #{request['id']} unanswered ({call.summary})")
            elif call.action == "approve":
                self._approve(request, call, "")
            elif call.action == "slow" and time.time() - request["ts"] >= self.slow_answer:
                self._approve(request, call, f"after {self.slow_answer:g}s ")


def git_environment(base) -> dict[str, str]:
    """The scratch repo must remain the target even when invoked from a Git hook."""
    env = {key: value for key, value in base.items() if not key.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0")
    return env


def git(repository: Path, *args: str) -> str:
    done = subprocess.run(["git", *args], cwd=repository, env=git_environment(os.environ),
                          capture_output=True, text=True)
    if done.returncode != 0:
        raise DemoError(f"git {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout


def make_repository(repository: Path) -> None:
    repository.mkdir()
    git(repository, "init", "--quiet", "--template=")
    if (Path(git(repository, "rev-parse", "--absolute-git-dir").strip()).resolve()
            != repository.resolve() / ".git"
            or Path(git(repository, "rev-parse", "--show-toplevel").strip()).resolve() != repository.resolve()):
        raise DemoError("refusing to configure anything other than the scratch Git repository")
    git(repository, "config", "--local", "core.hooksPath", os.devnull)
    git(repository, "config", "--local", "core.excludesFile", os.devnull)
    git(repository, "symbolic-ref", "HEAD", "refs/heads/main")
    git(repository, "config", "--local", "user.name", "Gate Trial")
    git(repository, "config", "--local", "user.email", "gate-trial@example.invalid")
    git(repository, "config", "--local", "commit.gpgsign", "false")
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
        root = Path(tempfile.mkdtemp(prefix="logplane-gate-trial-")).resolve()
    repository = root / "repo"
    make_repository(repository)
    harness = Harness(root, out=sys.stdout, lease_seconds=10.0)
    harness.environment = git_environment(harness.environment)
    environment = dict(harness.environment)
    environment["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + environment["PYTHONPATH"]
    command = args.claude_command
    # The gate is a hook: it needs a login with the user's configuration
    # loaded. The worker refuses gated tools in the modes that run no hooks.
    worker_auth = ["--auth", "login", "--load-user-config"]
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

    evidence: dict = {"passed": False, "agent": args.agent, "auth": "login",
                      "timeout_seconds": timeout,
                      "slow_answer_seconds": slow_answer, "approval_wait_seconds": approval_wait,
                      "allow_rules": list(ALLOW_RULES), "deny_rules": list(DENY_RULES)}
    events: list[dict] = []
    operator = Operator(harness, slow_answer, repository)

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
        repository_facts = {"path": str(repository),
                            "status_after_wait_task": git(repository, "status", "--porcelain")}
        evidence["repository"] = repository_facts
        if not task_events(harness.events(APPROVAL_EVENTS), wait_task, *APPROVAL_EVENTS):
            # Nothing the second task could show; do not pay for it.
            raise DemoError(
                "the approval gate never ran: task 1 ended without a single approval event, "
                "so no tool call reached the hook. Task 2 was not run")

        expired_answer = None
        if operator.left:
            done = operator.answer("approve", operator.left[0], "too late, on purpose")
            expired_answer = {"request_event_id": operator.left[0], "exit_code": done.returncode,
                              "stderr": done.stderr.strip()}
            harness.say(f"Answered the unanswered request #{operator.left[0]} after its attempt "
                        f"ended: exit status {done.returncode}.")
        evidence["expired_answer"] = expired_answer

        harness.say("Task 2: approve only the specified write, add and commit, in order; "
                    "the push must be stopped by the deny rule without a request.")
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
        if code != 0:
            raise DemoError("could not read the final approvals view")
    except Exception as exc:
        evidence["passed"] = False
        evidence["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if not events and "bus" in harness.processes:
                events = harness.events()
        except Exception:
            pass
        harness.stop_all()
        # Rule setup alone is not evidence that the hook ran.
        approval_events = [e for e in events if e["topic"] in (*APPROVAL_EVENTS, "approval.expired")]
        (root / "events.json").write_text(json.dumps(events, indent=2) + "\n")
        (root / "approval-events.json").write_text(json.dumps(approval_events, indent=2) + "\n")
        (root / "summary.json").write_text(json.dumps(evidence, indent=2) + "\n")

    print()
    for name, passed in evidence.get("checks", {}).items():
        print(f"  {'pass' if passed else 'FAIL'}  {name.replace('_', ' ')}")
    if "error" in evidence:
        print(f"  error: {evidence['error']}")
    if not evidence["passed"]:
        # The agent's own account is usually the quickest explanation.
        for key in ("wait_task_id", "commit_task_id"):
            report = agent_report(events, evidence[key]) if key in evidence else None
            if report:
                print(f"  task {evidence[key]} ended {report[:600]}")
    print(f"Evidence: {root}")
    print(f"GATE TRIAL ({args.agent}): {'PASS' if evidence['passed'] else 'FAIL'}")
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
