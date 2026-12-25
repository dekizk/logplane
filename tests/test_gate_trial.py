"""The gate trial, run end to end with the stand-in agent (no model calls)."""

import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from examples.claude_code.gate_trial import DemoError, Operator, default_waits, git, make_repository, verify_gate
from logplane.approvals import input_digest

REPO = Path(__file__).resolve().parents[1]


@unittest.skipUnless(os.name == "posix" and shutil.which("git"), "needs POSIX and git")
class GateTrialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.evidence = Path(cls.temp.name) / "evidence"
        # Simulate invocation from a hook without ever referring to the user's checkout.
        cls.caller = Path(cls.temp.name) / "caller"
        make_repository(cls.caller)
        git(cls.caller, "checkout", "-q", "-b", "caller-topic")
        git(cls.caller, "config", "--local", "user.name", "Original Identity")
        cls.original_head = git(cls.caller, "rev-parse", "HEAD")
        cls.original_index = (cls.caller / ".git/index").read_bytes()
        cls.process = subprocess.run(
            [sys.executable, "-m", "examples.claude_code.gate_trial", "--output", str(cls.evidence)],
            cwd=REPO, capture_output=True, text=True, timeout=300,
            env={**os.environ, "PYTHONPATH": os.pathsep.join([str(REPO / "src"), str(REPO)]),
                 "GIT_DIR": str(cls.caller / ".git"), "GIT_WORK_TREE": str(cls.caller),
                 "GIT_INDEX_FILE": str(cls.caller / ".git/index"), "GIT_AUTHOR_NAME": "Caller Identity"},
        )
        if not (cls.evidence / "summary.json").is_file():
            raise AssertionError(cls.process.stdout[-2000:] + cls.process.stderr[-2000:])
        cls.summary = json.loads((cls.evidence / "summary.json").read_text())
        cls.events = json.loads((cls.evidence / "events.json").read_text())

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def arguments(self, **changes):
        summary = self.summary
        arguments = dict(
            wait_task=summary["wait_task_id"], commit_task=summary["commit_task_id"],
            timeout=summary["timeout_seconds"], approval_wait=summary["approval_wait_seconds"],
            expired_answer=summary["expired_answer"], repository=summary["repository"])
        arguments.update(changes)
        return arguments

    def verify(self, events=None, **changes):
        return verify_gate(self.events if events is None else events,
                           **self.arguments(**changes))[0]

    def failed(self, checks):
        return sorted(name for name, passed in checks.items() if not passed)

    def approval(self, topic, task_key, match=""):
        return next(e for e in self.events if e["topic"] == topic
                    and e["payload"].get("task_id") == self.summary[task_key]
                    and match in str(e["payload"].get("summary", "")))

    def test_stand_in_run_passes_every_check(self):
        output = self.process.stdout[-3000:] + self.process.stderr[-3000:]
        self.assertEqual(0, self.process.returncode, output)
        self.assertIn("GATE TRIAL (stand-in): PASS", self.process.stdout)
        self.assertTrue(self.summary["passed"], self.summary.get("checks"))
        self.assertEqual(8, len(self.summary["checks"]))
        self.assertEqual([], self.failed(self.verify()))
        facts = self.summary["facts"]
        self.assertGreater(facts["slow_answer_seconds"][0], self.summary["timeout_seconds"])
        self.assertEqual({"wait_task": 2, "commit_task": 3}, facts["requests"])
        self.assertEqual(["task.blocked"], facts["outcomes"][str(self.summary["wait_task_id"])])
        self.assertEqual(4, self.summary["expired_answer"]["exit_code"])
        approvals = (self.evidence / "view-approvals.txt").read_text()
        self.assertIn("expired", approvals)
        trace = json.loads((self.evidence / "approval-events.json").read_text())
        self.assertEqual([facts["unanswered_request_event_id"]],
                         [e["caused_by"] for e in trace if e["topic"] == "approval.expired"])

    def test_scratch_setup_and_worker_git_leave_caller_untouched(self):
        self.assertEqual("refs/heads/caller-topic", git(self.caller, "symbolic-ref", "HEAD").strip())
        self.assertEqual("Original Identity", git(self.caller, "config", "--local", "user.name").strip())
        self.assertEqual(self.original_head, git(self.caller, "rev-parse", "HEAD"))
        self.assertEqual(self.original_index, (self.caller / ".git/index").read_bytes())
        self.assertFalse((self.caller / "NOTES.md").exists())
        repo = self.evidence / "repo"
        self.assertEqual((repo / ".git").resolve(), Path(git(repo, "rev-parse", "--absolute-git-dir").strip()))
        self.assertEqual(["Gate Trial", "Gate Trial"], git(repo, "log", "--format=%an").splitlines())

    def test_operator_denies_out_of_plan_calls_in_both_phases(self):
        for phase, key, match in (("wait", "wait_task_id", "WAIT.md"),
                                  ("commit", "commit_task_id", "NOTES.md")):
            write = self.approval("approval.requested", key, match)
            path = write["payload"]["summary"]
            for tool, summary, tool_input in (
                ("Write", path + ".other", {"file_path": path + ".other", "content": "gate trial\n"}),
                ("Write", path, {"file_path": path, "content": "unexpected contents"}),
                ("Bash", "git add NOTES.md", {"command": "git add NOTES.md"}),  # out of order
                ("Edit", path, {"file_path": path}),
            ):
                with self.subTest(phase=phase, tool=tool, summary=summary):
                    events = copy.deepcopy([e for e in self.events if e["id"] <= write["id"]])
                    events[-1]["payload"].update(tool_name=tool, summary=summary,
                                                 input_digest=input_digest(tool_input))
                    harness = Mock()
                    harness.events.return_value = events
                    op = Operator(harness, 0, Path(self.summary["repository"]["path"]))
                    op.answer = Mock(return_value=Mock(returncode=0))
                    with self.assertRaisesRegex(DemoError, "out-of-plan"):
                        op.step(self.summary[key], phase)
                    op.answer.assert_called_once_with("deny", write["id"], "unexpected gate trial request")

    def test_a_bash_call_is_identified_by_its_command_alone(self):
        # Claude Code words its own description for most Bash calls.
        events = copy.deepcopy(self.events)
        changed = 0
        for event in events:
            payload = event["payload"]
            if event["topic"].startswith("approval.") and payload.get("tool_name") == "Bash":
                payload["input_digest"] = input_digest({
                    "command": payload["summary"], "description": "Show working tree status",
                    "timeout": 120000})
                changed += 1
        self.assertEqual(5, changed)
        checks, facts = verify_gate(events, **self.arguments())
        self.assertEqual([], self.failed(checks))
        self.assertEqual([], facts["unexpected_event_reasons"])

    def test_an_out_of_plan_call_is_reported_with_what_differed(self):
        events = copy.deepcopy(self.events)
        status = next(e for e in events if e["topic"] == "approval.rule_applied")
        status["payload"]["summary"] = "git -C repo status"
        checks, facts = verify_gate(events, **self.arguments())
        self.assertFalse(checks["allow_rule_settled_git_status"])
        self.assertEqual(["expected Bash 'git status', got Bash 'git -C repo status'"],
                         facts["unexpected_event_reasons"])

        events = copy.deepcopy(self.events)
        status = next(e for e in events if e["topic"] == "approval.rule_applied")
        status["topic"] = "approval.requested"
        status["payload"]["summary"] = "git -C . status"
        self.assertEqual(
            ["expected approval.rule_applied for Bash 'git status' next, "
             "got approval.requested for Bash 'git -C . status'"],
            verify_gate(events, **self.arguments())[1]["unexpected_event_reasons"])

        write = self.approval("approval.requested", "commit_task_id", "NOTES.md")
        events = copy.deepcopy([e for e in self.events if e["id"] <= write["id"]])
        events[-1]["payload"]["input_digest"] = input_digest(
            {"file_path": write["payload"]["summary"], "content": "something else"})
        harness = Mock()
        harness.events.return_value = events
        operator = Operator(harness, 0, Path(self.summary["repository"]["path"]))
        operator.answer = Mock(return_value=Mock(returncode=0))
        with self.assertRaisesRegex(
                DemoError, "does not carry exactly the expected content 'gate trial'"):
            operator.step(self.summary["commit_task_id"], "commit")
        operator.answer.assert_called_once_with("deny", write["id"], "unexpected gate trial request")

    def test_each_commit_operation_needs_its_own_answer_in_order(self):
        for match in ("NOTES.md", "git add", "git commit"):
            with self.subTest(match=match):
                request = self.approval("approval.requested", "commit_task_id", match)
                events = [e for e in self.events if e is not request
                          and not (e["topic"] == "approval.resolved" and e["caused_by"] == request["id"])]
                self.assertFalse(self.verify(events)["human_approvals_continued_the_same_attempt"])
        events = copy.deepcopy(self.events)
        answer = next(e for e in events if e["topic"] == "approval.resolved"
                      and e["payload"]["task_id"] == self.summary["commit_task_id"])
        answer["payload"]["approval_id"] = "wrong-call"
        self.assertFalse(self.verify(events)["human_approvals_continued_the_same_attempt"])

    def test_expected_write_must_not_overwrite_a_link(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp).resolve()
            other = repo / "other"
            (repo / "NOTES.md").symlink_to(other)  # even a dangling link is not a new file
            op = Operator(Mock(), 0, repo)
            op.answer = Mock(return_value=Mock(returncode=0))
            with self.assertRaisesRegex(DemoError, "out-of-plan"):
                op._approve({"id": 42}, op.calls["commit"][0], "")
            op.answer.assert_called_once_with("deny", 42, "unexpected gate trial request")
            self.assertFalse(other.exists())

    def test_success_is_not_the_expected_blocked_outcome(self):
        events = copy.deepcopy(self.events)
        for e in events:
            if e["topic"] == "task.blocked":
                e["topic"] = "task.completed"
        checks = self.verify(events)
        self.assertFalse(checks["unanswered_call_was_denied_after_the_wait"])
        self.assertFalse(checks["deny_rule_stopped_git_push_without_asking"])

    def test_an_unrelated_unanswered_request_does_not_count_as_git_add(self):
        events = copy.deepcopy(self.events)
        left = next(e for e in events if e["id"] == self.summary["facts"]["unanswered_request_event_id"])
        left["payload"].update(tool_name="Write", summary="UNPLANNED.md")
        self.assertFalse(self.verify(events)["unanswered_call_was_denied_after_the_wait"])

    def test_a_push_that_reached_a_human_is_caught(self):
        events = copy.deepcopy(self.events)
        request = copy.deepcopy(self.approval("approval.requested", "commit_task_id", "git add"))
        request["id"] = max(e["id"] for e in events) + 1
        request["payload"]["summary"] = "git -C repo push origin main"
        events.append(request)
        failed = self.failed(self.verify(events=events))
        self.assertIn("deny_rule_stopped_git_push_without_asking", failed)

    def test_a_missing_rule_decision_is_caught(self):
        for match, check in (("git status", "allow_rule_settled_git_status"),
                             ("push", "deny_rule_stopped_git_push_without_asking")):
            with self.subTest(match=match):
                task = "wait_task_id" if match == "git status" else "commit_task_id"
                applied = self.approval("approval.rule_applied", task, match)
                events = [e for e in self.events if e is not applied]
                self.assertIn(check, self.failed(self.verify(events=events)))

    def test_a_quick_answer_does_not_count_as_the_slow_one(self):
        events = copy.deepcopy(self.events)
        request = next(e for e in events if e["topic"] == "approval.requested"
                       and e["payload"]["task_id"] == self.summary["wait_task_id"])
        answer = next(e for e in events if e["topic"] == "approval.resolved"
                      and e["caused_by"] == request["id"])
        answer["ts"] = request["ts"] + 1.0
        self.assertEqual(["slow_answer_did_not_end_the_attempt"],
                         self.failed(self.verify(events=events)))

    def test_a_second_attempt_is_caught(self):
        events = copy.deepcopy(self.events)
        again = copy.deepcopy(next(e for e in events if e["topic"] == "task.assigned"
                                   and e["payload"]["task_id"] == self.summary["wait_task_id"]))
        again["id"] = max(e["id"] for e in events) + 1
        events.append(again)
        failed = self.failed(self.verify(events=events))
        self.assertIn("slow_answer_did_not_end_the_attempt", failed)
        self.assertIn("unanswered_call_was_denied_after_the_wait", failed)

    def test_an_answered_or_early_denial_is_caught(self):
        no_expiry = [e for e in self.events if e["topic"] != "approval.expired"]
        self.assertIn("unanswered_call_was_denied_after_the_wait",
                      self.failed(self.verify(events=no_expiry)))
        self.assertIn("unanswered_call_was_denied_after_the_wait", self.failed(
            self.verify(approval_wait=self.summary["approval_wait_seconds"] + 30)))
        events = copy.deepcopy(self.events)
        left = self.summary["facts"]["unanswered_request_event_id"]
        answer = copy.deepcopy(next(e for e in events if e["topic"] == "approval.resolved"))
        answer.update(id=max(e["id"] for e in events) + 1, caused_by=left)
        events.append(answer)
        failed = self.failed(self.verify(events=events))
        self.assertIn("unanswered_call_was_denied_after_the_wait", failed)
        self.assertIn("expired_request_could_not_be_answered", failed)

    def test_an_accepted_late_answer_is_caught(self):
        for change in ({"exit_code": 0}, {"stderr": "Approved"}, {"request_event_id": 1}):
            with self.subTest(change=change):
                answer = {**self.summary["expired_answer"], **change}
                self.assertEqual(["expired_request_could_not_be_answered"],
                                 self.failed(self.verify(expired_answer=answer)))
        self.assertIn("expired_request_could_not_be_answered",
                      self.failed(self.verify(expired_answer=None)))

    def test_a_denied_call_that_ran_is_caught(self):
        repository = {**self.summary["repository"], "status_after_wait_task": "A  WAIT.md\n"}
        self.assertEqual(["denied_call_never_ran"], self.failed(self.verify(repository=repository)))

    def test_a_missing_commit_is_caught(self):
        repository = {**self.summary["repository"], "commit_subjects": ["initial"]}
        self.assertEqual(["human_approvals_continued_the_same_attempt"],
                         self.failed(self.verify(repository=repository)))

    def test_default_waits_put_the_slow_answer_between_the_two_limits(self):
        for timeout in (5.0, 15.0, 120.0, 600.0):
            slow, wait = default_waits(timeout)
            self.assertLess(timeout, slow)
            self.assertLess(slow, wait)
        self.assertEqual((20.0, 30.0), default_waits(15.0))


class GateTrialArgumentTests(unittest.TestCase):
    def run_trial(self, *arguments):
        return subprocess.run(
            [sys.executable, "-m", "examples.claude_code.gate_trial", *arguments],
            cwd=REPO, capture_output=True, text=True, timeout=60,
            env={**os.environ, "PYTHONPATH": os.pathsep.join([str(REPO / "src"), str(REPO)])})

    def test_the_paid_run_needs_explicit_consent(self):
        done = self.run_trial("--agent", "claude")
        self.assertEqual(2, done.returncode)
        self.assertIn("pass --yes to approve two paid Claude Code runs", done.stderr)

    def test_inconsistent_waits_are_refused(self):
        done = self.run_trial("--timeout", "30", "--slow-answer", "20")
        self.assertEqual(2, done.returncode)
        self.assertIn("--timeout < --slow-answer < --approval-wait", done.stderr)
        # The gate is a hook, and an API key means no hooks: there is no such run.
        done = self.run_trial("--agent", "claude", "--yes", "--auth", "api-key")
        self.assertEqual(2, done.returncode)
        self.assertIn("unrecognized arguments: --auth api-key", done.stderr)

    @unittest.skipUnless(os.name == "posix" and shutil.which("git"), "needs POSIX and git")
    def test_a_run_whose_hook_never_loads_stops_after_the_first_task_and_says_so(self):
        # What `claude --bare` did in a live run: no hook, and its own report.
        with tempfile.TemporaryDirectory() as directory:
            ungated = Path(directory) / "ungated.py"
            ungated.write_text(
                "import json, sys\n"
                "if sys.argv[1:] == ['auth', 'status']:\n"
                "    print(json.dumps({'loggedIn': True, 'authMethod': 'claude.ai'})); sys.exit(0)\n"
                "sys.stdin.read()\n"
                "tools = sys.argv[sys.argv.index('--tools') + 1].split(',')\n"
                "print(json.dumps({'type': 'system', 'subtype': 'init', 'apiKeySource': 'none',\n"
                "    'tools': tools + ['StructuredOutput'], 'model': 'm', 'mcp_servers': [],\n"
                "    'permissionMode': 'dontAsk'}))\n"
                "print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False,\n"
                "    'num_turns': 1, 'total_cost_usd': 0.0, 'usage': {}, 'modelUsage': {'m': {}},\n"
                "    'permission_denials': [], 'result': '', 'structured_output':\n"
                "    {'status': 'blocked', 'reason': 'Write is not available in this session.'}}))\n",
                encoding="utf-8")
            evidence = Path(directory) / "evidence"
            done = subprocess.run(
                [sys.executable, "-c",
                 "import sys, pathlib; import examples.claude_code.gate_trial as trial; "
                 "trial.STAND_IN = pathlib.Path(sys.argv[1]); sys.exit(trial.main(sys.argv[2:]))",
                 str(ungated), "--output", str(evidence)],
                cwd=REPO, capture_output=True, text=True, timeout=120,
                env={**os.environ, "PYTHONPATH": os.pathsep.join([str(REPO / "src"), str(REPO)])})
            self.assertEqual(1, done.returncode, done.stdout[-2000:] + done.stderr[-2000:])
            self.assertIn("the approval gate never ran", done.stdout)
            self.assertIn("task 1 ended task.blocked: Write is not available in this session.",
                          done.stdout)
            self.assertIn("GATE TRIAL (stand-in): FAIL", done.stdout)
            summary = json.loads((evidence / "summary.json").read_text())
            self.assertFalse(summary["passed"])
            self.assertNotIn("commit_task_id", summary)
            self.assertEqual([], json.loads((evidence / "approval-events.json").read_text()))


if __name__ == "__main__":
    unittest.main()
