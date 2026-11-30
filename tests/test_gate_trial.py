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

from examples.claude_code.gate_trial import default_waits, verify_gate

REPO = Path(__file__).resolve().parents[1]


@unittest.skipUnless(os.name == "posix" and shutil.which("git"), "needs POSIX and git")
class GateTrialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.evidence = Path(cls.temp.name) / "evidence"
        cls.process = subprocess.run(
            [sys.executable, "-m", "examples.claude_code.gate_trial", "--output", str(cls.evidence)],
            cwd=REPO, capture_output=True, text=True, timeout=300,
            env={**os.environ, "PYTHONPATH": os.pathsep.join([str(REPO / "src"), str(REPO)])},
        )
        cls.summary = json.loads((cls.evidence / "summary.json").read_text())
        cls.events = json.loads((cls.evidence / "events.json").read_text())

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def verify(self, events=None, **changes):
        summary = self.summary
        arguments = dict(
            wait_task=summary["wait_task_id"], commit_task=summary["commit_task_id"],
            timeout=summary["timeout_seconds"], approval_wait=summary["approval_wait_seconds"],
            expired_answer=summary["expired_answer"], repository=summary["repository"])
        arguments.update(changes)
        return verify_gate(self.events if events is None else events, **arguments)[0]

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
        done = self.run_trial("--auth", "api-key")
        self.assertIn("--auth api-key needs --agent claude", done.stderr)


if __name__ == "__main__":
    unittest.main()
