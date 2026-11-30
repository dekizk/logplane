"""The fan-out trial at a small size, on a real bus and coordinator."""

import copy
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "fanout_trial.py"
spec = importlib.util.spec_from_file_location("fanout_trial", SCRIPT)
fanout_trial = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fanout_trial)


class FanoutTrialTests(unittest.TestCase):
    LEAVES = 24

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.evidence = Path(cls.temp.name) / "evidence"
        cls.process = subprocess.run(
            [sys.executable, str(SCRIPT), "--tasks", str(cls.LEAVES), "--join-size", "8",
             "--workers", "2", "--capacity", "2", "--work-seconds", "0.05",
             "--output", str(cls.evidence)],
            cwd=cls.temp.name, capture_output=True, text=True, timeout=300,
            env={key: value for key, value in os.environ.items() if key != "PYTHONPATH"},
        )
        cls.summary = json.loads((cls.evidence / "summary.json").read_text())
        cls.events = json.loads((cls.evidence / "events.json").read_text())
        created = [e for e in cls.events if e["topic"] == "task.created"]
        cls.task_ids = [e["payload"]["task_id"] for e in created]
        cls.leaves = {e["payload"]["task_id"] for e in created
                      if e["payload"]["context"]["kind"] == "leaf"}

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def verify(self, events=None):
        return fanout_trial.verify_fanout(
            self.events if events is None else events, self.task_ids,
            self.summary["final_task_id"], self.LEAVES)

    def test_small_run_passes_and_reports_timings(self):
        output = self.process.stdout[-3000:] + self.process.stderr[-3000:]
        self.assertEqual(0, self.process.returncode, output)
        self.assertIn("FAN-OUT TRIAL: PASS", self.process.stdout)
        self.assertEqual(self.LEAVES + 3 + 2, self.summary["tasks"])
        self.assertEqual(self.summary["tasks"], len(self.task_ids))
        self.assertTrue(all(self.verify().values()))
        timings = self.summary["timings"]
        self.assertGreater(timings["run_seconds"], 0)
        self.assertGreaterEqual(timings["refill_gap_seconds"]["max"],
                                timings["refill_gap_seconds"]["median"])
        self.assertGreater(timings["planning_pass"]["busiest_ms"], 0)
        self.assertLessEqual(timings["planning_pass"]["slots_busy"], 4)
        policy = next(e for e in self.events if e["topic"] == "workflow.policy_set")
        self.assertEqual(4, policy["payload"]["max_active_assignments"])

    def test_a_task_that_ran_twice_or_never_is_caught(self):
        events = copy.deepcopy(self.events)
        again = copy.deepcopy(next(e for e in events if e["topic"] == "task.assigned"))
        events.append(again)
        self.assertFalse(self.verify(events)["each_task_ran_exactly_once"])
        done = next(e for e in self.events if e["topic"] == "task.completed")
        checks = self.verify([e for e in self.events if e is not done])
        self.assertFalse(checks["every_task_completed"])

    def test_an_expiry_or_a_wrong_total_is_caught(self):
        events = copy.deepcopy(self.events)
        events.append({"id": 10**9, "ts": 0, "topic": "task.assignment_expired",
                       "payload": {"task_id": self.task_ids[3]}})
        self.assertFalse(self.verify(events)["nothing_expired_failed_or_blocked"])
        events = copy.deepcopy(self.events)
        final = next(e for e in events if e["topic"] == "task.completed"
                     and e["payload"]["task_id"] == self.summary["final_task_id"])
        final["payload"]["result"]["count"] -= 1
        self.assertFalse(self.verify(events)["final_result_accounts_for_every_leaf"])

    def test_refill_gaps_ignore_completions_with_no_leaf_left_to_assign(self):
        def event(topic, task_id, ts):
            return {"topic": topic, "ts": ts, "payload": {"task_id": task_id}}

        events = [
            event("task.completed", 1, 10.0),   # the root: leaves 2 and 3 are ready
            event("task.assigned", 2, 10.5),
            event("task.completed", 2, 11.0),
            event("task.assigned", 3, 11.25),   # the last leaf
            event("task.completed", 3, 12.0),   # nothing left to assign
            event("task.assigned", 4, 60.0),    # the join, much later
        ]
        self.assertEqual([0.5, 0.25], fanout_trial.refill_gaps(events, {2, 3}))

    def test_sizes_the_coordinator_would_refuse_are_rejected_first(self):
        done = subprocess.run([sys.executable, str(SCRIPT), "--tasks", "100", "--join-size", "500"],
                              capture_output=True, text=True, timeout=60)
        self.assertEqual(2, done.returncode)
        self.assertIn("at most 128", done.stderr)


if __name__ == "__main__":
    unittest.main()
