"""The fan-out trial at a small size, on a real bus and coordinator."""

import copy
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "fanout_trial.py"
spec = importlib.util.spec_from_file_location("fanout_trial", SCRIPT)
fanout_trial = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fanout_trial)


class FanoutWorkerTests(unittest.TestCase):
    def test_cancel_wakes_only_the_revoked_assignment(self):
        executor = fanout_trial.FanoutExecutor(30)

        def attempt(name):
            return SimpleNamespace(assignment_id=name, context={"kind": "root"})

        with self.subTest("cancel before entry"):
            executor.cancel("early")
            self.assertEqual("cancelled", executor.execute(attempt("early")).code)

        results = {}

        def run(name):
            results[name] = executor.execute(attempt(name))

        first = threading.Thread(target=run, args=("first",))
        other = threading.Thread(target=run, args=("other",))
        first.start()
        other.start()
        try:
            executor.cancel("first")
            first.join(2)
            self.assertFalse(first.is_alive())
            self.assertEqual("cancelled", results["first"].code)
            self.assertTrue(other.is_alive())
        finally:
            executor.cancel("other")
            other.join(2)
        self.assertFalse(other.is_alive())

    def test_lost_pool_is_reported_before_polling_again(self):
        harness = Mock()
        harness.processes = {name: Mock() for name in ("bus", "pm", "fanout-0", "fanout-1")}
        for name, process in harness.processes.items():
            process.poll.return_value = 1 if name.startswith("fanout") else None
        with self.assertRaisesRegex(RuntimeError, "all .*workers exited"):
            fanout_trial.check_processes(harness)
        harness.processes["fanout-1"].poll.return_value = None
        fanout_trial.check_processes(harness)
        for name in ("bus", "pm"):
            harness.processes[name].poll.return_value = 2
            with self.assertRaisesRegex(RuntimeError, f"{name} exited with status 2"):
                fanout_trial.check_processes(harness)
            harness.processes[name].poll.return_value = None

    def test_timeout_exports_persisted_events_after_shutdown(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "timeout"
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--tasks", "2", "--workers", "1",
                 "--work-seconds", "60", "--timeout", "2", "--output", str(root)],
                cwd=directory, capture_output=True, text=True, timeout=40,
            )
            self.assertEqual(1, result.returncode, result.stdout + result.stderr)
            summary = json.loads((root / "summary.json").read_text())
            events = json.loads((root / "events.json").read_text())
            self.assertFalse(summary["passed"])
            self.assertIn("did not finish", summary["error"])
            self.assertNotIn("export_error", summary)
            self.assertEqual(len(events), summary["events_exported"])
            self.assertTrue(any(e["topic"] == "task.created" for e in events))
            self.assertEqual(events, fanout_trial.trial_events(root / "logplane.local.json"))


class FanoutTrialTests(unittest.TestCase):
    LEAVES = 24

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.evidence = Path(cls.temp.name) / "evidence"
        cls.process = subprocess.run(
            [sys.executable, str(SCRIPT), "--tasks", str(cls.LEAVES), "--join-size", "8",
             "--workers", "2", "--capacity", "2", "--work-seconds", "0.05",
             "--timeout", "120", "--output", str(cls.evidence)],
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
            self.events if events is None else events, self.summary["root_task_id"],
            self.summary["leaf_task_ids"], self.summary["join_task_ids"],
            self.summary["final_task_id"], self.summary["join_size"])

    def test_small_run_passes_and_reports_timings(self):
        output = self.process.stdout[-3000:] + self.process.stderr[-3000:]
        self.assertEqual(0, self.process.returncode, output)
        self.assertIn("FAN-OUT TRIAL: PASS", self.process.stdout)
        self.assertEqual(self.LEAVES + 3 + 2, self.summary["tasks"])
        self.assertEqual(self.summary["tasks"], len(self.task_ids))
        self.assertTrue(all(self.verify().values()))
        self.assertEqual(len(self.events), self.summary["events_exported"])
        self.assertEqual({}, self.summary["exited_before_cleanup"])
        for i in range(2):
            log = (self.evidence / "logs" / f"fanout-{i}.log").read_text()
            self.assertIn("registered instance", log)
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
        no_starts = [e for e in self.events if e["topic"] != "task.started"]
        self.assertFalse(self.verify(no_starts)["each_task_ran_exactly_once"])

    def test_wrong_parents_at_creation_or_delivery_fail_even_with_the_right_total(self):
        for topic in ("task.created", "task.assigned"):
            with self.subTest(topic=topic):
                events = copy.deepcopy(self.events)
                joins = self.summary["join_task_ids"]
                leaves = self.summary["leaf_task_ids"]
                completions = {e["payload"]["task_id"]: e["id"] for e in events
                               if e["topic"] == "task.completed"}
                # 8 -> 14 and 9 -> 3: still 24 contributions with the right sum.
                for join, index, parent in ((joins[0], -1, leaves[13]), (joins[1], 0, leaves[2])):
                    p = next(e["payload"] for e in events if e["topic"] == topic and e["payload"]["task_id"] == join)
                    if topic == "task.created":
                        p["depends_on"][index] = parent
                    else:
                        p["dependency_refs"][index] = {"task_id": parent, "completion_event_id": completions[parent]}
                checks = self.verify(events)
                self.assertTrue(checks["final_count_and_sum_match"])
                self.assertFalse(checks["recorded_dependencies_match_plan"])

    def test_final_needs_the_correct_completion_event_for_each_join(self):
        events = copy.deepcopy(self.events)
        final = next(e for e in events if e["topic"] == "task.assigned"
                     and e["payload"]["task_id"] == self.summary["final_task_id"])
        refs = final["payload"]["dependency_refs"]
        refs[0]["completion_event_id"] = refs[1]["completion_event_id"]
        self.assertFalse(self.verify(events)["recorded_dependencies_match_plan"])

    def test_an_expiry_or_a_wrong_total_is_caught(self):
        events = copy.deepcopy(self.events)
        events.append({"id": 10**9, "ts": 0, "topic": "task.assignment_expired",
                       "payload": {"task_id": self.task_ids[3]}})
        self.assertFalse(self.verify(events)["nothing_expired_failed_or_blocked"])
        events = copy.deepcopy(self.events)
        final = next(e for e in events if e["topic"] == "task.completed"
                     and e["payload"]["task_id"] == self.summary["final_task_id"])
        final["payload"]["result"]["count"] -= 1
        self.assertFalse(self.verify(events)["final_count_and_sum_match"])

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

    def test_completions_before_one_assignment_share_that_next_assignment(self):
        events = [{"topic": topic, "ts": ts, "payload": {"task_id": task}}
                  for topic, task, ts in (("task.completed", 1, 10), ("task.completed", 2, 20),
                                          ("task.assigned", 3, 21), ("task.assigned", 4, 200))]
        self.assertEqual([11, 1], fanout_trial.refill_gaps(events, {3, 4}))

    def test_refill_p95_uses_nearest_rank(self):
        self.assertEqual(19, fanout_trial.percentile(list(range(1, 21)), 0.95))

    def test_planning_cost_prefers_busiest_backlog_over_late_end_spike(self):
        events = [
            {"id": 1, "ts": 1.0, "topic": "agent.registered", "actor": "w",
             "payload": {"name": "w", "instance_id": "w1", "capacity": 4, "capabilities": []}},
        ]
        eid = 2
        for tid in range(1, 11):
            events.append({"id": eid, "ts": 2.0, "topic": "task.created", "actor": "human",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "title": f"t{tid}",
                                       "retry_policy": {"max_retries": 0}, "depends_on": []}})
            eid += 1
        # During the backlog (8 open), 2 slots are busy; at the end (1 open), 3 slots are busy.
        for tid in (1, 2):
            events.append({"id": eid, "ts": 3.0, "topic": "task.assigned", "actor": "pm",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "assignment_id": f"task:{tid}:attempt:1",
                                       "attempt": 1, "assignee": "w", "worker_instance_id": "w1"}})
            eid += 1
        for tid in (1, 2):
            events.append({"id": eid, "ts": 4.0, "topic": "task.completed", "actor": "w",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "assignment_id": f"task:{tid}:attempt:1",
                                       "worker_instance_id": "w1", "summary": "ok"}})
            eid += 1
        for tid in (3, 4, 5, 6, 7):
            events.append({"id": eid, "ts": 5.0, "topic": "task.assigned", "actor": "pm",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "assignment_id": f"task:{tid}:attempt:1",
                                       "attempt": 1, "assignee": "w", "worker_instance_id": "w1"}})
            eid += 1
            events.append({"id": eid, "ts": 5.5, "topic": "task.completed", "actor": "w",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "assignment_id": f"task:{tid}:attempt:1",
                                       "worker_instance_id": "w1", "summary": "ok"}})
            eid += 1
        for tid in (8, 9, 10):
            events.append({"id": eid, "ts": 6.0, "topic": "task.assigned", "actor": "pm",
                           "correlation_id": "wf",
                           "payload": {"task_id": tid, "assignment_id": f"task:{tid}:attempt:1",
                                       "attempt": 1, "assignee": "w", "worker_instance_id": "w1"}})
            eid += 1
        sample = fanout_trial.planning_cost(events, pool=4, repeats=1)
        self.assertGreaterEqual(sample["open_tasks"], 5)

    def test_sizes_the_coordinator_would_refuse_are_rejected_first(self):
        done = subprocess.run([sys.executable, str(SCRIPT), "--tasks", "100", "--join-size", "500"],
                              capture_output=True, text=True, timeout=60)
        self.assertEqual(2, done.returncode)
        self.assertIn("at most 128", done.stderr)


if __name__ == "__main__":
    unittest.main()
