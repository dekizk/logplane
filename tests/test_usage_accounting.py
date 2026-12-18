"""A reported model call and its budget charge must survive or fail together."""

import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from logplane import AssignmentContext, BusTelemetrySink, ProducerIdentity, WorkerRuntime, bus
from logplane.operations import summarize_telemetry
from logplane.pm_agent import PM_TOPICS, initial_cursor, plan_next_emission, reconcile
from logplane.projection import replay_events
from logplane.projection_store import load_projection, save_projection
from tests.test_integration import DirectClient
from tests.test_v010_phase3_accounting import DirectPMBus, DirectWorkerBus


class UsageAccountingTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db = patch.object(bus, "DB_PATH", Path(tmp.name) / "events.db")
        db.start()
        self.addCleanup(db.stop)
        bus.init_db()
        self.pm = DirectPMBus()
        self.worker = DirectWorkerBus()
        self.producer = ProducerIdentity("test", "alice-1")
        self.sink = BusTelemetrySink(self.worker, producer=self.producer)
        registered = self.worker.publish("agent.registered", {
            "name": "alice", "instance_id": "alice-1", "capacity": 1, "capabilities": [],
        })
        self.now = registered["ts"]
        for title in ("first", "second", "third", "fourth"):
            bus.append_event("task.created", "human", {"title": title}, correlation_id="flow")

    def policy(self, maximum, reserve):
        bus.append_event("workflow.policy_set", "human", {
            "source": "operator", "reason": "test cost limit",
            "max_total_cost_usd": maximum, "reserve_cost_usd_per_assignment": reserve,
        }, correlation_id="flow")

    def assign(self):
        cursor = initial_cursor(self.pm)
        (event,) = reconcile(cursor.state, self.pm, now=self.now, cursor=cursor)
        self.assertEqual("task.assigned", event["topic"])
        return AssignmentContext.from_event(event)

    def finish(self, assignment):
        self.worker.publish("task.completed", {
            "task_id": assignment.task_id, "assignment_id": assignment.assignment_id,
            "worker_instance_id": assignment.worker_instance_id, "summary": "done",
        }, caused_by=assignment.assignment_event_id)

    def report(self, assignment, invocation, cost):
        return self.sink.model_completed(
            assignment, invocation_id=invocation, provider="example", model="model",
            duration_ms=1, usage={"total_tokens": 10, "cost_usd": cost},
        )

    def test_lost_terminal_response_cannot_hide_second_call_from_the_pm(self):
        self.policy(1, 0.60)
        assignment = self.assign()
        self.report(assignment, "first", 0.10)
        # The terminal event reaches storage, but its acknowledgement never
        # reaches the adapter. Best-effort telemetry must not need a second RPC.
        publish = self.worker.publish

        def lose_response(*args, **kwargs):
            publish(*args, **kwargs)
            raise ConnectionError("lost response")

        with patch.object(self.worker, "publish", side_effect=lose_response):
            with self.assertRaises(ConnectionError):
                self.report(assignment, "second", 1.20)
        self.finish(assignment)
        state = initial_cursor(self.pm).state
        usage = state.workflow_budget_usage("flow")
        self.assertEqual(1.30, usage["cost_usd"])
        self.assertEqual(20, usage["tokens"])
        self.assertEqual(0, usage["missing_cost_reports"])
        self.assertIsNone(plan_next_emission(state, self.now))
        self.assertEqual(vars(state), vars(replay_events(bus.fetch_after(0, list(PM_TOPICS)))))

    def test_failed_usage_insert_rolls_back_terminal_and_concurrent_retries_charge_once(self):
        assignment = self.assign()
        with bus.db() as conn:
            conn.execute("CREATE TRIGGER fail_usage BEFORE INSERT ON events "
                         "WHEN NEW.topic='workflow.usage_recorded' "
                         "BEGIN SELECT RAISE(ABORT, 'injected failure'); END")

        def report():
            return self.sink.model_failed(
                assignment, invocation_id="one", provider="example", model="model",
                duration_ms=2, error_code="busy", retryable=True,
                usage={"input_tokens": 4, "output_tokens": 5, "estimated_cost_usd": 0.04},
            )

        with self.assertRaisesRegex(sqlite3.IntegrityError, "injected failure"):
            report()
        self.assertEqual([], bus.fetch_after(0, ["telemetry.model.failed", "workflow.usage_recorded"]))
        with bus.db() as conn:
            conn.execute("DROP TRIGGER fail_usage")
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: report(), range(8)))
        self.assertTrue(all(event == results[0] for event in results))
        terminal, charge = bus.fetch_after(0, ["telemetry.model.failed", "workflow.usage_recorded"])
        self.assertEqual(terminal, results[0])
        self.assertEqual(terminal["id"], charge["caused_by"])
        self.assertEqual(terminal["id"], charge["payload"]["telemetry_event_id"])
        self.assertEqual((9, 0.04), (charge["payload"]["tokens"], charge["payload"]["cost_usd"]))
        # A pre-upgrade worker still sends the second write. It gets the
        # existing receipt, not a duplicate or a conflict.
        self.assertEqual(charge, self.worker.publish(
            "workflow.usage_recorded", charge["payload"], caused_by=terminal["id"],
            idempotency_key=f"accounting:model:{assignment.assignment_id}:one:terminal",
            correlation_id="flow", producer=self.producer.to_dict()))
        self.assertEqual(1, len(bus.fetch_after(0, ["workflow.usage_recorded"])))

    def test_process_exit_between_inserts_or_after_commit(self):
        task = self.assign()
        script = """
import os, sys
from pathlib import Path
from logplane import AssignmentContext, BusTelemetrySink, ProducerIdentity, bus

bus.DB_PATH = Path(sys.argv[1])
task = AssignmentContext.from_event(bus.fetch_event(int(sys.argv[2])))
class Worker:
    def publish(self, topic, payload, **options):
        return bus.append_event(topic, "alice", payload, **options)

if sys.argv[3] == "before":
    bus._append_model_usage = lambda *args: os._exit(77)
sink = BusTelemetrySink(Worker(), producer=ProducerIdentity("test", "alice-1"))
sink.model_completed(task, invocation_id="one", provider="example", model="model",
                     duration_ms=1, usage={"total_tokens": 10, "cost_usd": 0.20})
os._exit(78)
"""
        for phase, code, count in (("before", 77, 0), ("after", 78, 2)):
            with self.subTest(phase=phase):
                run = subprocess.run(
                    [sys.executable, "-c", script, str(bus.DB_PATH),
                     str(task.assignment_event_id), phase],
                    cwd=Path(bus.__file__).parents[1], capture_output=True, timeout=10,
                )
                self.assertEqual(code, run.returncode, run.stderr)
                # Look before init_db so startup repair cannot mask a partial write.
                self.assertEqual(count, len(bus.fetch_after(task.assignment_event_id, None)))
                bus.init_db()
        terminal, charge = bus.fetch_after(task.assignment_event_id, None)
        self.assertEqual(terminal, self.report(task, "one", 0.20))
        self.assertEqual(terminal["id"], charge["caused_by"])
        self.assertEqual(2, len(bus.fetch_after(task.assignment_event_id, None)))

    def test_upgrade_appends_missing_receipt_once_without_rewriting_history(self):
        self.policy(1, 0.60)
        task = self.assign()
        self.report(task, "first", 0.10)
        # Recreate the released two-write crash window, not a new successful
        # publish. Save a snapshot of the history before the upgrade.
        with patch.object(bus, "_append_model_usage"):
            orphan = self.report(task, "lost", 1.20)
        self.finish(task)
        before = bus.fetch_after(0, None)
        self.assertTrue(save_projection(bus.DB_PATH, load_projection(bus.DB_PATH)))
        with bus.db() as conn:
            conn.execute("CREATE TRIGGER interrupt_repair BEFORE INSERT ON events "
                         "WHEN NEW.topic='workflow.usage_recorded' "
                         "BEGIN SELECT RAISE(ABORT, 'interrupted repair'); END")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "interrupted repair"):
            bus.init_db()
        self.assertEqual(before, bus.fetch_after(0, None))
        with bus.db() as conn:
            conn.execute("DROP TRIGGER interrupt_repair")
        bus.init_db()
        bus.init_db()
        self.assertEqual(orphan, self.report(task, "lost", 1.20))
        after = bus.fetch_after(0, None)
        self.assertEqual(before, after[:-1])
        self.assertEqual("workflow.usage_recorded", after[-1]["topic"])
        self.assertEqual(orphan["id"], after[-1]["caused_by"])
        self.assertEqual(orphan["producer"], after[-1]["producer"])
        self.assertEqual(orphan["actor"], after[-1]["actor"])
        self.assertEqual("flow", after[-1]["correlation_id"])
        cached = load_projection(bus.DB_PATH)
        self.assertEqual(1, cached.replayed_events)
        self.assertEqual(vars(cached.state), vars(initial_cursor(self.pm).state))
        self.assertEqual(1.30, cached.state.workflow_budget_usage("flow")["cost_usd"])
        self.assertIsNone(plan_next_emission(cached.state, self.now))

    def test_compact_receipt_preserves_missing_data_and_drops_provider_details(self):
        self.policy(1, 0.60)
        task = self.assign()
        self.report(task, "reported", 0.10)
        terminal = self.sink.model_failed(
            task, invocation_id="missing", provider="example", model="model",
            duration_ms=2, error_code="busy", retryable=True, usage={"input_tokens": 5},
            attributes={"private": "not coordination data"},
        )
        self.finish(task)
        charge, = bus.fetch_after(terminal["id"], ["workflow.usage_recorded"])
        self.assertEqual({
            "task_id": 1, "assignment_id": task.assignment_id, "worker_instance_id": "alice-1",
            "invocation_id": "missing", "telemetry_event_id": terminal["id"],
            "tokens": None, "cost_usd": None,
        }, charge["payload"])
        usage = initial_cursor(self.pm).state.workflow_budget_usage("flow")
        self.assertEqual(0.60, usage["cost_usd"])
        self.assertEqual((1, 1), (usage["missing_cost_reports"], usage["missing_token_reports"]))

    def test_conflicting_terminal_does_not_leave_an_orphan(self):
        task = self.assign()
        self.report(task, "call", 0.12)
        before = bus.fetch_after(0, None)
        with self.assertRaises(bus.IdempotencyConflict):
            self.sink.model_failed(
                task, invocation_id="call", provider="example", model="model",
                duration_ms=1, error_code="conflict", retryable=False,
            )
        self.assertEqual(before, bus.fetch_after(0, None))

    def test_charge_and_usage_view_agree_on_reported_cost_before_estimate(self):
        assignment = self.assign()
        self.sink.model_completed(
            assignment, invocation_id="one", provider="example", model="model", duration_ms=2,
            usage={"reported_cost_usd": 0.31, "estimated_cost_usd": 0.21},
        )
        self.finish(assignment)
        usage = initial_cursor(self.pm).state.workflow_budget_usage("flow")
        self.assertEqual(0.31, usage["cost_usd"])
        self.assertEqual(0.31, summarize_telemetry(bus.fetch_after(0, None))["usage"]["cost_usd"])

    def test_explicit_charge_rejects_wrong_amount_or_producer(self):
        task = self.assign()
        terminal = self.report(task, "one", 0.10)
        receipt, = bus.fetch_after(terminal["id"], ["workflow.usage_recorded"])
        for amount, producer in ((0.20, self.producer), (0.10, ProducerIdentity("other", "alice-1"))):
            with self.subTest(amount=amount), self.assertRaises(bus.EventValidationError):
                self.worker.publish("workflow.usage_recorded",
                    {**receipt["payload"], "cost_usd": amount}, caused_by=terminal["id"],
                    correlation_id="flow", producer=producer.to_dict())
        self.assertEqual([receipt], bus.fetch_after(terminal["id"], None))

    def test_unknown_arithmetic_is_not_a_legacy_assignment(self):
        self.policy(1, 0.10)
        plan = plan_next_emission(initial_cursor(self.pm).state, self.now)
        plan["payload"]["cost_arithmetic"] = "unknown"
        with self.assertRaisesRegex(bus.EventValidationError, "cost_arithmetic"):
            self.pm.publish(**plan)
        history = bus.fetch_after(0, None)
        replayed = replay_events(history + [
            {**plan, "id": history[-1]["id"] + 1, "ts": self.now, "actor": "pm",
             "schema_version": 2, "correlation_id": "flow"},
        ])
        self.assertEqual("open", replayed.tasks[1].status)

    def test_exact_fit_across_assignments_and_replay(self):
        self.policy(0.30, 0.10)
        for _ in range(2):
            task = self.assign()
            self.report(task, "one", 0.10)
            self.finish(task)
        third = self.assign()
        self.assertEqual(3, third.task_id)
        self.report(third, "one", 0.10)
        self.finish(third)
        state = initial_cursor(self.pm).state
        self.assertEqual(0.30, state.workflow_budget_usage("flow")["cost_usd"])
        self.assertEqual("cost_usd", state.workflow_budget_block("flow", self.now)["resource"])
        self.assertIsNone(plan_next_emission(state, self.now))
        self.assertTrue(save_projection(bus.DB_PATH, load_projection(bus.DB_PATH)))
        self.assertEqual(vars(state), vars(load_projection(bus.DB_PATH).state))

    def test_historical_float_rejection_is_not_resurrected_on_replay(self):
        self.policy(0.30, 0.10)
        first = self.assign()
        self.report(first, "one", 0.20)
        self.finish(first)
        plan = plan_next_emission(initial_cursor(self.pm).state, self.now)
        self.assertEqual("decimal_v1", plan["payload"].pop("cost_arithmetic"))
        legacy = self.pm.publish(**plan)
        self.assertEqual("open", initial_cursor(self.pm).state.tasks[2].status)
        accepted = self.assign()
        self.assertEqual("task:2:attempt:2", accepted.assignment_id)
        # Worker and PM must agree about *both* deliveries.
        worker = WorkerRuntime(DirectClient("alice"), name="alice", instance_id="alice-1", executor=None)
        self.assertFalse(worker._assignment_is_accepted(legacy))
        self.assertTrue(worker._assignment_is_accepted(bus.fetch_event(accepted.assignment_event_id)))

    def test_policy_and_usage_totals_keep_sub_cent_precision_and_stay_json_numbers(self):
        self.policy(0.0000000003, 0.0000000001)
        task = self.assign()
        for invocation in ("a", "b"):
            self.report(task, invocation, 0.0000000001)
        self.finish(task)
        state = initial_cursor(self.pm).state
        self.assertIsNone(state.workflow_budget_block("flow", self.now))
        budget = state.workflow_budget_usage("flow")
        telemetry = summarize_telemetry(bus.fetch_after(0, ["telemetry.model.completed"]))
        self.assertEqual(2e-10, budget["cost_usd"])
        self.assertEqual(2e-10, telemetry["usage"]["cost_usd"])
        self.assertEqual(2e-10, telemetry["by_model"][0]["cost_usd"])
        json.dumps([budget, telemetry], allow_nan=False)

    def test_no_tolerance_for_even_a_tiny_overrun_within_one_attempt(self):
        self.policy(0.30, 0.10)
        task = self.assign()
        for invocation, cost in (("a", 0.10), ("b", 0.10), ("c", 1e-20)):
            self.report(task, invocation, cost)
        self.finish(task)
        state = initial_cursor(self.pm).state
        self.assertIsNone(plan_next_emission(state, self.now))
        json.dumps(state.workflow_budget_usage("flow"))
