"""A reported model call and its budget charge must survive or fail together."""

import io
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
from logplane import cli
from logplane.approvals import ApprovalGate
from logplane.operations import summarize_telemetry, workflow_view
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

    def test_null_primary_charges_estimate_and_blocks_an_over_budget_assignment(self):
        self.policy(0.08, 0.04)
        task = self.assign()
        terminal = self.sink.model_completed(
            task, invocation_id="one", provider="example", model="model", duration_ms=2,
            usage={"cost_usd": None, "estimated_cost_usd": 0.05},
        )
        self.finish(task)
        receipt, = bus.fetch_after(0, ["workflow.usage_recorded"])
        self.assertEqual(terminal["id"], receipt["caused_by"])
        self.assertEqual(0.05, receipt["payload"]["cost_usd"])
        state = initial_cursor(self.pm).state
        view = workflow_view(state, "flow", now=self.now, lease_seconds=20,
                             telemetry_events=bus.fetch_after(0, None))
        self.assertEqual(0.05, view["telemetry"]["usage"]["cost_usd"])
        self.assertEqual(0.05, view["telemetry"]["by_model"][0]["cost_usd"])
        self.assertEqual(1, view["telemetry"]["cost_samples"])
        self.assertEqual(0.05, view["budget"]["cost_usd"])
        self.assertEqual(0, view["budget"]["missing_cost_reports"])
        self.assertEqual("cost_usd", view["budget"]["blocked"]["resource"])
        self.assertIsNone(plan_next_emission(state, self.now))

    def test_null_cost_on_failed_call_releases_unused_reservation_at_exact_limit(self):
        self.policy(0.15, 0.10)
        task = self.assign()
        self.sink.model_failed(
            task, invocation_id="one", provider="example", model="model", duration_ms=2,
            error_code="busy", retryable=True,
            usage={"cost_usd": None, "reported_cost_usd": None, "estimated_cost_usd": 0.05},
        )
        self.finish(task)
        self.assertEqual(0.05, initial_cursor(self.pm).state.workflow_budget_usage("flow")["cost_usd"])
        self.assertEqual(2, self.assign().task_id)

    def test_legacy_null_second_write_conflicts_without_losing_or_duplicating_the_charge(self):
        from fastapi.testclient import TestClient

        task = self.assign()
        terminal = self.sink.model_completed(
            task, invocation_id="one", provider="example", model="model", duration_ms=2,
            usage={"reported_cost_usd": 0.05},
        )
        receipt, = bus.fetch_after(0, ["workflow.usage_recorded"])
        self.assertEqual(0.05, receipt["payload"]["cost_usd"])
        # v0.15.1 did not recognize reported_cost_usd and wrote null with the
        # same idempotency key after the new bus had already recorded the cost.
        with patch.object(bus, "API_TOKEN", None), TestClient(bus.app) as client:
            response = client.post("/events", json={
                "topic": "workflow.usage_recorded", "actor": self.worker.actor,
                "payload": {**receipt["payload"], "cost_usd": None},
                "caused_by": terminal["id"], "correlation_id": task.correlation_id,
                "producer": self.producer.to_dict(),
                "idempotency_key": f"accounting:model:{task.assignment_id}:one:terminal",
            })
        self.assertEqual(409, response.status_code)
        self.assertEqual([receipt], bus.fetch_after(0, ["workflow.usage_recorded"]))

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

    def legacy_boundary(self, count, *, within_attempt=False):
        """Write unmarked v0.15 deliveries, leaving the last one unsettled."""
        tasks = 2 if within_attempt else count
        for i in range(4, tasks):
            bus.append_event("task.created", "human", {"title": str(i)}, correlation_id="flow")
        self.policy(count / 10, 0.10)
        for _ in range(tasks - 1):
            plan = plan_next_emission(initial_cursor(self.pm).state, self.now)
            plan["payload"].pop("cost_arithmetic")
            task = AssignmentContext.from_event(self.pm.publish(**plan))
            for index in range(count - 1 if within_attempt else 1):
                self.report(task, str(index), 0.10)
            self.finish(task)
        plan = plan_next_emission(initial_cursor(self.pm).state, self.now)
        plan["payload"].pop("cost_arithmetic")
        return self.pm.publish(**plan)

    def test_legacy_seventh_completion_is_not_reassigned_after_upgrade(self):
        # Python 3.11 accepted 0.6 + 0.1; 3.13 summed the first six as
        # 0.6000000000000001. The old assignment did not record its writer.
        event = self.legacy_boundary(7)
        task = AssignmentContext.from_event(event)
        self.report(task, "last", 0.10)
        self.finish(task)
        cursor = initial_cursor(self.pm)
        state = cursor.state
        self.assertEqual(["completed"] * 7, [t.status for t in state.tasks.values()])
        self.assertEqual(0.70, state.workflow_budget_usage("flow")["cost_usd"])
        self.assertEqual(event["id"], state.last_scheduling_assignment_event_id)
        self.assertEqual([], reconcile(state, self.pm, cursor=cursor, now=self.now))
        self.assertEqual(7, len(bus.fetch_after(0, ["task.assigned"])))
        # A later, larger policy can admit *new* work using decimal_v1.
        self.policy(0.80, 0.10)
        bus.append_event("task.created", "human", {"title": "next"}, correlation_id="flow")
        next_task = self.assign()
        self.assertEqual(8, next_task.task_id)
        delivery = bus.fetch_event(next_task.assignment_event_id)
        self.assertEqual("decimal_v1", delivery["payload"]["cost_arithmetic"])
        worker = WorkerRuntime(DirectClient("alice"), name="alice", instance_id="alice-1", executor=None)
        self.assertTrue(worker._assignment_is_accepted(delivery))

    def test_other_fences_still_reject_an_unmarked_boundary_assignment(self):
        event = self.legacy_boundary(7)
        history = bus.fetch_after(0, None)[:-1]
        stale = {**event, "payload": {**event["payload"], "workflow_policy_event_id": 1}}
        state = replay_events([*history, stale])
        self.assertEqual("open", state.tasks[7].status)
        self.assertEqual("task:7:attempt:2", plan_next_emission(state, self.now)["payload"]["assignment_id"])

    def test_legacy_reverse_rounding_within_one_attempt_preserves_completion(self):
        # Fifteen invocations: 3.13 accepted 1.5 + 0.1 where 3.11 refused.
        event = self.legacy_boundary(16, within_attempt=True)
        self.finish(AssignmentContext.from_event(event))
        state = initial_cursor(self.pm).state
        self.assertEqual("completed", state.tasks[2].status)
        self.assertEqual(1.60, state.workflow_budget_usage("flow")["cost_usd"])
        self.assertIsNone(plan_next_emission(state, self.now))

    def test_ambiguous_legacy_prefix_cannot_execute_or_retry_even_after_restart(self):
        event = self.legacy_boundary(7)
        worker = WorkerRuntime(DirectClient("alice"), name="alice", instance_id="alice-1", executor=None)
        self.assertFalse(worker._assignment_is_accepted(event))
        prefix = load_projection(bus.DB_PATH)
        self.assertTrue(save_projection(bus.DB_PATH, prefix))
        cached = load_projection(bus.DB_PATH)
        self.assertEqual(0, cached.replayed_events)
        for state in (prefix.state, cached.state, initial_cursor(self.pm).state):
            with self.assertRaisesRegex(ValueError, f"legacy.*#{event['id']}.*review"):
                reconcile(state, self.pm, now=self.now + 3600)
        self.assertEqual(7, len(bus.fetch_after(0, ["task.assigned"])))
        self.assertEqual([], bus.fetch_after(0, ["task.assignment_expired"]))
        self.finish(AssignmentContext.from_event(event))
        resumed = load_projection(bus.DB_PATH)
        self.assertEqual(1, resumed.replayed_events)
        self.assertEqual(vars(initial_cursor(self.pm).state), vars(resumed.state))
        self.assertEqual("completed", resumed.state.tasks[7].status)
        self.assertEqual([], reconcile(resumed.state, self.pm, now=self.now))

    def test_legacy_review_denies_approvals_and_surfaces_the_assignment_to_operators(self):
        event = self.legacy_boundary(7)
        assignment = AssignmentContext.from_event(event)
        client = DirectClient("alice")
        gate = ApprovalGate.for_assignment(client, assignment)
        self.assertIn("no longer owns", gate.check("Read").reason)
        err = io.StringIO()
        code = cli.main(["explain", "7"], client_factory=lambda *a, **kw: client,
                        stdout=io.StringIO(), stderr=err)
        self.assertEqual(2, code)
        self.assertIn(f"assignment #{event['id']} for task 7", err.getvalue())
        self.assertIn("operator review", err.getvalue())

    def test_legacy_review_does_not_trust_an_unrelated_or_incomplete_completion(self):
        event = self.legacy_boundary(7)
        task = AssignmentContext.from_event(event)
        self.report(task, "reported", 0.10)
        self.finish(task)
        *events, completion = bus.fetch_after(0, None)
        for change in ({"caused_by": 1}, {"correlation_id": "wrong"}, {"actor": "other"},
                       {"payload": {**completion["payload"], "worker_instance_id": None}}):
            with self.subTest(change=change):
                state = replay_events([*events, {**completion, **change}])
                with self.assertRaisesRegex(ValueError, "operator review"):
                    plan_next_emission(state, self.now)

    def test_conflicting_legacy_history_cannot_be_cleared_by_a_late_completion(self):
        event = self.legacy_boundary(7)
        self.finish(AssignmentContext.from_event(event))
        *events, completion = bus.fetch_after(0, None)
        # A coordinator that rejected the disputed delivery could already
        # have offered attempt 2. Attempt 1's late result cannot settle that.
        competing = {**event, "id": event["id"] + 1, "payload": {
            **event["payload"], "assignment_id": "task:7:attempt:2", "attempt": 2,
            "cost_arithmetic": "decimal_v1",
        }}
        state = replay_events([*events, competing, {**completion, "id": event["id"] + 2}])
        with self.assertRaisesRegex(ValueError, "operator review"):
            plan_next_emission(state, self.now)

    def test_divergent_global_cursor_during_legacy_review_requires_review(self):
        event = self.legacy_boundary(7)
        created = bus.append_event("task.created", "human", {"title": "other"}, correlation_id="other")
        self.finish(AssignmentContext.from_event(event))
        *events, completion = bus.fetch_after(0, None)
        competing = {**event, "id": created["id"] + 1, "correlation_id": "other",
                     "caused_by": created["id"], "payload": {
                         "task_id": 8, "assignment_id": "task:8:attempt:1", "attempt": 1,
                         "assignee": "alice", "worker_instance_id": "alice-1",
                         "fairness": event["payload"]["fairness"],
                     }}
        state = replay_events([*events, competing, {**completion, "id": competing["id"] + 1}])
        with self.assertRaisesRegex(ValueError, "operator review"):
            plan_next_emission(state, self.now)

    def test_overflow_blocks_only_the_affected_workflow_across_replay_and_restart(self):
        self.policy(sys.float_info.max, 0.10)
        task = self.assign()
        self.report(task, "first", 1e308)
        self.assertTrue(save_projection(bus.DB_PATH, load_projection(bus.DB_PATH)))
        self.report(task, "second", 1e308)
        self.finish(task)
        other = bus.append_event("task.created", "human", {"title": "independent"},
                                 correlation_id="other")
        bus.init_db()
        warm = load_projection(bus.DB_PATH)
        self.assertIsNotNone(warm.snapshot_event_id)
        for state in (initial_cursor(self.pm).state, warm.state,
                      load_projection(bus.DB_PATH, use_snapshot=False).state):
            plan = plan_next_emission(state, self.now)
            self.assertEqual(other["payload"]["task_id"], plan["payload"]["task_id"])
            record = state.assignment_accounting[task.assignment_id]
            self.assertEqual(2 * 10**308, record.exact_cost_usd())
            self.assertEqual(sys.float_info.max, record.charged_cost_usd())
            for mode in (None, False, True):
                block = state.workflow_budget_block("flow", self.now, legacy_compensated=mode)
                self.assertEqual("cost_usd", block["resource"])
                self.assertEqual(sys.float_info.max, block["used"])
                self.assertTrue(block["used_overflow"])
                json.dumps(block, allow_nan=False)
        independent = self.assign()
        self.finish(independent)
        self.assertIsNone(plan_next_emission(initial_cursor(self.pm).state, self.now))

    def test_late_overflow_fences_an_in_flight_assignment_and_consumes_its_identity(self):
        self.policy(1, 0.10)
        task = self.assign()
        self.finish(task)
        planned = plan_next_emission(initial_cursor(self.pm).state, self.now)
        self.report(task, "late-a", 1e308)
        self.report(task, "late-b", 1e308)
        stale = self.pm.publish(**planned)
        worker = WorkerRuntime(DirectClient("alice"), name="alice", instance_id="alice-1", executor=None)
        self.assertFalse(worker._assignment_is_accepted(stale))
        state = initial_cursor(self.pm).state
        self.assertEqual("open", state.tasks[2].status)
        self.assertEqual(1, state.tasks[2].last_assignment_attempt)
        self.assertIsNone(plan_next_emission(state, self.now))
        # Removing the cap must not reuse the rejected delivery's idempotency key.
        self.policy(None, 0)
        self.assertEqual("task:2:attempt:2", self.assign().assignment_id)

    def workflow(self, *flags):
        class Observer:
            def query_all(self, *, topics=None, correlation_id=None):
                return bus.fetch_after(0, topics, correlation_id=correlation_id)

        out, err = io.StringIO(), io.StringIO()
        code = cli.main(["workflow", "flow", *flags], stdout=out, stderr=err,
                        client_factory=lambda *a, **kw: Observer(), clock=lambda: self.now)
        self.assertEqual(0, code, err.getvalue())
        return out.getvalue()

    def test_telemetry_preserves_integer_token_counts_and_the_budget_boundary(self):
        first, second = 2**53 + 1, 10**350 + 3
        total = first + second
        bus.append_event("workflow.policy_set", "human", {
            "source": "operator", "reason": "token boundary",
            "max_total_tokens": total, "reserve_tokens_per_assignment": 1,
        }, correlation_id="flow")
        task = self.assign()
        self.sink.model_completed(
            task, invocation_id="one", provider="example", model="model",
            duration_ms=1.25, usage={"total_tokens": first},
        )
        self.sink.model_failed(
            task, invocation_id="two", provider="example", model="model",
            duration_ms=2.5, error_code="busy", retryable=True,
            usage={"input_tokens": second - 1, "output_tokens": 1},
        )
        self.finish(task)

        view = json.loads(self.workflow("--json"))
        json.dumps(view, allow_nan=False)
        usage = view["telemetry"]["usage"]
        self.assertEqual(second - 1, usage["input_tokens"])
        self.assertEqual(1, usage["output_tokens"])
        self.assertEqual(3.75, usage["duration_ms"])
        self.assertNotIn("duration_ms_overflow", usage)
        for row in (usage, view["telemetry"]["by_model"][0]):
            self.assertIs(type(row["total_tokens"]), int)
            self.assertEqual(total, row["total_tokens"])
        self.assertEqual(2, self.workflow().count(f"{total} tokens"))
        self.assertEqual(total, view["budget"]["tokens"])
        self.assertEqual(total, view["budget"]["blocked"]["used"])
        self.assertIsNone(plan_next_emission(initial_cursor(self.pm).state, self.now))

    def test_duration_overflow_is_explicit_and_does_not_change_admission(self):
        for _ in range(2):
            task = self.assign()
            self.sink.model_completed(
                task, invocation_id="one", provider="example", model="model",
                duration_ms=1e308, usage={"total_tokens": 5},
            )
            self.finish(task)

        view = json.loads(self.workflow("--json"))
        json.dumps(view, allow_nan=False)
        usage = view["telemetry"]["usage"]
        self.assertEqual(sys.float_info.max, usage["duration_ms"])
        self.assertTrue(usage["duration_ms_overflow"])
        self.assertEqual(10, usage["total_tokens"])
        self.assertNotIn("cost_usd_overflow", usage)
        self.assertEqual(3, self.assign().task_id)

    def test_sum_exceeding_the_json_digit_limit_is_bounded_only_in_views(self):
        digits = getattr(sys, "get_int_max_str_digits", lambda: 0)()
        if not 0 < digits <= 8000:
            self.skipTest("no reachable decimal digit limit for this telemetry payload")
        maximum = 10**digits - 1
        bus.append_event("workflow.policy_set", "human", {
            "source": "operator", "reason": "digit boundary",
            "max_total_tokens": maximum, "reserve_tokens_per_assignment": 1,
        }, correlation_id="flow")
        task = self.assign()
        for invocation, count in (("first", maximum), ("second", 1)):
            self.sink.model_completed(
                task, invocation_id=invocation, provider="example", model="model",
                duration_ms=1, usage={"total_tokens": count},
            )
        self.finish(task)
        state = initial_cursor(self.pm).state
        self.assertEqual(maximum + 1, state.workflow_budget_usage("flow")["tokens"])
        self.assertEqual(maximum + 1, state.workflow_budget_block("flow", self.now)["used"])
        view = json.loads(self.workflow("--json"))
        for row, field in ((view["budget"], "tokens"), (view["budget"]["blocked"], "used"),
                           (view["telemetry"]["usage"], "total_tokens"),
                           (view["telemetry"]["by_model"][0], "total_tokens")):
            self.assertEqual(maximum, row[field])
            self.assertTrue(row[field + "_overflow"])
        self.assertEqual(2, self.workflow().count("token count exceeds display range"))

    def test_overflow_across_tasks_is_explicit_in_text_and_strict_json(self):
        # No monetary limit: the workflow must still schedule after overflow.
        for _ in range(2):
            task = self.assign()
            self.report(task, "large", 1e308)
            self.finish(task)

        view = json.loads(self.workflow("--json"))
        json.dumps(view, allow_nan=False)
        self.assertIsNone(view["budget"]["blocked"])
        for row in (view["budget"], view["telemetry"]["usage"], view["telemetry"]["by_model"][0]):
            self.assertEqual(sys.float_info.max, row["cost_usd"])
            self.assertTrue(row["cost_usd_overflow"])
        self.assertEqual(2, self.workflow().count("cost exceeds display range"))
        self.assertEqual(3, self.assign().task_id)

    def test_overflow_with_a_fractional_tail_preserves_exact_charges(self):
        task = self.assign()
        for invocation, amount in (("a", 1e308), ("b", 1e308), ("c", 0.01)):
            self.report(task, invocation, amount)
        self.finish(task)
        state = initial_cursor(self.pm).state
        exact = state.assignment_accounting[task.assignment_id].exact_cost_usd()
        self.assertEqual(2 * 10**310 + 1, exact * 100)
        summary = summarize_telemetry(bus.fetch_after(0, None))
        self.assertTrue(summary["usage"]["cost_usd_overflow"])
        self.assertTrue(summary["by_model"][0]["cost_usd_overflow"])
        json.dumps(summary, allow_nan=False)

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
        for row in (budget, telemetry["usage"], telemetry["by_model"][0]):
            self.assertNotIn("cost_usd_overflow", row)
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
