"""Attempt timeouts and cancellation grace. No real bus, agents, or model calls."""

import threading
import time
from unittest.mock import patch

import httpx

from logplane import runtime as runtime_module
from logplane.executors import Completed, RetryableFailure
from logplane.runtime import ERROR_EXIT_CODE, WorkerRuntime
from tests.test_runtime import FakeBus, RuntimeTestCase, assigned_event


class CooperativeExecutor:
    """Blocks until cancelled, like an agent stuck on a call that never answers."""

    def __init__(self, after_cancel=None):
        self.cancelled = []
        self.executed = []
        self._released = threading.Event()
        self._after_cancel = after_cancel or RetryableFailure("cancelled", "told to stop")

    def execute(self, assignment):
        self.executed.append(assignment.assignment_id)
        if assignment.task_id != 1:
            return Completed(f"task {assignment.task_id} done")
        self._released.wait(5)
        return self._after_cancel

    def cancel(self, assignment_id):
        self.cancelled.append(assignment_id)
        self._released.set()


def published(bus, topic):
    return [event for event in bus.published if event["topic"] == topic]


class AttemptTimeoutTests(RuntimeTestCase):
    def runtime(self, bus, executor, **kwargs):
        self.messages = []
        return WorkerRuntime(
            bus, name="alice", instance_id="alice-1", executor=executor,
            publish_retry_seconds=0.005, log=self.messages.append, **kwargs,
        )

    def test_off_by_default_and_invalid_values_are_rejected(self):
        class Slow:
            def execute(self, assignment):
                time.sleep(0.15)
                return Completed("took its time")

        bus = FakeBus()
        runtime = self.runtime(bus, Slow())
        self.assertIsNone(runtime.attempt_timeout_seconds)
        runtime.run(iter([assigned_event()]))
        self.assertEqual(1, len(published(bus, "task.completed")))
        self.assertEqual({}, runtime._attempt_timers)

        for invalid in (0, -1, float("nan"), float("inf"), True, "60"):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(
                ValueError, "^attempt_timeout_seconds must be a positive finite duration"
            ):
                self.runtime(FakeBus(), Slow(), attempt_timeout_seconds=invalid)

    def test_a_hung_attempt_is_cancelled_and_reported_as_a_retryable_timeout(self):
        bus = FakeBus()
        executor = CooperativeExecutor()
        runtime = self.runtime(bus, executor, attempt_timeout_seconds=0.05)
        started = time.monotonic()
        runtime.run(iter([assigned_event(), assigned_event(task_id=2, event_id=11)]))
        self.assertLess(time.monotonic() - started, 3)

        self.assertEqual(["task:1:attempt:1"], executor.cancelled)
        failure, = published(bus, "task.attempt_failed")
        self.assertEqual("attempt_timeout", failure["payload"]["failure_code"])
        self.assertTrue(failure["payload"]["retryable"])
        self.assertEqual(1, failure["payload"]["task_id"])
        self.assertEqual("task:1:attempt:1", failure["payload"]["assignment_id"])
        self.assertIn("0.05-second limit", failure["payload"]["reason"])
        self.assertNotIn("retry_after_seconds", failure["payload"])
        # The worker itself is fine: it went on to the next assignment.
        self.assertEqual([2], [e["payload"]["task_id"] for e in published(bus, "task.completed")])
        self.assertEqual(0, runtime.exit_code)
        self.assertEqual({}, runtime._attempt_timers)
        self.assertEqual(set(), runtime._timed_out)
        self.assertTrue(any("attempt timeout (0.05s) reached" in line for line in self.messages))

    def test_whatever_a_cancelled_executor_returns_the_attempt_is_a_timeout(self):
        # The limit passed and the executor was told to stop. A result it
        # hands back after that is not treated as finishing in time.
        bus = FakeBus()
        executor = CooperativeExecutor(after_cancel=Completed("finished anyway"))
        self.runtime(bus, executor, attempt_timeout_seconds=0.05).run(iter([assigned_event()]))
        self.assertEqual([], published(bus, "task.completed"))
        failure, = published(bus, "task.attempt_failed")
        self.assertEqual("attempt_timeout", failure["payload"]["failure_code"])

    def test_executor_exit_during_cancellation_respects_revocation_and_timeout(self):
        class ExitsOnCancel(CooperativeExecutor):
            def execute(self, assignment):
                started.set()
                super().execute(assignment)
                raise SystemExit(2)

        for revoke in (True, False):
            with self.subTest(revoke=revoke):
                started = threading.Event()
                bus = FakeBus()
                executor = ExitsOnCancel()
                runtime = self.runtime(bus, executor, attempt_timeout_seconds=30 if revoke else 0.05)

                def events():
                    yield assigned_event()
                    self.assertTrue(started.wait(2))
                    if revoke:
                        yield {"topic": "task.cancel_requested", "payload": {"task_id": 1}}

                runtime.run(events())
                self.assertEqual(["task:1:attempt:1"], executor.cancelled)
                failures = published(bus, "task.attempt_failed")
                self.assertEqual([] if revoke else ["attempt_timeout"],
                                 [e["payload"]["failure_code"] for e in failures])
                self.assertEqual([], published(bus, "task.completed"))
                self.assertEqual(0, runtime.exit_code)
                self.assertEqual({}, runtime._cancellations)

    def test_an_attempt_inside_the_limit_is_untouched(self):
        class Quick:
            cancelled = []

            def execute(self, assignment):
                return Completed("done")

            def cancel(self, assignment_id):
                self.cancelled.append(assignment_id)

        bus = FakeBus()
        executor = Quick()
        runtime = self.runtime(bus, executor, attempt_timeout_seconds=30)
        runtime.run(iter([assigned_event()]))
        self.assertEqual(1, len(published(bus, "task.completed")))
        self.assertEqual([], published(bus, "task.attempt_failed"))
        self.assertEqual([], executor.cancelled)
        self.assertEqual({}, runtime._attempt_timers)  # the timer was cancelled, not left to fire

    def test_a_revoked_attempt_never_reports_a_timeout(self):
        bus = FakeBus()
        executor = CooperativeExecutor()
        runtime = self.runtime(bus, executor, attempt_timeout_seconds=0.2)

        def events():
            yield assigned_event()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and not executor.executed:
                time.sleep(0.005)
            yield {"id": 11, "topic": "task.assignment_expired",
                   "payload": {"assignment_id": "task:1:attempt:1",
                               "worker_instance_id": "alice-1"}}
            self.assertEqual({}, runtime._attempt_timers)
            yield assigned_event(task_id=2, event_id=12)
            self.assertFalse(runtime.stop_event.wait(0.3))  # past both timers

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.1):
            runtime.run(events())
        self.assertEqual(["task:1:attempt:1"], executor.cancelled)  # by the revocation
        self.assertEqual([2], [e["payload"]["task_id"] for e in published(bus, "task.completed")])
        self.assertEqual({}, runtime._cancellations)
        self.assertEqual(0, runtime.exit_code)
        self.assertEqual([], published(bus, "task.attempt_failed"))
        self.assertFalse(any("attempt timeout" in line for line in self.messages))

    def test_revoked_stuck_call_retires_after_protecting_sibling_cleanup(self):
        release, running = threading.Event(), threading.Event()
        sibling_running, sibling_cancelled = threading.Event(), threading.Event()
        finish_sibling, stopped = threading.Event(), threading.Event()

        class Executor:
            def execute(self, assignment):
                if assignment.task_id == 1:
                    running.set()
                    release.wait(5)
                else:
                    sibling_running.set()
                    finish_sibling.wait(5)
                return Completed("discard me")

            def cancel(self, assignment_id):
                if assignment_id == "task:2:attempt:1":
                    sibling_cancelled.set()

        class Bus(FakeBus):
            def publish(self, topic, payload, **options):
                event = super().publish(topic, payload, **options)
                if topic == "agent.stopped":
                    stopped.set()
                return event

        bus = Bus()
        runtime = self.runtime(bus, Executor(), capacity=2, heartbeat_seconds=0.01)

        def events():
            yield assigned_event()
            self.assertTrue(running.wait(2))
            yield assigned_event(task_id=2, event_id=11)
            self.assertTrue(sibling_running.wait(2))
            yield {"topic": "task.cancel_requested", "payload": {"task_id": 1}}
            self.assertTrue(sibling_cancelled.wait(2))
            self.assertTrue(published(bus, "agent.stopping"))
            self.assertFalse(runtime._heartbeat_stop.is_set())
            self.assertFalse(stopped.is_set())
            finish_sibling.set()
            self.assertTrue(stopped.wait(2))
            self.assertTrue(runtime._heartbeat_stop.is_set())
            release.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.25):
            try:
                runtime.run(events())
            finally:
                release.set()
                finish_sibling.set()
        self.assertEqual(1, len(published(bus, "agent.stopped")))
        self.assertEqual([], published(bus, "task.completed"))
        self.assertEqual([], published(bus, "task.attempt_failed"))

    def test_revoked_start_callback_cannot_hold_a_slot_or_cancel_an_unstarted_executor(self):
        entered, release, stopped = threading.Event(), threading.Event(), threading.Event()
        executor = CooperativeExecutor()

        class Bus(FakeBus):
            def publish(self, topic, payload, **options):
                event = super().publish(topic, payload, **options)
                if topic == "agent.stopped":
                    stopped.set()
                return event

        def log(message):
            if "executing task" in message:
                entered.set()
                release.wait(5)

        bus = Bus()
        worker = self.runtime(bus, executor, heartbeat_seconds=0.02)
        worker.log = log

        def events():
            yield assigned_event()
            try:
                self.assertTrue(entered.wait(2))
                yield {"topic": "task.cancel_requested", "payload": {"task_id": 1}}
                self.assertTrue(stopped.wait(2))
                self.assertTrue(worker._heartbeat_stop.is_set())
            finally:
                release.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.1):
            worker.run(events())
        self.assertEqual(ERROR_EXIT_CODE, worker.exit_code)
        self.assertEqual([], executor.executed)
        self.assertEqual([], executor.cancelled)
        self.assertEqual([], published(bus, "task.attempt_failed"))
        self.assertEqual({}, worker._cancellations)

    def test_blocked_cancel_hook_cannot_hold_the_stream_or_lease_even_after_execute_returns(self):
        self._check_stuck_cancel_hook(drain=False)

    def test_finite_drain_still_supervises_a_stuck_cancel_hook(self):
        self._check_stuck_cancel_hook(drain=True)

    def _check_stuck_cancel_hook(self, *, drain):
        entered, release = threading.Event(), threading.Event()
        running, returned = threading.Event(), threading.Event()
        read_next, stopped = threading.Event(), threading.Event()

        class Executor:
            def execute(self, assignment):
                running.set()
                entered.wait(5)
                returned.set()
                return Completed("too late")

            def cancel(self, assignment_id):
                entered.set()
                release.wait(5)

        class Bus(FakeBus):
            def publish(self, topic, payload, **options):
                event = super().publish(topic, payload, **options)
                if topic == "agent.stopped":
                    stopped.set()
                return event

        bus = Bus()
        runtime = self.runtime(bus, Executor(), heartbeat_seconds=0.01)

        def events():
            yield assigned_event()
            running.wait(2)
            yield {"topic": "task.pause_requested", "payload": {"task_id": 1}}
            read_next.set()
            if not drain:
                runtime.stop_event.wait(4)

        thread = threading.Thread(target=runtime.run, args=(events(),))
        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.1):
            thread.start()
            try:
                self.assertTrue(returned.wait(2))
                self.assertTrue(read_next.wait(1), "cancel blocked the event stream")
                self.assertTrue(stopped.wait(1), "cancel held the lease")
                self.assertTrue(runtime._heartbeat_stop.is_set())
                thread.join(2)
                self.assertFalse(thread.is_alive(), "cancel held the runtime open")
            finally:
                release.set()
                runtime.stop()
                thread.join(3)
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        (announcement,) = published(bus, "agent.stopped")
        self.assertFalse(announcement["payload"]["requested"])
        self.assertEqual([], published(bus, "task.completed"))
        self.assertEqual([], published(bus, "task.attempt_failed"))

    def test_revocation_during_timeout_grace_cancels_once_and_suppresses_timeout(self):
        release, cancelling = threading.Event(), threading.Event()
        calls = []

        class Executor:
            def execute(self, assignment):
                release.wait(5)
                return Completed("too late")

            def cancel(self, assignment_id):
                calls.append(assignment_id)
                cancelling.set()

        bus = FakeBus()
        runtime = self.runtime(bus, Executor(), attempt_timeout_seconds=0.05)

        def events():
            yield assigned_event()
            self.assertTrue(cancelling.wait(2))
            yield {"topic": "task.cancel_requested", "payload": {"task_id": 1}}
            self.assertTrue(runtime.stop_event.wait(1))
            release.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.2):
            try:
                runtime.run(events())
            finally:
                release.set()
        self.assertEqual(["task:1:attempt:1"], calls)
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        self.assertEqual([], published(bus, "task.attempt_failed"))
        self.assertEqual([], published(bus, "task.completed"))

    def test_operator_stop_during_revocation_grace_stays_requested(self):
        running, release = threading.Event(), threading.Event()
        cancelled = []

        class Executor:
            def execute(self, assignment):
                running.set()
                release.wait(4)
                return Completed("late")

            def cancel(self, assignment_id):
                cancelled.append(assignment_id)

        bus = FakeBus()
        runtime = self.runtime(bus, Executor())

        def events():
            yield assigned_event()
            self.assertTrue(running.wait(2))
            yield {"topic": "task.cancel_requested", "payload": {"task_id": 1}}
            runtime.stop()
            self.assertTrue(runtime._heartbeat_stop.wait(2))
            release.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.1):
            try:
                runtime.run(events())
            finally:
                release.set()
        self.assertEqual(["task:1:attempt:1"], cancelled)
        self.assertEqual(0, runtime.exit_code)
        (stopped,) = published(bus, "agent.stopped")
        self.assertTrue(stopped["payload"]["requested"])
        self.assertEqual([], published(bus, "task.attempt_failed"))

    def test_an_executor_that_ignores_cancellation_is_reported_for_and_the_worker_stops(self):
        release = threading.Event()
        cancelled = []

        class Stuck:
            def execute(self, assignment):
                release.wait(5)
                return Completed("far too late")

            def cancel(self, assignment_id):
                cancelled.append(assignment_id)  # and carries on regardless

        bus = FakeBus()
        runtime = self.runtime(bus, Stuck(), capacity=1, attempt_timeout_seconds=0.05)

        def events():
            yield assigned_event()
            self.assertTrue(runtime.stop_event.wait(3))
            # The task was released while the executor was still stuck.
            failure, = published(bus, "task.attempt_failed")
            self.assertEqual("attempt_timeout", failure["payload"]["failure_code"])
            self.assertTrue(failure["payload"]["retryable"])
            self.assertEqual(0, runtime.active_count)
            release.set()
            yield assigned_event(task_id=2, event_id=11)  # not accepted any more

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.05):
            try:
                runtime.run(events())
            finally:
                release.set()
        self.assertEqual(["task:1:attempt:1"], cancelled)
        self.assertEqual(1, len(published(bus, "task.attempt_failed")))
        self.assertEqual([], published(bus, "task.completed"))  # the late result is discarded
        self.assertEqual([1], [e["payload"]["task_id"] for e in published(bus, "task.started")])
        self.assertFalse(runtime.stopped_by_disconnect)
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        self.assertTrue(any("did not stop within" in line for line in self.messages))

    def test_an_abandoned_attempt_is_still_reported_if_the_executor_returns_meanwhile(self):
        # The worker has given up on the executor and is reporting for it, but
        # the bus is briefly unreachable. The executor returning in that
        # window must not make the worker drop the report.
        tried = threading.Event()

        class ReturnsLate:
            def execute(self, assignment):
                tried.wait(5)
                return Completed("far too late")

        class Bus(FakeBus):
            attempts = 0

            def publish(self, topic, payload, **kwargs):
                if topic == "task.attempt_failed":
                    Bus.attempts += 1
                    if Bus.attempts == 1:
                        tried.set()
                        raise httpx.ConnectError("blip")
                return super().publish(topic, payload, **kwargs)

        bus = Bus()
        self.messages = []
        runtime = WorkerRuntime(
            bus, name="alice", instance_id="alice-1", executor=ReturnsLate(),
            publish_retry_seconds=0.2, attempt_timeout_seconds=0.05, log=self.messages.append,
        )

        def events():
            yield assigned_event()
            self.assertTrue(runtime.stop_event.wait(3))

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.05):
            runtime.run(events())
        failure, = published(bus, "task.attempt_failed")
        self.assertEqual("attempt_timeout", failure["payload"]["failure_code"])
        self.assertEqual([], published(bus, "task.completed"))
        self.assertEqual(set(), runtime._abandoned)
        self.assertEqual(0, runtime.active_count)
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)

    def test_a_retiring_worker_stops_even_if_its_report_never_gets_through(self):
        # Heartbeats keep succeeding while the failure report is never
        # acknowledged. The worker must not stay registered, renewing its
        # lease and taking work, for as long as that lasts.
        release = threading.Event()
        counts = {"reports": 0, "heartbeats_after": 0}
        abandoned = threading.Event()

        class Stuck:
            def execute(self, assignment):
                release.wait(5)
                return Completed("far too late")

        class Bus(FakeBus):
            def publish(self, topic, payload, **kwargs):
                if topic == "task.attempt_failed":
                    abandoned.set()
                    counts["reports"] += 1
                    raise httpx.ConnectError("never acknowledged")
                if topic == "agent.heartbeat" and abandoned.is_set():
                    counts["heartbeats_after"] += 1
                return super().publish(topic, payload, **kwargs)

        bus = Bus()
        self.messages = []
        runtime = WorkerRuntime(
            bus, name="alice", instance_id="alice-1", executor=Stuck(), capacity=2,
            heartbeat_seconds=0.02, publish_retry_seconds=0.02,
            attempt_timeout_seconds=0.05, log=self.messages.append,
        )

        def events():
            yield assigned_event()
            self.assertTrue(abandoned.wait(3))
            # A second slot is free, but a retiring worker takes nothing new.
            yield assigned_event(task_id=2, event_id=11)
            started = time.monotonic()
            self.assertTrue(runtime.stop_event.wait(3))
            self.assertLess(time.monotonic() - started, 2)
            release.set()

        with (
            patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.05),
            patch.object(runtime_module, "ATTEMPT_REPORT_SECONDS", 0.2),
        ):
            try:
                runtime.run(events())
            finally:
                release.set()
        self.assertGreaterEqual(counts["reports"], 2)   # it did retry...
        self.assertLess(counts["reports"], 30)          # ...for a bounded time
        self.assertLessEqual(counts["heartbeats_after"], 1)  # at most one already in flight
        self.assertEqual([1], [e["payload"]["task_id"] for e in published(bus, "task.started")])
        self.assertEqual([], published(bus, "task.attempt_failed"))
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        self.assertTrue(any("could not report the timeout" in line for line in self.messages))
        # It still says it has stopped, so the coordinator need not wait.
        self.assertEqual(1, len(published(bus, "agent.stopped")))

    def test_an_executor_that_stops_within_the_grace_keeps_the_worker_running(self):
        release = threading.Event()

        class Slowish:
            def execute(self, assignment):
                if assignment.task_id == 1:
                    release.wait(5)
                    time.sleep(0.05)  # some clean-up after being told to stop
                    return RetryableFailure("cancelled", "stopped")
                return Completed("done")

            def cancel(self, assignment_id):
                release.set()

        bus = FakeBus()
        runtime = self.runtime(bus, Slowish(), attempt_timeout_seconds=0.05)
        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 2.0):
            runtime.run(iter([assigned_event(), assigned_event(task_id=2, event_id=11)]))
        self.assertEqual(1, len(published(bus, "task.attempt_failed")))
        self.assertEqual([2], [e["payload"]["task_id"] for e in published(bus, "task.completed")])
        self.assertEqual(0, runtime.exit_code)
        self.assertFalse(any("did not stop within" in line for line in self.messages))

    def test_retiring_after_an_abandoned_attempt_keeps_heartbeating_for_sibling_work(self):
        # With capacity > 1, retiring over one stuck attempt must keep the
        # lease alive while sibling tasks are being cancelled and winding down.
        release_stuck = threading.Event()
        task1_timed_out = threading.Event()
        sibling_running = threading.Event()
        sibling_cancelled = threading.Event()
        abandoned_seen = threading.Event()
        stopped_seen = threading.Event()
        beats_during_sibling_cleanup = []
        heartbeat_alive_at_report = []

        class Mixed:
            def execute(self, assignment):
                if assignment.task_id == 1:
                    release_stuck.wait(10)
                    return Completed("far too late")
                sibling_running.set()
                sibling_cancelled.wait(5)
                time.sleep(0.08)  # cooperative clean-up while lease must hold
                return RetryableFailure("cancelled", "stopped")

            def cancel(self, assignment_id):
                if assignment_id == "task:1:attempt:1":
                    task1_timed_out.set()
                elif assignment_id == "task:2:attempt:1":
                    sibling_cancelled.set()

        class Bus(FakeBus):
            def publish(self, topic, payload, **kwargs):
                if topic == "agent.stopping":
                    abandoned_seen.set()
                if topic == "task.attempt_failed" and payload["task_id"] == 1:
                    heartbeat_alive_at_report.append(not runtime._heartbeat_stop.is_set())
                if topic == "agent.heartbeat" and abandoned_seen.is_set():
                    beats_during_sibling_cleanup.append(time.monotonic())
                result = super().publish(topic, payload, **kwargs)
                if topic == "agent.stopped":
                    stopped_seen.set()
                return result

        bus = Bus()
        runtime = WorkerRuntime(
            bus, name="alice", instance_id="alice-1", executor=Mixed(), capacity=2,
            heartbeat_seconds=0.02, publish_retry_seconds=0.01,
            attempt_timeout_seconds=0.25, log=lambda msg: None,
        )

        def events():
            yield assigned_event(task_id=1, event_id=10)
            # Start task 2 after task 1 has timed out so task 2 is still well
            # within its own timeout when task 1 is abandoned.
            self.assertTrue(task1_timed_out.wait(2))
            yield assigned_event(task_id=2, event_id=11)
            self.assertTrue(sibling_running.wait(2))
            self.assertTrue(stopped_seen.wait(3))
            release_stuck.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.15):
            try:
                runtime.run(events())
            finally:
                release_stuck.set()

        self.assertEqual([True], heartbeat_alive_at_report)
        self.assertGreaterEqual(len(beats_during_sibling_cleanup), 1)
        self.assertTrue(sibling_cancelled.is_set())
        self.assertEqual([1], [e["payload"]["task_id"] for e in published(bus, "task.attempt_failed")])
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        stopped, = published(bus, "agent.stopped")
        self.assertIs(False, stopped["payload"]["requested"])

    def test_operator_stop_racing_abandoned_report_still_marks_stop_unrequested(self):
        # The report is held on the bus while an operator stop announces the
        # worker stopped. That announcement must already say why: the cause is
        # recorded when the attempt is abandoned, not after the report.
        release = threading.Event()
        reporting = threading.Event()
        report_may_fail = threading.Event()
        stopped_seen = threading.Event()

        class Stuck:
            def execute(self, assignment):
                release.wait(10)
                return Completed("far too late")

        class Bus(FakeBus):
            def publish(self, topic, payload, **kwargs):
                if topic == "task.attempt_failed":
                    reporting.set()
                    report_may_fail.wait(5)
                    raise httpx.ConnectError("transient")
                result = super().publish(topic, payload, **kwargs)
                if topic == "agent.stopped":
                    stopped_seen.set()
                return result

        bus = Bus()
        runtime = self.runtime(bus, Stuck(), attempt_timeout_seconds=0.05)

        def events():
            yield assigned_event()
            self.assertTrue(reporting.wait(3))
            # Operator asks to stop while the report is still in flight.
            runtime.stop()
            self.assertTrue(stopped_seen.wait(3))
            report_may_fail.set()
            release.set()

        with (
            patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.05),
            patch.object(runtime_module, "ATTEMPT_REPORT_SECONDS", 2.0),
        ):
            try:
                runtime.run(events())
            finally:
                report_may_fail.set()
                release.set()

        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        stopped, = published(bus, "agent.stopped")
        self.assertIs(False, stopped["payload"]["requested"])

    def test_a_report_that_raises_unexpectedly_still_stops_the_retiring_worker(self):
        # With sibling work the lease is still being renewed, and only stop()
        # ends that: an error the publish loop does not handle must not leave
        # the worker heartbeating with nothing able to stop it.
        release_stuck = threading.Event()
        task1_timed_out = threading.Event()
        sibling_running = threading.Event()
        sibling_cancelled = threading.Event()
        stopped_seen = threading.Event()
        heartbeat_alive_at_error = []

        class Mixed:
            def execute(self, assignment):
                if assignment.task_id == 1:
                    release_stuck.wait(10)
                    return Completed("far too late")
                sibling_running.set()
                sibling_cancelled.wait(5)
                return RetryableFailure("cancelled", "stopped")

            def cancel(self, assignment_id):
                if assignment_id == "task:1:attempt:1":
                    task1_timed_out.set()
                elif assignment_id == "task:2:attempt:1":
                    sibling_cancelled.set()

        class Bus(FakeBus):
            def publish(self, topic, payload, **kwargs):
                if topic == "task.attempt_failed" and payload["task_id"] == 1:
                    heartbeat_alive_at_error.append(not runtime._heartbeat_stop.is_set())
                    raise RuntimeError("not a bus error")
                result = super().publish(topic, payload, **kwargs)
                if topic == "agent.stopped":
                    stopped_seen.set()
                return result

        bus = Bus()
        runtime = self.runtime(
            bus, Mixed(), capacity=2, heartbeat_seconds=0.02, attempt_timeout_seconds=0.15,
        )

        def events():
            yield assigned_event(task_id=1, event_id=10)
            self.assertTrue(task1_timed_out.wait(2))
            yield assigned_event(task_id=2, event_id=11)
            self.assertTrue(sibling_running.wait(2))
            self.assertTrue(stopped_seen.wait(3), "the worker never stopped")
            release_stuck.set()

        with patch.object(runtime_module, "ATTEMPT_CANCEL_GRACE_SECONDS", 0.05):
            try:
                runtime.run(events())
            finally:
                release_stuck.set()

        self.assertEqual([True], heartbeat_alive_at_error)
        self.assertTrue(sibling_cancelled.is_set())
        self.assertTrue(runtime._heartbeat_stop.is_set())
        self.assertEqual(ERROR_EXIT_CODE, runtime.exit_code)
        stopped, = published(bus, "agent.stopped")
        self.assertIs(False, stopped["payload"]["requested"])
        self.assertTrue(any("raised RuntimeError" in line for line in self.messages))
