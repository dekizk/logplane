import tempfile
import threading
import time
import unittest
from pathlib import Path

import httpx

from logplane import bus
from logplane.adoption import AdoptionBridge, AdoptionMode, ExternalOrigin
from logplane.executors import Blocked, Completed, InProcessExecutor
from logplane.pm_agent import PMState, PM_TOPICS, apply_event, initial_cursor, reconcile
from logplane.runtime import WorkerRuntime


class DirectClient:
    def __init__(self, actor):
        self.actor = actor

    def publish(self, topic, payload, **kwargs):
        return bus.append_event(topic, self.actor, payload, **kwargs)

    def get_event(self, event_id):
        event = bus.fetch_event(event_id)
        if event is None:
            raise LookupError(event_id)
        return event

    def query_all(self, *, after_id=0, topics=None):
        return bus.fetch_after(after_id, topics)


class ExistingAgentIntegrationTests(unittest.TestCase):
    def test_unexpected_exits_free_the_slot_once_and_replay_agrees(self):
        class UnprintableError(Exception):
            def __str__(self):
                raise ValueError("cannot format this exception")

        for title in ("exit", "broken exception", "healthy"):
            bus.append_event("task.created", "human", {
                "title": title, "retry_policy": {"max_retries": 0},
            }, correlation_id="exits")
        reported = threading.Event()
        calls = []
        pm = DirectClient("pm")

        class Worker(DirectClient):
            def publish(self, topic, payload, **kwargs):
                event = super().publish(topic, payload, **kwargs)
                if topic == "task.attempt_failed":
                    reported.set()
                return event

        def execute(assignment):
            calls.append(assignment.task_id)
            if assignment.task_id == 1:
                raise SystemExit(2)
            if assignment.task_id == 2:
                raise UnprintableError()
            return Completed("done")

        def events():
            cursor = initial_cursor(pm)
            assignment, = reconcile(cursor.state, pm, cursor=cursor)
            for task_id in (1, 2):
                reported.clear()
                yield assignment
                self.assertTrue(reported.wait(2), f"task {task_id} lost its failure receipt")
                yield assignment  # Redelivery must not run the agent again.
                cursor.catch_up(pm)
                failed, assignment = reconcile(cursor.state, pm, cursor=cursor)
                self.assertEqual(("task.failed", "task.assigned"), (failed["topic"], assignment["topic"]))
                self.assertEqual("executor_exception", failed["payload"]["reason_code"])
            yield assignment

        runtime = WorkerRuntime(
            Worker("alice"), name="alice", instance_id="alice-1",
            executor=InProcessExecutor(execute), attempt_timeout_seconds=30, log=lambda _: None,
        )
        runtime.run(events())
        self.assertEqual((0, 0), (runtime.exit_code, runtime.active_count))
        self.assertEqual([1, 2, 3], calls)
        failures = bus.fetch_after(0, ["task.attempt_failed"])
        self.assertEqual([1, 2], [e["payload"]["task_id"] for e in failures])
        for failure, name in zip(failures, ("SystemExit", "UnprintableError")):
            self.assertFalse(failure["payload"]["retryable"])
            self.assertIn(name, failure["payload"]["reason"])
        self.assertEqual([], bus.fetch_after(0, ["agent.stopped", "task.assignment_expired"]))
        replay = initial_cursor(pm)
        self.assertEqual(["failed", "failed", "completed"], [t.status for t in replay.state.tasks.values()])
        self.assertEqual([], reconcile(replay.state, pm, cursor=replay))

    def test_bad_result_fails_once_and_the_same_worker_runs_the_next_task(self):
        for title in ("bad result", "good result"):
            bus.append_event("task.created", "human", {
                "title": title, "retry_policy": {"max_retries": 0},
            }, correlation_id="results")
        calls = []
        receipts = []
        reported = threading.Event()
        pm = DirectClient("pm")

        class LostReply(DirectClient):
            def publish(self, topic, payload, **kwargs):
                event = super().publish(topic, payload, **kwargs)
                if topic == "task.attempt_failed":
                    receipts.append(event["id"])
                    if len(receipts) == 1:
                        raise httpx.ReadError("lost acknowledgement after commit")
                    reported.set()
                return event

        def execute(assignment):
            calls.append(assignment.task_id)
            if assignment.task_id == 1:
                return Completed("private summary", {"files": [{"sha256": "a" * 64}]})
            return Completed("ok", {"files": [{"file": "ok.txt", "sha256": "b" * 64}]})

        def events():
            cursor = initial_cursor(pm)
            first, = reconcile(cursor.state, pm, cursor=cursor)
            yield first
            self.assertTrue(reported.wait(3), "invalid result did not produce a failure receipt")
            yield first  # duplicate delivery must not run the executor twice
            cursor.catch_up(pm)
            failed, second = reconcile(cursor.state, pm, cursor=cursor)
            self.assertEqual(("task.failed", "task.assigned"), (failed["topic"], second["topic"]))
            self.assertEqual("invalid_executor_output", failed["payload"]["reason_code"])
            yield second

        runtime = WorkerRuntime(
            LostReply("alice"), name="alice", instance_id="alice-1",
            executor=InProcessExecutor(execute), heartbeat_seconds=100, publish_retry_seconds=0.01,
            unexpected_exceptions_retryable=True, log=lambda _: None,
        )
        runtime.run(events())
        self.assertEqual((0, 0), (runtime.exit_code, runtime.active_count))
        self.assertEqual([1, 2], calls)
        failure, = bus.fetch_after(0, ["task.attempt_failed"])
        self.assertEqual([failure["id"]] * 2, receipts)
        self.assertFalse(failure["payload"]["retryable"])
        self.assertEqual("attempt-failed:task:1:attempt:1", failure["idempotency_key"])
        self.assertEqual([], bus.fetch_after(0, ["agent.stopped", "task.assignment_expired"]))
        completed, = bus.fetch_after(0, ["task.completed"])
        self.assertEqual(2, completed["payload"]["task_id"])
        cursor = initial_cursor(pm)
        self.assertEqual(["failed", "completed"], [t.status for t in cursor.state.tasks.values()])
        self.assertEqual([], reconcile(cursor.state, pm, cursor=cursor))

    def test_cross_event_result_size_conflict_fails_the_attempt_without_losing_the_worker(self):
        ref = {"sha256": "b" * 64, "size_bytes": 3, "kind": "data", "media_type": "text/plain"}
        bus.append_event("custom.input", "source", {"artifact": ref})
        bus.append_event("task.created", "human", {"title": "wrong size", "retry_policy": {"max_retries": 0}})
        pm = DirectClient("pm")

        def events():
            cursor = initial_cursor(pm)
            yield from reconcile(cursor.state, pm, cursor=cursor)

        worker = WorkerRuntime(
            DirectClient("alice"), name="alice", instance_id="alice-1",
            executor=InProcessExecutor(lambda _: Completed("ok", {"artifact": {**ref, "size_bytes": 4}})),
            heartbeat_seconds=100, log=lambda _: None,
        )
        worker.run(events())
        self.assertEqual(0, worker.exit_code)
        attempt, = bus.fetch_after(0, ["task.attempt_failed"])
        self.assertFalse(attempt["payload"]["retryable"])
        self.assertEqual("invalid_executor_output", attempt["payload"]["failure_code"])
        self.assertNotIn(ref["sha256"], attempt["payload"]["reason"])
        cursor = initial_cursor(pm)
        failed, = reconcile(cursor.state, pm, cursor=cursor)
        self.assertEqual("task.failed", failed["topic"])
        self.assertEqual([], bus.fetch_after(0, ["task.completed", "agent.stopped", "task.assignment_expired"]))

    def test_active_task_cancellation_reaches_adapter_and_terminal_log(self):
        root = bus.append_event(
            "task.created",
            "human",
            {"title": "Long-running imported work"},
        )
        worker_bus = DirectClient("alice")
        worker_bus.publish(
            "agent.registered",
            {
                "name": "alice",
                "instance_id": "alice-cancel-test",
                "capacity": 1,
                "capabilities": [],
            },
        )
        state = PMState()
        for item in bus.fetch_after(0, list(PM_TOPICS)):
            self.assertTrue(apply_event(state, item))
        assignment = reconcile(state, DirectClient("pm"), now=time.time())[0]

        began = threading.Event()
        released = threading.Event()

        class CooperativeAgent:
            def __init__(self):
                self.cancelled = []

            def run(self, received):
                began.set()
                released.wait(2)
                return Completed("too late")

            def cancel(self, assignment_id):
                self.cancelled.append(assignment_id)
                released.set()

        agent = CooperativeAgent()

        def events():
            yield assignment
            self.assertTrue(began.wait(1))
            yield bus.append_event(
                "task.cancel_requested",
                "human",
                {
                    "task_id": root["payload"]["task_id"],
                    "reason": "operator stopped it",
                },
                idempotency_key=f"cancel:task:{root['payload']['task_id']}",
            )

        WorkerRuntime(
            worker_bus,
            name="alice",
            instance_id="alice-cancel-test",
            executor=InProcessExecutor(agent),
            heartbeat_seconds=100,
            log=lambda message: None,
        ).run(events())

        replayed = PMState()
        for item in bus.fetch_after(0, list(PM_TOPICS)):
            apply_event(replayed, item)
        terminal = reconcile(replayed, DirectClient("pm"), now=time.time())
        self.assertEqual(["task.cancelled"], [item["topic"] for item in terminal])
        self.assertEqual([assignment["payload"]["assignment_id"]], agent.cancelled)
        self.assertEqual([], bus.fetch_after(0, ["task.completed"]))

    def test_two_step_dag_schedules_and_resolves_upstream_result(self):
        first = bus.append_event(
            "task.created",
            "human",
            {"title": "Produce a value", "required_capabilities": ["python"]},
            correlation_id="workflow-dag",
        )
        second = bus.append_event(
            "task.created",
            "human",
            {
                "title": "Consume the value",
                "required_capabilities": ["python"],
                "depends_on": [first["payload"]["task_id"]],
            },
        )
        worker_bus = DirectClient("alice")
        worker_bus.publish(
            "agent.registered",
            {
                "name": "alice",
                "instance_id": "alice-dag",
                "capacity": 1,
                "capabilities": ["python"],
            },
        )

        received = []

        class DagAgent:
            def run(self, assignment):
                received.append(assignment)
                if assignment.task_id == first["payload"]["task_id"]:
                    return Completed("produced", {"value": 42})
                return Completed(
                    "consumed",
                    {"doubled": assignment.dependencies[0]["result"]["value"] * 2},
                )

        def replay_and_reconcile():
            state = PMState()
            for item in bus.fetch_after(0, list(PM_TOPICS)):
                self.assertTrue(apply_event(state, item))
            return reconcile(state, DirectClient("pm"), now=time.time())

        first_assignment = replay_and_reconcile()[0]
        self.assertEqual(first["payload"]["task_id"], first_assignment["payload"]["task_id"])
        WorkerRuntime(
            worker_bus,
            name="alice",
            instance_id="alice-dag",
            executor=InProcessExecutor(DagAgent()),
            capabilities=["python"],
            heartbeat_seconds=100,
            log=lambda message: None,
        ).run([first_assignment])

        second_assignment = replay_and_reconcile()[0]
        self.assertEqual(second["payload"]["task_id"], second_assignment["payload"]["task_id"])
        self.assertNotIn("dependencies", second_assignment["payload"])
        WorkerRuntime(
            worker_bus,
            name="alice",
            instance_id="alice-dag",
            executor=InProcessExecutor(DagAgent()),
            capabilities=["python"],
            heartbeat_seconds=100,
            log=lambda message: None,
        ).run([second_assignment])

        completed = bus.fetch_after(0, ["task.completed"])
        self.assertEqual(84, completed[-1]["payload"]["result"]["doubled"])
        self.assertEqual(42, received[-1].dependencies[0]["result"]["value"])

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = bus.DB_PATH
        bus.DB_PATH = Path(self.temp_dir.name) / "events.db"
        bus.init_db()

    def tearDown(self):
        bus.DB_PATH = self.original_db_path
        self.temp_dir.cleanup()

    def test_existing_python_agent_runs_without_owning_bus_plumbing(self):
        root = AdoptionBridge(DirectClient("legacy-bridge")).adopt(
            origin=ExternalOrigin("legacy-system", "ticket-42"),
            title="Execute an imported agent task",
            mode=AdoptionMode.CONTROLLED,
            context={"repository": "agent-bus", "ticket": 42},
            required_capabilities=["python"],
            max_retries=1,
        )

        worker_bus = DirectClient("alice")
        registration = worker_bus.publish(
            "agent.registered",
            {
                "name": "alice",
                "instance_id": "alice-integration",
                "capacity": 1,
                "capabilities": ["python"],
            },
            idempotency_key="registered:alice-integration",
        )
        state = PMState()
        for event in bus.fetch_after(0, list(PM_TOPICS)):
            self.assertTrue(apply_event(state, event))
        assignment = reconcile(
            state,
            DirectClient("pm"),
            now=time.time(),
        )[0]

        class ExistingAgent:
            def __init__(self):
                self.received = None

            def run(self, received):
                self.received = received
                return Completed(
                    "existing agent finished",
                    {"ticket": received.context["ticket"]},
                )

        agent = ExistingAgent()
        runtime = WorkerRuntime(
            worker_bus,
            name="alice",
            instance_id="alice-integration",
            executor=InProcessExecutor(agent),
            capacity=1,
            capabilities=["python"],
            heartbeat_seconds=100,
            log=lambda message: None,
        )
        runtime.run([assignment])

        self.assertEqual(registration["id"], bus.fetch_after(0, ["agent.registered"])[0]["id"])
        self.assertEqual(42, agent.received.context["ticket"])
        self.assertEqual("ticket-42", agent.received.external_origin["task_ref"])
        self.assertEqual(root["correlation_id"], agent.received.correlation_id)

        replayed = PMState()
        for event in bus.fetch_after(0, list(PM_TOPICS)):
            apply_event(replayed, event)
        task = replayed.tasks[root["payload"]["task_id"]]
        self.assertEqual("completed", task.status)
        self.assertEqual(1, task.attempt)
        completed = bus.fetch_after(0, ["task.completed"])
        self.assertEqual({"ticket": 42}, completed[0]["payload"]["result"])

    def test_human_decision_reaches_the_replacement_attempt(self):
        root = bus.append_event(
            "task.created",
            "human",
            {
                "title": "Prepare release instructions",
                "context": {"release_target": None},
                "required_capabilities": ["release"],
                "retry_policy": {"max_retries": 0},
            },
        )
        worker_bus = DirectClient("alice")
        worker_bus.publish(
            "agent.registered",
            {
                "name": "alice",
                "instance_id": "alice-decision-test",
                "capacity": 1,
                "capabilities": ["release"],
            },
            idempotency_key="registered:alice-decision-test",
        )

        def replay_and_reconcile():
            state = PMState()
            for item in bus.fetch_after(0, list(PM_TOPICS)):
                apply_event(state, item)
            return state, reconcile(state, DirectClient("pm"), now=time.time())

        _, first_emissions = replay_and_reconcile()
        first_assignment = first_emissions[0]

        class DecisionAwareAgent:
            def __init__(self):
                self.received = []

            def run(self, assignment):
                self.received.append(assignment)
                if not assignment.decisions:
                    return Blocked("release target required")
                target = assignment.decisions[-1]["decision"]["release_target"]
                return Completed("release target received", {"release_target": target})

        agent = DecisionAwareAgent()

        def run_assignment(assignment):
            WorkerRuntime(
                worker_bus,
                name="alice",
                instance_id="alice-decision-test",
                executor=InProcessExecutor(agent),
                capacity=1,
                capabilities=["release"],
                heartbeat_seconds=100,
                log=lambda message: None,
            ).run([assignment])

        run_assignment(first_assignment)
        _, decision_emissions = replay_and_reconcile()
        decision_needed = decision_emissions[0]
        self.assertEqual("decision.needed", decision_needed["topic"])

        worker_bus = DirectClient("human")
        worker_bus.publish(
            "decision.made",
            {
                "task_id": root["payload"]["task_id"],
                "assignment_id": decision_needed["payload"]["assignment_id"],
                "decision_id": decision_needed["payload"]["decision_id"],
                "decision": {"release_target": "staging"},
            },
            caused_by=decision_needed["id"],
            idempotency_key=f"decision:{decision_needed['id']}",
        )

        worker_bus = DirectClient("alice")
        _, second_emissions = replay_and_reconcile()
        second_assignment = second_emissions[0]
        self.assertEqual("task.assigned", second_assignment["topic"])
        run_assignment(second_assignment)

        self.assertEqual((), agent.received[0].decisions)
        self.assertEqual(
            {"release_target": "staging"},
            dict(agent.received[1].decisions[-1]["decision"]),
        )
        replayed = PMState()
        for item in bus.fetch_after(0, list(PM_TOPICS)):
            apply_event(replayed, item)
        self.assertEqual("completed", replayed.tasks[root["payload"]["task_id"]].status)


if __name__ == "__main__":
    unittest.main()
