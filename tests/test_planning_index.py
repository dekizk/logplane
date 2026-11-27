"""The planner's per-pass index answers exactly what the task scans answered.

One planning pass used to scan every task again for each question it asked
about each open task. The index gathers the same totals in one read. These
tests drive many varied states and require the indexed answers, and the
planner's choice, to equal the scanned ones. No bus, agents, or model calls.
"""

import random
import unittest

from logplane.pm_agent import plan_next_emission
from logplane.projection import (
    PMState, TASK_TERMINAL_STATUSES, apply_event, retry_budget_exhausted,
)

LEASE = 20.0
PLANNER_DEFAULTS = dict(
    default_workflow_max_active_assignments=2,
    default_agent_max_active_assignments=None,
    default_workflow_max_total_tokens=5_000,
    default_workflow_max_attempts=9,
    default_workflow_reserve_tokens_per_assignment=400,
)


def scanned_candidates(state, now, skip=frozenset()):
    """The planner's candidate rule as it was written before the index."""
    candidates = []
    for task in state.tasks.values():
        if (
            task.status != "open"
            or task.task_id in skip
            or task.assignment_id is not None
            or task.ownership_owner != "agent-bus"
            or state.workflow_is_paused(task.correlation_id)
            or state.workflow_limit_reached(task.correlation_id)
            or state.workflow_budget_block(task.correlation_id, now) is not None
            or (task.deadline_at is not None and now >= task.deadline_at)
            or (task.not_before is not None and now < task.not_before)
            or (task.retry_not_before is not None and now < task.retry_not_before)
            or task.permanent_failure_pending
            or (task.last_failure_event_id is not None and retry_budget_exhausted(task))
            or any(state.tasks[item].status != "completed" for item in task.depends_on)
        ):
            continue
        worker = state.choose_worker(task, now, LEASE)
        if worker is not None:
            candidates.append((task, worker))
    return candidates


def scanned_choice(state, now, skip=frozenset()):
    candidates = scanned_candidates(state, now, skip)
    if not candidates:
        return None
    by_workflow = {}
    for task, worker in candidates:
        by_workflow.setdefault(state.workflow_schedule_key(task), []).append((task, worker))
    keys = sorted(by_workflow)
    selected = keys[0]
    if state.last_scheduled_workflow_key is not None:
        selected = next((key for key in keys if key > state.last_scheduled_workflow_key), keys[0])
    return min(by_workflow[selected], key=lambda item: state.task_schedule_key(item[0]))


def scanned_policy_target(state):
    """Which workflow gets the next default policy, as it was first written:
    each needy workflow's first task looked up with its own scan."""
    needing = set()
    for task in state.tasks.values():
        if (task.correlation_id is None or task.ownership_owner != "agent-bus"
                or task.status in TASK_TERMINAL_STATUSES):
            continue
        control = state.workflow_control(task.correlation_id)
        if control is not None and control.policy_event_id is not None:
            continue
        needing.add(task.correlation_id)
    firsts = {
        correlation_id: min(
            (task for task in state.tasks.values() if task.correlation_id == correlation_id),
            key=lambda task: task.created_event_id or task.task_id)
        for correlation_id in needing
    }
    if not firsts:
        return None
    correlation_id, first = min(
        firsts.items(), key=lambda item: (item[1].created_event_id or item[1].task_id, item[0]))
    return correlation_id, first.task_id, first.created_event_id


def names(pairs):
    return [(task.task_id, worker.name) for task, worker in pairs]


class History:
    """Builds a varied coordination history with the real reducer and planner."""

    def __init__(self, seed):
        self.random = random.Random(seed)
        self.state = PMState()
        self.next_id = 1
        self.now = 100.0
        self.tasks = 0
        self.instances = {}
        self.policies_checked = 0

    def record(self, topic, actor, payload, correlation_id=None, caused_by=None):
        event = {"id": self.next_id, "ts": self.now, "topic": topic, "actor": actor,
                 "payload": payload, "correlation_id": correlation_id,
                 "caused_by": caused_by, "schema_version": 2}
        self.next_id += 1
        return apply_event(self.state, event)

    def register(self, name):
        self.instances[name] = self.instances.get(name, 0) + 1
        self.record("agent.registered", name, {
            "name": name, "instance_id": f"{name}-{self.instances[name]}",
            "capacity": self.random.choice((1, 1, 2, 3)),
            "capabilities": self.random.choice(([], ["python"], ["python", "review"]))})

    def create(self):
        self.tasks += 1
        earlier = [task_id for task_id in range(1, self.tasks)]
        payload = {"task_id": self.tasks, "title": f"task {self.tasks}",
                   "required_capabilities": self.random.choice(([], [], ["python"], ["review"])),
                   "priority": self.random.choice(("low", "normal", "normal", "high", "urgent")),
                   "retry_policy": {"max_retries": self.random.choice((0, 1, 2))},
                   "lease_policy": {"max_expiries": self.random.choice((0, 1, 3))}}
        if earlier and self.random.random() < 0.25:
            payload["depends_on"] = self.random.sample(earlier, k=min(len(earlier), self.random.choice((1, 2))))
        if self.random.random() < 0.1:
            payload["not_before"] = self.now + self.random.choice((1.0, 30.0))
        correlation_id = (None if self.random.random() < 0.08
                          else f"workflow-{self.random.randrange(5)}")
        self.record("task.created", "human", payload, correlation_id=correlation_id)

    def active(self):
        return [task for task in self.state.tasks.values() if task.status in ("assigned", "started")]

    def worker_event(self, topic, task, **extra):
        self.record(topic, task.assignee, {
            "task_id": task.task_id, "assignment_id": task.assignment_id,
            "worker_instance_id": task.worker_instance_id, **extra},
            correlation_id=task.correlation_id)

    def step(self):
        roll = self.random.random()
        active = self.active()
        if roll < 0.45:
            planned = plan_next_emission(self.state, self.now, LEASE, **PLANNER_DEFAULTS)
            if planned is not None and planned["topic"] == "workflow.policy_set":
                self.policies_checked += 1
                correlation_id, task_id, created = scanned_policy_target(self.state)
                assert planned["correlation_id"] == correlation_id, planned
                assert planned["idempotency_key"] == (
                    f"policy-default:workflow:{correlation_id}:task:{task_id}:created:{created}"
                ), planned
            if planned is not None:
                self.record(planned["topic"], "pm", planned["payload"],
                            planned.get("correlation_id"), planned.get("caused_by"))
        elif roll < 0.60:
            self.create()
        elif roll < 0.72 and active:
            task = self.random.choice(active)
            self.worker_event("task.completed", task, summary="done")
        elif roll < 0.80 and active:
            task = self.random.choice(active)
            self.worker_event("task.attempt_failed", task, failure_code="flaky", reason="flaky",
                              retryable=self.random.random() < 0.8,
                              **({"retry_after_seconds": 30} if self.random.random() < 0.3 else {}))
        elif roll < 0.85 and active:
            self.worker_event("task.started", self.random.choice(active))
        elif roll < 0.89:
            self.register(self.random.choice(("alice", "bob", "carol")))
        elif roll < 0.92 and self.state.workers:
            worker = self.random.choice(list(self.state.workers.values()))
            self.record(self.random.choice(("agent.stopping", "agent.stopped")), worker.name, {
                "name": worker.name, "instance_id": worker.instance_id,
                "requested": self.random.random() < 0.5})
        elif roll < 0.95:
            correlation_id = f"workflow-{self.random.randrange(5)}"
            topic = self.random.choice(("workflow.pause_requested", "workflow.resume_requested"))
            self.record(topic, "human", {"reason": "operator"}, correlation_id=correlation_id)
        else:
            self.now += self.random.choice((0.5, 5.0, 31.0))
            for worker in list(self.state.workers.values()):
                if self.random.random() < 0.7:
                    self.record("agent.heartbeat", worker.name, {
                        "name": worker.name, "instance_id": worker.instance_id})


class PlanningIndexEquivalenceTests(unittest.TestCase):
    def test_indexed_answers_equal_scanned_answers_across_varied_histories(self):
        compared = {"states": 0, "with_candidates": 0, "blocked_workflows": 0, "loaded": 0,
                    "policies": 0}
        for seed in range(12):
            history = History(seed)
            for name in ("alice", "bob"):
                history.register(name)
            for _ in range(6):
                history.create()
            for step in range(220):
                history.step()
                state = history.state
                for now in (history.now, history.now + 31.0):
                    index = state.planning_index()
                    context = f"seed {seed} step {step} now {now}"
                    for worker in state.workers.values():
                        self.assertEqual(state.worker_load(worker), state.worker_load(worker, index), context)
                        compared["loaded"] += state.worker_load(worker) > 0
                    for correlation_id in {task.correlation_id for task in state.tasks.values()} | {None}:
                        self.assertEqual(state.workflow_limit_reached(correlation_id),
                                         state.workflow_limit_reached(correlation_id, index), context)
                        self.assertEqual(state.workflow_budget_block(correlation_id, now),
                                         state.workflow_budget_block(correlation_id, now, index), context)
                        self.assertEqual(state.workflow_budget_usage(correlation_id),
                                         state.workflow_budget_usage(correlation_id, index), context)
                        compared["blocked_workflows"] += (
                            state.workflow_limit_reached(correlation_id)
                            or state.workflow_budget_block(correlation_id, now) is not None)
                    for task in state.tasks.values():
                        self.assertEqual(state.workflow_schedule_key(task),
                                         state.workflow_schedule_key(task, index), context)
                    expected = scanned_candidates(state, now)
                    self.assertEqual(names(expected),
                                     names(state.ready_assignment_candidates(now, LEASE)), context)
                    skip = frozenset(task.task_id for task, _ in expected[:1])
                    self.assertEqual(names(scanned_candidates(state, now, skip)),
                                     names(state.ready_assignment_candidates(now, LEASE, skip)), context)
                    choice, scanned = state.next_assignment_candidate(now, LEASE), scanned_choice(state, now)
                    self.assertEqual(scanned and names([scanned]), choice and names([choice]), context)
                    compared["states"] += 1
                    compared["with_candidates"] += bool(expected)
            compared["policies"] += history.policies_checked
        # The histories must actually exercise what is being compared.
        self.assertGreater(compared["states"], 5_000)
        self.assertGreater(compared["with_candidates"], 300)
        self.assertGreater(compared["blocked_workflows"], 300)
        self.assertGreater(compared["loaded"], 1_000)
        self.assertGreater(compared["policies"], 40)

    def test_no_free_worker_means_no_candidates_however_long_the_backlog(self):
        history = History(0)
        history.record("agent.registered", "alice", {
            "name": "alice", "instance_id": "alice-1", "capacity": 1, "capabilities": []})
        for task_id in (1, 2, 3):
            history.record("task.created", "human", {"task_id": task_id, "title": "t",
                                                      "retry_policy": {"max_retries": 0}},
                           correlation_id="workflow-0")
            history.tasks = task_id
        planned = plan_next_emission(history.state, history.now, LEASE)
        self.assertEqual("task.assigned", planned["topic"])
        history.record(planned["topic"], "pm", planned["payload"], "workflow-0", planned["caused_by"])
        self.assertEqual([], history.state.ready_assignment_candidates(history.now, LEASE))
        self.assertEqual([], scanned_candidates(history.state, history.now))
        self.assertIsNone(plan_next_emission(history.state, history.now, LEASE))


if __name__ == "__main__":
    unittest.main()
