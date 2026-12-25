"""In-attempt approval of individual tool calls.

A running attempt can ask a human before one tool call and keep running while
it waits. Nothing here changes task state: the attempt keeps its assignment,
the PM never replays these events, and the answer reaches only the call that
asked. Three things can settle a call:

- a standing ``deny`` rule for the workflow (checked first),
- a standing ``allow`` rule for the workflow,
- otherwise a human, through ``logplane approve`` or ``logplane deny``.

Every outcome is an event. The bus refuses a resolution, or a rule set,
recorded under the requesting worker's own actor, and the gate checks the same
thing again when it reads the answer. Anything the gate cannot establish
(the bus is unreachable, nobody answers in time, the answer is malformed) is a
denial.

Rules match text; they are not a sandbox. A rule's ``tool`` and ``input`` are
shell-style patterns (``fnmatch``) over the tool name and a one-line summary of
its input: the command for Bash, the path for file tools, the URL for WebFetch.
An allow rule is literal and never matches a Bash command that contains shell
control characters, so ``Bash:git status*`` cannot wave through
``git status; rm -rf .``; such commands go to a human. A deny rule is read more
broadly: it is tried against each part of a compound command, and with git's
global options removed, so ``Bash:git push*`` also denies
``git -C repo push``.
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import math
import re
import shlex
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Optional

import httpx

from logplane.client import BusProtocolError
from logplane.event_validation import IdempotencyConflict, StaleApprovalRules
from logplane.limits import MAX_APPROVAL_SUMMARY_CHARS
from logplane.projection import ACTIVE_TASK_STATUSES, PMState, PROJECTION_TOPICS, apply_event
from logplane.topics import APPROVAL_TOPICS

ALLOW = "allow"
DENY = "deny"
DEFAULT_WAIT_SECONDS = 3600.0
DEFAULT_POLL_SECONDS = 1.0

_SHELL_TOOLS = frozenset({"Bash"})
_SHELL_CONTROL = re.compile(r"[;&|`<>\n\r]|\$\(|\$\{")
_SHELL_SEGMENTS = re.compile(r"[;&|\n\r]+")
_GIT_OPTIONS_WITH_VALUE = frozenset({"-C", "-c", "--git-dir", "--work-tree", "--namespace",
                                     "--exec-path", "--super-prefix", "--config-env"})
_PATH_FIELDS = ("file_path", "notebook_path", "path")
_SUMMARY_FIELDS = {"Bash": ("command",), "WebFetch": ("url",), "WebSearch": ("query",)}

__all__ = [
    "ALLOW", "DENY", "APPROVAL_TOPICS", "ApprovalGate", "ApprovalResult",
    "ApprovalRules", "Rule", "approvals_view", "evaluate_rules", "input_digest",
    "latest_rules", "parse_rule", "summarize_tool_input",
]


@dataclass(frozen=True)
class Rule:
    tool: str
    input: Optional[str] = None

    def to_dict(self) -> dict:
        value = {"tool": self.tool}
        if self.input is not None:
            value["input"] = self.input
        return value

    def text(self) -> str:
        return self.tool if self.input is None else f"{self.tool}:{self.input}"


@dataclass(frozen=True)
class ApprovalRules:
    event_id: int
    actor: str
    allow: tuple[Rule, ...] = ()
    deny: tuple[Rule, ...] = ()


@dataclass(frozen=True)
class ApprovalResult:
    decision: str
    reason: str
    # "rule", "human", "timeout" or "error"
    source: str
    event_id: Optional[int] = None

    @property
    def allowed(self) -> bool:
        return self.decision == ALLOW


def parse_rule(text: str) -> Rule:
    """Parse ``TOOL`` or ``TOOL:INPUT_PATTERN`` as typed on the command line."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("an approval rule must not be empty")
    tool, separator, pattern = text.strip().partition(":")
    if not tool.strip() or (separator and not pattern.strip()):
        raise ValueError(f"approval rule {text!r} must be TOOL or TOOL:INPUT_PATTERN")
    return Rule(tool.strip(), pattern.strip() if separator else None)


def input_digest(tool_input: object) -> str:
    """A stable digest of the whole tool input, so a summary can be checked."""
    encoded = json.dumps(tool_input, sort_keys=True, separators=(",", ":"),
                         allow_nan=False, default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def summarize_tool_input(tool_name: str, tool_input: object) -> str:
    """The one line a rule matches and a human reads; not yet truncated."""
    if isinstance(tool_input, Mapping):
        for field in _SUMMARY_FIELDS.get(tool_name, ()) + _PATH_FIELDS:
            value = tool_input.get(field)
            if isinstance(value, str) and value:
                return value
    if tool_input in (None, {}, ""):
        return ""
    return json.dumps(tool_input, sort_keys=True, separators=(",", ":"), default=str)


def _plain_git(command: str) -> str:
    """``git -C dir -c k=v push`` as ``git push``: the form a deny rule names."""
    try:
        words = shlex.split(command)
    except ValueError:
        words = command.split()
    while words and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=.*", words[0]):
        words = words[1:]  # leading VAR=value assignments
    if not words or words[0] != "git":
        return command
    rest = words[1:]
    while rest and rest[0].startswith("-"):
        option = rest[0]
        rest = rest[2:] if option in _GIT_OPTIONS_WITH_VALUE else rest[1:]
    return " ".join(["git", *rest])


def _deny_forms(summary: str) -> list[str]:
    """Every way a shell command is offered to a deny pattern.

    The whole command, each part of a compound command, and each part with
    git's global options removed, so ``git push*`` also catches
    ``cd repo && git -C . push``. Best effort: this reads text, not a shell.
    """
    forms = [summary]
    for part in _SHELL_SEGMENTS.split(summary):
        part = part.strip()
        if not part:
            continue
        for form in (part, _plain_git(part)):
            if form not in forms:
                forms.append(form)
    return forms


def _matches(rule: Rule, tool_name: str, summary: str, *, allowing: bool) -> bool:
    if not fnmatch.fnmatchcase(tool_name, rule.tool):
        return False
    if rule.input is None:
        return True
    if tool_name not in _SHELL_TOOLS:
        return fnmatch.fnmatchcase(summary, rule.input)
    if allowing:
        # Allow rules stay literal: the whole command, and never a compound one.
        return (not _SHELL_CONTROL.search(summary)
                and fnmatch.fnmatchcase(summary, rule.input))
    return any(fnmatch.fnmatchcase(form, rule.input) for form in _deny_forms(summary))


def evaluate_rules(
    rules: Optional[ApprovalRules], tool_name: str, summary: str
) -> Optional[tuple[str, Rule]]:
    """Deny rules win, then allow rules; ``None`` means ask a human."""
    if rules is None:
        return None
    for rule in rules.deny:
        if _matches(rule, tool_name, summary, allowing=False):
            return DENY, rule
    for rule in rules.allow:
        if _matches(rule, tool_name, summary, allowing=True):
            return ALLOW, rule
    return None


def rule_claim_matches(rules: ApprovalRules, payload: dict, *, full_summary: Optional[str] = None) -> bool:
    """Verify a rule claim without treating a shortened display string as the full input."""
    tool = payload["tool_name"]
    summary = payload["summary"] if full_summary is None else full_summary
    if full_summary is None and len(summary) == MAX_APPROVAL_SUMMARY_CHARS and summary.endswith("…"):
        # Only the gate has the original input. The bus can still check
        # membership, tool and unconditional denies for a truncated summary.
        if payload["decision"] == ALLOW and any(
            rule.input is None and fnmatch.fnmatchcase(tool, rule.tool) for rule in rules.deny
        ):
            return False
        candidates = rules.allow if payload["decision"] == ALLOW else rules.deny
        return any(rule.text() == payload["rule"] and fnmatch.fnmatchcase(tool, rule.tool)
                   for rule in candidates)
    match = evaluate_rules(rules, tool, summary)
    return match is not None and (match[0], match[1].text()) == (payload["decision"], payload["rule"])


def _rule_list(value: object) -> Optional[tuple[Rule, ...]]:
    if not isinstance(value, list):
        return None
    rules = []
    for item in value:
        if not isinstance(item, dict) or not isinstance(item.get("tool"), str):
            return None
        pattern = item.get("input")
        if pattern is not None and not isinstance(pattern, str):
            return None
        rules.append(Rule(item["tool"], pattern))
    return tuple(rules)


def latest_rules(
    events: Iterable[Mapping[str, Any]], *, exclude_actor: Optional[str] = None
) -> Optional[ApprovalRules]:
    """The newest well-formed rule set, ignoring any set by ``exclude_actor``.

    Each ``approval.rules_set`` replaces the workflow's rules as a whole.
    """
    latest: Optional[ApprovalRules] = None
    for event in events:
        if event.get("topic") != "approval.rules_set":
            continue
        actor, event_id, payload = event.get("actor"), event.get("id"), event.get("payload")
        if (
            not isinstance(actor, str)
            or actor == exclude_actor
            or type(event_id) is not int
            or not isinstance(payload, dict)
        ):
            continue
        allow, deny = _rule_list(payload.get("allow")), _rule_list(payload.get("deny"))
        if allow is None or deny is None:
            continue
        if latest is None or event_id > latest.event_id:
            latest = ApprovalRules(event_id, actor, allow, deny)
    return latest


def approval_deadline(requested_at: float, payload: Mapping[str, Any]) -> Optional[float]:
    """The bus timestamp starts the wait. Pre-v0.16 requests had no stored limit."""
    wait = payload.get("wait_seconds")
    return requested_at + wait if wait is not None else None


def _matches_request(request: Mapping[str, Any], event: Mapping[str, Any]) -> bool:
    payload = event.get("payload")
    if (event.get("caused_by") != request["id"] or not isinstance(payload, dict)
            or any(payload.get(key) != request["payload"][key]
                   for key in ("task_id", "assignment_id", "approval_id"))):
        return False
    if event.get("topic") == "approval.expired":
        return event.get("actor") == request["actor"]
    deadline = approval_deadline(request["ts"], request["payload"])
    return (event.get("topic") == "approval.resolved"
            and event.get("actor") != request["actor"]
            and payload.get("decision") in (ALLOW, DENY)
            and (deadline is None or event["ts"] < deadline))


def current_owner(
    state: PMState, *, task_id: int, assignment_id: str, assignment_event_id: int,
    actor: str, worker_instance_id: str, correlation_id: Optional[str], now: float,
) -> bool:
    """A recorded decision is only usable by its original, still-active owner."""
    task = state.tasks.get(task_id)
    worker = state.workers.get(actor)
    return (
        not state.legacy_budget_reviews
        and task is not None and task.status in ACTIVE_TASK_STATUSES
        and task.assignment_id == assignment_id
        and task.assignment_event_id == assignment_event_id
        and task.correlation_id == correlation_id
        and task.assignee == actor and task.worker_instance_id == worker_instance_id
        and not task.assignment_undeliverable and task.assignee_stop_requested is None
        and not state.workflow_is_paused(correlation_id)
        and (task.deadline_at is None or now < task.deadline_at)
        and worker is not None and worker.instance_id == worker_instance_id
        and worker.registered_event_id < assignment_event_id
        and worker.stopping_event_id is None and worker.stopped_event_id is None
    )


def approvals_view(
    events: Iterable[Mapping[str, Any]],
    *,
    active_assignments: Optional[Mapping[str, Any]] = None,
    now: Optional[float] = None,
) -> list[dict]:
    """One row per human-facing request, oldest first, from approval events.

    ``active_assignments`` maps the assignment ids that still own their task to
    anything; when given, an unanswered request whose attempt has ended is
    reported as ``expired`` instead of ``pending``.
    """
    rows: dict[int, dict] = {}
    requests: dict[int, Mapping[str, Any]] = {}
    for event in events:
        payload = event.get("payload")
        if not isinstance(payload, dict):
            continue
        if event.get("topic") == "approval.requested":
            requests[event["id"]] = event
            rows[event["id"]] = {
                "request_event_id": event["id"],
                "task_id": payload.get("task_id"),
                "assignment_id": payload.get("assignment_id"),
                "correlation_id": event.get("correlation_id"),
                "agent": event.get("actor"),
                "tool_name": payload.get("tool_name"),
                "summary": payload.get("summary"),
                "input_digest": payload.get("input_digest"),
                "requested_at": event.get("ts"),
                "status": "pending",
            }
            deadline = approval_deadline(event["ts"], payload)
            if deadline is not None:
                rows[event["id"]]["expires_at"] = deadline
        elif event.get("topic") in ("approval.resolved", "approval.expired"):
            request_id = event.get("caused_by")
            if not isinstance(request_id, int) or request_id not in rows:
                continue
            row = rows[request_id]
            if row["status"] != "pending" or not _matches_request(requests[request_id], event):
                continue
            if event["topic"] == "approval.expired":
                row.update(status="expired", reason=payload["reason"])
                continue
            row.update(
                status="allowed" if payload["decision"] == ALLOW else "denied",
                resolved_event_id=event.get("id"),
                resolved_by=event.get("actor"),
            )
            if isinstance(payload.get("reason"), str):
                row["reason"] = payload["reason"]
    result = []
    for row in sorted(rows.values(), key=lambda item: item["request_event_id"]):
        if row["status"] == "pending":
            if ((active_assignments is not None and row["assignment_id"] not in active_assignments)
                    or (now is not None and "expires_at" in row and now >= row["expires_at"])):
                row["status"] = "expired"
            elif now is not None and isinstance(row["requested_at"], (int, float)):
                row["waiting_seconds"] = max(0.0, round(now - row["requested_at"], 1))
        result.append(row)
    return result


class ApprovalHistory:
    """Replay the global coordination prefix once per check, then only its suffix."""

    def __init__(self):
        self.state = PMState()
        self.cursor = 0

    def consume(self, events: Iterable[dict]) -> None:
        for event in events:
            event_id = event["id"]
            if type(event_id) is not int or event_id <= self.cursor:
                raise BusProtocolError("approval history is not strictly ordered")
            apply_event(self.state, event)
            self.cursor = event_id

    def active(self, gate: ApprovalGate) -> bool:
        # Admission depends on policies and other assignments; registration
        # and replacement aren't workflow-scoped. Replay the same global
        # coordination topics as worker admission, never raw telemetry.
        topics = list(PROJECTION_TOPICS)
        iterator = getattr(gate.bus, "iter_events", None)
        if self.cursor == 0 and callable(iterator):
            self.consume(iterator(through_id=gate.assignment_event_id, topics=topics))
            if self.cursor != gate.assignment_event_id:
                return False
        self.consume(gate.bus.query_all(after_id=self.cursor, topics=topics))
        return not gate._stopped() and current_owner(
            self.state, task_id=gate.task_id, assignment_id=gate.assignment_id,
            assignment_event_id=gate.assignment_event_id, actor=gate.bus.actor,
            worker_instance_id=gate.worker_instance_id,
            correlation_id=gate.correlation_id, now=time.time(),
        )


class ApprovalGate:
    """Ask before one tool call of one running attempt.

    ``bus`` is the worker's own ``BusClient`` (its actor is the worker name).
    ``check`` blocks until a rule or a human settles the call, or until
    ``wait_seconds`` pass, and never raises for a bus failure: it denies.
    """

    def __init__(
        self,
        bus,
        *,
        task_id: int,
        assignment_id: str,
        assignment_event_id: int,
        worker_instance_id: str,
        correlation_id: Optional[str],
        wait_seconds: float = DEFAULT_WAIT_SECONDS,
        poll_seconds: float = DEFAULT_POLL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        should_stop: Optional[Callable[[], bool]] = None,
    ):
        if not all(math.isfinite(n) and n > 0 for n in (wait_seconds, poll_seconds)):
            raise ValueError("wait_seconds and poll_seconds must be finite and positive")
        self.bus = bus
        self.task_id = task_id
        self.assignment_id = assignment_id
        self.assignment_event_id = assignment_event_id
        self.worker_instance_id = worker_instance_id
        self.correlation_id = correlation_id
        self.wait_seconds = wait_seconds
        self.poll_seconds = poll_seconds
        self._clock, self._sleep, self._should_stop = clock, sleep, should_stop

    @classmethod
    def for_assignment(cls, bus, assignment, **options) -> "ApprovalGate":
        return cls(
            bus,
            task_id=assignment.task_id,
            assignment_id=assignment.assignment_id,
            assignment_event_id=assignment.assignment_event_id,
            worker_instance_id=assignment.worker_instance_id,
            correlation_id=assignment.correlation_id,
            **options,
        )

    def check(
        self, tool_name: str, tool_input: object = None, *, call_id: Optional[str] = None
    ) -> ApprovalResult:
        if not isinstance(tool_name, str) or not tool_name.strip():
            return ApprovalResult(DENY, "the tool call has no tool name", "error")
        try:
            return self._check(tool_name.strip(), tool_input, call_id)
        except (httpx.HTTPError, BusProtocolError, ValueError, TypeError, KeyError) as exc:
            return ApprovalResult(
                DENY, f"approval could not be obtained ({type(exc).__name__})", "error"
            )

    def _check(self, tool_name: str, tool_input: object, call_id: Optional[str]) -> ApprovalResult:
        started_at = time.time()
        deadline = self._clock() + self.wait_seconds
        ownership = ApprovalHistory()
        if self._stopped() or not ownership.active(self):
            return ApprovalResult(DENY, "the attempt no longer owns the task", "error")
        summary = summarize_tool_input(tool_name, tool_input)
        call = {
            "task_id": self.task_id,
            "assignment_id": self.assignment_id,
            "worker_instance_id": self.worker_instance_id,
            "approval_id": f"{self.assignment_id}:{call_id or uuid.uuid4().hex}",
            "tool_name": tool_name,
            "summary": _truncate(summary),
            "input_digest": input_digest(tool_input),
        }
        event = self._recorded_call(call, summary, started_at) if call_id else None
        # A rule change can invalidate either the rule or human path. Retry
        # once with the same identity and deadline; never spin on policy churn.
        for attempt in range(2):
            if event is not None:
                break
            if attempt:
                if self._stopped():
                    return ApprovalResult(DENY, "the attempt was stopped", "error")
                if self._clock() >= deadline:
                    return ApprovalResult(DENY, "the approval check timed out", "timeout")
            try:
                event = self._open_call(call, summary)
            except StaleApprovalRules:
                continue
            except (IdempotencyConflict, httpx.HTTPStatusError) as exc:
                if isinstance(exc, httpx.HTTPStatusError):
                    if (exc.response.status_code == 422
                            and exc.response.headers.get("X-Logplane-Error") == StaleApprovalRules.code):
                        continue
                    if exc.response.status_code != 409:
                        raise
                # Another hook claimed this ID between lookup and publication.
                # Follow it only after verifying the original tool and input.
                event = self._recorded_call(call, summary, started_at)
                if event is None:
                    raise
        if event is None:
            return ApprovalResult(DENY, "approval rules changed repeatedly", "error")
        if event["topic"] == "approval.requested":
            return self._wait(event, deadline, ownership)
        if not ownership.active(self):
            return ApprovalResult(DENY, "the attempt no longer owns the task", "error")
        if self._clock() >= deadline:
            return ApprovalResult(DENY, "the approval check timed out", "timeout")
        if event["topic"] == "approval.resolved":
            return self._human_result(event)
        if event["topic"] == "approval.expired":
            return self._expired_result(event["caused_by"], event["payload"]["reason"])
        payload = event["payload"]
        decision = payload["decision"]
        return ApprovalResult(
            decision, f"standing {decision} rule {payload['rule']!r} "
            f"(rules event #{payload['rules_event_id']})", "rule", event["id"])

    def _recorded_call(self, call: dict, summary: str, started_at: float) -> Optional[dict]:
        # Old gates used separate keys for rules and requests. Follow the
        # first path in log order, even if a request is still unanswered.
        events = self.bus.query_all(
            after_id=self.assignment_event_id, correlation_id=self.correlation_id,
            topics=["approval.requested", "approval.rule_applied",
                    "approval.resolved", "approval.expired"],
        )
        for event in events:
            if event["topic"] not in ("approval.requested", "approval.rule_applied"):
                continue
            payload = event["payload"]
            if payload.get("approval_id") != call["approval_id"]:
                continue
            if event["actor"] != self.bus.actor or any(
                payload.get(key) != value for key, value in call.items()
            ):
                raise ValueError("tool call identity changed")
            if event["topic"] == "approval.rule_applied":
                # Old buses could commit stale allows. Validate against the
                # original prefix, never a rule installed after this decision.
                rules = self._rules(before_id=event["id"])
                if (rules is None or rules.event_id != event["caused_by"]
                        or rules.event_id != payload["rules_event_id"]
                        or not rule_claim_matches(rules, payload, full_summary=summary)):
                    raise ValueError("recorded approval did not match its effective rules")
            else:
                if event["caused_by"] != self.assignment_event_id:
                    raise ValueError("approval request belongs to a different assignment")
                # Only answers settled before this check are receipts. An
                # answer arriving during a slow read still goes through _wait
                # and its original deadline, like any other live poll.
                for answer in events:
                    if _matches_request(event, answer):
                        return answer if answer["ts"] <= started_at else event
            return event
        return None

    def _open_call(self, call: dict, summary: str) -> dict:
        rules = self._rules()
        matched = evaluate_rules(rules, call["tool_name"], summary)
        # Both paths claim one key, including when two hooks race a rule change.
        key = f"approval:{call['approval_id']}"
        if matched is not None and rules is not None:
            decision, rule = matched
            return self.bus.publish(
                "approval.rule_applied",
                {**call, "decision": decision, "rules_event_id": rules.event_id,
                 "rule": rule.text()},
                caused_by=rules.event_id, idempotency_key=key,
            )
        return self.bus.publish(
            "approval.requested", {**call, "wait_seconds": self.wait_seconds,
                                   "rules_event_id": rules.event_id if rules else None},
            caused_by=self.assignment_event_id,
            idempotency_key=key,
        )

    def _rules(self, *, before_id: Optional[int] = None) -> Optional[ApprovalRules]:
        if self.correlation_id is None:
            return None
        events = self.bus.query_all(
            topics=["approval.rules_set"], correlation_id=self.correlation_id
        )
        return latest_rules(
            (ev for ev in events if before_id is None or ev["id"] < before_id),
            exclude_actor=self.bus.actor,
        )

    def _stopped(self) -> bool:
        return self._should_stop is not None and self._should_stop()

    @staticmethod
    def _human_result(answer: dict) -> ApprovalResult:
        payload = answer["payload"]
        reason = payload.get("reason")
        detail = f": {reason}" if isinstance(reason, str) and reason.strip() else ""
        verdict = "approved" if payload["decision"] == ALLOW else "denied"
        return ApprovalResult(
            payload["decision"],
            f"{verdict} by {answer.get('actor')} (event #{answer['id']}){detail}",
            "human", answer["id"])

    @staticmethod
    def _expired_result(request_id: int, reason: str) -> ApprovalResult:
        if reason == "timeout":
            return ApprovalResult(DENY, f"approval request #{request_id} timed out",
                                  "timeout", request_id)
        return ApprovalResult(DENY, "the attempt was stopped while waiting", "error", request_id)

    def _expire(self, request: dict, reason: str) -> ApprovalResult:
        # A simultaneous answer may already have won the append, or the bus
        # may be down. Neither can turn a local stop/timeout into permission.
        request_id = request["id"]
        try:
            self.bus.publish(
                "approval.expired",
                {"task_id": self.task_id, "assignment_id": self.assignment_id,
                 "approval_id": request["payload"]["approval_id"], "reason": reason},
                caused_by=request_id, idempotency_key=f"approval-expired:{request_id}",
            )
        except (httpx.HTTPError, ValueError):
            pass
        return self._expired_result(request_id, reason)

    def _wait(self, request: dict, deadline: float, ownership: ApprovalHistory) -> ApprovalResult:
        request_id = request["id"]
        cursor = request_id
        expires_at = approval_deadline(request["ts"], request["payload"])
        if expires_at is not None:
            # A repeated check cannot start a fresh wait for the same call.
            deadline = min(deadline, self._clock() + (expires_at - time.time()))
        while True:
            if self._stopped():
                return self._expire(request, "stopped")
            if self._clock() >= deadline:
                return self._expire(request, "timeout")
            events = self.bus.query_all(
                after_id=cursor, topics=["approval.resolved", "approval.expired"],
                correlation_id=request.get("correlation_id"),
            )
            answer = next((event for event in events if _matches_request(request, event)), None)
            # Polling can block. A stop or deadline during the read wins.
            if not ownership.active(self):
                return self._expire(request, "stopped")
            remaining = deadline - self._clock()
            if remaining <= 0 or (expires_at is not None and time.time() >= expires_at):
                return self._expire(request, "timeout")
            if answer is not None:
                payload = answer["payload"]
                if answer["topic"] == "approval.expired":
                    return self._expired_result(request_id, payload["reason"])
                return self._human_result(answer)
            if events:
                cursor = events[-1]["id"]
            self._sleep(min(self.poll_seconds, remaining))


def _truncate(summary: str) -> str:
    if len(summary) <= MAX_APPROVAL_SUMMARY_CHARS:
        return summary
    return summary[: MAX_APPROVAL_SUMMARY_CHARS - 1] + "…"
