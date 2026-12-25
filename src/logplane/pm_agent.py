"""Crash-safe project-manager reconciliation agent.

The PM derives state with the shared pure projection, then reconciles missing
effects using stable idempotency keys.
"""

import fcntl
import json
import math
import os
import stat
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional

import httpx

from logplane.client import BusClient, BusProtocolError
from logplane import pm_lock
from logplane.legacy import check_legacy_environment
from logplane.scheduling import COST_ARITHMETIC
from logplane.projection import (
    ACTIVE_TASK_STATUSES,
    DEPENDENCY_TERMINAL_STATUSES,
    PMState,
    PROJECTION_TOPICS,
    TASK_TERMINAL_STATUSES,
    TaskRecord,
    apply_event,
    dependency_terminal_event_id,
    lease_allowance_exhausted,
    retry_budget_exhausted,
)

BUS_URL = os.environ.get("LOGPLANE_URL", "http://127.0.0.1:8765")
PM_TOPICS = PROJECTION_TOPICS


@dataclass
class OrderedProjectionCursor:
    """Consume each persisted coordination event once in event-ID order."""

    state: PMState
    last_event_id: int = 0
    # The bus's own clock, as far as this consumer has seen it, and tasks whose
    # retry the bus refused as too early: each is held until that clock reaches
    # the task's retry time. Process-local planning aids, never replayed state.
    latest_event_ts: float = 0.0
    retry_holds: dict[int, float] = field(default_factory=dict)
    # When this coordinator last looked at the log, and until when it holds
    # time-based lease expiry. After it has not been looking (start-up, a
    # suspended laptop, a bus outage) an old heartbeat means "not seen", not
    # "not sent", so workers get one lease period to be heard from first.
    last_observed_at: Optional[float] = None
    lease_grace_until: float = 0.0
    reconnect_grace_until: Optional[float] = None

    def begin_lease_grace(self, now: float, lease_seconds: float) -> None:
        self.lease_grace_until = max(self.lease_grace_until, now + lease_seconds)
        self.last_observed_at = now

    def reconnected(self, now: float, lease_seconds: float) -> bool:
        """The event stream was re-established; return whether grace began.

        While it was down, heartbeats could not be read however short the
        outage. A stream that keeps dropping must not hold expiry forever, so
        a reconnect neither extends the grace an earlier reconnect began nor
        starts one within a lease period of that one ending: there is always a
        window in which a worker that really is silent gets expired. A grace
        begun at start-up or by a long gap does not count against a reconnect.
        """
        self.last_observed_at = now
        previous = self.reconnect_grace_until
        if previous is not None and now < previous + lease_seconds:
            return False
        self.reconnect_grace_until = now + lease_seconds
        self.lease_grace_until = max(self.lease_grace_until, now + lease_seconds)
        return True

    def observe(self, now: float, lease_seconds: float) -> Optional[float]:
        """Note one look at the log; return the gap if it started a grace period."""
        previous, self.last_observed_at = self.last_observed_at, now
        if previous is None:
            return None
        gap = now - previous
        if gap > max(lease_seconds, MIN_OBSERVATION_GAP_SECONDS):
            self.lease_grace_until = max(self.lease_grace_until, now + lease_seconds)
            return gap
        return None

    def consume(self, events: Iterable[dict]) -> list[tuple[dict, bool]]:
        consumed: list[tuple[dict, bool]] = []
        for event in events:
            event_id = event.get("id")
            if (
                not isinstance(event_id, int)
                or isinstance(event_id, bool)
                or event_id <= self.last_event_id
            ):
                continue
            applied = apply_event(self.state, event)
            self.last_event_id = event_id
            event_ts = event.get("ts")
            if isinstance(event_ts, (int, float)) and not isinstance(event_ts, bool):
                self.latest_event_ts = max(self.latest_event_ts, float(event_ts))
            consumed.append((event, applied))
        return consumed

    def catch_up(self, bus: BusClient) -> list[tuple[dict, bool]]:
        events = bus.query_all(
            after_id=self.last_event_id,
            topics=list(PM_TOPICS),
        )
        return self.consume(events)


# An idle coordinator is woken by the bus's keepalive every 15 seconds, so a
# longer silence than this means it was not looking, whatever the lease is.
MIN_OBSERVATION_GAP_SECONDS = 20.0
# Twice the bus's 15-second keepalive cadence: reconnect if a socket goes silent
# (e.g. a half-open loopback connection after laptop sleep).
STREAM_READ_TIMEOUT_SECONDS = 30.0


def _lock_path() -> Path:
    return pm_lock.lock_path(BUS_URL)


LOCK_PATH = _lock_path()
WORKER_LEASE_SECONDS = float(os.environ.get("LOGPLANE_WORKER_LEASE_SECONDS", "20"))
_UNSET_POLICY_DEFAULT = object()
_UNSET_AGENT_POLICY_DEFAULT = object()


def _optional_positive_env(name: str, *, integer: bool) -> Optional[float | int]:
    raw = os.environ.get(name)
    if raw is None or raw.strip().lower() in {"", "none", "null", "unbounded"}:
        return None
    try:
        value = int(raw) if integer else float(raw)
    except ValueError as exc:
        raise SystemExit(f"[pm] {name} must be positive or 'unbounded'") from exc
    if (not integer and not math.isfinite(value)) or value <= 0:
        raise SystemExit(f"[pm] {name} must be positive or 'unbounded'")
    return value


def _nonnegative_env(name: str, *, integer: bool) -> float | int:
    raw = os.environ.get(name, "0")
    try:
        value = int(raw) if integer else float(raw)
    except ValueError as exc:
        raise SystemExit(f"[pm] {name} must be non-negative") from exc
    if (not integer and not math.isfinite(value)) or value < 0:
        raise SystemExit(f"[pm] {name} must be non-negative")
    return value


def _default_workflow_max_active_assignments() -> Optional[int]:
    value = _optional_positive_env(
        "LOGPLANE_DEFAULT_WORKFLOW_MAX_ACTIVE_ASSIGNMENTS", integer=True
    )
    return int(value) if value is not None else None


DEFAULT_WORKFLOW_MAX_ACTIVE_ASSIGNMENTS = (
    _default_workflow_max_active_assignments()
)
DEFAULT_AGENT_MAX_ACTIVE_ASSIGNMENTS = _optional_positive_env(
    "LOGPLANE_DEFAULT_AGENT_MAX_ACTIVE_ASSIGNMENTS", integer=True
)
DEFAULT_WORKFLOW_MAX_TOTAL_TOKENS = _optional_positive_env(
    "LOGPLANE_DEFAULT_WORKFLOW_MAX_TOTAL_TOKENS", integer=True
)
DEFAULT_WORKFLOW_MAX_TOTAL_COST_USD = _optional_positive_env(
    "LOGPLANE_DEFAULT_WORKFLOW_MAX_TOTAL_COST_USD", integer=False
)
DEFAULT_WORKFLOW_MAX_ATTEMPTS = _optional_positive_env(
    "LOGPLANE_DEFAULT_WORKFLOW_MAX_ATTEMPTS", integer=True
)
DEFAULT_WORKFLOW_MAX_WALL_CLOCK_SECONDS = _optional_positive_env(
    "LOGPLANE_DEFAULT_WORKFLOW_MAX_WALL_CLOCK_SECONDS", integer=False
)
DEFAULT_WORKFLOW_RESERVE_TOKENS_PER_ASSIGNMENT = _nonnegative_env(
    "LOGPLANE_DEFAULT_WORKFLOW_RESERVE_TOKENS_PER_ASSIGNMENT", integer=True
)
DEFAULT_WORKFLOW_RESERVE_COST_USD_PER_ASSIGNMENT = _nonnegative_env(
    "LOGPLANE_DEFAULT_WORKFLOW_RESERVE_COST_USD_PER_ASSIGNMENT", integer=False
)
if DEFAULT_WORKFLOW_MAX_TOTAL_TOKENS is not None and not (
    0 < DEFAULT_WORKFLOW_RESERVE_TOKENS_PER_ASSIGNMENT
    <= DEFAULT_WORKFLOW_MAX_TOTAL_TOKENS
):
    raise SystemExit(
        "[pm] a finite default token budget requires a positive reservation "
        "no larger than the budget"
    )
if DEFAULT_WORKFLOW_MAX_TOTAL_COST_USD is not None and not (
    0 < DEFAULT_WORKFLOW_RESERVE_COST_USD_PER_ASSIGNMENT
    <= DEFAULT_WORKFLOW_MAX_TOTAL_COST_USD
):
    raise SystemExit(
        "[pm] a finite default cost budget requires a positive reservation "
        "no larger than the budget"
    )


@dataclass(frozen=True)
class PolicyDefaults:
    """Deployment-configured policy defaults materialized for new workflows/agents."""

    workflow_max_active_assignments: object = _UNSET_POLICY_DEFAULT
    agent_max_active_assignments: object = _UNSET_AGENT_POLICY_DEFAULT
    workflow_max_total_tokens: object = _UNSET_POLICY_DEFAULT
    workflow_max_total_cost_usd: object = _UNSET_POLICY_DEFAULT
    workflow_max_attempts: object = _UNSET_POLICY_DEFAULT
    workflow_max_wall_clock_seconds: object = _UNSET_POLICY_DEFAULT
    workflow_reserve_tokens_per_assignment: object = _UNSET_POLICY_DEFAULT
    workflow_reserve_cost_usd_per_assignment: object = _UNSET_POLICY_DEFAULT

    def as_kwargs(self) -> dict[str, object]:
        return {
            "default_workflow_max_active_assignments": self.workflow_max_active_assignments,
            "default_agent_max_active_assignments": self.agent_max_active_assignments,
            "default_workflow_max_total_tokens": self.workflow_max_total_tokens,
            "default_workflow_max_total_cost_usd": self.workflow_max_total_cost_usd,
            "default_workflow_max_attempts": self.workflow_max_attempts,
            "default_workflow_max_wall_clock_seconds": self.workflow_max_wall_clock_seconds,
            "default_workflow_reserve_tokens_per_assignment": self.workflow_reserve_tokens_per_assignment,
            "default_workflow_reserve_cost_usd_per_assignment": self.workflow_reserve_cost_usd_per_assignment,
        }


@contextmanager
def single_pm_lock():
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    if not nofollow:
        raise SystemExit("[pm] this platform cannot safely open the PM lock")
    flags |= nofollow

    fd: Optional[int] = None
    try:
        fd = os.open(LOCK_PATH, flags, 0o600)
        metadata = os.fstat(fd)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid():
            raise PermissionError("PM lock must be a regular file owned by this user")
        os.fchmod(fd, 0o600)
    except OSError as exc:
        if fd is not None:
            os.close(fd)
        raise SystemExit(f"[pm] cannot safely open PM lock: {exc}") from exc

    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise SystemExit("[pm] another PM is already running")

    # The lock protects the path, not just this open file. If the file was
    # removed or replaced between open and flock, another PM could lock the new
    # file at the same path, so require that the path still names this file.
    try:
        current = os.stat(LOCK_PATH, follow_symlinks=False)
    except FileNotFoundError:
        current = None
    if current is None or (current.st_dev, current.st_ino) != (metadata.st_dev, metadata.st_ino):
        os.close(fd)
        raise SystemExit("[pm] PM lock file was replaced while locking; start the PM again")

    try:
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, str(os.getpid()).encode())
        os.fsync(fd)
        yield
    finally:
        os.close(fd)


def _resumable_key(task: TaskRecord, caused_by: Optional[int], key: str) -> str:
    # A task pause can invalidate an in-flight decision or failure without
    # removing its key from the log. Only an effect whose cause predates the
    # resume needs a fresh key. Retrying that plan must keep the same key.
    resumed = task.resumed_event_id
    if resumed is not None and caused_by is not None and caused_by < resumed:
        return f"{key}:resumed:{resumed}"
    return key


def plan_next_emission(
    state: PMState,
    now: float,
    lease_seconds: float = WORKER_LEASE_SECONDS,
    default_workflow_max_active_assignments: object = _UNSET_POLICY_DEFAULT,
    default_agent_max_active_assignments: object = _UNSET_AGENT_POLICY_DEFAULT,
    default_workflow_max_total_tokens: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_total_cost_usd: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_attempts: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_wall_clock_seconds: object = _UNSET_POLICY_DEFAULT,
    default_workflow_reserve_tokens_per_assignment: object = _UNSET_POLICY_DEFAULT,
    default_workflow_reserve_cost_usd_per_assignment: object = _UNSET_POLICY_DEFAULT,
    *,
    skip_assignment_task_ids: frozenset[int] = frozenset(),
    hold_lease_expiry: bool = False,
) -> Optional[dict]:
    """Return the next deterministic effect needed to reconcile derived state.

    ``skip_assignment_task_ids`` names open tasks not to assign in this plan;
    ``reconcile`` uses it to hold a retry the bus's clock says is too early.
    ``hold_lease_expiry`` suppresses expiry for a stale heartbeat alone, while
    the coordinator cannot yet tell silence from not having looked; a replaced
    or unregistered worker still expires.
    """
    # A provisional reservation also affects global fairness and worker
    # capacity. Don't reconcile even lease expiry from an ambiguous history.
    state.require_resolved_budgets()
    # Collect the lowest-task-id candidate for each reconciliation priority in
    # one sorted scan of the tasks (instead of sorting and rescanning once per
    # priority). Cancellation has top precedence, so it returns immediately.
    first_supersede: Optional[TaskRecord] = None
    first_deadline: Optional[TaskRecord] = None
    first_pause: Optional[TaskRecord] = None
    first_resume: Optional[TaskRecord] = None
    first_expire: Optional[tuple[TaskRecord, str, bool]] = None
    first_dep_fail: Optional[tuple[TaskRecord, int, int, str]] = None
    first_fail: Optional[TaskRecord] = None
    first_decision: Optional[TaskRecord] = None
    collect_wf_policy = default_workflow_max_active_assignments is not _UNSET_POLICY_DEFAULT
    workflows_needing_policy: set[str] = set()
    first_task_by_workflow: dict[str, TaskRecord] = {}

    for task_id in sorted(state.tasks):
        task = state.tasks[task_id]
        status = task.status
        if (
            status == "cancellation_requested"
            and task.cancel_request_event_id is not None
        ):
            return {
                "topic": "task.cancelled",
                "payload": {
                    "task_id": task.task_id,
                    "cancel_request_event_id": task.cancel_request_event_id,
                    "reason": task.cancel_reason or "cancellation requested",
                    "last_assignment_id": (
                        task.assignment_id
                        if task.assignment_id is not None
                        else task.last_assignment_id
                    ),
                    "attempts": task.attempt,
                },
                "caused_by": task.cancel_request_event_id,
                "idempotency_key": (
                    f"cancelled:task:{task.task_id}:"
                    f"request:{task.cancel_request_event_id}"
                ),
            }
        if (
            first_supersede is None
            and status == "supersession_requested"
            and task.supersession_request_event_id is not None
            and task.superseded_by_task_id is not None
        ):
            first_supersede = task
        if (
            first_deadline is None
            and status not in TASK_TERMINAL_STATUSES
            and status not in {"cancellation_requested", "supersession_requested"}
            and task.deadline_at is not None
            and now >= task.deadline_at
        ):
            first_deadline = task
        if (
            first_pause is None
            and status == "pause_requested"
            and task.pause_request_event_id is not None
        ):
            first_pause = task
        if (
            first_resume is None
            and status == "resume_requested"
            and task.resume_request_event_id is not None
        ):
            first_resume = task

        if collect_wf_policy and task.correlation_id is not None:
            earliest = first_task_by_workflow.get(task.correlation_id)
            if earliest is None or (task.created_event_id or task.task_id) < (
                earliest.created_event_id or earliest.task_id
            ):
                first_task_by_workflow[task.correlation_id] = task
            if (
                task.ownership_owner == "agent-bus"
                and status not in TASK_TERMINAL_STATUSES
            ):
                control = state.workflow_control(task.correlation_id)
                if control is None or control.policy_event_id is None:
                    workflows_needing_policy.add(task.correlation_id)

        if state.workflow_is_paused(task.correlation_id):
            continue

        if (
            first_expire is None
            and status in ACTIVE_TASK_STATUSES
            and task.assignment_id is not None
        ):
            worker = state.workers.get(task.assignee or "")
            # An assignment can be recorded after the process it names has said
            # it is stopping, has stopped, or has been replaced: the coordinator
            # chose it before reading that. Such a process takes no new work, so
            # an attempt like that which never started could never have run, and
            # is handed back without charge however it then ends. This is decided
            # here, on the expiry, and not by refusing the assignment in the
            # reducer: earlier releases recorded such assignments as owned and
            # charged for them, and that history has to replay as it was written.
            # An attempt that was deliverable and never started is different: the
            # worker may have died taking it on, so it is charged like any other.
            undeliverable = task.assignment_undeliverable and status == "assigned"
            if task.assignee_stop_requested is not None:
                # The process holding it said it had stopped, so there is nothing
                # to wait for and no outage to allow for: hold_lease_expiry does
                # not apply. Checked first, and from the task: by now the name may
                # have registered again, which is not the worker being lost.
                first_expire = (
                    task,
                    "worker stopped",
                    task.assignee_stop_requested or undeliverable,
                )
            elif worker is None:
                first_expire = (task, "worker is no longer registered", undeliverable)
            elif worker.instance_id != task.worker_instance_id:
                first_expire = (task, "worker process was replaced", undeliverable)
            elif now - worker.last_seen > lease_seconds and not hold_lease_expiry:
                first_expire = (task, "worker lease expired", undeliverable)

        if status == "open":
            if first_dep_fail is None and task.assignment_id is None:
                for dependency_task_id in task.depends_on:
                    dependency = state.tasks[dependency_task_id]
                    if dependency.status not in DEPENDENCY_TERMINAL_STATUSES:
                        continue
                    dependency_event_id = dependency_terminal_event_id(dependency)
                    if dependency_event_id is None:
                        continue
                    first_dep_fail = (
                        task,
                        dependency_task_id,
                        dependency_event_id,
                        dependency.status,
                    )
                    break
            if (
                first_fail is None
                and task.last_failure_event_id is not None
                and (task.permanent_failure_pending or retry_budget_exhausted(task))
            ):
                first_fail = task
        elif first_decision is None and status == "blocked" and not task.decision_needed:
            first_decision = task

    if first_supersede is not None:
        task = first_supersede
        return {
            "topic": "task.superseded",
            "payload": {
                "task_id": task.task_id,
                "replacement_task_id": task.superseded_by_task_id,
                "replacement_created_event_id": task.supersession_request_event_id,
                "reason": task.supersession_reason or "task intent was replaced",
                "last_assignment_id": (
                    task.assignment_id
                    if task.assignment_id is not None
                    else task.last_assignment_id
                ),
                "attempts": task.attempt,
            },
            "caused_by": task.supersession_request_event_id,
            "idempotency_key": (
                f"superseded:task:{task.task_id}:"
                f"replacement:{task.superseded_by_task_id}"
            ),
        }

    if first_deadline is not None:
        task = first_deadline
        return {
            "topic": "task.deadline_exceeded",
            "payload": {
                "task_id": task.task_id,
                "deadline_at": task.deadline_at,
                "last_assignment_id": (
                    task.assignment_id
                    if task.assignment_id is not None
                    else task.last_assignment_id
                ),
                "attempts": task.attempt,
            },
            "caused_by": task.created_event_id,
            "idempotency_key": (
                f"deadline-exceeded:task:{task.task_id}:"
                f"created:{task.created_event_id}"
            ),
        }

    if first_pause is not None:
        task = first_pause
        return {
            "topic": "task.paused",
            "payload": {
                "task_id": task.task_id,
                "pause_request_event_id": task.pause_request_event_id,
                "reason": task.pause_reason or "pause requested",
                "last_assignment_id": (
                    task.assignment_id
                    if task.assignment_id is not None
                    else task.last_assignment_id
                ),
                "attempts": task.attempt,
                "resume_status": task.paused_from_status,
            },
            "caused_by": task.pause_request_event_id,
            "idempotency_key": (
                f"paused:task:{task.task_id}:request:{task.pause_request_event_id}"
            ),
        }

    if first_resume is not None:
        task = first_resume
        return {
            "topic": "task.resumed",
            "payload": {
                "task_id": task.task_id,
                "resume_request_event_id": task.resume_request_event_id,
                "reason": task.resume_reason or "resume requested",
                "resume_status": task.paused_from_status,
            },
            "caused_by": task.resume_request_event_id,
            "idempotency_key": (
                f"resumed:task:{task.task_id}:request:{task.resume_request_event_id}"
            ),
        }

    for correlation_id in sorted(state.workflows):
        control = state.workflows[correlation_id]
        if control.status == "pause_requested" and control.pause_request_event_id is not None:
            interrupted = [
                {"task_id": task_id, "assignment_id": assignment_id}
                for task_id, assignment_id in control.pause_assignment_snapshot
            ]
            return {
                "topic": "workflow.paused",
                "payload": {
                    "pause_request_event_id": control.pause_request_event_id,
                    "reason": control.pause_reason or "workflow pause requested",
                    "interrupted_assignments": interrupted,
                },
                "caused_by": control.pause_request_event_id,
                "correlation_id": correlation_id,
                "idempotency_key": (
                    f"paused:workflow:{correlation_id}:"
                    f"request:{control.pause_request_event_id}"
                ),
            }
        if control.status == "resume_requested" and control.resume_request_event_id is not None:
            return {
                "topic": "workflow.resumed",
                "payload": {
                    "resume_request_event_id": control.resume_request_event_id,
                    "reason": control.resume_reason or "workflow resume requested",
                },
                "caused_by": control.resume_request_event_id,
                "correlation_id": correlation_id,
                "idempotency_key": (
                    f"resumed:workflow:{correlation_id}:"
                    f"request:{control.resume_request_event_id}"
                ),
            }

    if first_expire is not None:
        task, reason, released = first_expire
        return {
            "topic": "task.assignment_expired",
            "payload": {
                "task_id": task.task_id,
                "assignment_id": task.assignment_id,
                "assignee": task.assignee,
                "worker_instance_id": task.worker_instance_id,
                "reason": reason,
                **({"released": True} if released else {}),
            },
            "caused_by": task.assignment_event_id,
            "idempotency_key": f"expire:{task.assignment_id}",
        }

    if first_dep_fail is not None:
        task, dependency_task_id, dependency_event_id, dependency_status = first_dep_fail
        return {
            "topic": "task.dependency_failed",
            "payload": {
                "task_id": task.task_id,
                "dependency_task_id": dependency_task_id,
                "dependency_event_id": dependency_event_id,
                "reason": (
                    f"dependency task {dependency_task_id} ended in "
                    f"{dependency_status}"
                ),
            },
            "caused_by": dependency_event_id,
            "idempotency_key": _resumable_key(
                task,
                dependency_event_id,
                f"dependency-failed:task:{task.task_id}:"
                f"dependency:{dependency_task_id}:event:{dependency_event_id}",
            ),
        }

    if first_fail is not None:
        task = first_fail
        if task.permanent_failure_pending:
            reason_code = task.last_failure_code or "permanent_attempt_failure"
            reason = (
                task.last_failure_reason
                or "worker reported a permanent failure"
            )
        elif task.retry_grant is not None:
            reason_code = "retry_budget_exhausted"
            reason = (
                f"the {task.retry_grant} further attempt(s) granted by the last "
                "retry request ended without completing"
            )
        elif lease_allowance_exhausted(task):
            reason_code = "lease_expiry_limit_exhausted"
            reason = (
                f"the task lost its worker {task.lease_expiries} times; its lease "
                f"policy allows {task.max_lease_expiries}"
            )
        else:
            reason_code = "retry_budget_exhausted"
            reason = (
                f"retry budget exhausted after {task.retryable_failures} "
                "retryable failures"
            )
        return {
            "topic": "task.failed",
            "payload": {
                "task_id": task.task_id,
                "reason_code": reason_code,
                "reason": reason,
                "last_assignment_id": task.last_assignment_id,
                "attempts": task.attempt,
                "retryable_failures": task.retryable_failures,
                "max_retries": task.max_retries,
            },
            "caused_by": task.last_failure_event_id,
            "idempotency_key": _resumable_key(
                task,
                task.last_failure_event_id,
                f"failed:task:{task.task_id}:failure:{task.last_failure_event_id}",
            ),
        }

    if first_decision is not None:
        task = first_decision
        return {
            "topic": "decision.needed",
            "payload": {
                "task_id": task.task_id,
                "assignment_id": task.assignment_id,
                "decision_id": task.decision_id,
                "reason": task.block_reason or "worker requires human input",
            },
            "caused_by": task.block_event_id,
            "idempotency_key": _resumable_key(
                task, task.block_event_id, f"decision-needed:{task.assignment_id}",
            ),
        }

    if collect_wf_policy:
        policy_candidates = {
            correlation_id: first_task_by_workflow[correlation_id]
            for correlation_id in workflows_needing_policy
        }
        if policy_candidates:
            correlation_id, earliest_task = min(
                policy_candidates.items(),
                key=lambda item: (
                    item[1].created_event_id or item[1].task_id,
                    item[0],
                ),
            )
            limit = default_workflow_max_active_assignments
            if limit is not None and (
                not isinstance(limit, int)
                or isinstance(limit, bool)
                or limit <= 0
            ):
                raise ValueError(
                    "default workflow max active assignments must be null or positive"
                )
            return {
                "topic": "workflow.policy_set",
                "payload": {
                    "source": "default",
                    "reason": "materialized deployment default",
                    "max_active_assignments": limit,
                    **(
                        {"max_total_tokens": default_workflow_max_total_tokens}
                        if default_workflow_max_total_tokens
                        is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                    **(
                        {
                            "max_total_cost_usd": (
                                default_workflow_max_total_cost_usd
                            )
                        }
                        if default_workflow_max_total_cost_usd
                        is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                    **(
                        {"max_attempts": default_workflow_max_attempts}
                        if default_workflow_max_attempts is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                    **(
                        {
                            "max_wall_clock_seconds": (
                                default_workflow_max_wall_clock_seconds
                            )
                        }
                        if default_workflow_max_wall_clock_seconds
                        is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                    **(
                        {
                            "reserve_tokens_per_assignment": (
                                default_workflow_reserve_tokens_per_assignment
                            )
                        }
                        if default_workflow_reserve_tokens_per_assignment
                        is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                    **(
                        {
                            "reserve_cost_usd_per_assignment": (
                                default_workflow_reserve_cost_usd_per_assignment
                            )
                        }
                        if default_workflow_reserve_cost_usd_per_assignment
                        is not _UNSET_POLICY_DEFAULT
                        else {}
                    ),
                },
                "caused_by": earliest_task.created_event_id,
                "correlation_id": correlation_id,
                "idempotency_key": (
                    f"policy-default:workflow:{correlation_id}:"
                    f"task:{earliest_task.task_id}:created:{earliest_task.created_event_id}"
                ),
            }

    if default_agent_max_active_assignments is not _UNSET_AGENT_POLICY_DEFAULT:
        workers_needing_policy = [
            worker
            for worker in state.workers.values()
            if state.agent_policy(worker.name) is None
        ]
        if workers_needing_policy:
            worker = min(
                workers_needing_policy,
                key=lambda item: (item.registered_event_id, item.name),
            )
            limit = default_agent_max_active_assignments
            if limit is not None and (
                not isinstance(limit, int)
                or isinstance(limit, bool)
                or limit <= 0
            ):
                raise ValueError(
                    "default agent max active assignments must be null or positive"
                )
            return {
                "topic": "agent.policy_set",
                "payload": {
                    "agent_name": worker.name,
                    "source": "default",
                    "reason": "materialized deployment default",
                    "max_active_assignments": limit,
                },
                "caused_by": worker.registered_event_id,
                "idempotency_key": (
                    f"policy-default:agent:{worker.name}:"
                    f"registered:{worker.registered_event_id}"
                ),
            }

    assignment_candidate = state.next_assignment_candidate(
        now, lease_seconds, skip_assignment_task_ids
    )
    if assignment_candidate is not None:
        task, worker = assignment_candidate
        attempt = task.last_assignment_attempt + 1
        assignment_id = f"task:{task.task_id}:attempt:{attempt}"
        control = state.workflow_control(task.correlation_id)
        reservation: dict[str, object] = {}
        if control is not None and control.policy_event_id is not None:
            reservation = {
                "workflow_policy_event_id": control.policy_event_id,
                "budget_reservation": {
                    "policy_event_id": control.policy_event_id,
                    "tokens": control.reserve_tokens_per_assignment,
                    "cost_usd": control.reserve_cost_usd_per_assignment,
                },
            }
            if control.max_total_cost_usd is not None:
                reservation["cost_arithmetic"] = COST_ARITHMETIC
        return {
            "topic": "task.assigned",
            "payload": {
                "task_id": task.task_id,
                "assignment_id": assignment_id,
                "attempt": attempt,
                "assignee": worker.name,
                "worker_instance_id": worker.instance_id,
                "title": task.title,
                "goal": task.title,
                "context": task.context,
                "decisions": json.loads(json.dumps(task.decisions)),
                "dependency_refs": [
                    {
                        "task_id": dependency_task_id,
                        "completion_event_id": state.tasks[
                            dependency_task_id
                        ].completion_event_id,
                    }
                    for dependency_task_id in task.depends_on
                ],
                "required_capabilities": sorted(task.required_capabilities),
                "retry_policy": {"max_retries": task.max_retries},
                "retryable_failures": task.retryable_failures,
                "fairness": {
                    "policy": "workflow_round_robin_v1",
                    "previous_assignment_event_id": (
                        state.last_scheduling_assignment_event_id
                    ),
                },
                **(
                    {
                        "agent_policy_event_id": state.agent_policy(
                            worker.name
                        ).policy_event_id
                    }
                    if state.agent_policy(worker.name) is not None
                    else {}
                ),
                **reservation,
                **(
                    {"deadline_at": task.deadline_at}
                    if task.deadline_at is not None
                    else {}
                ),
                "ownership": {
                    "mode": task.ownership_mode,
                    "owner": task.ownership_owner,
                },
                **(
                    {"external_origin": task.external_origin}
                    if task.external_origin is not None
                    else {}
                ),
            },
            "caused_by": (
                max(
                    state.tasks[dependency_task_id].completion_event_id
                    for dependency_task_id in task.depends_on
                )
                if task.depends_on and task.attempt == 0
                else task.open_event_id
            ),
            "idempotency_key": f"assign:{assignment_id}",
        }
    return None


def _note_observation(
    cursor: OrderedProjectionCursor, at: float, lease_seconds: float
) -> None:
    gap = cursor.observe(at, lease_seconds)
    if gap is not None:
        print(
            f"[pm] was not watching the log for {gap:.0f}s; giving workers "
            f"{lease_seconds:g}s to be heard from before expiring leases",
            flush=True,
        )


def _held_retries(
    state: PMState, holds: dict[int, float], bus_time: float
) -> frozenset[int]:
    """Tasks still held for a retry time the bus's clock has not reached."""
    for task_id, until in list(holds.items()):
        task = state.tasks.get(task_id)
        if task is None or task.retry_not_before != until or bus_time >= until:
            del holds[task_id]
    return frozenset(holds)


def reconcile(
    state: PMState,
    bus: BusClient,
    *,
    now: Optional[float] = None,
    lease_seconds: float = WORKER_LEASE_SECONDS,
    clock: Callable[[], float] = time.time,
    cursor: Optional[OrderedProjectionCursor] = None,
    default_workflow_max_active_assignments: object = _UNSET_POLICY_DEFAULT,
    default_agent_max_active_assignments: object = _UNSET_AGENT_POLICY_DEFAULT,
    default_workflow_max_total_tokens: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_total_cost_usd: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_attempts: object = _UNSET_POLICY_DEFAULT,
    default_workflow_max_wall_clock_seconds: object = _UNSET_POLICY_DEFAULT,
    default_workflow_reserve_tokens_per_assignment: object = _UNSET_POLICY_DEFAULT,
    default_workflow_reserve_cost_usd_per_assignment: object = _UNSET_POLICY_DEFAULT,
) -> list[dict]:
    """Publish effects until stable, consuming persisted order when available."""
    emitted: list[dict] = []
    retry_holds = cursor.retry_holds if cursor is not None else {}
    bus_time = cursor.latest_event_ts if cursor is not None else 0.0
    for _ in range(10_000):
        current_time = now if now is not None else clock()
        if cursor is not None:
            # On every reading of the clock, not once per pass: the machine
            # can be suspended between two steps of the same pass.
            _note_observation(cursor, current_time, lease_seconds)
            bus_time = max(bus_time, cursor.latest_event_ts)
        planned = plan_next_emission(
            state,
            current_time,
            lease_seconds,
            default_workflow_max_active_assignments,
            default_agent_max_active_assignments,
            default_workflow_max_total_tokens,
            default_workflow_max_total_cost_usd,
            default_workflow_max_attempts,
            default_workflow_max_wall_clock_seconds,
            default_workflow_reserve_tokens_per_assignment,
            default_workflow_reserve_cost_usd_per_assignment,
            skip_assignment_task_ids=_held_retries(state, retry_holds, bus_time),
            hold_lease_expiry=(
                cursor is not None and current_time < cursor.lease_grace_until
            ),
        )
        if planned is None:
            return emitted
        if (
            cursor is not None
            and planned["topic"] == "task.assignment_expired"
            and planned["payload"].get("reason") == "worker lease expired"
        ):
            # The PM applies events one at a time. When it falls behind the
            # log (a busy host, a burst of events), a heartbeat the worker
            # already sent may still be unread, and expiring now would retry
            # work a live worker is still doing. Read to the head of the log
            # and plan again; expire only if the lease is still stale.
            if cursor.catch_up(bus):
                continue
            # That read takes time too. If the machine was suspended during
            # it, the plan was made before a gap in which no heartbeat could
            # be seen: drop it and plan again under the grace the gap starts.
            if now is None:
                after_read = clock()
                _note_observation(cursor, after_read, lease_seconds)
                if after_read < cursor.lease_grace_until:
                    continue
        publish_options = {
            "caused_by": planned.get("caused_by"),
            "idempotency_key": planned["idempotency_key"],
        }
        if "correlation_id" in planned:
            publish_options["correlation_id"] = planned["correlation_id"]
        sent = bus.publish(
            planned["topic"],
            planned["payload"],
            **publish_options,
        )
        if cursor is None:
            if not apply_event(state, sent):
                raise RuntimeError(
                    f"PM emitted {sent.get('topic')}#{sent.get('id')} but could not apply it"
                )
            applied = True
        else:
            consumed = cursor.catch_up(bus)
            sent_id = sent.get("id")
            if not isinstance(sent_id, int) or cursor.last_event_id < sent_id:
                raise RuntimeError(
                    f"PM could not catch up through emitted event #{sent_id}"
                )
            applied = any(
                event.get("id") == sent_id and event_applied
                for event, event_applied in consumed
            )
        emitted.append(sent)
        sent_ts = sent.get("ts")
        if isinstance(sent_ts, (int, float)) and not isinstance(sent_ts, bool):
            bus_time = max(bus_time, float(sent_ts))
            if planned["topic"] == "task.assigned":
                task = state.tasks.get(planned["payload"]["task_id"])
                if (
                    task is not None
                    and task.retry_not_before is not None
                    and task.assignment_id != planned["payload"]["assignment_id"]
                    and sent_ts < task.retry_not_before
                ):
                    # This clock said the retry delay had passed; the bus's
                    # clock, which decides, said it had not. Planning the same
                    # task again now would only repeat the refusal.
                    retry_holds[task.task_id] = task.retry_not_before
                    print(
                        f"[pm] task {task.task_id} retry was early by the bus clock; "
                        "holding it until the bus reaches its retry time",
                        flush=True,
                    )
        print(
            (
                f"[pm] reconciled -> {sent['topic']}#{sent['id']} {sent['payload']}"
                if applied
                else f"[pm] stale plan -> {sent['topic']}#{sent['id']}"
            ),
            flush=True,
        )
    raise RuntimeError("reconciliation did not converge")


def initial_cursor(bus: BusClient, snapshot_path: Optional[Path] = None) -> OrderedProjectionCursor:
    if snapshot_path is None:
        cursor = OrderedProjectionCursor(PMState())
        cursor.consume(bus.query_all(after_id=0, topics=list(PM_TOPICS)))
        return cursor
    import sqlite3
    from logplane.projection_store import event_anchor, load_projection, save_projection

    try:
        result = load_projection(snapshot_path)
    except sqlite3.Error as exc:
        raise ValueError("could not replay the local snapshot database; start the upgraded bus "
                         "with the same --config, or omit --snapshot") from exc
    if bus.database_identity() != result.database_id:
        raise ValueError("local snapshot database does not match the HTTP bus; check --config")
    if result.last_event_id and event_anchor(bus.get_event(result.last_event_id)) != result.anchor:
        raise ValueError("local snapshot event anchor does not match the HTTP bus; check --config")
    # Refresh only from this pinned replay, before reconcile mutates the state.
    # A cache write failure must not prevent a successfully replayed PM starting.
    try:
        saved = save_projection(snapshot_path, result)
        if not saved:
            print("[pm] snapshot too large; using replayed state without saving", flush=True)
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"[pm] snapshot not saved: {exc}", flush=True)
    print(f"[pm] {result.cache_note}; replayed {result.replayed_events} coordination events", flush=True)
    return OrderedProjectionCursor(result.state, result.last_event_id)


def _follow(bus: BusClient, cursor: OrderedProjectionCursor, policy_defaults: dict) -> None:
    """Reconcile after replay, on events and on keepalives without blocking on backoff."""
    retry_at = None
    delay = 1.0

    def recovered() -> None:
        if cursor.reconnected(time.time(), WORKER_LEASE_SECONDS):
            print(
                "[pm] reconnected to the bus; giving workers "
                f"{WORKER_LEASE_SECONDS:g}s to be heard from before expiring leases",
                flush=True,
            )

    def tick() -> None:
        nonlocal retry_at, delay
        if retry_at is not None and time.monotonic() < retry_at:
            return
        try:
            if retry_at is not None:
                # A timed-out write may already be durable. Never resend a
                # cached plan or expire a worker on our pre-outage view.
                cursor.catch_up(bus)
                recovered()
            reconcile(cursor.state, bus, cursor=cursor, clock=time.time, **policy_defaults)
        except httpx.HTTPError as exc:
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
            if not (isinstance(exc, (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError))
                    or status in (408, 429) or (status is not None and 500 <= status < 600)):
                # subscribe() catches HTTP errors from its keepalive callback.
                # A rejected PM write is not a reason to reconnect the SSE stream.
                raise BusProtocolError(f"reconciliation failed: {type(exc).__name__} {status or ''}") from exc
            retry_at = time.monotonic() + delay
            print(f"[pm] reconciliation deferred ({type(exc).__name__}); "
                  f"catching up on the next event or keepalive after {delay:g}s", flush=True)
            delay = min(delay * 2, 8.0)
        else:
            retry_at = None
            delay = 1.0

    tick()
    for event in bus.subscribe(
        from_id=cursor.last_event_id,
        topics=list(PM_TOPICS),
        on_reconnect=recovered,
        on_idle=tick,
        stream_timeout=STREAM_READ_TIMEOUT_SECONDS,
    ):
        # Keep consuming the ordered stream during a failed side request.
        cursor.consume([event])
        tick()


def main(snapshot_path: Optional[Path] = None):
    check_legacy_environment()
    with single_pm_lock():
        bus = BusClient(BUS_URL, actor="pm")
        try:
            cursor = initial_cursor(bus, snapshot_path)
            print(f"[pm] replayed log up to #{cursor.last_event_id}, then reconciling...", flush=True)
            # Heartbeats sent while no coordinator was running are not in the log's
            # recent past; do not read that silence as dead workers.
            cursor.begin_lease_grace(time.time(), WORKER_LEASE_SECONDS)

            policy_defaults = PolicyDefaults(
                workflow_max_active_assignments=DEFAULT_WORKFLOW_MAX_ACTIVE_ASSIGNMENTS,
                agent_max_active_assignments=DEFAULT_AGENT_MAX_ACTIVE_ASSIGNMENTS,
                workflow_max_total_tokens=DEFAULT_WORKFLOW_MAX_TOTAL_TOKENS,
                workflow_max_total_cost_usd=DEFAULT_WORKFLOW_MAX_TOTAL_COST_USD,
                workflow_max_attempts=DEFAULT_WORKFLOW_MAX_ATTEMPTS,
                workflow_max_wall_clock_seconds=DEFAULT_WORKFLOW_MAX_WALL_CLOCK_SECONDS,
                workflow_reserve_tokens_per_assignment=DEFAULT_WORKFLOW_RESERVE_TOKENS_PER_ASSIGNMENT,
                workflow_reserve_cost_usd_per_assignment=DEFAULT_WORKFLOW_RESERVE_COST_USD_PER_ASSIGNMENT,
            ).as_kwargs()

            _follow(bus, cursor, policy_defaults)
        finally:
            close = getattr(bus, "close", None)
            if callable(close):
                close()


if __name__ == "__main__":
    sys.exit(main())
