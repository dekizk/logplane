"""
logplane: an append-only event bus for local multi-agent orchestration.

Events are immutable SQLite rows. Consumers rebuild state by replaying the log,
then follow the same ordered stream over SSE. Versioned contracts protect known
orchestration events while unknown topics remain available to extensions.

Run: logplane serve (or: python -m uvicorn logplane.bus:app --port 8765)
"""

import asyncio
import contextlib
import json
import os
import secrets
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

# The validator and its exception stay importable from logplane.bus, which is
# where callers found them before validation moved to its own module.
from logplane.event_validation import (
    CURRENT_SCHEMA_VERSION,
    MAX_CORRELATION_ID_LENGTH,
    ArtifactSizeConflict,
    EventValidationError,
    IdempotencyConflict,
    StaleApprovalRules,
    _is_nonnegative_int,
    _is_nonnegative_number as _is_nonnegative_number,
    _is_positive_int,
    _validate_correlation_id,
    validate_event,
)

from logplane.approvals import (
    ApprovalHistory, ApprovalRules, approval_deadline, current_owner, latest_rules, rule_claim_matches,
)
from logplane.artifacts import ArtifactError, collect_artifact_refs, iter_artifact_refs
from logplane.legacy import check_legacy_environment
from logplane.projection import PROJECTION_TOPICS
from logplane.scheduling import DEFAULT_TASK_PRIORITY
from logplane.telemetry import model_cost_usd
from logplane.version import VERSION

DB_PATH = Path(os.environ.get("LOGPLANE_DB_PATH", Path.cwd() / "events.db"))
_MODEL_TERMINALS = ("telemetry.model.completed", "telemetry.model.failed")


def _read_default_max_retries() -> int:
    raw_value = os.environ.get("LOGPLANE_MAX_RETRIES", "2")
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise RuntimeError(
            "LOGPLANE_MAX_RETRIES must be a non-negative integer"
        ) from exc
    if value < 0:
        raise RuntimeError("LOGPLANE_MAX_RETRIES must be a non-negative integer")
    return value


DEFAULT_MAX_RETRIES = _read_default_max_retries()


def _read_default_max_lease_expiries() -> int:
    raw_value = os.environ.get("LOGPLANE_MAX_LEASE_EXPIRIES", "3")
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise RuntimeError(
            "LOGPLANE_MAX_LEASE_EXPIRIES must be a non-negative integer"
        ) from exc
    if value < 0:
        raise RuntimeError("LOGPLANE_MAX_LEASE_EXPIRIES must be a non-negative integer")
    return value


DEFAULT_MAX_LEASE_EXPIRIES = _read_default_max_lease_expiries()

# Refuse to start with pre-0.13 AGENT_BUS_* settings: an ignored
# AGENT_BUS_TOKEN would otherwise leave the bus unauthenticated.
check_legacy_environment()

# Optional perimeter auth: when LOGPLANE_TOKEN is set, every data route
# requires "Authorization: Bearer <token>". Actor strings are still
# self-reported — this authenticates clients, not identities.
def _read_api_token() -> Optional[str]:
    value = os.environ.get("LOGPLANE_TOKEN")
    if value is not None and not value.strip():
        # An empty value usually means an unexpanded variable or a typo. Treating
        # it as "no auth" would silently start an unauthenticated bus.
        raise RuntimeError(
            "LOGPLANE_TOKEN is set but empty; set a token, or unset it to run "
            "without authentication"
        )
    return value


API_TOKEN = _read_api_token()


async def require_token(request: Request) -> None:
    if not API_TOKEN:
        return
    # Compare bytes: compare_digest rejects non-ASCII str with TypeError, which
    # would turn a bad header into a 500. Starlette decodes headers as latin-1,
    # so encoding back to latin-1 recovers the bytes the client sent.
    supplied = request.headers.get("authorization", "").encode("latin-1", "replace")
    expected = f"Bearer {API_TOKEN}".encode("utf-8")
    if not secrets.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="invalid or missing bearer token")

def _validate_query_correlation_id(correlation_id: Optional[str]) -> None:
    try:
        _validate_correlation_id(correlation_id)
    except EventValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


# ---------------------------------------------------------------- storage


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


@contextlib.contextmanager
def db():
    """Connection that both commits the transaction AND closes the handle.

    sqlite3's own `with conn:` only commits/rolls back — it does NOT close,
    so using `with _connect() as conn:` alone would leak a connection (and
    keep the WAL/-shm files open) on every call.
    """
    conn = _connect()
    try:
        with conn:  # transaction scope (commit/rollback)
            yield conn
    finally:
        conn.close()  # lifetime scope


def init_db() -> None:
    with db() as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        # Serialize schema/backfill work with publishers; no partially built
        # identity projection may become visible after a crash or concurrent init.
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("CREATE TABLE IF NOT EXISTS bus_metadata (name TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT OR IGNORE INTO bus_metadata VALUES ('database_id',?)", (uuid.uuid4().hex,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                ts        REAL    NOT NULL,
                topic     TEXT    NOT NULL,
                actor     TEXT    NOT NULL,
                schema_version INTEGER NOT NULL DEFAULT 1,
                idempotency_key TEXT,
                caused_by INTEGER,
                correlation_id TEXT,
                producer  TEXT,
                payload   TEXT    NOT NULL
            )
            """
        )
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(events)")}
        if "idempotency_key" not in columns:
            conn.execute("ALTER TABLE events ADD COLUMN idempotency_key TEXT")
        if "schema_version" not in columns:
            conn.execute(
                "ALTER TABLE events ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1"
            )
        if "correlation_id" not in columns:
            conn.execute("ALTER TABLE events ADD COLUMN correlation_id TEXT")
        if "producer" not in columns:
            conn.execute("ALTER TABLE events ADD COLUMN producer TEXT")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS counters (
                name  TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_events_topic ON events(topic)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_events_topic_id ON events(topic, id)")
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_identity'"
        ).fetchone()
        _create_task_identity(conn)
        if exists is None:
            _backfill_task_identity(conn)
        _advance_task_counter(conn)
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_events_correlation_id
            ON events(correlation_id, id)
            """
        )
        conn.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_events_actor_idempotency
            ON events(actor, idempotency_key)
            WHERE idempotency_key IS NOT NULL
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_usage_parent ON events(caused_by) "
            "WHERE topic = 'workflow.usage_recorded'"
        )
        _init_artifact_sizes(conn)
        _repair_model_usage(conn)
        # This is a rebuildable uniqueness projection over immutable adoption
        # events. Unlike ordinary idempotency keys, an external origin is
        # process/actor independent: two misconfigured bridge actor names must
        # not be able to create two orchestration owners for the same work.
        origin_claims_exist = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='external_origin_claims'"
        ).fetchone()
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS external_origin_claims (
                system   TEXT NOT NULL,
                task_ref TEXT NOT NULL,
                event_id INTEGER,
                PRIMARY KEY (system, task_ref)
            )
            """
        )
        if origin_claims_exist is None:
            for row in conn.execute(
                """
                SELECT id, payload FROM events
                WHERE topic IN ('task.created', 'integration.task_observed')
                ORDER BY id
                """
            ):
                try:
                    origin = json.loads(row["payload"]).get("external_origin")
                except (json.JSONDecodeError, TypeError, AttributeError):
                    continue
                if not isinstance(origin, dict):
                    continue
                system = origin.get("system")
                task_ref = origin.get("task_ref")
                if isinstance(system, str) and isinstance(task_ref, str):
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO external_origin_claims
                            (system, task_ref, event_id)
                        VALUES (?, ?, ?)
                        """,
                        (system, task_ref, row["id"]),
                    )
        # One immutable task can name at most one direct replacement. This
        # rebuildable uniqueness projection makes that invariant atomic across
        # actors and concurrent publishers; later changes supersede the
        # replacement task rather than branching the old intent.
        supersession_claims_exist = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_supersession_claims'"
        ).fetchone()
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS task_supersession_claims (
                task_id  INTEGER PRIMARY KEY,
                event_id INTEGER
            )
            """
        )
        if supersession_claims_exist is None:
            for row in conn.execute(
                "SELECT id, payload FROM events WHERE topic = 'task.created' ORDER BY id"
            ):
                try:
                    supersedes_task_id = json.loads(row["payload"]).get(
                        "supersedes_task_id"
                    )
                except (json.JSONDecodeError, TypeError, AttributeError):
                    continue
                if _is_positive_int(supersedes_task_id):
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO task_supersession_claims
                            (task_id, event_id)
                        VALUES (?, ?)
                        """,
                        (supersedes_task_id, row["id"]),
                    )


def _claim_artifact_size(conn: sqlite3.Connection, ref: dict[str, object], event_id: int) -> None:
    """Both append and backfill hold BEGIN IMMEDIATE through this check and insert."""
    digest, size = ref["sha256"], ref["size_bytes"]
    first = conn.execute(
        "SELECT size_bytes, first_event_id FROM artifact_sizes WHERE sha256=?", (digest,)
    ).fetchone()
    if first is None:
        conn.execute(
            "INSERT INTO artifact_sizes(sha256, size_bytes, first_event_id) VALUES (?,?,?)",
            (digest, size, event_id),
        )
    elif first["size_bytes"] != size:
        raise ArtifactSizeConflict(
            f"conflicting sizes for artifact {digest}: event #{first['first_event_id']} "
            f"declared {first['size_bytes']} bytes, got {size}"
        )


def _init_artifact_sizes(conn: sqlite3.Connection) -> None:
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='artifact_sizes'"
    ).fetchone() is not None:
        return
    conn.execute(
        "CREATE TABLE artifact_sizes (sha256 TEXT PRIMARY KEY, size_bytes INTEGER NOT NULL, "
        "first_event_id INTEGER NOT NULL) WITHOUT ROWID"
    )
    # Old writers did not maintain this index. Preserve unreadable legacy
    # rows for the strict recovery audit; never guess between two valid sizes.
    for row in conn.execute("SELECT id, payload FROM events ORDER BY id"):
        try:
            payload = json.loads(row["payload"])
        except (ValueError, TypeError, RecursionError):
            continue
        if not isinstance(payload, dict):
            continue
        try:
            for ref in iter_artifact_refs(payload, skip_malformed=True):
                _claim_artifact_size(conn, ref, row["id"])
        except ArtifactSizeConflict as exc:
            raise EventValidationError(
                f"cannot index artifacts at event #{row['id']}: {exc}"
            ) from exc


def _create_task_identity(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS task_identity ("
        "task_id INTEGER PRIMARY KEY, created_event_id INTEGER NOT NULL UNIQUE)"
    )


def _backfill_task_identity(conn: sqlite3.Connection) -> None:
    # First valid creation wins, matching historical task identity semantics.
    # This O(task history) scan is reserved for migration/explicit recovery.
    for row in conn.execute(
        "SELECT id, payload FROM events WHERE topic='task.created' ORDER BY id"
    ):
        try:
            payload = json.loads(row["payload"])
        except (json.JSONDecodeError, TypeError):
            continue
        task_id = payload.get("task_id") if isinstance(payload, dict) else None
        if _is_positive_int(task_id):
            conn.execute(
                "INSERT OR IGNORE INTO task_identity VALUES (?, ?)",
                (task_id, row["id"]),
            )


def _advance_task_counter(conn: sqlite3.Connection) -> None:
    conn.execute(
        "INSERT INTO counters(name,value) VALUES ('task_id',"
        "(SELECT COALESCE(MAX(task_id),0) FROM task_identity)) "
        "ON CONFLICT(name) DO UPDATE SET value=MAX(value,excluded.value)"
    )


def rebuild_task_index() -> int:
    """Atomically replace the disposable identity index, never event history.

    Run against an initialized database. Writers wait for the transaction;
    readers retain their previous consistent view. Failures roll back the rebuild.
    """
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _create_task_identity(conn)
        conn.execute("DELETE FROM task_identity")
        _backfill_task_identity(conn)
        _advance_task_counter(conn)
        return conn.execute("SELECT COUNT(*) FROM task_identity").fetchone()[0]


def next_task_id(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "UPDATE counters SET value = value + 1 WHERE name = 'task_id' RETURNING value"
    ).fetchone()
    if row is None:
        conn.execute("INSERT INTO counters (name, value) VALUES ('task_id', 1)")
        return 1
    return int(row["value"])


def row_to_dict(row: sqlite3.Row) -> dict:
    event = dict(row)
    event["payload"] = json.loads(event["payload"])
    if event.get("producer") is not None:
        event["producer"] = json.loads(event["producer"])
    event.setdefault("schema_version", 1)
    event.setdefault("correlation_id", None)
    event.setdefault("producer", None)
    return event


def _find_task_created(
    conn: sqlite3.Connection,
    task_id: int,
) -> Optional[sqlite3.Row]:
    return conn.execute(
        "SELECT events.* FROM task_identity AS identity "
        "JOIN events ON events.id=identity.created_event_id "
        "WHERE identity.task_id=?", (task_id,),
    ).fetchone()


def _resolve_correlation_id(
    conn: sqlite3.Connection,
    *,
    topic: str,
    actor: str,
    caused_by: Optional[int],
    correlation_id: Optional[str],
    payload: dict,
    producer: Optional[dict],
) -> Optional[str]:
    """Resolve a new event's workflow identity inside its append transaction."""
    resolved = correlation_id
    if caused_by is not None:
        parent = conn.execute(
            "SELECT * FROM events WHERE id = ?",
            (caused_by,),
        ).fetchone()
        if parent is None:
            raise EventValidationError(f"caused_by event {caused_by} does not exist")
        parent_correlation_id = parent["correlation_id"]
        if (
            parent_correlation_id is not None
            and resolved is not None
            and resolved != parent_correlation_id
        ):
            raise EventValidationError(
                "correlation_id conflicts with the caused_by event"
            )
        resolved = parent_correlation_id or resolved

        if topic == "workflow.usage_recorded":
            try:
                parent_payload = json.loads(parent["payload"])
                parent_producer = (
                    json.loads(parent["producer"])
                    if parent["producer"] is not None
                    else None
                )
            except (json.JSONDecodeError, TypeError) as exc:
                raise EventValidationError(
                    "usage accounting parent is malformed"
                ) from exc
            if parent["topic"] not in _MODEL_TERMINALS:
                raise EventValidationError(
                    "workflow.usage_recorded must follow terminal model telemetry"
                )
            for field in (
                "task_id",
                "assignment_id",
                "worker_instance_id",
                "invocation_id",
            ):
                if payload.get(field) != parent_payload.get(field):
                    raise EventValidationError(
                        f"usage accounting {field} conflicts with telemetry"
                    )
            if parent["actor"] != actor or parent_producer != producer:
                raise EventValidationError(
                    "usage accounting identity conflicts with telemetry"
                )
            if payload != _usage_payload(parent_payload, caused_by):
                raise EventValidationError(
                    "usage accounting values conflict with telemetry"
                )

    if topic == "task.created":
        supersedes_task_id = payload.get("supersedes_task_id")
        if supersedes_task_id is not None:
            superseded = _find_task_created(conn, supersedes_task_id)
            if superseded is None:
                raise EventValidationError(
                    f"task {supersedes_task_id} does not exist"
                )
            superseded_correlation_id = superseded["correlation_id"]
            if superseded_correlation_id is None:
                raise EventValidationError(
                    f"task {supersedes_task_id} has no workflow identity"
                )
            if resolved is not None and resolved != superseded_correlation_id:
                raise EventValidationError(
                    "correlation_id conflicts with the superseded task"
                )
            resolved = superseded_correlation_id
        for dependency_task_id in payload.get("depends_on", []):
            dependency = _find_task_created(conn, dependency_task_id)
            if dependency is None:
                raise EventValidationError(
                    f"dependency task {dependency_task_id} does not exist"
                )
            dependency_correlation_id = dependency["correlation_id"]
            if dependency_correlation_id is None:
                raise EventValidationError(
                    f"dependency task {dependency_task_id} has no workflow identity"
                )
            if resolved is not None and resolved != dependency_correlation_id:
                raise EventValidationError(
                    "all dependencies must belong to the same correlation_id"
                )
            resolved = dependency_correlation_id

    if topic in {
        "task.cancel_requested",
        "task.pause_requested",
        "task.resume_requested",
    }:
        task = _find_task_created(conn, payload["task_id"])
        if task is None:
            raise EventValidationError(
                f"task {payload['task_id']} does not exist"
            )
        task_correlation_id = task["correlation_id"]
        if (
            task_correlation_id is not None
            and resolved is not None
            and resolved != task_correlation_id
        ):
            raise EventValidationError(
                "correlation_id conflicts with the target task"
            )
        resolved = task_correlation_id or resolved

    if topic.startswith("workflow.") or topic == "approval.rules_set":
        if resolved is None:
            raise EventValidationError(f"{topic} requires correlation_id")
        exists = conn.execute(
            "SELECT 1 FROM events WHERE topic = 'task.created' AND correlation_id = ? LIMIT 1",
            (resolved,),
        ).fetchone()
        if exists is None:
            raise EventValidationError(
                f"workflow {resolved!r} does not exist"
            )

    if resolved is not None:
        return resolved
    if topic == "task.created":
        return uuid.uuid4().hex
    return None


def _find_assignment(
    conn: sqlite3.Connection,
    assignment_id: object,
) -> Optional[sqlite3.Row]:
    """The PM's task.assigned event for an attempt, by its stable key."""
    if not isinstance(assignment_id, str):
        return None
    row = conn.execute(
        "SELECT * FROM events WHERE actor = 'pm' AND idempotency_key = ?",
        (f"assign:{assignment_id}",),
    ).fetchone()
    if row is None or row["topic"] != "task.assigned":
        return None
    return row


def _require_own_assignment(
    conn: sqlite3.Connection,
    *,
    topic: str,
    actor: str,
    payload: dict,
) -> sqlite3.Row:
    assignment = _find_assignment(conn, payload.get("assignment_id"))
    if assignment is None:
        raise EventValidationError(f"{topic} does not name a recorded assignment")
    assigned = json.loads(assignment["payload"])
    if (
        assigned.get("task_id") != payload.get("task_id")
        or assigned.get("assignee") != actor
        or assigned.get("worker_instance_id") != payload.get("worker_instance_id")
    ):
        raise EventValidationError(
            f"{topic} must come from the worker that holds the assignment"
        )
    return assignment


def _advance_approval_history(conn: sqlite3.Connection, history: ApprovalHistory) -> None:
    placeholders = ",".join("?" for _ in PROJECTION_TOPICS)
    rows = conn.execute(
        f"SELECT * FROM events WHERE id > ? AND topic IN ({placeholders}) ORDER BY id",
        (history.cursor, *PROJECTION_TOPICS),
    )
    history.consume(row_to_dict(row) for row in rows)


def _current_rules(conn: sqlite3.Connection, workflow: Optional[str], actor: str) -> Optional[ApprovalRules]:
    """Read the newest eligible revision under the same write lock as the claim."""
    rows = conn.execute(
        "SELECT * FROM events WHERE topic='approval.rules_set' AND correlation_id=? "
        "AND actor<>? ORDER BY id DESC", (workflow, actor),
    )
    for row in rows:
        rules = latest_rules([row_to_dict(row)])
        if rules is not None:
            return rules
    return None


def _check_approval_references(
    conn: sqlite3.Connection,
    *,
    topic: str,
    actor: str,
    caused_by: Optional[int],
    payload: dict,
    timestamp: float,
    history: Optional[ApprovalHistory],
) -> None:
    """Checks on approvals and decisions that need stored history.

    An agent must not be able to answer its own question: a decision or an
    approval recorded under the requesting worker's own actor is refused here,
    at write time, so existing histories replay exactly as before.
    """
    def require_active(source: sqlite3.Row, worker: str, call: dict, assignment_event_id: int) -> None:
        if history is None or not current_owner(
            history.state, task_id=call["task_id"], assignment_id=call["assignment_id"],
            assignment_event_id=assignment_event_id, actor=worker,
            worker_instance_id=call["worker_instance_id"],
            correlation_id=source["correlation_id"], now=timestamp,
        ):
            raise EventValidationError("approval refused: its assignment is no longer active")

    if topic == "decision.made":
        assignment = _find_assignment(conn, payload.get("assignment_id"))
        if assignment is not None and json.loads(assignment["payload"]).get("assignee") == actor:
            raise EventValidationError(
                "a decision cannot be made by the agent that asked for it"
            )
        return
    if topic == "approval.requested":
        assignment = _require_own_assignment(conn, topic=topic, actor=actor, payload=payload)
        if caused_by != assignment["id"]:
            raise EventValidationError(
                "approval.requested must be caused by its task.assigned event"
            )
        require_active(assignment, actor, payload, assignment["id"])
        # Older callers did not supply a revision. New gates also fence the
        # no-match path, including a first rule replacing no rules at all.
        if "rules_event_id" in payload:
            current = _current_rules(conn, assignment["correlation_id"], actor)
            if payload["rules_event_id"] != (current.event_id if current else None):
                raise StaleApprovalRules("approval rules changed before the request")
        return
    if topic == "approval.rule_applied":
        assignment = _require_own_assignment(
            conn, topic=topic, actor=actor, payload=payload
        )
        rules = conn.execute("SELECT * FROM events WHERE id = ?", (caused_by,)).fetchone()
        if rules is None or rules["topic"] != "approval.rules_set":
            raise EventValidationError(
                "approval.rule_applied must be caused by an approval.rules_set event"
            )
        if rules["actor"] == actor:
            raise EventValidationError(
                "an agent cannot apply approval rules that it set itself"
            )
        if rules["correlation_id"] != assignment["correlation_id"]:
            raise EventValidationError(
                "approval rules belong to a different workflow"
            )
        require_active(assignment, actor, payload, assignment["id"])
        current = _current_rules(conn, assignment["correlation_id"], actor)
        if current is None or current.event_id != caused_by:
            raise StaleApprovalRules("approval rules changed before the decision")
        if not rule_claim_matches(current, payload):
            raise EventValidationError("approval decision does not match the effective rule")
        return
    if topic in {"approval.resolved", "approval.expired"}:
        request = conn.execute("SELECT * FROM events WHERE id = ?", (caused_by,)).fetchone()
        if request is None or request["topic"] != "approval.requested":
            raise EventValidationError(
                f"{topic} must be caused by an approval.requested event"
            )
        requested = json.loads(request["payload"])
        for field in ("task_id", "assignment_id", "approval_id"):
            if requested.get(field) != payload.get(field):
                raise EventValidationError(
                    f"{topic} {field} conflicts with the request"
                )
        if topic == "approval.expired" and request["actor"] != actor:
            raise EventValidationError("only the requesting worker can expire an approval")
        if topic == "approval.resolved" and request["actor"] == actor:
            raise EventValidationError(
                "an approval cannot be resolved by the agent that requested it"
            )
        existing = conn.execute(
            "SELECT id, topic FROM events WHERE caused_by = ? "
            "AND topic IN ('approval.resolved', 'approval.expired') ORDER BY id LIMIT 1",
            (caused_by,),
        ).fetchone()
        if existing is not None:
            if existing["topic"] == "approval.expired":
                raise EventValidationError(f"approval request #{caused_by} has expired")
            raise EventValidationError(
                f"approval request #{caused_by} was already resolved at event "
                f"#{existing['id']}"
            )
        deadline = approval_deadline(request["ts"], requested)
        if topic == "approval.resolved" and deadline is not None and timestamp >= deadline:
            raise EventValidationError(f"approval request #{caused_by} has expired")
        if topic == "approval.resolved":
            require_active(request, request["actor"], requested, request["caused_by"])


def _assert_idempotent_match(
    row: sqlite3.Row,
    *,
    topic: str,
    payload: dict,
    caused_by: Optional[int],
    schema_version: int,
    correlation_id: Optional[str],
    producer: Optional[dict],
) -> None:
    existing = row_to_dict(row)
    stored_payload = existing["payload"]
    if topic == "task.created":
        stored_payload = dict(stored_payload)
        if "task_id" not in payload:
            # task_id is a server-generated response field, not part of the
            # caller's logical idempotent request.
            stored_payload.pop("task_id", None)
        if "retry_policy" not in payload:
            # The server materializes its current default into new task events.
            # Omitting it remains the same logical request on a retry.
            stored_payload.pop("retry_policy", None)
        if "lease_policy" not in payload:
            stored_payload.pop("lease_policy", None)
        if "ownership" not in payload:
            # Controlled ownership is a server-materialized default.
            stored_payload.pop("ownership", None)
        if "depends_on" not in payload:
            stored_payload.pop("depends_on", None)
        if "priority" not in payload:
            # Normal priority is a server-materialized scheduling default.
            stored_payload.pop("priority", None)
    # Omitting correlation_id delegates generation/inheritance to the server.
    # On a retry, the stored value is therefore the effective requested value.
    effective_correlation_id = (
        existing["correlation_id"] if correlation_id is None else correlation_id
    )
    requested = (
        topic,
        payload,
        caused_by,
        schema_version,
        effective_correlation_id,
        producer,
    )
    stored = (
        existing["topic"],
        stored_payload,
        existing["caused_by"],
        existing["schema_version"],
        existing["correlation_id"],
        existing["producer"],
    )
    if stored != requested:
        raise IdempotencyConflict(
            "idempotency key is already attached to a different event"
        )


def _recover_concurrent_idempotent_claim(
    conn: sqlite3.Connection,
    *,
    topic: str,
    actor: str,
    payload: dict,
    caused_by: Optional[int],
    idempotency_key: Optional[str],
    schema_version: int,
    correlation_id: Optional[str],
    producer: Optional[dict],
) -> Optional[dict]:
    """Recover when a claim race lost to the same logical request."""
    if idempotency_key is None:
        return None
    # Release the failed write transaction before reading the winning event.
    conn.rollback()
    row = conn.execute(
        "SELECT * FROM events WHERE actor = ? AND idempotency_key = ?",
        (actor, idempotency_key),
    ).fetchone()
    if row is None:
        return None
    _assert_idempotent_match(
        row,
        topic=topic,
        payload=payload,
        caused_by=caused_by,
        schema_version=schema_version,
        correlation_id=correlation_id,
        producer=producer,
    )
    return row_to_dict(row)


def _insert_event(
    conn: sqlite3.Connection, timestamp: float, topic: str, actor: str,
    schema_version: int, key: Optional[str], caused_by: Optional[int],
    correlation_id: Optional[str], producer: Optional[dict], payload: dict,
) -> int:
    cur = conn.execute(
        """
        INSERT INTO events
            (ts, topic, actor, schema_version, idempotency_key, caused_by,
             correlation_id, producer, payload)
        VALUES (?,?,?,?,?,?,?,?,?)
        """,
        (timestamp, topic, actor, schema_version, key, caused_by, correlation_id,
         json.dumps(producer, sort_keys=True, separators=(",", ":")) if producer is not None else None,
         json.dumps(payload, sort_keys=True, separators=(",", ":"))),
    )
    assert cur.lastrowid is not None
    return cur.lastrowid


def _usage_payload(terminal: dict, event_id: int) -> dict:
    """The only model fields that cross into coordinator replay."""
    usage = terminal.get("usage", {})
    tokens = usage.get("total_tokens")
    if not _is_nonnegative_int(tokens):
        inputs, outputs = usage.get("input_tokens"), usage.get("output_tokens")
        tokens = (inputs + outputs if _is_nonnegative_int(inputs)
                  and _is_nonnegative_int(outputs) else None)
    return {
        "task_id": terminal["task_id"],
        "assignment_id": terminal["assignment_id"],
        "worker_instance_id": terminal["worker_instance_id"],
        "invocation_id": terminal["invocation_id"],
        "telemetry_event_id": event_id,
        "tokens": tokens,
        "cost_usd": model_cost_usd(usage),
    }


def _append_model_usage(
    conn: sqlite3.Connection, event: dict, timestamp: float, *, repairing: bool = False
) -> None:
    """Append on the caller's transaction, never on a second connection."""
    correlation_id = event["correlation_id"]
    if correlation_id is None or event["actor"] == "pm":
        return
    terminal = event["payload"]
    task = _find_task_created(conn, terminal["task_id"])
    if task is None or task["correlation_id"] != correlation_id:
        return  # Standalone telemetry has no workflow budget to charge.

    usage = _usage_payload(terminal, event["id"])
    # Match older sinks' second publish, including its idempotency identity.
    key = f"accounting:model:{usage['assignment_id']}:{usage['invocation_id']}:terminal"
    validate_event("workflow.usage_recorded", event["actor"], usage, event["id"], key,
                   CURRENT_SCHEMA_VERSION, correlation_id, event["producer"])
    existing = conn.execute(
        "SELECT id, topic FROM events WHERE actor=? AND idempotency_key=?", (event["actor"], key)
    ).fetchone()
    if existing is not None:
        if repairing and existing["topic"] == "workflow.usage_recorded":
            # Older writers could record both terminal outcomes for a call.
            # Never replace an existing charge or bill that invocation twice.
            return
        raise IdempotencyConflict(f"model invocation already accounted at event #{existing['id']}")
    _insert_event(conn, timestamp, "workflow.usage_recorded", event["actor"],
                  CURRENT_SCHEMA_VERSION, key, event["id"], correlation_id, event["producer"], usage)


def _repair_model_usage(conn: sqlite3.Connection) -> None:
    """Append missing pre-upgrade charges at the head, not in the replayed prefix."""
    previous = conn.execute(
        "SELECT value FROM bus_metadata WHERE name='usage_checked_through'"
    ).fetchone()
    start = int(previous["value"]) if previous else 0
    head = conn.execute("SELECT COALESCE(MAX(id), 0) FROM events").fetchone()[0]
    if head <= start:
        return
    # Only decode unpaired terminals. The cursor commits with the repairs;
    # on later starts the indexed lookup only covers the new suffix.
    for row in conn.execute(
        """
        SELECT t.* FROM events t
        WHERE t.topic IN (?, ?) AND t.id > ? AND t.id <= ?
          AND t.schema_version = 2 AND t.correlation_id IS NOT NULL AND t.producer IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM events u
                          WHERE u.topic = 'workflow.usage_recorded' AND u.caused_by = t.id)
        ORDER BY t.id
        """, (*_MODEL_TERMINALS, start, head),
    ):
        event = row_to_dict(row)
        _append_model_usage(conn, event, time.time(), repairing=True)
    conn.execute(
        "INSERT OR REPLACE INTO bus_metadata(name,value) VALUES ('usage_checked_through',?)",
        (str(head),),
    )


def _check_embedded_artifacts(conn: sqlite3.Connection, event: dict) -> None:
    """Check the JSON recovery will see, before committing a new event."""
    payload = event["payload"]
    refs: dict[str, dict[str, object]] = {}
    try:
        collect_artifact_refs(payload, refs)
    except ArtifactError:
        if event["topic"] != "task.assigned" or event["actor"] != "pm":
            raise
        # Assignments repeat immutable inputs. An ambiguous pre-upgrade input
        # must not wedge the coordinator. Exempt only copies verified against
        # their source events; recovery still reports the original ambiguity.
        def same_input(original: object, copied: object) -> bool:
            # Python equality alone would accept true in place of size 1.
            return json.dumps(original, sort_keys=True) == json.dumps(copied, sort_keys=True)

        created = _find_task_created(conn, payload["task_id"])
        if created is None or not same_input(
            json.loads(created["payload"]).get("context", {}), payload.get("context", {})
        ):
            raise
        for answer in payload.get("decisions", []):
            row = conn.execute(
                "SELECT payload FROM events WHERE id=? AND topic='decision.made'",
                (answer["event_id"],),
            ).fetchone()
            if row is None:
                raise
            original = json.loads(row["payload"])
            if original.get("task_id") != payload["task_id"] or not same_input(
                original.get("decision"), answer["decision"]
            ):
                raise
        remaining = {k: v for k, v in payload.items() if k not in ("context", "decisions")}
        # The verified originals were indexed at their own event IDs.
        refs.clear()
        collect_artifact_refs(remaining, refs)

    # Keep cross-event conflicts outside the legacy-copy exception above.
    for ref in refs.values():
        _claim_artifact_size(conn, ref, event["id"])


def append_event(
    topic: str,
    actor: str,
    payload: dict,
    caused_by: Optional[int] = None,
    idempotency_key: Optional[str] = None,
    schema_version: int = CURRENT_SCHEMA_VERSION,
    correlation_id: Optional[str] = None,
    producer: Optional[dict] = None,
) -> dict:
    validate_event(
        topic,
        actor,
        payload,
        caused_by,
        idempotency_key,
        schema_version,
        correlation_id,
        producer,
    )
    requested_payload = dict(payload)
    with db() as conn:
        history = None
        if topic in ("approval.requested", "approval.rule_applied", "approval.resolved"):
            # Build the prefix without holding the write lock. After acquiring
            # it, catch up through any intervening revocation before accepting.
            history = ApprovalHistory()
            _advance_approval_history(conn, history)
        # Identity checks and all derived claims must observe the same serialized
        # write transaction as append (including concurrent explicit task IDs).
        conn.execute("BEGIN IMMEDIATE")
        if idempotency_key is not None:
            row = conn.execute(
                "SELECT * FROM events WHERE actor = ? AND idempotency_key = ?",
                (actor, idempotency_key),
            ).fetchone()
            if row is not None:
                _assert_idempotent_match(
                    row,
                    topic=topic,
                    payload=requested_payload,
                    caused_by=caused_by,
                    schema_version=schema_version,
                    correlation_id=correlation_id,
                    producer=producer,
                )
                return row_to_dict(row)

        resolved_correlation_id = _resolve_correlation_id(
            conn,
            topic=topic,
            actor=actor,
            caused_by=caused_by,
            correlation_id=correlation_id,
            payload=requested_payload,
            producer=producer,
        )
        payload = dict(requested_payload)
        origin_claim = None
        supersession_claim = None
        if topic in {"task.created", "integration.task_observed"}:
            origin = payload.get("external_origin")
            if isinstance(origin, dict):
                origin_claim = (origin["system"], origin["task_ref"])
                try:
                    conn.execute(
                        """
                        INSERT INTO external_origin_claims
                            (system, task_ref, event_id)
                        VALUES (?, ?, NULL)
                        """,
                        origin_claim,
                    )
                except sqlite3.IntegrityError as exc:
                    recovered = _recover_concurrent_idempotent_claim(
                        conn,
                        topic=topic,
                        actor=actor,
                        payload=requested_payload,
                        caused_by=caused_by,
                        idempotency_key=idempotency_key,
                        schema_version=schema_version,
                        correlation_id=correlation_id,
                        producer=producer,
                    )
                    if recovered is not None:
                        return recovered
                    existing = conn.execute(
                        """
                        SELECT event_id FROM external_origin_claims
                        WHERE system = ? AND task_ref = ?
                        """,
                        origin_claim,
                    ).fetchone()
                    event_label = (
                        f" at event #{existing['event_id']}"
                        if existing is not None and existing["event_id"] is not None
                        else ""
                    )
                    raise IdempotencyConflict(
                        "external origin "
                        f"{origin_claim[0]!r}/{origin_claim[1]!r} is already claimed"
                        f"{event_label}; refusing possible dual ownership"
                    ) from exc
        if topic == "task.created":
            supersedes_task_id = payload.get("supersedes_task_id")
            if supersedes_task_id is not None:
                supersession_claim = supersedes_task_id
                try:
                    conn.execute(
                        """
                        INSERT INTO task_supersession_claims (task_id, event_id)
                        VALUES (?, NULL)
                        """,
                        (supersession_claim,),
                    )
                except sqlite3.IntegrityError as exc:
                    recovered = _recover_concurrent_idempotent_claim(
                        conn,
                        topic=topic,
                        actor=actor,
                        payload=requested_payload,
                        caused_by=caused_by,
                        idempotency_key=idempotency_key,
                        schema_version=schema_version,
                        correlation_id=correlation_id,
                        producer=producer,
                    )
                    if recovered is not None:
                        return recovered
                    existing = conn.execute(
                        """
                        SELECT event_id FROM task_supersession_claims
                        WHERE task_id = ?
                        """,
                        (supersession_claim,),
                    ).fetchone()
                    event_label = (
                        f" at event #{existing['event_id']}"
                        if existing is not None and existing["event_id"] is not None
                        else ""
                    )
                    raise EventValidationError(
                        f"task {supersession_claim} already has a replacement"
                        f"{event_label}"
                    ) from exc
            payload.setdefault(
                "retry_policy",
                {"max_retries": DEFAULT_MAX_RETRIES},
            )
            # How many lost workers (lease expiries) the task survives, counted
            # apart from its retries. Materialized like the retry policy, so a
            # later configuration change cannot alter replayed behavior.
            payload.setdefault(
                "lease_policy",
                {"max_expiries": DEFAULT_MAX_LEASE_EXPIRIES},
            )
            payload.setdefault(
                "ownership",
                {"mode": "controlled", "owner": "agent-bus"},
            )
            payload.setdefault("depends_on", [])
            payload.setdefault("priority", DEFAULT_TASK_PRIORITY)
            if "task_id" not in payload:
                payload["task_id"] = next_task_id(conn)
            elif _is_positive_int(payload["task_id"]):
                if _find_task_created(conn, payload["task_id"]) is not None:
                    raise EventValidationError(
                        f"task_id {payload['task_id']} already exists"
                    )
                conn.execute(
                    "UPDATE counters SET value = max(value, ?) WHERE name = 'task_id'",
                    (payload["task_id"],),
                )
        if topic == "task.retry_requested":
            task_id = payload["task_id"]
            replacement = conn.execute(
                "SELECT event_id FROM task_supersession_claims WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if replacement is not None:
                event_label = (
                    f" at event #{replacement['event_id']}"
                    if replacement["event_id"] is not None
                    else ""
                )
                raise EventValidationError(
                    f"task {task_id} has already been superseded{event_label} "
                    "and cannot be retried"
                )

        # The deadline check and the recorded answer must use the same bus
        # timestamp, inside the transaction that serializes competing answers.
        if history is not None:
            _advance_approval_history(conn, history)
        timestamp = time.time()
        _check_approval_references(
            conn, topic=topic, actor=actor, caused_by=caused_by, payload=payload,
            timestamp=timestamp, history=history,
        )
        try:
            event_id = _insert_event(
                conn, timestamp, topic, actor, schema_version, idempotency_key,
                caused_by, resolved_correlation_id, producer, payload,
            )
        except sqlite3.IntegrityError:
            if idempotency_key is None:
                raise
            # Undo any counter increment performed before a racing idempotent
            # insert lost the unique-index race.
            conn.rollback()
            row = conn.execute(
                "SELECT * FROM events WHERE actor = ? AND idempotency_key = ?",
                (actor, idempotency_key),
            ).fetchone()
            if row is None:
                raise
            _assert_idempotent_match(
                row,
                topic=topic,
                payload=requested_payload,
                caused_by=caused_by,
                schema_version=schema_version,
                correlation_id=correlation_id,
                producer=producer,
            )
            return row_to_dict(row)
        row = conn.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()
        if topic == "task.created":
            conn.execute(
                "INSERT INTO task_identity(task_id,created_event_id) VALUES (?,?)",
                (payload["task_id"], event_id),
            )
        if origin_claim is not None:
            conn.execute(
                """
                UPDATE external_origin_claims SET event_id = ?
                WHERE system = ? AND task_ref = ?
                """,
                (event_id, *origin_claim),
            )
        if supersession_claim is not None:
            conn.execute(
                """
                UPDATE task_supersession_claims SET event_id = ?
                WHERE task_id = ?
                """,
                (event_id, supersession_claim),
            )
        event = row_to_dict(row)
        try:
            _check_embedded_artifacts(conn, event)
        except ArtifactError as exc:
            raise EventValidationError(str(exc)) from exc
        if topic in _MODEL_TERMINALS:
            _append_model_usage(conn, event, timestamp)
    return event


def fetch_after(
    after_id: int,
    topics: Optional[list[str]],
    limit: int = 1000,
    correlation_id: Optional[str] = None,
) -> list[dict]:
    q = "SELECT * FROM events WHERE id > ?"
    args: list = [after_id]
    if topics:
        q += f" AND topic IN ({','.join('?' * len(topics))})"
        args += topics
    if correlation_id is not None:
        q += " AND correlation_id = ?"
        args.append(correlation_id)
    q += " ORDER BY id LIMIT ?"
    args.append(limit)
    with db() as conn:
        return [row_to_dict(r) for r in conn.execute(q, args).fetchall()]


def fetch_event(event_id: int) -> Optional[dict]:
    with db() as conn:
        row = conn.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()
    return row_to_dict(row) if row is not None else None


def fetch_stream_window(
    after_id: int,
    topics: Optional[list[str]],
    limit: int = 500,
    correlation_id: Optional[str] = None,
) -> tuple[list[dict], int, bool]:
    """Read a bounded matching-id window without decoding unrelated events."""
    q = "SELECT * FROM events WHERE id > ?"
    args: list = [after_id]
    if topics:
        q += f" AND topic IN ({','.join('?' * len(topics))})"
        args += topics
    if correlation_id is not None:
        q += " AND correlation_id = ?"
        args.append(correlation_id)
    q += " ORDER BY id LIMIT ?"
    args.append(limit)
    with db() as conn:
        rows = conn.execute(q, args).fetchall()
    events = [row_to_dict(row) for row in rows]
    scanned_to = events[-1]["id"] if events else after_id
    return events, scanned_to, len(events) == limit


# ---------------------------------------------------------------- app

new_event = asyncio.Condition()
event_generation = 0

# Open event streams wait for new events in short slices so they notice a
# departed client or a server shutdown within about a second. A stream that
# has been sent nothing for 15 seconds gets a keepalive, whatever else was
# appended to the log in the meantime.
STREAM_POLL_SECONDS = 1.0
STREAM_KEEPALIVE_SECONDS = 15.0
_shutting_down = False


def begin_shutdown() -> None:
    """Ask open event streams to finish so the server can stop promptly.

    Called by `logplane serve` when it receives a stop signal. Clients see
    the stream end and reconnect with their normal backoff.
    """
    global _shutting_down
    _shutting_down = True


def _stream_should_stop_now() -> bool:
    return _shutting_down


@asynccontextmanager
async def lifespan(app: FastAPI):
    await run_in_threadpool(init_db)
    yield


app = FastAPI(title="logplane", version=VERSION, lifespan=lifespan)


class PublishRequest(BaseModel):
    topic: str = Field(..., examples=["task.created"])
    actor: str = Field(..., examples=["pm"])
    payload: dict = Field(default_factory=dict)
    caused_by: Optional[int] = None
    idempotency_key: Optional[str] = None
    schema_version: int = CURRENT_SCHEMA_VERSION
    correlation_id: Optional[str] = None
    producer: Optional[dict] = None


@app.post("/events", dependencies=[Depends(require_token)])
async def publish(req: PublishRequest) -> dict:
    global event_generation
    try:
        event = await run_in_threadpool(
            append_event,
            req.topic,
            req.actor,
            req.payload,
            req.caused_by,
            req.idempotency_key,
            req.schema_version,
            req.correlation_id,
            req.producer,
        )
    except (ArtifactSizeConflict, StaleApprovalRules) as exc:
        raise HTTPException(status_code=422, detail=str(exc),
                            headers={"X-Logplane-Error": exc.code}) from exc
    except EventValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except IdempotencyConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    async with new_event:
        event_generation += 1
        new_event.notify_all()
    return event


@app.get("/events", dependencies=[Depends(require_token)])
async def query(
    response: Response,
    after_id: int = 0,
    topics: Optional[str] = Query(None),
    limit: int = Query(1000, ge=1, le=10_000),
    correlation_id: Optional[str] = Query(
        None, min_length=1, max_length=MAX_CORRELATION_ID_LENGTH
    ),
) -> list[dict]:
    _validate_query_correlation_id(correlation_id)
    topic_list = [topic.strip() for topic in topics.split(",") if topic.strip()] if topics else None
    events = await run_in_threadpool(
        fetch_after, after_id, topic_list, limit, correlation_id
    )
    # A full page means more events may exist; callers that want everything
    # should paginate (see BusClient.query_all) instead of trusting one page.
    response.headers["X-Page-Full"] = "1" if len(events) == limit else "0"
    return events


@app.get("/events/stream", dependencies=[Depends(require_token)])
async def stream(
    request: Request,
    from_id: int = 0,
    topics: Optional[str] = Query(None),
    correlation_id: Optional[str] = Query(
        None, min_length=1, max_length=MAX_CORRELATION_ID_LENGTH
    ),
):
    """Replay history after from_id in bounded windows, then follow live."""
    _validate_query_correlation_id(correlation_id)
    topic_list = [topic.strip() for topic in topics.split(",") if topic.strip()] if topics else None

    async def gen():
        last_id = from_id
        observed_generation = event_generation
        # Keepalives are owed to this stream, not to the log: a subscriber
        # filtered to quiet topics must still hear from the bus while other
        # topics (every worker's heartbeat, for one) keep the log busy.
        last_sent = time.monotonic()
        while True:
            if _stream_should_stop_now() or await request.is_disconnected():
                return
            if time.monotonic() - last_sent >= STREAM_KEEPALIVE_SECONDS:
                last_sent = time.monotonic()
                yield ": keepalive\n\n"
            events, scanned_to, full_window = await run_in_threadpool(
                fetch_stream_window, last_id, topic_list, 500, correlation_id
            )
            last_id = scanned_to
            for event in events:
                last_sent = time.monotonic()
                yield f"id: {event['id']}\ndata: {json.dumps(event)}\n\n"
            if full_window:
                continue
            # Wait for the next event without polling the database, checking
            # for a departed client or shutdown each slice. Once this stream
            # has gone a full keepalive interval without being sent anything,
            # go round again: the top of the loop sends the keepalive and
            # history is re-checked.
            while True:
                if _stream_should_stop_now() or await request.is_disconnected():
                    return
                try:
                    async with new_event:
                        if event_generation == observed_generation:
                            await asyncio.wait_for(
                                new_event.wait(), timeout=STREAM_POLL_SECONDS
                            )
                        observed_generation = event_generation
                    break
                except asyncio.TimeoutError:
                    if time.monotonic() - last_sent >= STREAM_KEEPALIVE_SECONDS:
                        break

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/events/{event_id}", dependencies=[Depends(require_token)])
async def get_event(event_id: int) -> dict:
    if event_id <= 0:
        raise HTTPException(status_code=422, detail="event_id must be positive")
    event = await run_in_threadpool(fetch_event, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="event not found")
    return event


@app.get("/health")
async def health(response: Response) -> dict:
    # Local launcher readiness, not an authentication credential. Only the bus
    # child receives this per-launch marker; ordinary `serve` needs no marker.
    startup_id = os.environ.get("LOGPLANE_STARTUP_ID")
    if startup_id:
        response.headers["X-Logplane-Startup-Id"] = startup_id
    def identity():
        with db() as conn:
            row = conn.execute("SELECT value, (SELECT COALESCE(MAX(id), 0) FROM events) "
                               "FROM bus_metadata WHERE name='database_id'").fetchone()
            return {"database_id": row[0], "last_event_id": row[1]}
    return {"ok": True, "schema_version": CURRENT_SCHEMA_VERSION,
            **await run_in_threadpool(identity)}
