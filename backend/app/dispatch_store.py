"""Shared durable store for the legacy delivery queue and the business task queue.

The two API surfaces used to own separate SQLite tables.  This module makes the
business ``tasks`` table authoritative once a delivery has been migrated, and
keeps an immutable link between every legacy ``reference`` and its task:

* ``deliveries`` keeps the old queue/protocol working for old clients.
* ``tasks`` is the new business queue; completed tasks can never be re-claimed.
* ``delivery_links`` stores ``reference -> task_id`` plus a snapshot of the row
  as it looked at migration time (claimant, lease token, lease expiry, done
  flag and completion time).  The snapshot is never overwritten by a replay.

All state changes happen in one ``BEGIN IMMEDIATE`` transaction, so a claim,
acknowledgement, renewal or migration batch is atomic.  This is what lets a
migration be replayed after a crash: either the task and its link are both
visible, or neither is.  Replaying a batch only finds the existing link.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable
from uuid import uuid4

from fastapi import HTTPException

DEFAULT_BATCH = "legacy-deliveries-v1"
LIVE_BATCH = "during-switchover"
TASK_TYPE = "通用投递"
MODE_KEY = "delivery_mode"
MODE_BUSINESS = "business"
MODE_LEGACY = "legacy"

TASK_DDL = """CREATE TABLE IF NOT EXISTS tasks (
    id INTEGER PRIMARY KEY,
    task_id TEXT UNIQUE NOT NULL,
    task_type TEXT NOT NULL,
    task_ref TEXT NOT NULL,
    message TEXT NOT NULL,
    priority INTEGER DEFAULT 1,
    target_endpoint TEXT,
    status TEXT DEFAULT 'pending',
    worker TEXT,
    token TEXT,
    lease_until REAL,
    result TEXT,
    summary TEXT,
    created_at REAL,
    dispatched_at REAL,
    completed_at REAL,
    legacy_reference TEXT,
    legacy_worker TEXT,
    legacy_token TEXT,
    legacy_expires REAL,
    legacy_done INTEGER,
    legacy_completed_at REAL,
    migrated_batch TEXT
)"""

DELIVERY_DDL = """CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    reference TEXT UNIQUE NOT NULL,
    message TEXT NOT NULL,
    worker TEXT,
    token TEXT,
    expires REAL,
    done INTEGER NOT NULL DEFAULT 0,
    created_at REAL,
    completed_at REAL,
    migrated_task TEXT,
    migrated_batch TEXT
)"""

LINK_DDL = """CREATE TABLE IF NOT EXISTS delivery_links (
    reference TEXT PRIMARY KEY,
    legacy_id INTEGER NOT NULL,
    task_id TEXT UNIQUE NOT NULL,
    batch TEXT NOT NULL,
    original_message TEXT NOT NULL,
    original_worker TEXT,
    original_token TEXT,
    original_expires REAL,
    original_done INTEGER NOT NULL DEFAULT 0,
    original_completed_at REAL,
    migrated_at REAL NOT NULL,
    last_batch TEXT,
    replayed_at REAL
)"""

META_DDL = """CREATE TABLE IF NOT EXISTS dispatch_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
)"""

ROUTE_DDL = """CREATE TABLE IF NOT EXISTS route_rules (
    id INTEGER PRIMARY KEY,
    message_type TEXT NOT NULL,
    endpoint_name TEXT NOT NULL,
    priority INTEGER DEFAULT 1,
    enabled INTEGER DEFAULT 1,
    UNIQUE(message_type, endpoint_name)
)"""

_TASK_COLUMNS = {
    "legacy_reference": "TEXT",
    "legacy_worker": "TEXT",
    "legacy_token": "TEXT",
    "legacy_expires": "REAL",
    "legacy_done": "INTEGER",
    "legacy_completed_at": "REAL",
    "migrated_batch": "TEXT",
}
_DELIVERY_COLUMNS = {
    "created_at": "REAL",
    "completed_at": "REAL",
    "migrated_task": "TEXT",
    "migrated_batch": "TEXT",
}


def db_path() -> Path:
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(db_path(), timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _add_columns(conn: sqlite3.Connection, table: str, wanted: dict[str, str]) -> None:
    existing = _columns(conn, table)
    for column, declaration in wanted.items():
        if column not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute(TASK_DDL)
    conn.execute(DELIVERY_DDL)
    conn.execute(LINK_DDL)
    conn.execute(META_DDL)
    conn.execute(ROUTE_DDL)
    _add_columns(conn, "tasks", _TASK_COLUMNS)
    _add_columns(conn, "deliveries", _DELIVERY_COLUMNS)
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_tasks_legacy_reference "
        "ON tasks(legacy_reference) WHERE legacy_reference IS NOT NULL"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS ix_tasks_status_lease ON tasks(status, lease_until)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS ix_deliveries_done_expires ON deliveries(done, expires)"
    )


@contextmanager
def transaction():
    """One immediate transaction; raises HTTPException without partial writes."""
    conn = connect()
    try:
        ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("COMMIT")
    finally:
        conn.close()


def _now() -> float:
    return time.time()


def _new_task_id(now: float | None = None) -> str:
    stamp = datetime.fromtimestamp(now or _now()).strftime("%Y%m%d%H%M%S")
    return f"TASK-{stamp}-{uuid4().hex[:6]}"


def _state(status: str | None, lease_until: float | None, now: float | None = None) -> str:
    now = _now() if now is None else now
    if status == "completed":
        return "已完成"
    if (lease_until or 0) > now:
        return "执行中"
    return "待领取"


def _mode(conn: sqlite3.Connection) -> str:
    row = conn.execute("SELECT value FROM dispatch_meta WHERE key=?", (MODE_KEY,)).fetchone()
    return row["value"] if row else MODE_BUSINESS


def get_mode() -> str:
    conn = connect()
    try:
        ensure_schema(conn)
        return _mode(conn)
    finally:
        conn.close()


def set_mode(mode: str) -> str:
    if mode not in (MODE_BUSINESS, MODE_LEGACY):
        raise HTTPException(422, "模式必须为 business 或 legacy")
    with transaction() as conn:
        conn.execute(
            "INSERT INTO dispatch_meta(key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (MODE_KEY, mode),
        )
    return mode


# ---------------------------------------------------------------------------
# read helpers


def _task_by_token(conn: sqlite3.Connection, token: str | None) -> sqlite3.Row | None:
    if not token:
        return None
    # Prefer the live claim; otherwise the completion that used the token.
    row = conn.execute(
        "SELECT * FROM tasks WHERE token=? AND status='claimed' ORDER BY id DESC LIMIT 1",
        (token,),
    ).fetchone()
    if row:
        return row
    return conn.execute(
        "SELECT * FROM tasks WHERE token=? AND status='completed' "
        "ORDER BY completed_at DESC, id DESC LIMIT 1",
        (token,),
    ).fetchone()


def _link_for_delivery(conn: sqlite3.Connection, row: sqlite3.Row) -> sqlite3.Row | None:
    link = conn.execute(
        "SELECT * FROM delivery_links WHERE reference=?", (row["reference"],)
    ).fetchone()
    if link:
        return link
    task_id = row["migrated_task"] if "migrated_task" in row.keys() else None
    if task_id:
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE task_id=?", (task_id,)
        ).fetchone()
        if link:
            return link
    task = conn.execute(
        "SELECT task_id FROM tasks WHERE legacy_reference=?", (row["reference"],)
    ).fetchone()
    if task:
        return conn.execute(
            "SELECT * FROM delivery_links WHERE task_id=?", (task["task_id"],)
        ).fetchone()
    return None


def _task_for_link(conn: sqlite3.Connection, link: sqlite3.Row | None) -> sqlite3.Row | None:
    if link is None:
        return None
    return conn.execute(
        "SELECT * FROM tasks WHERE task_id=?", (link["task_id"],)
    ).fetchone()


def _task_for_delivery(conn: sqlite3.Connection, row: sqlite3.Row) -> sqlite3.Row | None:
    """The authoritative task for a legacy row, even if its link row is missing."""
    link = _link_for_delivery(conn, row)
    task = _task_for_link(conn, link)
    if task:
        return task
    return conn.execute(
        "SELECT * FROM tasks WHERE legacy_reference=?", (row["reference"],)
    ).fetchone()


def delivery_public(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    link = _link_for_delivery(conn, row)
    task = _task_for_delivery(conn, row)
    if task:
        state = _state(task["status"], task["lease_until"])
        worker = task["worker"]
    else:
        state = (
            "已完成"
            if row["done"]
            else "执行中"
            if (row["expires"] or 0) > _now()
            else "待领取"
        )
        worker = row["worker"]
    return {
        "id": row["id"],
        "reference": row["reference"],
        "message": (task["message"] if task else row["message"]),
        "state": state,
        "worker": worker,
        "task_id": task["task_id"] if task else None,
        "migrated": bool(task),
        "source": "legacy",
    }


def task_public(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["state"] = _state(data.get("status"), data.get("lease_until"))
    data["reference"] = data.get("legacy_reference") or data.get("task_ref")
    data["completed_by"] = data.get("worker") if data.get("status") == "completed" else None
    data["reclaimable"] = data.get("status") != "completed" and (
        data.get("status") == "pending"
        or (data.get("lease_until") or 0) <= _now()
    )
    return data


def link_public(conn: sqlite3.Connection, link: sqlite3.Row) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM deliveries WHERE reference=?", (link["reference"],)
    ).fetchone()
    task = _task_for_link(conn, link)
    completed = bool(task and task["status"] == "completed")
    return {
        "reference": link["reference"],
        "original_reference": link["reference"],
        "legacy_id": link["legacy_id"],
        "task_id": link["task_id"],
        "batch": link["batch"],
        "last_batch": link["last_batch"],
        "migrated_at": link["migrated_at"],
        "replayed_at": link["replayed_at"],
        "message": link["original_message"],
        "state": _state(task["status"], task["lease_until"]) if task else "待领取",
        "status": task["status"] if task else "pending",
        "worker": task["worker"] if task else link["original_worker"],
        "completed_by": task["worker"] if completed else None,
        "completed_at": task["completed_at"] if completed else None,
        "original_completed_at": link["original_completed_at"],
        "lease_until": task["lease_until"] if task else link["original_expires"],
        "reclaimable": bool(task and task["status"] != "completed" and (
            task["status"] == "pending" or (task["lease_until"] or 0) <= _now()
        )),
        "legacy": {
            "id": row["id"] if row else link["legacy_id"],
            "done": bool(row["done"]) if row else bool(link["original_done"]),
            "worker": row["worker"] if row else link["original_worker"],
            "expires": row["expires"] if row else link["original_expires"],
            "message": row["message"] if row else link["original_message"],
        },
        "original": {
            "worker": link["original_worker"],
            "token": link["original_token"],
            "expires": link["original_expires"],
            "done": bool(link["original_done"]),
            "completed_at": link["original_completed_at"],
            "message": link["original_message"],
        },
        "task": task_public(task) if task else None,
    }


# ---------------------------------------------------------------------------
# migration


def _create_task_from_delivery(
    conn: sqlite3.Connection, row: sqlite3.Row, batch: str, now: float
) -> str:
    reference = row["reference"]
    done = bool(row["done"])
    if done:
        status = "completed"
    elif row["worker"] or row["token"]:
        status = "claimed"
    else:
        status = "pending"
    completed_at = row["completed_at"] if "completed_at" in row.keys() else None
    if done and completed_at is None:
        # A pre-existing completed delivery has no recorded completion time.
        # Keep it null rather than inventing one; new acknowledgements record it.
        completed_at = None
    task_id = _new_task_id(now)
    conn.execute(
        "INSERT INTO tasks(task_id,task_type,task_ref,message,priority,"
        "target_endpoint,status,worker,token,lease_until,result,summary,"
        "created_at,dispatched_at,completed_at,legacy_reference,"
        "legacy_worker,legacy_token,legacy_expires,legacy_done,"
        "legacy_completed_at,migrated_batch) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            task_id,
            TASK_TYPE,
            reference,
            row["message"],
            1,
            None,
            status,
            row["worker"] if (done or status == "claimed") else None,
            row["token"] if (done or status == "claimed") else None,
            row["expires"] if status == "claimed" else None,
            "完成" if done else None,
            "迁移自旧投递记录" if done else None,
            row["created_at"] if "created_at" in row.keys() and row["created_at"] else now,
            now if status == "claimed" else None,
            completed_at,
            reference,
            # Snapshot of the legacy row as it was at migration time.  It is the
            # authoritative record of who held the lease / who completed it then.
            row["worker"],
            row["token"],
            row["expires"],
            1 if done else 0,
            completed_at,
            batch,
        ),
    )
    conn.execute(
        "INSERT INTO delivery_links(reference,legacy_id,task_id,batch,"
        "original_message,original_worker,original_token,original_expires,"
        "original_done,original_completed_at,migrated_at,last_batch,replayed_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            reference,
            row["id"],
            task_id,
            batch,
            row["message"],
            row["worker"],
            row["token"],
            row["expires"],
            1 if done else 0,
            row["completed_at"] if "completed_at" in row.keys() else None,
            now,
            batch,
            None,
        ),
    )
    conn.execute(
        "UPDATE deliveries SET migrated_task=?,migrated_batch=? WHERE id=?",
        (task_id, batch, row["id"]),
    )
    return task_id


def _replay_link(
    conn: sqlite3.Connection, link: sqlite3.Row, batch: str, now: float
) -> None:
    """Record a replay without touching any original snapshot value."""
    conn.execute(
        "UPDATE delivery_links SET last_batch=?,replayed_at=? WHERE reference=?",
        (batch, now, link["reference"]),
    )
    if link["task_id"]:
        conn.execute(
            "UPDATE deliveries SET migrated_task=?,migrated_batch=? "
            "WHERE migrated_task IS NULL AND id=?",
            (link["task_id"], link["batch"], link["legacy_id"]),
        )


def _reconcile(conn: sqlite3.Connection) -> None:
    """Repair links after an interrupted cutover/replay; never rewrites snapshots."""
    now = _now()
    for task in conn.execute(
        "SELECT * FROM tasks WHERE legacy_reference IS NOT NULL"
    ).fetchall():
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE reference=? OR task_id=? ORDER BY rowid LIMIT 1",
            (task["legacy_reference"], task["task_id"]),
        ).fetchone()
        if link:
            continue
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (task["legacy_reference"],)
        ).fetchone()
        if row is None:
            continue
        conn.execute(
            "INSERT INTO delivery_links(reference,legacy_id,task_id,batch,"
            "original_message,original_worker,original_token,original_expires,"
            "original_done,original_completed_at,migrated_at,last_batch,replayed_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                row["reference"],
                row["id"],
                task["task_id"],
                task["migrated_batch"] or LIVE_BATCH,
                task["message"] if task["message"] else row["message"],
                task["legacy_worker"],
                task["legacy_token"],
                task["legacy_expires"],
                int(task["legacy_done"] or 0),
                task["legacy_completed_at"],
                now,
                task["migrated_batch"] or LIVE_BATCH,
                None,
            ),
        )
    for link in conn.execute("SELECT * FROM delivery_links").fetchall():
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (link["reference"],)
        ).fetchone()
        if row is not None and (row["migrated_task"] is None):
            conn.execute(
                "UPDATE deliveries SET migrated_task=?,migrated_batch=? WHERE id=?",
                (link["task_id"], link["batch"], row["id"]),
            )


def migrate_deliveries(
    batch: str = DEFAULT_BATCH,
    references: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Migrate legacy deliveries into the business queue; idempotent per reference."""
    wanted = None if references is None else [str(ref) for ref in references]
    now = _now()
    migrated: list[dict[str, Any]] = []
    replayed: list[dict[str, Any]] = []
    missing: list[str] = []
    with transaction() as conn:
        _reconcile(conn)
        if wanted is None:
            rows = conn.execute("SELECT * FROM deliveries ORDER BY id").fetchall()
        else:
            rows = []
            seen: set[str] = set()
            for reference in wanted:
                if reference in seen:
                    continue
                seen.add(reference)
                row = conn.execute(
                    "SELECT * FROM deliveries WHERE reference=?", (reference,)
                ).fetchone()
                if row is None:
                    missing.append(reference)
                else:
                    rows.append(row)
        for row in rows:
            link = conn.execute(
                "SELECT * FROM delivery_links WHERE reference=?", (row["reference"],)
            ).fetchone()
            if link is None:
                # A committed task which lost its link is adopted, not duplicated.
                orphan = conn.execute(
                    "SELECT * FROM tasks WHERE legacy_reference=?",
                    (row["reference"],),
                ).fetchone()
                if orphan:
                    link = conn.execute(
                        "SELECT * FROM delivery_links WHERE task_id=?", (orphan["task_id"],)
                    ).fetchone()
                if link is None:
                    _create_task_from_delivery(conn, row, batch, now)
                    link = conn.execute(
                        "SELECT * FROM delivery_links WHERE reference=?",
                        (row["reference"],),
                    ).fetchone()
                    migrated.append(link_public(conn, link))
                    continue
            _replay_link(conn, link, batch, now)
            link = conn.execute(
                "SELECT * FROM delivery_links WHERE reference=?", (row["reference"],)
            ).fetchone()
            replayed.append(link_public(conn, link))
        links = [
            link_public(conn, link)
            for link in conn.execute("SELECT * FROM delivery_links ORDER BY legacy_id").fetchall()
        ]
        reclaimable = [item["reference"] for item in links if item["reclaimable"]]
        completed = [item["reference"] for item in links if item["status"] == "completed"]
        mode = _mode(conn)
        return {
            "ok": True,
            "batch": batch,
            "mode": mode,
            "migrated": migrated,
            "replayed": replayed,
            "missing": missing,
            "links": links,
            "original_references": {
                item["reference"]: item["task_id"] for item in links
            },
            "reclaimable": reclaimable,
            "completed": completed,
        }


def reconcile_migrations() -> dict[str, int]:
    with transaction() as conn:
        before = conn.execute("SELECT COUNT(*) FROM delivery_links").fetchone()[0]
        _reconcile(conn)
        after = conn.execute("SELECT COUNT(*) FROM delivery_links").fetchone()[0]
    return {"links": after, "repaired": after - before}


def list_links(batch: str | None = None) -> list[dict[str, Any]]:
    conn = connect()
    try:
        ensure_schema(conn)
        if batch:
            rows = conn.execute(
                "SELECT * FROM delivery_links WHERE batch=? OR last_batch=? "
                "ORDER BY legacy_id",
                (batch, batch),
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM delivery_links ORDER BY legacy_id").fetchall()
        return [link_public(conn, row) for row in rows]
    finally:
        conn.close()


def find_link(reference: str) -> dict[str, Any] | None:
    conn = connect()
    try:
        ensure_schema(conn)
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE reference=? OR task_id=?",
            (reference, reference),
        ).fetchone()
        return link_public(conn, link) if link else None
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# legacy queue operations


def _legacy_public_task(conn: sqlite3.Connection, task: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": None,
        "reference": task["legacy_reference"] or task["task_ref"],
        "message": task["message"],
        "state": _state(task["status"], task["lease_until"]),
        "worker": task["worker"],
        "task_id": task["task_id"],
        "migrated": False,
        "source": "business",
    }


def enqueue_delivery(reference: str, message: str) -> dict[str, Any]:
    with transaction() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO deliveries(reference,message,created_at) VALUES (?,?,?)",
                (reference, message, _now()),
            )
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (reference,)
            ).fetchone()
        if row["message"] != message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return delivery_public(conn, row)


def list_deliveries() -> list[dict[str, Any]]:
    conn = connect()
    try:
        ensure_schema(conn)
        items = [
            delivery_public(conn, row)
            for row in conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100")
        ]
        # New-client-only records remain visible after a rollback.  Linked tasks
        # are already represented by their delivery, so only standalone rows are added.
        standalone = conn.execute(
            "SELECT * FROM tasks WHERE legacy_reference IS NULL ORDER BY id DESC LIMIT 100"
        ).fetchall()
        seen = {item["reference"] for item in items}
        for task in standalone:
            reference = task["legacy_reference"] or task["task_ref"]
            if reference in seen:
                continue
            items.append(_legacy_public_task(conn, task))
            seen.add(reference)
        return items[:100]
    finally:
        conn.close()


def get_delivery(key: str | int) -> dict[str, Any] | None:
    conn = connect()
    try:
        ensure_schema(conn)
        if isinstance(key, int) or (isinstance(key, str) and key.isdigit()):
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (int(key),)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (str(key),)
            ).fetchone()
        if row is not None:
            link = _link_for_delivery(conn, row)
            result = delivery_public(conn, row)
            result["migration"] = link_public(conn, link) if link else None
            return result
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE reference=? OR task_id=?",
            (str(key), str(key)),
        ).fetchone()
        if link:
            return link_public(conn, link)
        task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (str(key),)).fetchone()
        return task_public(task) if task else None
    finally:
        conn.close()


def claim_delivery(worker: str) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        candidates = conn.execute(
            "SELECT d.*, l.task_id AS linked_task FROM deliveries d "
            "LEFT JOIN delivery_links l ON l.reference=d.reference "
            "WHERE d.done=0 ORDER BY d.id"
        ).fetchall()
        chosen = None
        for row in candidates:
            task = (
                conn.execute(
                    "SELECT * FROM tasks WHERE task_id=?", (row["linked_task"],)
                ).fetchone()
                if row["linked_task"]
                else None
            )
            if task and task["status"] == "completed":
                conn.execute(
                    "UPDATE deliveries SET done=1 WHERE id=?", (row["id"],)
                )
                continue
            lease = task["lease_until"] if task else row["expires"]
            if (lease or 0) > now:
                continue
            chosen = (row, task)
            break
        if chosen is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        row, task = chosen
        token = uuid4().hex
        expires = now + 60
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=?,done=0 WHERE id=?",
            (worker, token, expires, row["id"]),
        )
        if task:
            conn.execute(
                "UPDATE tasks SET status='claimed',worker=?,token=?,"
                "lease_until=?,dispatched_at=? WHERE id=?",
                (worker, token, expires, now, task["id"]),
            )
        return {
            "id": row["id"],
            "task_id": task["task_id"] if task else None,
            "token": token,
            "expires": expires,
            "lease_until": expires,
        }


def _complete_task(
    conn: sqlite3.Connection,
    task: sqlite3.Row,
    now: float,
    result: str,
    summary: str,
) -> None:
    conn.execute(
        "UPDATE tasks SET status='completed',result=?,summary=?,completed_at=? "
        "WHERE id=?",
        (result, summary, now, task["id"]),
    )
    link = conn.execute(
        "SELECT * FROM delivery_links WHERE task_id=?", (task["task_id"],)
    ).fetchone()
    if link:
        # Mirror the completion so the legacy view agrees.  The claimant is the
        # worker that actually held the lease, not whoever's receipt arrived last.
        conn.execute(
            "UPDATE deliveries SET done=1,completed_at=?,worker=?,token=?,"
            "expires=? WHERE reference=?",
            (
                now,
                task["worker"],
                task["token"],
                task["lease_until"],
                link["reference"],
            ),
        )


def acknowledge_delivery(job_id: int, token: str) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        task = _task_for_delivery(conn, row)
        if task is not None:
            if task["status"] == "completed":
                if task["token"] != token:
                    raise HTTPException(409, "租约已失效，重新领取后确认")
                return {
                    "id": job_id,
                    "task_id": task["task_id"],
                    "state": "已完成",
                    "completed_by": task["worker"],
                    "completed_at": task["completed_at"],
                    "replayed": True,
                }
            if task["status"] != "claimed" or task["token"] != token:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            if (task["lease_until"] or 0) <= now:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            _complete_task(conn, task, now, "完成", "")
            return {
                "id": job_id,
                "task_id": task["task_id"],
                "state": "已完成",
                "completed_by": task["worker"],
                "completed_at": now,
            }
        if row["done"]:
            if row["token"] != token:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            return {
                "id": job_id,
                "state": "已完成",
                "completed_by": row["worker"],
                "completed_at": row["completed_at"],
                "replayed": True,
            }
        if row["token"] != token or (row["expires"] or 0) <= now:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE deliveries SET done=1,completed_at=? WHERE id=?", (now, job_id)
        )
        return {
            "id": job_id,
            "state": "已完成",
            "completed_by": row["worker"],
            "completed_at": now,
        }


def renew_delivery_lease(job_id: int, token: str, duration_minutes: int) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        task = _task_for_delivery(conn, row)
        if task is not None:
            if task["status"] != "claimed" or task["token"] != token:
                raise HTTPException(404, "租约不存在")
            new_lease = max(now, task["lease_until"] or now) + duration_minutes * 60
            conn.execute(
                "UPDATE tasks SET lease_until=? WHERE id=?", (new_lease, task["id"])
            )
            conn.execute(
                "UPDATE deliveries SET expires=?,token=? WHERE id=?",
                (new_lease, task["token"], job_id),
            )
            return {
                "ok": True,
                "id": job_id,
                "task_id": task["task_id"],
                "lease_until": new_lease,
                "lease_until_readable": datetime.fromtimestamp(new_lease).isoformat(),
            }
        if row["done"] or row["token"] != token:
            raise HTTPException(404, "租约不存在")
        new_lease = max(now, row["expires"] or now) + duration_minutes * 60
        conn.execute("UPDATE deliveries SET expires=? WHERE id=?", (new_lease, job_id))
        return {
            "ok": True,
            "id": job_id,
            "lease_until": new_lease,
            "lease_until_readable": datetime.fromtimestamp(new_lease).isoformat(),
        }


# ---------------------------------------------------------------------------
# business queue operations


def create_task(
    task_type: str, task_ref: str, message: str, priority: int
) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        route = conn.execute(
            "SELECT endpoint_name FROM route_rules WHERE message_type=? AND enabled=1 "
            "ORDER BY priority LIMIT 1",
            (task_type,),
        ).fetchone()
        target = route["endpoint_name"] if route else None
        task_id = _new_task_id(now)
        conn.execute(
            "INSERT INTO tasks(task_id,task_type,task_ref,message,priority,"
            "target_endpoint,status,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (task_id, task_type, task_ref, message, priority, target, "pending", now),
        )
        return {
            "ok": True,
            "task_id": task_id,
            "target_endpoint": target or "待路由",
            "status": "pending",
            "message": f"任务{task_id}已入队",
        }


def claim_task(worker: str) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        row = conn.execute(
            "SELECT * FROM tasks WHERE status='pending' OR "
            "(status='claimed' AND COALESCE(lease_until,0)<=?) "
            "ORDER BY priority DESC, COALESCE(created_at,0), id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, detail="暂无可领取的任务")
        token = uuid4().hex
        lease_until = now + 3600
        conn.execute(
            "UPDATE tasks SET status='claimed',worker=?,token=?,lease_until=?,"
            "dispatched_at=? WHERE id=?",
            (worker, token, lease_until, now, row["id"]),
        )
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE task_id=?", (row["task_id"],)
        ).fetchone()
        if link:
            conn.execute(
                "UPDATE deliveries SET worker=?,token=?,expires=?,done=0 "
                "WHERE reference=?",
                (worker, token, lease_until, link["reference"]),
            )
            conn.execute(
                "UPDATE deliveries SET completed_at=NULL "
                "WHERE reference=? AND done=0",
                (link["reference"],),
            )
        return {
            "ok": True,
            "task_id": row["task_id"],
            "task_type": row["task_type"],
            "task_ref": row["task_ref"],
            "reference": row["legacy_reference"] or row["task_ref"],
            "token": token,
            "lease_until": lease_until,
            "lease_until_readable": datetime.fromtimestamp(lease_until).isoformat(),
        }


def acknowledge_task(token: str, result: str = "完成", summary: str = "") -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        task = _task_by_token(conn, token)
        if task is None:
            raise HTTPException(404, detail="租约无效或任务不存在")
        if task["status"] == "completed":
            return {
                "ok": True,
                "task_id": task["task_id"],
                "status": "completed",
                "completed_by": task["worker"],
                "completed_at": task["completed_at"],
                "completed": True,
                "replayed": True,
                "dispatch_to_complete_hours": round(
                    ((task["completed_at"] or now) - (task["created_at"] or now)) / 3600, 2
                ),
            }
        if (task["lease_until"] or 0) < now:
            raise HTTPException(409, detail="租约已过期，请重新领取")
        _complete_task(conn, task, now, result, summary)
        return {
            "ok": True,
            "task_id": task["task_id"],
            "reference": task["legacy_reference"] or task["task_ref"],
            "status": "completed",
            "completed_by": task["worker"],
            "completed_at": now,
            "completed": True,
            "dispatch_to_complete_hours": round(
                (now - (task["created_at"] or now)) / 3600, 2
            ),
        }


def renew_task_lease(token: str, duration_minutes: int) -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        task = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (token,)
        ).fetchone()
        if task is None:
            raise HTTPException(404, detail="租约不存在")
        # Keep the original credential: renewal extends the same token instead
        # of forcing the field to discard a lease it already holds.
        new_lease = max(now, task["lease_until"] or now) + duration_minutes * 60
        conn.execute("UPDATE tasks SET lease_until=? WHERE id=?", (new_lease, task["id"]))
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE task_id=?", (task["task_id"],)
        ).fetchone()
        if link:
            conn.execute(
                "UPDATE deliveries SET expires=?,token=? WHERE reference=?",
                (new_lease, task["token"], link["reference"]),
            )
        return {
            "ok": True,
            "task_id": task["task_id"],
            "reference": task["legacy_reference"] or task["task_ref"],
            "token": task["token"],
            "lease_until": new_lease,
            "lease_until_readable": datetime.fromtimestamp(new_lease).isoformat(),
        }


def auto_release_expired() -> dict[str, Any]:
    now = _now()
    with transaction() as conn:
        expired = conn.execute(
            "SELECT * FROM tasks WHERE status='claimed' AND COALESCE(lease_until,0)<?",
            (now,),
        ).fetchall()
        for task in expired:
            conn.execute(
                "UPDATE tasks SET status='pending',worker=NULL,token=NULL,"
                "lease_until=NULL,dispatched_at=NULL WHERE id=?",
                (task["id"],),
            )
            link = conn.execute(
                "SELECT * FROM delivery_links WHERE task_id=?", (task["task_id"],)
            ).fetchone()
            if link:
                conn.execute(
                    "UPDATE deliveries SET worker=NULL,token=NULL,expires=NULL "
                    "WHERE reference=?",
                    (link["reference"],),
                )
        return {
            "ok": True,
            "released_count": len(expired),
            "message": f"已释放{len(expired)}条过期租约",
        }


def list_tasks(
    status: str | None = None,
    task_type: str | None = None,
    reference: str | None = None,
    task_id: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    conn = connect()
    try:
        ensure_schema(conn)
        query = "SELECT * FROM tasks WHERE 1=1"
        params: list[Any] = []
        if status:
            query += " AND status=?"
            params.append(status)
        if task_type:
            query += " AND task_type=?"
            params.append(task_type)
        if reference:
            query += " AND (legacy_reference=? OR task_ref=?)"
            params.extend([reference, reference])
        if task_id:
            query += " AND task_id=?"
            params.append(task_id)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        return [task_public(row) for row in conn.execute(query, params).fetchall()]
    finally:
        conn.close()


def tasks_for_reference_or_task(key: str) -> list[dict[str, Any]]:
    """All tasks reachable through a reference or a task id (distinct refs stay distinct)."""
    conn = connect()
    try:
        ensure_schema(conn)
        rows = conn.execute(
            "SELECT * FROM tasks WHERE legacy_reference=? OR task_ref=? OR task_id=? "
            "ORDER BY id",
            (key, key, key),
        ).fetchall()
        return [task_public(row) for row in rows]
    finally:
        conn.close()


def find_task(key: str) -> dict[str, Any] | None:
    conn = connect()
    try:
        ensure_schema(conn)
        row = conn.execute(
            "SELECT * FROM tasks WHERE task_id=? OR legacy_reference=? OR task_ref=? "
            "ORDER BY id DESC LIMIT 1",
            (key, key, key),
        ).fetchone()
        if row is None:
            return None
        result = task_public(row)
        link = conn.execute(
            "SELECT * FROM delivery_links WHERE task_id=? OR reference=?",
            (row["task_id"], row["legacy_reference"] or ""),
        ).fetchone()
        result["migration"] = link_public(conn, link) if link else None
        return result
    finally:
        conn.close()


def rollback(batch: str | None = None) -> dict[str, Any]:
    """Switch the entry point back to legacy without deleting any history."""
    with transaction() as conn:
        conn.execute(
            "INSERT INTO dispatch_meta(key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (MODE_KEY, MODE_LEGACY),
        )
    links = list_links(batch)
    return {
        "ok": True,
        "mode": MODE_LEGACY,
        "links": links,
        "reclaimable": [item["reference"] for item in links if item["reclaimable"]],
        "completed": [item["reference"] for item in links if item["status"] == "completed"],
        "history_retained": True,
        "tasks_exclusive_completed": [
            task["task_id"]
            for task in list_tasks(status="completed", limit=200)
            if not task.get("legacy_reference")
        ],
    }
