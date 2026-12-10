"""SQLite backing store for operator goals, the ranked attention inbox,
and audited runtime HITL gate resolutions.

Authoritative story approvals remain signed Git commits in the spec store
(``plan-decisions-in-git``); inbox items marked ``decision_mode="signed_git"``
are never forged or approved in SQLite and instead hand off to
``planlib decide``.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from .escalations import normalize_severity
from .plan_overlay import decide_command

INBOX_KINDS = ("hitl_gate", "arch_boundary", "release_promotion", "incident_brief", "escalation")
SEVERITY_RANK = {"critical": 0, "high": 1, "medium": 2, "low": 3}
KIND_RANK = {"incident_brief": 0, "escalation": 0, "hitl_gate": 1, "release_promotion": 2, "arch_boundary": 3}
GOAL_STATUSES = ("active", "paused", "completed", "cancelled")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ao_goals (
  id             TEXT PRIMARY KEY,
  title          TEXT NOT NULL,
  description    TEXT NOT NULL DEFAULT '',
  status         TEXT NOT NULL DEFAULT 'active',
  priority       INTEGER NOT NULL DEFAULT 50,
  project        TEXT NOT NULL DEFAULT '',
  tags_json      TEXT NOT NULL DEFAULT '[]',
  created_by     TEXT NOT NULL DEFAULT '',
  created_at     REAL NOT NULL,
  updated_at     REAL NOT NULL,
  status_reason  TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS ao_inbox_items (
  id                TEXT PRIMARY KEY,
  kind              TEXT NOT NULL,
  source            TEXT NOT NULL DEFAULT '',
  severity          TEXT NOT NULL DEFAULT 'medium',
  title             TEXT NOT NULL,
  summary           TEXT NOT NULL DEFAULT '',
  status            TEXT NOT NULL DEFAULT 'pending',
  decision_mode     TEXT NOT NULL DEFAULT 'runtime_hitl',
  decision_command  TEXT NOT NULL DEFAULT '',
  workstream_id     TEXT NOT NULL DEFAULT '',
  gate_id           TEXT NOT NULL DEFAULT '',
  project           TEXT NOT NULL DEFAULT '',
  environment       TEXT NOT NULL DEFAULT '',
  url               TEXT NOT NULL DEFAULT '',
  dedup_key         TEXT NOT NULL DEFAULT '',
  metadata_json     TEXT NOT NULL DEFAULT '{}',
  created_at        REAL NOT NULL,
  resolved_at       REAL,
  resolved_by       TEXT NOT NULL DEFAULT '',
  resolution        TEXT NOT NULL DEFAULT '',
  resolution_reason TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS ao_inbox_gate_id ON ao_inbox_items (gate_id);
CREATE INDEX IF NOT EXISTS ao_inbox_status ON ao_inbox_items (status);

CREATE TABLE IF NOT EXISTS ao_gate_audit (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  gate_id     TEXT NOT NULL,
  decision    TEXT NOT NULL,
  actor_key   TEXT NOT NULL,
  actor_name  TEXT NOT NULL,
  reason      TEXT NOT NULL DEFAULT '',
  comment     TEXT NOT NULL DEFAULT '',
  created_at  REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS ao_gate_audit_gate ON ao_gate_audit (gate_id);
"""


class AoStoreError(Exception):
    """Domain error surfaced as a structured HTTP error by ``ao_routes``."""

    def __init__(self, status: int, code: str, message: str, *, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = dict(extra or {})


def rank_inbox_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deterministically rank inbox items: highest severity first, then
    most urgent kind, then oldest first."""
    return sorted(
        items,
        key=lambda item: (
            0 if item.get("status", "pending") == "pending" else 1,
            SEVERITY_RANK.get(normalize_severity(item.get("severity")), 9),
            KIND_RANK.get(str(item.get("kind") or "").lower(), 9),
            float(item.get("created_at") or 0.0),
            str(item.get("id") or ""),
        ),
    )


def _goal_row(row: sqlite3.Row) -> dict[str, Any]:
    try:
        tags = json.loads(row["tags_json"])
    except ValueError:
        tags = []
    return {
        "id": row["id"],
        "title": row["title"],
        "description": row["description"],
        "status": row["status"],
        "priority": row["priority"],
        "project": row["project"],
        "tags": tags if isinstance(tags, list) else [],
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "status_reason": row["status_reason"],
    }


def _inbox_row(row: sqlite3.Row) -> dict[str, Any]:
    try:
        metadata = json.loads(row["metadata_json"])
    except ValueError:
        metadata = {}
    return {
        "id": row["id"],
        "kind": row["kind"],
        "source": row["source"],
        "severity": row["severity"],
        "title": row["title"],
        "summary": row["summary"],
        "status": row["status"],
        "decision_mode": row["decision_mode"],
        "decision_command": row["decision_command"],
        "workstream_id": row["workstream_id"],
        "gate_id": row["gate_id"],
        "project": row["project"],
        "environment": row["environment"],
        "url": row["url"],
        "dedup_key": row["dedup_key"],
        "metadata": metadata if isinstance(metadata, dict) else {},
        "created_at": row["created_at"],
        "resolved_at": row["resolved_at"],
        "resolved_by": row["resolved_by"] or None,
        "resolution": row["resolution"] or None,
        "resolution_reason": row["resolution_reason"] or None,
    }


class AoStore:
    """Thread-safe SQLite store for ``ao`` goals, attention inbox, and gate audit logs."""

    def __init__(self, path: Path, *, clock: Callable[[], float] = time.time):
        self.path = Path(path)
        self.clock = clock
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    def close(self) -> None:
        with self._lock:
            self._closed = True
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    @property
    def _db(self) -> sqlite3.Connection:
        with self._lock:
            if self._closed:
                raise AoStoreError(503, "store_closed", "the ao store is shutting down")
            if self._conn is None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                conn = sqlite3.connect(self.path, check_same_thread=False)
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA journal_mode=WAL")
                conn.executescript(_SCHEMA)
                conn.commit()
                self._conn = conn
            return self._conn

    # Goals

    def list_goals(self, *, status: str | None = None, project: str | None = None) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status.strip().lower())
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM ao_goals {where} ORDER BY priority ASC, created_at ASC, id ASC",
                params,
            ).fetchall()
        return [_goal_row(r) for r in rows]

    def add_goal(
        self,
        *,
        title: str,
        description: str = "",
        priority: int = 50,
        project: str = "",
        tags: list[str] | None = None,
        created_by: str = "",
        goal_id: str | None = None,
    ) -> dict[str, Any]:
        clean_title = " ".join(title.split()).strip()
        if not clean_title:
            raise AoStoreError(400, "invalid_goal", "goal title is required")
        if priority < 0 or priority > 1000:
            raise AoStoreError(400, "invalid_priority", "priority must be between 0 and 1000")
        gid = (goal_id or f"goal-{uuid.uuid4().hex[:8]}").strip()
        now = self.clock()
        clean_tags = [t.strip() for t in (tags or []) if t and t.strip()]
        with self._lock:
            try:
                self._db.execute(
                    """
                    INSERT INTO ao_goals
                      (id, title, description, status, priority, project, tags_json, created_by, created_at, updated_at, status_reason)
                    VALUES (?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, '')
                    """,
                    (gid, clean_title, description.strip(), int(priority), project.strip(), json.dumps(clean_tags), created_by, now, now),
                )
                self._db.commit()
            except sqlite3.IntegrityError as exc:
                raise AoStoreError(409, "goal_exists", f"goal {gid!r} already exists") from exc
            row = self._db.execute("SELECT * FROM ao_goals WHERE id = ?", (gid,)).fetchone()
        return _goal_row(row)

    def _get_goal_row(self, goal_id: str) -> sqlite3.Row:
        row = self._db.execute("SELECT * FROM ao_goals WHERE id = ?", (goal_id,)).fetchone()
        if row is None:
            raise AoStoreError(404, "goal_not_found", f"goal {goal_id!r} was not found")
        return row

    def set_goal_status(self, goal_id: str, status: str, *, reason: str = "") -> dict[str, Any]:
        if status not in GOAL_STATUSES:
            raise AoStoreError(400, "invalid_status", f"status must be one of {', '.join(GOAL_STATUSES)}")
        now = self.clock()
        with self._lock:
            self._get_goal_row(goal_id)
            self._db.execute(
                "UPDATE ao_goals SET status = ?, status_reason = ?, updated_at = ? WHERE id = ?",
                (status, reason.strip(), now, goal_id),
            )
            self._db.commit()
            row = self._db.execute("SELECT * FROM ao_goals WHERE id = ?", (goal_id,)).fetchone()
        return _goal_row(row)

    def reprioritize_goal(self, goal_id: str, priority: int, *, reason: str = "") -> dict[str, Any]:
        if priority < 0 or priority > 1000:
            raise AoStoreError(400, "invalid_priority", "priority must be between 0 and 1000")
        now = self.clock()
        with self._lock:
            self._get_goal_row(goal_id)
            self._db.execute(
                "UPDATE ao_goals SET priority = ?, status_reason = COALESCE(NULLIF(?, ''), status_reason), updated_at = ? WHERE id = ?",
                (int(priority), reason.strip(), now, goal_id),
            )
            self._db.commit()
            row = self._db.execute("SELECT * FROM ao_goals WHERE id = ?", (goal_id,)).fetchone()
        return _goal_row(row)

    # Attention inbox

    def create_inbox_item(
        self,
        *,
        kind: str,
        title: str,
        summary: str = "",
        source: str = "",
        severity: str = "medium",
        decision_mode: str = "runtime_hitl",
        decision_command: str = "",
        workstream_id: str = "",
        gate_id: str = "",
        project: str = "",
        environment: str = "",
        url: str = "",
        dedup_key: str = "",
        metadata: dict[str, Any] | None = None,
        item_id: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        clean_kind = kind.strip().lower()
        if clean_kind not in INBOX_KINDS:
            raise AoStoreError(400, "invalid_kind", f"kind must be one of {', '.join(INBOX_KINDS)}")
        clean_title = " ".join(title.split()).strip()
        if not clean_title:
            raise AoStoreError(400, "invalid_inbox_item", "inbox item title is required")
        clean_mode = decision_mode.strip().lower() or "runtime_hitl"
        if clean_mode not in ("runtime_hitl", "signed_git"):
            raise AoStoreError(400, "invalid_decision_mode", "decision_mode must be runtime_hitl or signed_git")
        iid = (item_id or f"{clean_kind.replace('_', '-')}-{uuid.uuid4().hex[:8]}").strip()
        gid = (gate_id or iid).strip()
        sev = normalize_severity(severity)
        now = self.clock()
        with self._lock:
            existing = self._db.execute("SELECT * FROM ao_inbox_items WHERE id = ?", (iid,)).fetchone()
            if existing is not None:
                return _inbox_row(existing), False
            self._db.execute(
                """
                INSERT INTO ao_inbox_items
                  (id, kind, source, severity, title, summary, status, decision_mode, decision_command,
                   workstream_id, gate_id, project, environment, url, dedup_key, metadata_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    iid,
                    clean_kind,
                    source.strip(),
                    sev,
                    clean_title,
                    summary.strip(),
                    clean_mode,
                    decision_command.strip(),
                    workstream_id.strip(),
                    gid,
                    project.strip(),
                    environment.strip(),
                    url.strip(),
                    dedup_key.strip(),
                    json.dumps(metadata or {}),
                    now,
                ),
            )
            self._db.commit()
            row = self._db.execute("SELECT * FROM ao_inbox_items WHERE id = ?", (iid,)).fetchone()
        return _inbox_row(row), True

    def list_inbox(
        self,
        *,
        kind: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if not include_resolved:
            clauses.append("status = 'pending'")
        if kind:
            clauses.append("kind = ?")
            params.append(kind.strip().lower())
        if severity:
            clauses.append("severity = ?")
            params.append(normalize_severity(severity))
        if project:
            clauses.append("project = ?")
            params.append(project.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._db.execute(f"SELECT * FROM ao_inbox_items {where}", params).fetchall()
        return rank_inbox_items([_inbox_row(r) for r in rows])

    def resolve_gate(
        self,
        gate_id: str,
        decision: str,
        *,
        actor_key: str,
        actor_name: str,
        reason: str = "",
        comment: str = "",
    ) -> dict[str, Any]:
        action = decision.strip().lower()
        if action not in ("approve", "reject"):
            raise AoStoreError(400, "invalid_decision", "decision must be 'approve' or 'reject'")
        now = self.clock()
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM ao_inbox_items WHERE gate_id = ? OR id = ? LIMIT 1",
                (gate_id, gate_id),
            ).fetchone()
            if row is None:
                raise AoStoreError(404, "gate_not_found", f"no pending gate {gate_id!r} was found")
            item = _inbox_row(row)
            if item["decision_mode"] == "signed_git":
                stored_cmd = item["decision_command"]
                story_key = (item.get("metadata") or {}).get("story_key") or ""
                if not story_key and stored_cmd.startswith("planlib decide approve "):
                    parts = stored_cmd.split()
                    if len(parts) >= 4:
                        story_key = parts[3]
                story_key = story_key or item["id"]
                if action == "reject":
                    if stored_cmd and not stored_cmd.startswith("planlib decide approve "):
                        cmd = stored_cmd
                    else:
                        cmd = decide_command("withdraw", story_key, reason=True)
                else:
                    cmd = stored_cmd or decide_command("approve", story_key, reason=False)
                raise AoStoreError(
                    409,
                    "signed_decisions",
                    "decisions for this item require a local signed commit in the spec store; run the command on your workstation",
                    extra={"command": cmd, "gate_id": item["gate_id"], "decision": action},
                )
            if item["status"] != "pending":
                raise AoStoreError(
                    409,
                    "gate_already_resolved",
                    f"gate {gate_id!r} is already {item['status']}",
                )
            new_status = "approved" if action == "approve" else "rejected"
            cur = self._db.execute(
                """
                INSERT INTO ao_gate_audit (gate_id, decision, actor_key, actor_name, reason, comment, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (item["gate_id"], action, actor_key, actor_name, reason.strip(), comment.strip(), now),
            )
            audit_id = cur.lastrowid
            self._db.execute(
                """
                UPDATE ao_inbox_items
                SET status = ?, resolved_at = ?, resolved_by = ?, resolution = ?, resolution_reason = ?
                WHERE id = ?
                """,
                (new_status, now, actor_name or actor_key, action, reason.strip(), item["id"]),
            )
            self._db.commit()
            updated = self._db.execute("SELECT * FROM ao_inbox_items WHERE id = ?", (item["id"],)).fetchone()
        return {
            "status": "resolved",
            "audit_id": audit_id,
            "gate_id": item["gate_id"],
            "item_id": item["id"],
            "decision": action,
            "actor": {"key": actor_key, "name": actor_name},
            "reason": reason.strip(),
            "comment": comment.strip(),
            "resolved_at": now,
            "item": _inbox_row(updated),
        }

    def gate_audits(self, gate_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM ao_gate_audit WHERE gate_id = ? ORDER BY id ASC",
                (gate_id,),
            ).fetchall()
        return [dict(r) for r in rows]
