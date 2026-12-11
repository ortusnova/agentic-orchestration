"""Operator goals, unified ranked attention inbox, and audited HITL gate resolutions.

Backed by :class:`workbench.execution_store.ExecutionStore` (CNPG PostgreSQL
with SQLite test/dev fallback). Authoritative story approvals remain signed Git
commits in the spec store (``plan-decisions-in-git``); inbox items marked
``decision_mode="signed_git"`` are never forged or approved in the database and
instead hand off to ``planlib decide`` / ``approve-stories``.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable

from .execution_store import (
    ATTENTION_KINDS as INBOX_KINDS,
    BACKLOG_ATTENTION_KINDS,
    GOAL_STATUSES,
    KIND_RANK,
    RUNTIME_ATTENTION_KINDS,
    SEVERITY_RANK,
    ExecutionStore,
    ExecutionStoreError as AoStoreError,
    rank_attention_items as rank_inbox_items,
)


class AoStore:
    """Thread-safe facade over :class:`ExecutionStore` for ``ao`` goals, inbox, and gate audit logs."""

    def __init__(
        self,
        path: Path | None = None,
        *,
        execution_store: ExecutionStore | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.path = Path(path) if path is not None else None
        self.clock = clock
        if execution_store is not None:
            self._store = execution_store
            self._owns_store = False
        else:
            self._store = ExecutionStore("", fallback_path=self.path, clock=clock)
            self._owns_store = True

    def close(self) -> None:
        if self._owns_store:
            self._store.close()

    # Goals

    def list_goals(self, *, status: str | None = None, project: str | None = None) -> list[dict[str, Any]]:
        return self._store.list_goals(status=status, project=project)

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
        return self._store.add_goal(
            title=title,
            description=description,
            priority=priority,
            project=project,
            tags=tags,
            created_by=created_by,
            goal_id=goal_id,
        )

    def set_goal_status(self, goal_id: str, status: str, *, reason: str = "") -> dict[str, Any]:
        return self._store.set_goal_status(goal_id, status, reason=reason)

    def reprioritize_goal(self, goal_id: str, priority: int, *, reason: str = "") -> dict[str, Any]:
        return self._store.reprioritize_goal(goal_id, priority, reason=reason)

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
        category = "backlog" if kind.strip().lower() in BACKLOG_ATTENTION_KINDS else "runtime"
        return self._store.create_attention_item(
            kind=kind,
            title=title,
            category=category,
            summary=summary,
            source=source,
            severity=severity,
            decision_mode=decision_mode,
            decision_command=decision_command,
            workstream_id=workstream_id,
            gate_id=gate_id,
            project=project,
            environment=environment,
            url=url,
            dedup_key=dedup_key,
            metadata=metadata,
            item_id=item_id,
        )

    def list_inbox(
        self,
        *,
        kind: str | None = None,
        category: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
    ) -> list[dict[str, Any]]:
        return self._store.list_attention_items(
            kind=kind,
            category=category,
            severity=severity,
            project=project,
            include_resolved=include_resolved,
        )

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
        return self._store.resolve_gate(
            gate_id,
            decision,
            actor_key=actor_key,
            actor_name=actor_name,
            reason=reason,
            comment=comment,
        )

    def gate_audits(self, gate_id: str) -> list[dict[str, Any]]:
        return self._store.gate_audits(gate_id)


__all__ = [
    "AoStore",
    "AoStoreError",
    "BACKLOG_ATTENTION_KINDS",
    "GOAL_STATUSES",
    "INBOX_KINDS",
    "KIND_RANK",
    "RUNTIME_ATTENTION_KINDS",
    "SEVERITY_RANK",
    "rank_inbox_items",
]
