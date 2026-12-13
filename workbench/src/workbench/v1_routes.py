"""Authenticated v1 execution-state, backlog, inbox, delivery, and forge webhook routes.

Routes:
- ``GET  /api/v1/backlog/next``: canonical ``planlib next`` projection backed by live
  CNPG ``deliveries`` and reconciled into ``attention_items``
- ``GET  /api/v1/inbox``: unified ranked attention inbox combining projected
  ``planlib next`` backlog items with Hatchet HITL gates, ``ops-triage`` Incident
  Briefs, ``release-steward`` promotions, and ``arch-boundary`` proposals
- ``POST /api/v1/inbox``: record a runtime human-attention item in ``attention_items``
- ``GET  /api/v1/deliveries``: list recorded merged PR deliveries & ``forge_sync_state``
- ``GET  /api/v1/workstreams``: list tracked runtime workstreams
- ``POST /api/v1/forge/sync``: trigger incremental cursor-backed forge poll sync
- ``POST /api/v1/webhooks/forge`` (and ``/api/v1/webhooks/{forge}``): authenticated
  GitHub/Forgejo merge webhook ingest verifying HMAC signatures with idempotent
  replay handling
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hmac
import logging
from collections import Counter, deque
import json
from pathlib import Path
import re
import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from planlib.forge import ForgeError
from pydantic import BaseModel, Field

from .auth import APPROVER, PLANNER, Identity
from .backlog_projection import empty_backlog, sync_backlog_attention
from .delivery import GitHubClient, GitHubError
from .escalations import EscalationEmitter
from .execution_store import ExecutionStore, ExecutionStoreError
from .files_policy import FilesBindingError, FilesBindingRequest, FilesPolicyEngine
from .forge_sync import (
    MAX_WEBHOOK_BODY,
    ForgeSyncService,
    WebhookAuthError,
    WebhookPayloadError,
)
from .home import group_attention_inbox
from .projects import ProjectManager
from .spec_prs import list_spec_prs, spec_pr_handoff

log = logging.getLogger(__name__)


class V1InboxCreateBody(BaseModel):
    id: str | None = None
    kind: str
    title: str
    summary: str = ""
    source: str = ""
    severity: str = "medium"
    decision_mode: str = "runtime_hitl"
    decision_command: str = ""
    workstream_id: str = ""
    gate_id: str = ""
    project: str = ""
    environment: str = ""
    url: str = ""
    dedup_key: str = ""
    requires_human: bool = True
    prod_ready: bool = True
    metadata: dict[str, Any] = Field(default_factory=dict)


class ForgeSyncBody(BaseModel):
    repositories: list[str] | None = None


class FilesBindingBody(BaseModel):
    uri: str
    mode: str = "ro"
    mount_path: str = "/workspace"
    max_workspace_mb: int | None = None


class SessionGrantRequestBody(BaseModel):
    profile: str
    bindings: list[FilesBindingBody] = Field(default_factory=list)
    session_id: str = ""


class ClientErrorBody(BaseModel):
    kind: str = Field(default="runtime", max_length=64)
    message: str = Field(..., min_length=1, max_length=512)
    source: str = Field(default="", max_length=256)
    path: str = Field(default="", max_length=256)
    route: str = Field(default="", max_length=256)
    status: int | None = Field(default=None, ge=0, le=599)
    count: int = Field(default=1, ge=1, le=1000)


_CLIENT_ERROR_WINDOW_S = 60.0
_CLIENT_ERROR_MAX_PER_WINDOW = 30
_MAX_SNAPSHOT_FILE_BYTES = 1 << 20
_ARCHIVE_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}-(.+)$")
_SUPERSEDED_BY_RE = re.compile(r"(?im)^(?:\*\*|)?superseded[\s_-]*by(?:\*\*|)?\s*:\s*`?([A-Za-z0-9][A-Za-z0-9._-]*)`?")


def _safe_read_text(root: Path, rel_path: str) -> str | None:
    try:
        resolved_root = root.resolve()
        candidate = (resolved_root / rel_path).resolve()
        if not candidate.is_relative_to(resolved_root) or not candidate.is_file():
            return None
        raw = candidate.read_bytes()
        if len(raw) > _MAX_SNAPSHOT_FILE_BYTES:
            return None
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return None


def _extract_superseded_by(proposal: str, design: str) -> str:
    for doc in (proposal, design):
        m = _SUPERSEDED_BY_RE.search(doc)
        if m:
            return m.group(1).strip()
    return ""


def _read_change_snapshot(root: Path, change_id: str, rel_dir: str, abs_dir: Path, *, archived: bool, archive_name: str = "") -> dict[str, Any]:
    proposal = _safe_read_text(root, f"{rel_dir}/proposal.md") or ""
    design = _safe_read_text(root, f"{rel_dir}/design.md") or ""
    tasks_md = _safe_read_text(root, f"{rel_dir}/tasks.md") or ""
    latest_mtime = 0.0
    for fname in ("proposal.md", "design.md", "tasks.md"):
        p = abs_dir / fname
        try:
            if p.is_file() and not p.is_symlink():
                latest_mtime = max(latest_mtime, p.stat().st_mtime)
        except OSError:
            pass
    updated_at = datetime.fromtimestamp(latest_mtime, tz=timezone.utc).isoformat().replace("+00:00", "Z") if latest_mtime > 0 else "0001-01-01T00:00:00Z"
    return {
        "id": change_id,
        "path": rel_dir,
        "proposal": proposal,
        "design": design,
        "tasks_markdown": tasks_md,
        "updated_at": updated_at,
        "archived": archived,
        "archive_name": archive_name,
        "superseded_by": _extract_superseded_by(proposal, design),
    }


def _build_planning_store_snapshot(store_root: Path) -> dict[str, Any]:
    resolved_root = store_root.resolve()
    goals_yaml = _safe_read_text(resolved_root, "goals.yaml") or ""
    files: dict[str, str] = {}
    if goals_yaml:
        files["goals.yaml"] = goals_yaml
    for extra in ("openspec/plan.yaml", "openspec/milestones.yaml"):
        content = _safe_read_text(resolved_root, extra)
        if content is not None:
            files[extra] = content

    changes: list[dict[str, Any]] = []
    changes_root = resolved_root / "openspec" / "changes"
    if changes_root.is_dir():
        for entry in sorted(changes_root.iterdir(), key=lambda p: p.name):
            if not entry.is_dir() or entry.is_symlink():
                continue
            if entry.name == "archive":
                for arch in sorted(entry.iterdir(), key=lambda p: p.name):
                    if not arch.is_dir() or arch.is_symlink():
                        continue
                    m = _ARCHIVE_PREFIX_RE.match(arch.name)
                    cid = m.group(1) if m else arch.name
                    changes.append(
                        _read_change_snapshot(
                            resolved_root,
                            cid,
                            f"openspec/changes/archive/{arch.name}",
                            arch,
                            archived=True,
                            archive_name=arch.name,
                        )
                    )
                continue
            changes.append(
                _read_change_snapshot(
                    resolved_root,
                    entry.name,
                    f"openspec/changes/{entry.name}",
                    entry,
                    archived=False,
                )
            )
    changes.sort(key=lambda c: (bool(c["archived"]), c["id"]))
    return {
        "goals_yaml": goals_yaml,
        "changes": changes,
        "files": files,
    }


def _matches_internal_bearer(expected_token: str, auth_header: str | None) -> bool:
    if not expected_token or not auth_header:
        return False
    scheme, _, token = auth_header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return False
    return hmac.compare_digest(token.strip().encode(), expected_token.strip().encode())


def _store_error(exc: ExecutionStoreError) -> HTTPException:
    detail: dict[str, Any] = {"code": exc.code, "message": exc.message, **exc.extra}
    return HTTPException(status_code=exc.status, detail=detail)


def _aggregate_backlogs(backlogs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    if not backlogs:
        return {**empty_backlog(), "projects": []}
    if len(backlogs) == 1:
        only = next(iter(backlogs.values()))
        return {**only, "projects": [only]}

    # Multi-project merge: tag per-item entries with their project slug while
    # preserving every project's full projection under "projects".
    ready: list[dict[str, Any]] = []
    needs_breakdown: list[dict[str, Any]] = []
    operator_tasks: list[dict[str, Any]] = []
    metal_tasks: list[dict[str, Any]] = []
    unattached: list[dict[str, Any]] = []
    milestones: list[dict[str, Any]] = []
    missing_linked: list[dict[str, Any]] = []
    done_active: list[dict[str, Any]] = []
    unlinked: list[str] = []
    drift_present = False
    drift_has_error = False
    deliveries_recorded: list[str] = []

    ordered = [backlogs[slug] for slug in sorted(backlogs)]
    for doc in ordered:
        slug = doc["project"]
        ready += [{**item, "project": slug} for item in doc.get("ready") or []]
        needs_breakdown += [{**item, "project": slug} for item in doc.get("needs_breakdown") or []]
        operator_tasks += [{**item, "project": slug} for item in doc.get("operator_tasks") or []]
        metal_tasks += [{**item, "project": slug} for item in doc.get("metal_tasks") or []]
        unattached += [{**item, "project": slug} for item in doc.get("unattached_changes") or []]
        milestones += [{**item, "project": slug} for item in doc.get("milestones") or []]
        deliveries_recorded += list(doc.get("deliveries_recorded") or [])
        gd = doc.get("goals_drift") or {}
        if gd.get("present"):
            drift_present = True
            if gd.get("error"):
                drift_has_error = True
            missing_linked += [{**x, "project": slug} for x in gd.get("missing_linked_changes") or []]
            done_active += [{**x, "project": slug} for x in gd.get("done_goal_active_changes") or []]
            unlinked += [f"{slug}:{c}" for c in gd.get("unlinked_changes") or []]

    return {
        "project": None,
        "source_digest": "",
        "offline": all(bool(d.get("offline")) for d in ordered),
        "goal": None,
        "next_milestone": None,
        "critical_path": [],
        "milestones": milestones,
        "ready": ready,
        "needs_breakdown": needs_breakdown,
        "operator_tasks": operator_tasks,
        "metal_tasks": metal_tasks,
        "unattached_changes": unattached,
        "goals_drift": {
            "present": drift_present,
            "path": None,
            "has_drift": bool(drift_has_error or missing_linked or done_active or unlinked),
            "missing_linked_changes": missing_linked,
            "done_goal_active_changes": done_active,
            "unlinked_changes": unlinked,
        },
        "deliveries_recorded": sorted(set(deliveries_recorded)),
        "projects": ordered,
    }


def v1_router(
    projects: ProjectManager,
    store: ExecutionStore,
    forge_sync: ForgeSyncService,
    require_role,
    escalation_emitter: EscalationEmitter | None = None,
    github: GitHubClient | None = None,
    files_policy: FilesPolicyEngine | None = None,
    internal_token: str = "",
    current_identity=None,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1")
    planner = require_role(PLANNER)
    approver = require_role(APPROVER)

    @router.get("/backlog/next")
    async def backlog_next(
        project: str | None = None,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        if project:
            projects.get(project)  # 404 if unknown
        backlogs = await asyncio.to_thread(sync_backlog_attention, projects, store, project=project)
        return _aggregate_backlogs(backlogs)

    @router.get("/inbox")
    async def list_inbox(
        kind: str | None = None,
        category: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
        refresh: bool = True,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        if project and project in projects.runtimes and refresh:
            await asyncio.to_thread(sync_backlog_attention, projects, store, project=project)
        elif not project and refresh:
            await asyncio.to_thread(sync_backlog_attention, projects, store)

        items = await asyncio.to_thread(
            store.list_attention_items,
            kind=kind,
            category=category,
            severity=severity,
            project=project,
            include_resolved=include_resolved,
        )
        grouped = group_attention_inbox(items)
        by_kind = dict(Counter(item["kind"] for item in items))
        by_severity = dict(Counter(item["severity"] for item in items))
        by_category = dict(Counter(item["category"] for item in items))
        return {
            "items": grouped["items"],
            "groups": grouped["groups"],
            "counts": {
                "total": len(items),
                "by_group": grouped["counts"]["by_group"],
                "by_kind": by_kind,
                "by_severity": by_severity,
                "by_category": by_category,
            },
        }

    @router.post("/inbox", status_code=201)
    async def create_inbox_item(
        body: V1InboxCreateBody,
        who: Identity = Depends(approver),
    ) -> JSONResponse:
        try:
            item, created = await asyncio.to_thread(
                store.create_attention_item,
                kind=body.kind,
                title=body.title,
                summary=body.summary,
                source=body.source,
                severity=body.severity,
                decision_mode=body.decision_mode,
                decision_command=body.decision_command,
                workstream_id=body.workstream_id,
                gate_id=body.gate_id,
                project=body.project,
                environment=body.environment,
                url=body.url,
                dedup_key=body.dedup_key,
                metadata=body.metadata,
                item_id=body.id,
            )
        except ExecutionStoreError as exc:
            raise _store_error(exc) from exc

        emit_info: dict[str, Any] | None = None
        if created and escalation_emitter is not None:
            notify_payload = {
                **item,
                "requires_human": body.requires_human,
                "prod_ready": body.prod_ready,
            }
            emit_result = await escalation_emitter.emit(notify_payload, event="created")
            emit_info = emit_result.to_dict()
        log.info("v1 inbox: %s recorded %s (%s, created=%s)", who.key, item["id"], item["kind"], created)
        projects.rebuild_hubs(item.get("project") or "")
        return JSONResponse(
            {"item": item, "created": created, "escalation": emit_info},
            status_code=201 if created else 200,
        )

    @router.get("/deliveries")
    async def list_deliveries(
        project: str | None = None,
        change: str | None = None,
        plan_key: str | None = None,
        repository: str | None = None,
        source: str | None = None,
        limit: int = 200,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        deliveries = await asyncio.to_thread(
            store.list_deliveries,
            project=project,
            change=change,
            plan_key=plan_key,
            repository=repository,
            source=source,
            limit=limit,
        )
        sync_state = await asyncio.to_thread(store.list_sync_states, repository=repository)
        return {
            "deliveries": deliveries,
            "total": len(deliveries),
            "sync_state": sync_state,
        }

    @router.get("/workstreams")
    async def list_workstreams(
        project: str | None = None,
        plan_key: str | None = None,
        status: str | None = None,
        kind: str | None = None,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        workstreams = await asyncio.to_thread(
            store.list_workstreams,
            project=project,
            plan_key=plan_key,
            status=status,
            kind=kind,
        )
        return {"workstreams": workstreams, "total": len(workstreams)}

    @router.post("/forge/sync")
    async def trigger_forge_sync(
        body: ForgeSyncBody | None = None,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        repos = body.repositories if body and body.repositories is not None else None
        try:
            results = await asyncio.to_thread(forge_sync.poll_all, repos)
        except ForgeError as exc:
            raise HTTPException(status_code=502, detail={"code": "forge_error", "message": str(exc)}) from exc
        log.info("v1 forge sync triggered by %s across %d repo(s)", who.key, len(results))
        return {"results": results, "sync_state": await asyncio.to_thread(store.list_sync_states)}

    async def _ingest_webhook(request: Request, forge_hint: str = "") -> JSONResponse:
        raw = await request.body()
        if len(raw) > MAX_WEBHOOK_BODY:
            raise HTTPException(
                status_code=413,
                detail={"code": "too_large", "message": f"webhook body exceeds {MAX_WEBHOOK_BODY} bytes"},
            )
        try:
            result = await asyncio.to_thread(
                forge_sync.handle_webhook,
                raw,
                dict(request.headers),
                forge_hint=forge_hint,
            )
        except WebhookAuthError as exc:
            raise HTTPException(status_code=401, detail={"code": exc.code, "message": exc.message}) from None
        except WebhookPayloadError as exc:
            raise HTTPException(status_code=400, detail={"code": "invalid_payload", "message": str(exc)}) from None
        except ExecutionStoreError as exc:
            raise _store_error(exc) from exc
        code = 202 if result.get("created_count", 0) > 0 else 200
        return JSONResponse(result, status_code=code)

    @router.post("/webhooks/forge")
    async def forge_webhook(request: Request) -> JSONResponse:
        """Authenticated GitHub/Forgejo merge webhook ingest endpoint."""
        return await _ingest_webhook(request)

    @router.post("/webhooks/{forge}")
    async def named_forge_webhook(forge: str, request: Request) -> JSONResponse:
        """Authenticated forge-specific webhook ingest alias (``github`` or ``forgejo``)."""
        clean = forge.strip().lower()
        if clean not in ("github", "forgejo"):
            raise HTTPException(status_code=404, detail={"code": "unknown_forge", "message": f"unsupported forge {forge!r}"})
        return await _ingest_webhook(request, forge_hint=clean)

    @router.get("/spec-prs")
    async def get_spec_prs(
        project: str | None = None,
        limit: int = 30,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        """List open pull requests on the spec store repository for review prior to merge."""
        if github is None:
            return {"repository": "", "pulls": [], "total": 0}
        try:
            return await list_spec_prs(projects, github, project=project, limit=limit)
        except GitHubError as exc:
            raise HTTPException(status_code=502, detail={"code": "forge_error", "message": str(exc)}) from exc

    @router.post("/spec-prs/{number}/approve")
    async def approve_spec_pr(
        number: int,
        project: str | None = None,
        _who: Identity = Depends(approver),
    ) -> JSONResponse:
        """Return the hardware-signed one-step merge command for an open spec PR.

        Workbench never forges hardware signatures server-side; approving a spec
        PR happens by merging it to ``main`` with an approver's presence key.
        """
        if github is None:
            raise HTTPException(status_code=503, detail={"code": "forge_unavailable", "message": "GitHub client is not configured"})
        try:
            handoff = await spec_pr_handoff(projects, github, number, project=project)
        except LookupError as exc:
            raise HTTPException(status_code=404, detail={"code": "spec_repo_unconfigured", "message": str(exc)}) from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail={"code": "pr_not_open", "message": str(exc)}) from exc
        except GitHubError as exc:
            raise HTTPException(status_code=502, detail={"code": "forge_error", "message": str(exc)}) from exc
        raise HTTPException(status_code=409, detail=handoff)

    def _to_binding_requests(items: list[FilesBindingBody]) -> list[FilesBindingRequest]:
        return [
            FilesBindingRequest(
                uri=b.uri,
                mode=b.mode,
                mount_path=b.mount_path,
                max_workspace_mb=b.max_workspace_mb,
            )
            for b in items
        ]

    @router.post("/sessions/validate-bindings")
    async def validate_session_bindings(
        body: SessionGrantRequestBody,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        """Validate ``files://`` bindings against Authentik Space ACLs and ``session_profiles`` fail-closed."""
        if files_policy is None:
            raise HTTPException(
                status_code=403,
                detail={"code": "files_policy_unconfigured", "message": "files:// workspace policy is not configured"},
            )
        try:
            profile, validated = files_policy.validate_bindings(
                who,
                body.profile,
                _to_binding_requests(body.bindings),
            )
        except FilesBindingError as exc:
            raise HTTPException(status_code=exc.status, detail=exc.as_dict()) from None
        return {
            "valid": True,
            "profile": profile.name,
            "principal": who.principal,
            "groups": list(who.groups),
            "bindings": [b.as_dict() for b in validated],
        }

    @router.post("/sessions/capability-grants", status_code=201)
    async def mint_session_capability_grant(
        body: SessionGrantRequestBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        """Enforce Space ACLs & ``session_profiles`` fail-closed before minting a session capability grant."""
        if files_policy is None:
            raise HTTPException(
                status_code=403,
                detail={"code": "files_policy_unconfigured", "message": "files:// workspace policy is not configured"},
            )
        try:
            grant = files_policy.mint_capability_grant(
                who,
                body.profile,
                _to_binding_requests(body.bindings),
                session_id=body.session_id,
            )
        except FilesBindingError as exc:
            raise HTTPException(status_code=exc.status, detail=exc.as_dict()) from None
        log.info(
            "v1 session grant: %s minted %s (profile=%s, bindings=%d)",
            who.key,
            grant.grant_id,
            grant.profile,
            len(grant.bindings),
        )
        return JSONResponse(grant.as_dict(), status_code=201, headers={"Cache-Control": "no-store"})

    client_error_windows: dict[str, deque[float]] = {}

    @router.post("/telemetry/client-error", status_code=202)
    async def report_client_error(
        body: ClientErrorBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        """Record a browser-side runtime or API error in structured logs for OpenObserve / ops-triage."""
        now = time.monotonic()
        bucket = client_error_windows.setdefault(who.key, deque())
        while bucket and (now - bucket[0]) > _CLIENT_ERROR_WINDOW_S:
            bucket.popleft()
        if len(bucket) >= _CLIENT_ERROR_MAX_PER_WINDOW:
            return JSONResponse({"accepted": False, "throttled": True}, status_code=202)
        bucket.append(now)
        payload = {
            "event": "workbench.client_error",
            "actor": who.key,
            "kind": body.kind,
            "message": body.message,
            "source": body.source,
            "path": body.path,
            "route": body.route,
            "status": body.status,
            "count": body.count,
        }
        log.warning("workbench.client_error %s", json.dumps(payload, sort_keys=True))
        return JSONResponse({"accepted": True}, status_code=202)

    @router.get("/planning-store/snapshot")
    async def planning_store_snapshot(
        request: Request,
        project: str | None = None,
    ) -> JSONResponse:
        """Read-only planning-store snapshot for in-cluster steward-worker pods.

        Authenticated fail-closed via either the internal control-plane bearer
        token (``WORKBENCH_SORTIE_TOKEN``) or a signed-in planner session.
        """
        authorized = _matches_internal_bearer(internal_token, request.headers.get("authorization"))
        if not authorized and current_identity is not None:
            who = await current_identity(request)
            if who is not None and who.has(PLANNER):
                authorized = True
        if not authorized:
            raise HTTPException(
                status_code=401,
                detail={"code": "unauthorized", "message": "authentication required"},
            )
        if project:
            rt = projects.get(project)
        elif projects.runtimes:
            rt = next(iter(projects.runtimes.values()))
        else:
            raise HTTPException(
                status_code=404,
                detail={"code": "no_planning_store", "message": "no planning store configured"},
            )
        snap = await asyncio.to_thread(_build_planning_store_snapshot, rt.store)
        return JSONResponse(snap, headers={"Cache-Control": "no-store"})

    return router
