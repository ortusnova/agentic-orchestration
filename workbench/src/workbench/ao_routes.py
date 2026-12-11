"""Authenticated control-plane HTTP routes for the thin ``ao`` operator CLI.

Endpoints under ``/api/ao`` expose:
- Operator goals (list/add/pause/resume/reprioritize)
- Ranked human-attention inbox (Hatchet HITL gates, ``arch-boundary``
  proposals, ``release-steward`` promotion PRs, and ``ops-triage`` Incident
  Briefs), firing the configured escalation push emitter strictly when a new
  human-attention item is created
- Audited runtime HITL gate decisions or signed-decision helper handoffs
- Live ``acp-broker`` session attach/steer relay for active workstreams
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .ao_store import AoStore, AoStoreError
from .auth import APPROVER, PLANNER, Identity
from .escalations import EscalationEmitter
from .projects import ProjectManager, ProjectRuntime
from .session_routes import ALLOWED_OPS
from .worker_routes import READ_OPS
from .workers import WorkerError

log = logging.getLogger(__name__)


class GoalAddBody(BaseModel):
    title: str
    description: str = ""
    priority: int = 50
    project: str = ""
    tags: list[str] = Field(default_factory=list)
    id: str | None = None


class GoalActionBody(BaseModel):
    reason: str = ""


class GoalReprioritizeBody(BaseModel):
    priority: int
    reason: str = ""


class InboxCreateBody(BaseModel):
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


class GateDecisionBody(BaseModel):
    decision: str
    reason: str = ""
    comment: str = ""


def _store_error(exc: AoStoreError) -> HTTPException:
    detail: dict[str, Any] = {"code": exc.code, "message": exc.message, **exc.extra}
    return HTTPException(status_code=exc.status, detail=detail)


def _find_workstream(
    projects: ProjectManager,
    workstream_id: str,
    project_slug: str | None = None,
) -> tuple[ProjectRuntime, str]:
    """Locate the project runtime and tracker identifier for ``workstream_id``."""
    runtimes: list[ProjectRuntime] = []
    if project_slug:
        runtimes = [projects.get(project_slug)]
    else:
        runtimes = list(projects.runtimes.values())

    for rt in runtimes:
        for node in rt.hub.doc.get("nodes") or []:
            if node.get("kind") != "story":
                continue
            ident = (node.get("tracker") or {}).get("identifier") or ""
            plan_key = node.get("plan_key") or ""
            if workstream_id and (ident == workstream_id or plan_key == workstream_id):
                if ident:
                    return rt, ident
    raise HTTPException(
        status_code=404,
        detail={"code": "workstream_not_found", "message": f"no live workstream {workstream_id!r} was found"},
    )


def ao_router(
    projects: ProjectManager,
    store: AoStore,
    require_role,
    escalation_emitter: EscalationEmitter | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/ao")
    planner = require_role(PLANNER)
    approver = require_role(APPROVER)

    # Goals

    @router.get("/goals")
    async def list_goals(
        status: str | None = None,
        project: str | None = None,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        goals = await asyncio.to_thread(store.list_goals, status=status, project=project)
        return {"goals": goals, "total": len(goals)}

    @router.post("/goals", status_code=201)
    async def add_goal(body: GoalAddBody, who: Identity = Depends(approver)) -> dict[str, Any]:
        actor = who.name or who.email or who.key
        try:
            goal = await asyncio.to_thread(
                store.add_goal,
                title=body.title,
                description=body.description,
                priority=body.priority,
                project=body.project,
                tags=body.tags,
                created_by=actor,
                goal_id=body.id,
            )
        except AoStoreError as exc:
            raise _store_error(exc) from exc
        log.info("ao: %s added goal %s (priority=%d)", who.key, goal["id"], goal["priority"])
        return {"goal": goal}

    @router.post("/goals/{goal_id}/pause")
    async def pause_goal(
        goal_id: str,
        body: GoalActionBody | None = None,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        try:
            goal = await asyncio.to_thread(
                store.set_goal_status, goal_id, "paused", reason=(body.reason if body else "")
            )
        except AoStoreError as exc:
            raise _store_error(exc) from exc
        log.info("ao: %s paused goal %s", who.key, goal_id)
        return {"goal": goal}

    @router.post("/goals/{goal_id}/resume")
    async def resume_goal(
        goal_id: str,
        body: GoalActionBody | None = None,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        try:
            goal = await asyncio.to_thread(
                store.set_goal_status, goal_id, "active", reason=(body.reason if body else "")
            )
        except AoStoreError as exc:
            raise _store_error(exc) from exc
        log.info("ao: %s resumed goal %s", who.key, goal_id)
        return {"goal": goal}

    @router.post("/goals/{goal_id}/reprioritize")
    async def reprioritize_goal(
        goal_id: str,
        body: GoalReprioritizeBody,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        try:
            goal = await asyncio.to_thread(
                store.reprioritize_goal, goal_id, body.priority, reason=body.reason
            )
        except AoStoreError as exc:
            raise _store_error(exc) from exc
        log.info("ao: %s reprioritized goal %s -> %d", who.key, goal_id, body.priority)
        return {"goal": goal}

    # Attention inbox

    @router.get("/inbox")
    async def list_inbox(
        kind: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        items = await asyncio.to_thread(
            store.list_inbox,
            kind=kind,
            severity=severity,
            project=project,
            include_resolved=include_resolved,
        )
        by_kind = dict(Counter(item["kind"] for item in items))
        by_severity = dict(Counter(item["severity"] for item in items))
        return {
            "items": items,
            "counts": {"total": len(items), "by_kind": by_kind, "by_severity": by_severity},
        }

    @router.post("/inbox", status_code=201)
    async def create_inbox_item(
        body: InboxCreateBody,
        who: Identity = Depends(approver),
    ) -> JSONResponse:
        try:
            item, created = await asyncio.to_thread(
                store.create_inbox_item,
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
        except AoStoreError as exc:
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
        log.info("ao: %s recorded inbox item %s (%s, created=%s)", who.key, item["id"], item["kind"], created)
        projects.rebuild_hubs(item.get("project") or "")
        return JSONResponse(
            {"item": item, "created": created, "escalation": emit_info},
            status_code=201 if created else 200,
        )

    # Gate decisions

    @router.post("/gates/{gate_id}/decision")
    async def resolve_gate(
        gate_id: str,
        body: GateDecisionBody,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        try:
            result = await asyncio.to_thread(
                store.resolve_gate,
                gate_id,
                body.decision,
                actor_key=who.key,
                actor_name=who.name or who.email or who.key,
                reason=body.reason,
                comment=body.comment,
            )
        except AoStoreError as exc:
            raise _store_error(exc) from exc
        log.info("ao: %s resolved gate %s -> %s (audit_id=%s)", who.key, gate_id, body.decision, result["audit_id"])
        projects.rebuild_hubs((result.get("item") or {}).get("project") or "")
        return result

    # Workstream live acp-broker attach / steer relay

    @router.get("/workstreams/{workstream_id}/events")
    async def workstream_events(
        workstream_id: str,
        request: Request,
        project: str | None = None,
        _who: Identity = Depends(planner),
    ) -> StreamingResponse:
        rt, ident = _find_workstream(projects, workstream_id, project)

        async def connected() -> bool:
            return not await request.is_disconnected()

        last = request.headers.get("last-event-id") or request.query_params.get("last_event_id")
        stream = rt.workers.events(ident, last, connected)

        async def relay():
            try:
                async for chunk in stream:
                    yield chunk
            except WorkerError as exc:
                log.warning("ao workstream %s stream failed: %s", workstream_id, exc.message)

        return StreamingResponse(relay(), media_type="text/event-stream", headers={"Cache-Control": "no-store"})

    @router.post("/workstreams/{workstream_id}/commands")
    async def workstream_command(
        workstream_id: str,
        cmd: dict[str, Any],
        project: str | None = None,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        rt, ident = _find_workstream(projects, workstream_id, project)
        op = cmd.get("op")
        if op not in ALLOWED_OPS:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_command", "message": f"op must be one of {sorted(ALLOWED_OPS)}"},
            )
        if op not in READ_OPS and not who.has(APPROVER):
            raise HTTPException(
                status_code=403,
                detail={"code": "role_required", "message": "steering a workstream needs the approver role"},
            )
        try:
            code, body, run = await rt.workers.command(ident, cmd)
        except WorkerError as exc:
            raise HTTPException(status_code=exc.status, detail={"code": exc.code, "message": exc.message}) from exc
        if 200 <= code < 300 and op not in READ_OPS and rt.registry is not None:
            text = cmd.get("text") if isinstance(cmd.get("text"), str) else None
            if op == "permit":
                text = str(cmd.get("option") or "")
            rec = await asyncio.to_thread(
                rt.registry.record_command, rt.project.id, ident, run, op, text, who.key, who.name
            )
            log.info("ao: %s sent %s to workstream %s (%s)", who.key, op, workstream_id, ident)
            body = {**body, "recorded": rec} if isinstance(body, dict) else {"result": body, "recorded": rec}
        return JSONResponse(body, status_code=code)

    return router
