"""Authenticated REST, SSE/commands, and ACP-over-WebSocket routes for interactive sandbox sessions.

REST & SSE endpoints (under ``/api/v1``):
- ``POST   /api/v1/sessions``
- ``GET    /api/v1/sessions``
- ``GET    /api/v1/sessions/{id}``
- ``DELETE /api/v1/sessions/{id}``
- ``POST   /api/v1/sessions/{id}/checkpoint``
- ``POST   /api/v1/sessions/{id}/stop``
- ``POST   /api/v1/sessions/{id}/grant``
- ``GET    /api/v1/sessions/{id}/events`` (SSE stream with ``Last-Event-ID`` replay)
- ``POST   /api/v1/sessions/{id}/commands`` (human-first ``acp-broker`` commands)
- ``GET    /api/v1/models`` (caller-entitled ``acp-gateway`` model catalog)
- ``GET    /api/v1/auth/providers``
- ``POST   /api/v1/auth/connect``
- ``POST   /api/v1/auth/revoke``

ACP-over-WebSocket endpoint:
- ``WS     /api/v1/acp`` supporting standard JSON-RPC 2.0 ACP methods:
  ``initialize``, ``session/new``, ``session/list``, ``session/load``,
  ``session/set_config_option``, ``session/prompt``, ``session/cancel``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .auth import PLANNER, Identity
from .interactive_sessions import (
    SESSION_MODE_INTERACTIVE,
    InteractiveSessionError,
    InteractiveSessionManager,
)

log = logging.getLogger(__name__)


class WorkspaceBindingInput(BaseModel):
    uri: str
    mode: str = "rw"
    mount_path: str = "/workspace"
    max_workspace_mb: int | None = None


class CreateSessionBody(BaseModel):
    profile: str = "standard"
    workspace_uri: str = ""
    bindings: list[WorkspaceBindingInput] = Field(default_factory=list)
    model: str = ""
    provider: str = ""
    nested: bool | None = None
    idle_timeout_seconds: int | None = None
    requested_scopes: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    session_id: str | None = None


class CheckpointBody(BaseModel):
    hibernate: bool = False


class StopBody(BaseModel):
    reason: str = ""


class GrantBody(BaseModel):
    grant_kind: str = "scope"
    target: str
    ttl_seconds: int = 900
    reason: str = ""


class BrokerCommandBody(BaseModel):
    op: str
    text: str = ""
    id: str = ""
    option: str = ""
    tool_requests: list[dict[str, Any]] = Field(default_factory=list)


class AuthConnectBody(BaseModel):
    provider: str
    credential: str = ""
    account: str = ""
    opt_in_autonomous: bool = False
    scopes: list[str] = Field(default_factory=list)


class AuthRevokeBody(BaseModel):
    provider: str


def _http_err(exc: InteractiveSessionError) -> HTTPException:
    return HTTPException(status_code=exc.status, detail=exc.as_dict())


def _extract_prompt_text(params: dict[str, Any]) -> str:
    raw_prompt = params.get("prompt")
    if isinstance(raw_prompt, str):
        return raw_prompt.strip()
    if isinstance(raw_prompt, list):
        parts: list[str] = []
        for block in raw_prompt:
            if isinstance(block, dict):
                if block.get("type") == "text" and block.get("text"):
                    parts.append(str(block["text"]))
                elif block.get("text"):
                    parts.append(str(block["text"]))
            elif isinstance(block, str):
                parts.append(block)
        return "\n".join(parts).strip()
    if params.get("text"):
        return str(params["text"]).strip()
    return ""


def _rpc_result(req_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _rpc_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _status_to_rpc_code(status: int) -> int:
    if status == 400:
        return -32602
    if status == 401:
        return -32001
    if status == 403:
        return -32003
    if status == 404:
        return -32004
    if status == 409:
        return -32009
    return -32000


def interactive_router(
    manager: InteractiveSessionManager,
    require_role,
    current_identity,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1")
    planner = require_role(PLANNER)

    @router.post("/sessions", status_code=201)
    async def create_session(
        body: CreateSessionBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        try:
            res = await manager.create_session(
                who,
                profile=body.profile,
                workspace_uri=body.workspace_uri,
                bindings=[b.model_dump(exclude_none=True) for b in body.bindings],
                model=body.model,
                provider=body.provider,
                nested=body.nested,
                idle_timeout_seconds=body.idle_timeout_seconds,
                requested_scopes=body.requested_scopes,
                metadata=body.metadata,
                session_id=body.session_id,
            )
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None
        return JSONResponse(res, status_code=201, headers={"Cache-Control": "no-store"})

    @router.get("/sessions")
    async def list_sessions(
        status: str | None = None,
        profile: str | None = None,
        all: bool = False,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        sessions = manager.list_sessions(who, status=status, profile=profile, include_all=all)
        return {"sessions": sessions, "total": len(sessions), "principal": who.principal}

    @router.get("/sessions/{session_id}")
    async def get_session(
        session_id: str,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            sess = manager.get_session(who, session_id)
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None
        return {"session": sess}

    @router.delete("/sessions/{session_id}")
    async def delete_session(
        session_id: str,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await manager.delete_session(who, session_id)
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

    @router.post("/sessions/{session_id}/checkpoint")
    async def checkpoint_session(
        session_id: str,
        body: CheckpointBody | None = None,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await manager.checkpoint_session(
                who,
                session_id,
                hibernate=bool(body.hibernate) if body is not None else False,
            )
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

    @router.post("/sessions/{session_id}/stop")
    async def stop_session(
        session_id: str,
        body: StopBody | None = None,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await manager.stop_session(
                who,
                session_id,
                reason=body.reason if body is not None else "",
            )
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

    @router.post("/sessions/{session_id}/grant", status_code=201)
    async def grant_session(
        session_id: str,
        body: GrantBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        try:
            res = await manager.grant_session(
                who,
                session_id,
                grant_kind=body.grant_kind,
                target=body.target,
                ttl_seconds=body.ttl_seconds,
                reason=body.reason,
            )
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None
        return JSONResponse(res, status_code=201, headers={"Cache-Control": "no-store"})

    @router.get("/sessions/{session_id}/events")
    async def session_events(
        session_id: str,
        request: Request,
        follow: bool = True,
        who: Identity = Depends(planner),
    ) -> StreamingResponse:
        # Validate access up front so 403/404 is returned cleanly before streaming starts.
        try:
            manager.get_session(who, session_id)
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

        raw_last = request.headers.get("last-event-id") or request.query_params.get("last_event_id") or "0"
        try:
            last_seq = max(0, int(raw_last))
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_last_event_id", "message": "Last-Event-ID must be an integer sequence number"},
            ) from None

        async def stream():
            yield ": connected\n\n"
            async for ev in manager.subscribe_events(who, session_id, last_event_id=last_seq, follow=follow):
                if await request.is_disconnected():
                    return
                data = json.dumps(ev["payload"], separators=(",", ":"))
                yield f"id: {ev['seq']}\nevent: {ev['event_type']}\ndata: {data}\n\n"

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )

    @router.post("/sessions/{session_id}/commands")
    async def session_commands(
        session_id: str,
        body: BrokerCommandBody,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await manager.send_broker_command(who, session_id, body.model_dump())
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

    @router.get("/models")
    async def list_models(
        profile: str | None = None,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await manager.list_models(who, profile=profile)
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None

    @router.get("/auth/providers")
    async def list_auth_providers(
        include_revoked: bool = False,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        conns = manager.list_providers(who, include_revoked=include_revoked)
        return {"principal": who.principal, "providers": conns, "total": len(conns)}

    @router.post("/auth/connect")
    async def connect_auth_provider(
        body: AuthConnectBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        try:
            res = await manager.connect_provider(
                who,
                provider=body.provider,
                credential=body.credential,
                account=body.account,
                opt_in_autonomous=body.opt_in_autonomous,
                scopes=body.scopes,
            )
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None
        return JSONResponse(res, status_code=200, headers={"Cache-Control": "no-store"})

    @router.post("/auth/revoke")
    async def revoke_auth_provider(
        body: AuthRevokeBody,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        try:
            res = await manager.revoke_provider(who, provider=body.provider)
        except InteractiveSessionError as exc:
            raise _http_err(exc) from None
        return JSONResponse(res, status_code=200, headers={"Cache-Control": "no-store"})

    @router.websocket("/acp")
    async def acp_websocket(websocket: WebSocket) -> None:
        """Standard ACP-over-WebSocket JSON-RPC 2.0 endpoint authenticated via Authentik OIDC."""
        auth_fn = getattr(current_identity, "authenticate_parts", None)
        if auth_fn is None:
            await websocket.close(code=4401, reason="authentication unavailable")
            return
        try:
            who: Identity = await auth_fn(websocket.headers, websocket.cookies)
        except HTTPException as exc:
            code = 4403 if exc.status_code == 403 else 4401
            await websocket.close(code=code, reason="unauthorized")
            return
        if not who.has(PLANNER):
            await websocket.close(code=4403, reason="planner role required")
            return

        await websocket.accept()
        send_lock = asyncio.Lock()
        in_flight: set[asyncio.Task[None]] = set()
        ws_closed = False

        async def send_json(msg: dict[str, Any]) -> None:
            if ws_closed:
                return
            async with send_lock:
                if ws_closed:
                    return
                try:
                    await websocket.send_text(json.dumps(msg, separators=(",", ":")))
                except (WebSocketDisconnect, RuntimeError):
                    return

        try:
            while True:
                raw = await websocket.receive_text()
                try:
                    msg = json.loads(raw)
                except ValueError:
                    await send_json(_rpc_error(None, -32700, "parse error: invalid JSON"))
                    continue
                if not isinstance(msg, dict) or not msg.get("method"):
                    await send_json(_rpc_error(msg.get("id") if isinstance(msg, dict) else None, -32600, "invalid JSON-RPC request"))
                    continue

                req_id = msg.get("id")
                method = str(msg["method"])
                params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

                try:
                    if method == "initialize":
                        result: dict[str, Any] = {
                            "protocolVersion": 1,
                            "agentInfo": {"name": "workbench-acp", "version": "1.0.0"},
                            "agentCapabilities": {
                                "loadSession": True,
                                "sessionList": True,
                                "promptCapabilities": {"text": True},
                            },
                            "sessionMode": SESSION_MODE_INTERACTIVE,
                            "principal": who.principal,
                        }
                        if req_id is not None:
                            await send_json(_rpc_result(req_id, result))

                    elif method == "session/new":
                        workspace_uri = str(
                            params.get("workspaceUri")
                            or params.get("workspace_uri")
                            or params.get("workspace")
                            or ""
                        ).strip()
                        if not workspace_uri:
                            cwd_val = str(params.get("cwd") or "").strip()
                            if cwd_val.startswith(("git://", "scratch://", "files://")):
                                workspace_uri = cwd_val
                            else:
                                workspace_uri = f"scratch://{who.username or who.sub or 'workspace'}"
                        created = await manager.create_session(
                            who,
                            profile=str(params.get("profile") or "standard"),
                            workspace_uri=workspace_uri,
                            bindings=params.get("bindings") or (),
                            model=str(params.get("model") or ""),
                            nested=params.get("nested"),
                            idle_timeout_seconds=params.get("idleTimeoutSeconds") or params.get("idle_timeout_seconds"),
                            requested_scopes=params.get("requestedScopes") or params.get("requested_scopes") or (),
                            metadata=params.get("metadata") if isinstance(params.get("metadata"), dict) else None,
                            session_id=params.get("sessionId") or params.get("session_id"),
                        )
                        sess = created["session"]
                        if req_id is not None:
                            await send_json(
                                _rpc_result(
                                    req_id,
                                    {
                                        "sessionId": sess["id"],
                                        "configOptions": created["config_options"],
                                        "sessionMode": SESSION_MODE_INTERACTIVE,
                                        "backend": sess["backend"],
                                        "workerId": sess["worker_id"],
                                        "status": sess["status"],
                                        "workspaceUri": sess["workspace_uri"],
                                        "capabilityGrant": created["capability_grant"],
                                    },
                                )
                            )

                    elif method == "session/list":
                        sessions = manager.list_sessions(
                            who,
                            status=params.get("status"),
                            profile=params.get("profile"),
                        )
                        items = [
                            {
                                "sessionId": s["id"],
                                "cwd": "/workspace",
                                "workspaceUri": s["workspace_uri"],
                                "title": f"{s['profile']} ({s['workspace_uri']})",
                                "status": s["status"],
                                "profile": s["profile"],
                                "model": s["model"],
                                "backend": s["backend"],
                                "nested": s["nested"],
                                "updatedAt": s["updated_at"],
                            }
                            for s in sessions
                        ]
                        if req_id is not None:
                            await send_json(_rpc_result(req_id, {"sessions": items}))

                    elif method == "session/load":
                        sid = str(params.get("sessionId") or params.get("session_id") or "").strip()
                        if not sid:
                            raise InteractiveSessionError(400, "missing_session_id", "sessionId is required")
                        sess, resumed = await manager.ensure_running(who, sid)
                        # Replay historical updates for ACP clients reconnecting after disconnect/hibernation.
                        for ev in manager.store.list_interactive_events(sid, after_seq=0):
                            if ev["event_type"] == "update" and isinstance(ev["payload"], dict):
                                upd = ev["payload"].get("update")
                                if isinstance(upd, dict):
                                    await send_json(
                                        {
                                            "jsonrpc": "2.0",
                                            "method": "session/update",
                                            "params": {"sessionId": sid, "update": upd},
                                        }
                                    )
                        if req_id is not None:
                            await send_json(
                                _rpc_result(
                                    req_id,
                                    {
                                        "sessionId": sid,
                                        "status": sess["status"],
                                        "resumed": resumed,
                                        "backend": sess["backend"],
                                        "configOptions": manager._config_options(sess),
                                        "sessionMode": SESSION_MODE_INTERACTIVE,
                                    },
                                )
                            )

                    elif method == "session/set_config_option":
                        sid = str(params.get("sessionId") or params.get("session_id") or "").strip()
                        config_id = str(params.get("configId") or params.get("config_id") or "").strip()
                        if not sid or not config_id:
                            raise InteractiveSessionError(400, "invalid_params", "sessionId and configId are required")
                        opts = await manager.set_config_option(
                            who,
                            sid,
                            config_id=config_id,
                            value=params.get("value"),
                        )
                        if req_id is not None:
                            await send_json(_rpc_result(req_id, {"configOptions": opts}))

                    elif method == "session/prompt":
                        sid = str(params.get("sessionId") or params.get("session_id") or "").strip()
                        if not sid:
                            raise InteractiveSessionError(400, "missing_session_id", "sessionId is required")
                        prompt_text = _extract_prompt_text(params)
                        tool_requests = params.get("toolRequests") or params.get("tool_requests") or ()

                        async def _run_prompt_task(
                            _req_id: Any = req_id,
                            _sid: str = sid,
                            _prompt_text: str = prompt_text,
                            _tool_requests: Any = tool_requests,
                        ) -> None:
                            async def _on_update(update_obj: dict[str, Any]) -> None:
                                await send_json(
                                    {
                                        "jsonrpc": "2.0",
                                        "method": "session/update",
                                        "params": {"sessionId": _sid, "update": update_obj},
                                    }
                                )

                            try:
                                res = await manager.execute_prompt(
                                    who,
                                    _sid,
                                    prompt_text=_prompt_text,
                                    tool_requests=_tool_requests,
                                    on_update=_on_update,
                                )
                                if _req_id is not None:
                                    await send_json(_rpc_result(_req_id, res))
                            except InteractiveSessionError as exc:
                                if _req_id is not None:
                                    await send_json(
                                        _rpc_error(_req_id, _status_to_rpc_code(exc.status), exc.message, exc.as_dict())
                                    )
                            except asyncio.CancelledError:
                                return

                        task = asyncio.create_task(_run_prompt_task())
                        in_flight.add(task)
                        task.add_done_callback(in_flight.discard)

                    elif method == "session/cancel":
                        sid = str(params.get("sessionId") or params.get("session_id") or "").strip()
                        if not sid:
                            raise InteractiveSessionError(400, "missing_session_id", "sessionId is required")
                        cancelled = await manager.cancel_prompt(who, sid)
                        if req_id is not None:
                            await send_json(_rpc_result(req_id, cancelled))

                    else:
                        if req_id is not None:
                            await send_json(_rpc_error(req_id, -32601, f"method not found: {method}"))

                except InteractiveSessionError as exc:
                    if req_id is not None:
                        await send_json(_rpc_error(req_id, _status_to_rpc_code(exc.status), exc.message, exc.as_dict()))

        except WebSocketDisconnect:
            # Disconnecting a thin client leaves the durable sandbox session running
            # until idle hibernation or explicit stop.
            log.debug("ACP WebSocket disconnected for %s", who.principal)
        finally:
            ws_closed = True
            for task in list(in_flight):
                if not task.done():
                    task.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)

    return router
