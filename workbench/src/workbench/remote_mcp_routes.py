"""Authenticated Streamable HTTP MCP (`/mcp/remote`) and REST (`/api/v1/remote-tasks*`) routes."""

from __future__ import annotations

import inspect
import json
from contextlib import asynccontextmanager
from typing import Any, Callable

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

from .auth import PLANNER, Identity, token_identity
from .execution_store import ExecutionStoreError
from .mcp_remote import (
    RPC_FORBIDDEN,
    RPC_INVALID_REQUEST,
    RPC_UNAUTHORIZED,
    CallerContext,
    RemoteMCPServer,
    RemoteSubagentService,
    RemoteTaskError,
    resolve_trace_context,
)

MAX_MCP_REQUEST_BYTES = 1 << 20  # 1 MiB


def _caller_from_identity(identity: Identity) -> CallerContext:
    return CallerContext(
        actor_id=identity.key,
        actor_name=identity.name,
        roles=identity.roles,
        auth_mode=identity.mode,
    )


def _http_exc_from_remote(exc: RemoteTaskError) -> HTTPException:
    return HTTPException(status_code=exc.status, detail=exc.as_dict())


def _http_exc_from_store(exc: ExecutionStoreError) -> HTTPException:
    return HTTPException(status_code=exc.status, detail={"code": exc.code, "message": exc.message, **exc.extra})


def _rpc_error_response(status: int, code: int, message: str, *, data: dict[str, Any] | None = None) -> JSONResponse:
    err: dict[str, Any] = {"code": code, "message": message}
    if data:
        err["data"] = data
    headers = {"Cache-Control": "no-store"}
    if status == 401:
        headers["WWW-Authenticate"] = 'Bearer realm="workbench-remote-mcp"'
    return JSONResponse({"jsonrpc": "2.0", "id": None, "error": err}, status_code=status, headers=headers)


async def _authenticate_mcp_request(
    request: Request,
    current_identity: Callable[[Request], Any],
) -> tuple[Identity | None, JSONResponse | None]:
    try:
        resolved = current_identity(request)
        identity = await resolved if inspect.isawaitable(resolved) else resolved
    except HTTPException as exc:
        detail = exc.detail if isinstance(exc.detail, dict) else {"code": "unauthorized", "message": str(exc.detail)}
        msg = str(detail.get("message") or "authentication required")
        rpc_code = RPC_UNAUTHORIZED if exc.status_code == 401 else RPC_FORBIDDEN
        return None, _rpc_error_response(exc.status_code, rpc_code, msg, data={**detail, "http_status": exc.status_code})
    if not identity.has(PLANNER):
        return None, _rpc_error_response(
            403,
            RPC_FORBIDDEN,
            f"this needs the {PLANNER} role",
            data={"code": "role_required", "message": f"this needs the {PLANNER} role", "http_status": 403},
        )
    return identity, None


def remote_mcp_router(
    service: RemoteSubagentService,
    require_role: Callable[[str], Callable],
    current_identity: Callable[[Request], Identity],
    *,
    mcp_server: RemoteMCPServer | None = None,
) -> APIRouter:
    """Build the FastAPI router exposing `/mcp/remote` and `/api/v1/remote-tasks*`."""
    router = APIRouter()
    server = mcp_server or RemoteMCPServer(service)
    planner = require_role(PLANNER)

    # ------------------------------------------------------------------
    # Streamable HTTP MCP JSON-RPC 2.0 endpoint: POST /mcp/remote
    # ------------------------------------------------------------------

    @router.post("/mcp/remote")
    async def mcp_remote_post(request: Request) -> Response:
        identity, err_resp = await _authenticate_mcp_request(request, current_identity)
        if err_resp is not None or identity is None:
            return err_resp  # type: ignore[return-value]

        raw_body = await request.body()
        if len(raw_body) > MAX_MCP_REQUEST_BYTES:
            return _rpc_error_response(
                413,
                RPC_INVALID_REQUEST,
                "request body too large",
                data={"code": "payload_too_large", "http_status": 413},
            )

        status, resp_obj = await server.handle_jsonrpc(
            raw_body,
            caller=_caller_from_identity(identity),
            incoming_traceparent=request.headers.get("traceparent"),
        )
        if resp_obj is None:
            return Response(status_code=202, headers={"Cache-Control": "no-store"})
        headers = {"Cache-Control": "no-store"}
        if status == 401:
            headers["WWW-Authenticate"] = 'Bearer realm="workbench-remote-mcp"'
        return JSONResponse(resp_obj, status_code=status, headers=headers)

    @router.get("/mcp/remote")
    async def mcp_remote_get(request: Request) -> JSONResponse:
        _, err_resp = await _authenticate_mcp_request(request, current_identity)
        if err_resp is not None:
            return err_resp
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": RPC_INVALID_REQUEST, "message": "POST is required for MCP JSON-RPC 2.0"},
            },
            status_code=405,
            headers={"Allow": "POST", "Cache-Control": "no-store"},
        )

    # ------------------------------------------------------------------
    # REST API: /api/v1/remote-tasks*
    # ------------------------------------------------------------------

    @router.post("/api/v1/remote-tasks", status_code=201)
    async def dispatch_remote_task(
        request: Request,
        who: Identity = Depends(planner),
    ) -> JSONResponse:
        try:
            body = await request.json()
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_json", "message": "request body must be valid JSON"},
            ) from exc
        if not isinstance(body, dict):
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_request", "message": "request body must be a JSON object"},
            )
        try:
            doc = await service.dispatch_task(
                body,
                caller=_caller_from_identity(who),
                incoming_traceparent=request.headers.get("traceparent"),
            )
        except RemoteTaskError as exc:
            raise _http_exc_from_remote(exc) from exc
        except ExecutionStoreError as exc:
            raise _http_exc_from_store(exc) from exc

        headers = {"Cache-Control": "no-store"}
        if doc.get("traceparent"):
            headers["traceparent"] = str(doc["traceparent"])
        if doc.get("workstream_id"):
            headers["X-Workstream-Id"] = str(doc["workstream_id"])
        if doc.get("correlation_id"):
            headers["X-Correlation-Id"] = str(doc["correlation_id"])
        return JSONResponse(doc, status_code=201, headers=headers)

    @router.get("/api/v1/remote-tasks")
    async def list_remote_tasks(
        status: str | None = None,
        workclass: str | None = None,
        repo: str | None = None,
        project: str | None = None,
        nested: bool | None = None,
        limit: int = 50,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await service.list_tasks(
                status=status,
                workclass=workclass,
                repo=repo,
                project=project,
                nested=nested,
                limit=limit,
            )
        except RemoteTaskError as exc:
            raise _http_exc_from_remote(exc) from exc
        except ExecutionStoreError as exc:
            raise _http_exc_from_store(exc) from exc

    @router.get("/api/v1/remote-tasks/{task_id}")
    async def get_remote_task(
        task_id: str,
        request: Request,
        refresh: bool = True,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        try:
            return await service.task_status(
                task_id,
                refresh=refresh,
                incoming_traceparent=request.headers.get("traceparent"),
            )
        except RemoteTaskError as exc:
            raise _http_exc_from_remote(exc) from exc
        except ExecutionStoreError as exc:
            raise _http_exc_from_store(exc) from exc

    @router.get("/api/v1/remote-tasks/{task_id}/events")
    async def get_remote_task_events(
        task_id: str,
        request: Request,
        since_seq: int | None = None,
        cursor: str | None = None,
        limit: int = 100,
        stream: bool = False,
        _who: Identity = Depends(planner),
    ) -> Response:
        effective_since = since_seq
        if effective_since is None and cursor is not None and cursor.strip():
            try:
                effective_since = int(cursor.strip())
            except ValueError as exc:
                raise HTTPException(
                    status_code=400,
                    detail={"code": "invalid_request", "message": "cursor must be an integer sequence"},
                ) from exc

        accept = (request.headers.get("accept") or "").lower()
        want_sse = stream or ("text/event-stream" in accept and "application/json" not in accept)
        if want_sse:
            try:
                task = await service.task_status(
                    task_id,
                    refresh=False,
                    incoming_traceparent=request.headers.get("traceparent"),
                )
            except RemoteTaskError as exc:
                raise _http_exc_from_remote(exc) from exc

            row = service.store.get_workstream(task_id)
            meta = (row or {}).get("metadata") or {}
            broker_url = str(meta.get("broker_url") or service.config.acp_broker_url or "").strip()
            send_broker_auth = not bool(meta.get("broker_url_untrusted"))
            last_id = request.headers.get("last-event-id") or (str(effective_since) if effective_since is not None else None)
            trace = resolve_trace_context(
                traceparent=request.headers.get("traceparent") or task.get("traceparent"),
                correlation_id=task.get("correlation_id"),
            )

            async def sse_gen():
                emitted = False
                if broker_url:
                    try:
                        async for chunk in service.broker.stream_sse(
                            workstream_id=task_id,
                            broker_url=broker_url,
                            last_event_id=last_id,
                            trace=trace,
                            send_auth=send_broker_auth,
                        ):
                            emitted = True
                            yield chunk
                        return
                    except RemoteTaskError:
                        if emitted:
                            return
                payload = await service.task_events(
                    task_id,
                    since_seq=effective_since,
                    limit=limit,
                    incoming_traceparent=request.headers.get("traceparent"),
                )
                for ev in payload["events"]:
                    ev_id = f"id: {ev['seq']}\n" if ev.get("seq") is not None else ""
                    ev_type = str(ev.get("event") or "message")
                    data_json = json.dumps(ev.get("data", ev), separators=(",", ":"))
                    yield f"{ev_id}event: {ev_type}\ndata: {data_json}\n\n".encode("utf-8")

            return StreamingResponse(
                sse_gen(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store"},
            )

        try:
            doc = await service.task_events(
                task_id,
                since_seq=effective_since,
                limit=limit,
                incoming_traceparent=request.headers.get("traceparent"),
            )
        except RemoteTaskError as exc:
            raise _http_exc_from_remote(exc) from exc
        except ExecutionStoreError as exc:
            raise _http_exc_from_store(exc) from exc
        return JSONResponse(doc, status_code=200, headers={"Cache-Control": "no-store"})

    @router.post("/api/v1/remote-tasks/{task_id}/cancel")
    async def cancel_remote_task(
        task_id: str,
        request: Request,
        who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        reason = ""
        raw = await request.body()
        if raw.strip():
            try:
                body = json.loads(raw.decode("utf-8"))
            except ValueError as exc:
                raise HTTPException(
                    status_code=400,
                    detail={"code": "invalid_json", "message": "cancel body must be valid JSON"},
                ) from exc
            if isinstance(body, dict) and body.get("reason") is not None:
                reason = str(body["reason"])
        try:
            return await service.cancel_task(
                task_id,
                caller=_caller_from_identity(who),
                reason=reason,
                incoming_traceparent=request.headers.get("traceparent"),
            )
        except RemoteTaskError as exc:
            raise _http_exc_from_remote(exc) from exc
        except ExecutionStoreError as exc:
            raise _http_exc_from_store(exc) from exc

    return router


def create_remote_mcp_app(
    service: RemoteSubagentService,
    *,
    operator_token: str,
    mcp_server: RemoteMCPServer | None = None,
) -> FastAPI:
    """Standalone FastAPI app for `workbench mcp-serve --transport http` with fail-closed Bearer auth."""
    expected_token = operator_token.strip()

    def current_identity(request: Request) -> Identity:
        if not expected_token:
            raise HTTPException(status_code=401, detail="operator token is not configured")
        ident = token_identity(expected_token, request.headers.get("authorization"))
        if ident is None:
            raise HTTPException(status_code=401, detail="missing or invalid bearer token")
        return ident

    def require_role(role: str) -> Callable:
        def check(identity: Identity = Depends(current_identity)) -> Identity:
            if not identity.has(role):
                raise HTTPException(status_code=403, detail={"code": "role_required", "message": f"this needs the {role} role"})
            return identity

        check.required_role = role
        return check

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        try:
            yield
        finally:
            await service.aclose()
            service.store.close()

    app = FastAPI(title="workbench remote subagent mcp", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.state.remote_mcp = service

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        detail = exc.detail if isinstance(exc.detail, dict) else {"code": "error", "message": str(exc.detail)}
        return JSONResponse({"error": detail}, status_code=exc.status_code)

    app.include_router(remote_mcp_router(service, require_role, current_identity, mcp_server=mcp_server))
    return app
