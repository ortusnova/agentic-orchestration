"""Durable interactive sandbox session orchestrator for ``workbench``.

Coordinates:
- CNPG ``interactive_sessions`` state persistence (via ``ExecutionStore``)
- ``session_profiles`` capability minting (``workclasses.json`` ∩ Authentik ``groups``)
- Hatchet ``interactive:sandbox-lease`` workflow lifecycle (``nested: false`` ->
  ``gVisor`` warm pool, ``nested: true`` -> ``taichi`` ``smolvm``)
- Idle checkpoint/hibernation and transparent auto-resume on next prompt/load
- Human-first ``acp-broker`` SSE/commands relay & OTLP trace export
  (``session.mode=interactive``)
- ``acp-gateway`` ``/v1/providers`` model catalog & per-user provider auth
  connect/revoke
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from .auth import APPROVER, Identity
from .egress import ACPGatewayClient, EgressError
from .execution_store import ExecutionStore, ExecutionStoreError
from .session_profiles import (
    SessionProfileEngine,
    SessionProfileError,
    evaluate_capability_action,
)

log = logging.getLogger(__name__)

SESSION_MODE_INTERACTIVE = "interactive"
HATCHET_WORKFLOW_SANDBOX_LEASE = "interactive:sandbox-lease"


class InteractiveSessionError(Exception):
    """Structured domain error mapped cleanly to HTTP or JSON-RPC errors."""

    def __init__(self, status: int, code: str, message: str, *, extra: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.status = int(status)
        self.code = code
        self.message = message
        self.extra = dict(extra or {})

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, **self.extra}


@dataclass(frozen=True)
class LeaseHandle:
    """Result of starting or resuming a Hatchet ``interactive:sandbox-lease`` run."""

    hatchet_run_id: str
    sandbox_id: str
    backend: str
    worker_id: str
    broker_url: str = ""
    acp_session_id: str = ""
    warm_pool: bool = True


@dataclass(frozen=True)
class CheckpointResult:
    """Result of checkpointing (and optionally hibernating) an interactive lease."""

    checkpoint_ref: str
    hibernated: bool = False
    bytes_synced: int = 0


class HatchetLeaseClient(Protocol):
    """Client interface for Hatchet ``interactive:sandbox-lease`` lifecycle calls."""

    async def start_lease(self, spec: Mapping[str, Any]) -> LeaseHandle: ...

    async def checkpoint_lease(
        self,
        session_id: str,
        hatchet_run_id: str,
        *,
        hibernate: bool = False,
    ) -> CheckpointResult: ...

    async def resume_lease(self, spec: Mapping[str, Any], checkpoint_ref: str) -> LeaseHandle: ...

    async def stop_lease(self, session_id: str, hatchet_run_id: str, *, reason: str = "") -> CheckpointResult: ...

    async def aclose(self) -> None: ...


class HTTPHatchetLeaseClient:
    """HTTP client talking to Hatchet's workflow trigger/signal API for ``interactive:sandbox-lease``."""

    def __init__(
        self,
        base_url: str,
        token: str = "",
        *,
        deploy_env: str = "prod",
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 15.0,
    ) -> None:
        self.base_url = base_url.strip().rstrip("/")
        self.deploy_env = deploy_env.strip() or "prod"
        headers = {"Accept": "application/json"}
        if token.strip():
            headers["Authorization"] = f"Bearer {token.strip()}"
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            headers=headers,
            transport=transport,
            timeout=timeout,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            r = await self._client.post(path, json=payload)
        except httpx.HTTPError as exc:
            raise InteractiveSessionError(502, "hatchet_unreachable", f"cannot reach Hatchet: {exc}") from exc
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code >= 400:
            msg = body.get("message") if isinstance(body, dict) and body.get("message") else f"Hatchet returned HTTP {r.status_code}"
            raise InteractiveSessionError(502, "hatchet_error", str(msg))
        return body if isinstance(body, dict) else {}

    async def start_lease(self, spec: Mapping[str, Any]) -> LeaseHandle:
        nested = bool(spec.get("nested"))
        backend = "smolvm" if nested else "gvisor"
        payload = {
            "workflow": HATCHET_WORKFLOW_SANDBOX_LEASE,
            "deploy_env": self.deploy_env,
            "requirements": {
                "deploy_env": self.deploy_env,
                "nested": nested,
                **({"backend": "smolvm"} if nested else {}),
                **({"preferred_worker_id": spec["preferred_worker_id"]} if spec.get("preferred_worker_id") else {}),
            },
            "input": {**dict(spec), "deploy_env": self.deploy_env, "session_mode": SESSION_MODE_INTERACTIVE},
        }
        body = await self._post("/api/v1/workflows/interactive:sandbox-lease/trigger", payload)
        return LeaseHandle(
            hatchet_run_id=str(body.get("run_id") or body.get("hatchet_run_id") or f"hrun-{secrets.token_hex(6)}"),
            sandbox_id=str(body.get("sandbox_id") or f"sb-{backend}-{secrets.token_hex(4)}"),
            backend=str(body.get("backend") or backend),
            worker_id=str(body.get("worker_id") or ("taichi" if nested else "gvisor-warm-pool")),
            broker_url=str(body.get("broker_url") or ""),
            acp_session_id=str(body.get("acp_session_id") or spec.get("session_id") or ""),
            warm_pool=bool(body.get("warm_pool", not nested)),
        )

    async def checkpoint_lease(
        self,
        session_id: str,
        hatchet_run_id: str,
        *,
        hibernate: bool = False,
    ) -> CheckpointResult:
        body = await self._post(
            f"/api/v1/runs/{hatchet_run_id}/signals/checkpoint",
            {"session_id": session_id, "hibernate": bool(hibernate)},
        )
        return CheckpointResult(
            checkpoint_ref=str(body.get("checkpoint_ref") or f"ckpt-{session_id}-{secrets.token_hex(4)}"),
            hibernated=bool(body.get("hibernated", hibernate)),
            bytes_synced=int(body.get("bytes_synced") or 0),
        )

    async def resume_lease(self, spec: Mapping[str, Any], checkpoint_ref: str) -> LeaseHandle:
        return await self.start_lease({**dict(spec), "resume_checkpoint_ref": checkpoint_ref})

    async def stop_lease(self, session_id: str, hatchet_run_id: str, *, reason: str = "") -> CheckpointResult:
        body = await self._post(
            f"/api/v1/runs/{hatchet_run_id}/signals/stop",
            {"session_id": session_id, "reason": reason},
        )
        return CheckpointResult(
            checkpoint_ref=str(body.get("checkpoint_ref") or ""),
            hibernated=False,
            bytes_synced=int(body.get("bytes_synced") or 0),
        )


class LocalHatchetLeaseClient:
    """In-process fallback Hatchet lease simulator for local/dev mode without an external Hatchet URL."""

    def __init__(self) -> None:
        self._seq = 0
        self.events: list[dict[str, Any]] = []

    async def aclose(self) -> None:
        return None

    async def start_lease(self, spec: Mapping[str, Any]) -> LeaseHandle:
        self._seq += 1
        nested = bool(spec.get("nested"))
        backend = "smolvm" if nested else "gvisor"
        worker_id = str(spec.get("preferred_worker_id") or ("taichi" if nested else "talos-gvisor-pool-1"))
        handle = LeaseHandle(
            hatchet_run_id=f"local-hrun-{self._seq}",
            sandbox_id=f"local-sb-{backend}-{self._seq}",
            backend=backend,
            worker_id=worker_id,
            broker_url="",
            acp_session_id=str(spec.get("session_id") or f"acp-{self._seq}"),
            warm_pool=not nested,
        )
        self.events.append({"op": "start", "spec": dict(spec), "handle": handle})
        return handle

    async def checkpoint_lease(
        self,
        session_id: str,
        hatchet_run_id: str,
        *,
        hibernate: bool = False,
    ) -> CheckpointResult:
        self._seq += 1
        ref = f"ckpt-{session_id}-{self._seq}"
        res = CheckpointResult(checkpoint_ref=ref, hibernated=hibernate, bytes_synced=0)
        self.events.append({"op": "checkpoint", "session_id": session_id, "run_id": hatchet_run_id, "hibernate": hibernate, "ref": ref})
        return res

    async def resume_lease(self, spec: Mapping[str, Any], checkpoint_ref: str) -> LeaseHandle:
        handle = await self.start_lease({**dict(spec), "resume_checkpoint_ref": checkpoint_ref})
        self.events.append({"op": "resume", "session_id": spec.get("session_id"), "checkpoint_ref": checkpoint_ref, "handle": handle})
        return handle

    async def stop_lease(self, session_id: str, hatchet_run_id: str, *, reason: str = "") -> CheckpointResult:
        self._seq += 1
        ref = f"ckpt-{session_id}-final-{self._seq}"
        res = CheckpointResult(checkpoint_ref=ref, hibernated=False, bytes_synced=0)
        self.events.append({"op": "stop", "session_id": session_id, "run_id": hatchet_run_id, "reason": reason})
        return res


class OTLPInteractiveExporter:
    """Exports OTLP/HTTP JSON trace spans tagged with ``session.mode=interactive`` to OpenObserve."""

    def __init__(
        self,
        endpoint: str = "",
        *,
        headers: Mapping[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        sink: list[dict[str, Any]] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.endpoint = endpoint.strip().rstrip("/")
        self._sink = sink
        self._clock = clock
        self._client: httpx.AsyncClient | None = None
        if self.endpoint or transport is not None:
            self._client = httpx.AsyncClient(
                base_url=self.endpoint or "http://openobserve.local",
                headers={"Content-Type": "application/json", **dict(headers or {})},
                transport=transport,
                timeout=5.0,
            )

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()

    async def emit_span(
        self,
        name: str,
        *,
        session_id: str,
        principal: str = "",
        profile: str = "",
        backend: str = "",
        model: str = "",
        start_time: float | None = None,
        end_time: float | None = None,
        status_error: str = "",
        extra_attrs: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = self._clock()
        start_ns = str(int((start_time if start_time is not None else now) * 1_000_000_000))
        end_ns = str(int((end_time if end_time is not None else now) * 1_000_000_000))

        def kv(key: str, val: Any) -> dict[str, Any] | None:
            if val is None or val == "":
                return None
            if isinstance(val, bool):
                return {"key": key, "value": {"boolValue": val}}
            if isinstance(val, int):
                return {"key": key, "value": {"intValue": str(val)}}
            return {"key": key, "value": {"stringValue": str(val)}}

        raw_attrs = [
            kv("session.mode", SESSION_MODE_INTERACTIVE),
            kv("acp.session.id", session_id),
            kv("ao.principal", principal),
            kv("ao.profile", profile),
            kv("ao.backend", backend),
            kv("gen_ai.request.model", model),
            kv("langfuse.session.id", session_id),
            kv("langfuse.trace.metadata.session_mode", SESSION_MODE_INTERACTIVE),
        ]
        if extra_attrs:
            for k, v in extra_attrs.items():
                raw_attrs.append(kv(str(k), v))
        attrs = [a for a in raw_attrs if a is not None]

        span_obj: dict[str, Any] = {
            "traceId": secrets.token_hex(16),
            "spanId": secrets.token_hex(8),
            "name": name,
            "kind": 1,
            "startTimeUnixNano": start_ns,
            "endTimeUnixNano": end_ns,
            "attributes": attrs,
        }
        if status_error:
            span_obj["status"] = {"code": 2, "message": status_error}

        payload = {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": "workbench"}},
                            {"key": "session.mode", "value": {"stringValue": SESSION_MODE_INTERACTIVE}},
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "workbench.interactive"},
                            "spans": [span_obj],
                        }
                    ],
                }
            ]
        }
        if self._sink is not None:
            self._sink.append(payload)
        if self._client is not None:
            path = "/v1/traces" if not self.endpoint.endswith("/v1/traces") else ""
            try:
                await self._client.post(path or self.endpoint, json=payload)
            except httpx.HTTPError as exc:
                log.debug("OTLP interactive trace export failed: %s", exc)
        return payload


PromptRunner = Callable[
    [dict[str, Any], str, Callable[[dict[str, Any]], Awaitable[None]]],
    Awaitable[dict[str, Any]],
]


@dataclass
class _ActiveTurn:
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)


class InteractiveSessionManager:
    """High-level coordinator for durable interactive sandbox sessions."""

    def __init__(
        self,
        store: ExecutionStore,
        profiles: SessionProfileEngine,
        *,
        hatchet: HatchetLeaseClient | None = None,
        acp_gateway: ACPGatewayClient | None = None,
        otlp: OTLPInteractiveExporter | None = None,
        prompt_runner: PromptRunner | None = None,
        broker_transport: httpx.AsyncBaseTransport | None = None,
        default_model: str = "anthropic/claude-sonnet-4-5",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.store = store
        self.profiles = profiles
        self.hatchet: HatchetLeaseClient = hatchet or LocalHatchetLeaseClient()
        self.acp_gateway = acp_gateway
        self.otlp = otlp or OTLPInteractiveExporter(clock=clock)
        self._prompt_runner = prompt_runner
        self._broker_transport = broker_transport
        self.default_model = default_model
        self._clock = clock
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        self._active_turns: dict[str, _ActiveTurn] = {}

    async def aclose(self) -> None:
        await self.hatchet.aclose()
        await self.otlp.aclose()

    def _require_access(self, identity: Identity, session_id: str, *, allow_approver: bool = False) -> dict[str, Any]:
        sess = self.store.get_interactive_session(session_id)
        if sess is None:
            raise InteractiveSessionError(404, "session_not_found", f"interactive session {session_id!r} was not found")
        if sess["owner_principal"] != identity.principal:
            if not (allow_approver and identity.has(APPROVER)):
                raise InteractiveSessionError(
                    403,
                    "session_forbidden",
                    f"principal {identity.principal!r} cannot access session {session_id!r}",
                )
        return sess

    def _emit_event(self, session_id: str, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        rec = self.store.append_interactive_event(session_id, event_type, payload)
        for q in list(self._subscribers.get(session_id, ())):
            try:
                q.put_nowait(rec)
            except asyncio.QueueFull:
                pass
        return rec

    def _config_options(self, session: dict[str, Any], available_models: Sequence[str] = ()) -> list[dict[str, Any]]:
        current_model = session.get("model") or self.default_model
        models = list(dict.fromkeys([*available_models, current_model])) if current_model else list(available_models)
        return [
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": current_model,
                "options": [{"value": m, "name": m} for m in models if m],
            },
            {
                "id": "idle_timeout_seconds",
                "name": "Idle hibernation timeout (seconds)",
                "category": "session",
                "type": "number",
                "currentValue": str(session.get("idle_timeout_seconds") or 900),
            },
            {
                "id": "profile",
                "name": "Session Profile",
                "category": "policy",
                "type": "select",
                "currentValue": session.get("profile") or "standard",
                "options": [{"value": p["name"], "name": p["name"]} for p in self.profiles.list_profiles()],
            },
        ]

    async def create_session(
        self,
        identity: Identity,
        *,
        profile: str = "standard",
        workspace_uri: str = "",
        bindings: Sequence[Mapping[str, Any]] = (),
        model: str = "",
        provider: str = "",
        nested: bool | None = None,
        idle_timeout_seconds: int | None = None,
        requested_scopes: Sequence[str] = (),
        metadata: Mapping[str, Any] | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        sid = (session_id or f"isess-{secrets.token_hex(6)}").strip()
        start_ts = self._clock()
        try:
            prof_spec, capability = self.profiles.mint_capability(
                identity,
                profile_name=profile,
                session_id=sid,
                workspace_uri=workspace_uri,
                bindings=bindings,
                nested=nested,
                requested_scopes=requested_scopes,
                model=model,
            )
        except SessionProfileError as exc:
            raise InteractiveSessionError(exc.status, exc.code, exc.message) from None

        eff_idle = int(idle_timeout_seconds) if idle_timeout_seconds is not None else prof_spec.idle_timeout_seconds
        if eff_idle <= 0:
            raise InteractiveSessionError(400, "invalid_idle_timeout", "idle_timeout_seconds must be positive")
        primary_uri = capability.bindings[0]["uri"]
        eff_model = model.strip() or self.default_model
        eff_provider = provider.strip() or (eff_model.split("/", 1)[0] if "/" in eff_model else "")

        lease_spec = {
            "session_id": sid,
            "principal": identity.principal,
            "profile": prof_spec.name,
            "workclass": prof_spec.workclass,
            "nested": capability.nested,
            "workspace_uri": primary_uri,
            "bindings": list(capability.bindings),
            "model": eff_model,
            "capability_grant_id": capability.grant_id,
            "idle_timeout_seconds": eff_idle,
            "session_mode": SESSION_MODE_INTERACTIVE,
        }
        handle = await self.hatchet.start_lease(lease_spec)

        try:
            record = self.store.create_interactive_session(
                session_id=sid,
                owner_principal=identity.principal,
                owner_key=identity.key,
                owner_groups=identity.groups,
                profile=prof_spec.name,
                workclass=prof_spec.workclass,
                status="running",
                workspace_uri=primary_uri,
                workspace_bindings=list(capability.bindings),
                model=eff_model,
                provider=eff_provider,
                nested=capability.nested,
                backend=handle.backend,
                worker_id=handle.worker_id,
                hatchet_run_id=handle.hatchet_run_id,
                sandbox_id=handle.sandbox_id,
                broker_url=handle.broker_url,
                acp_session_id=handle.acp_session_id or sid,
                capability_grant=capability.public_summary(),
                idle_timeout_seconds=eff_idle,
                metadata={"session_mode": SESSION_MODE_INTERACTIVE, "warm_pool": handle.warm_pool, **dict(metadata or {})},
            )
        except ExecutionStoreError as exc:
            try:
                await self.hatchet.stop_lease(sid, handle.hatchet_run_id, reason="create_failed")
            except Exception:
                log.debug("best-effort cleanup of lease %s failed after store error", handle.hatchet_run_id)
            raise InteractiveSessionError(exc.status, exc.code, exc.message) from exc

        self._emit_event(
            sid,
            "state",
            {
                "type": "state",
                "floor": "human",
                "sessionId": record["acp_session_id"],
                "sessionMode": SESSION_MODE_INTERACTIVE,
                "status": "running",
                "backend": record["backend"],
                "workerId": record["worker_id"],
            },
        )
        await self.otlp.emit_span(
            "interactive.session.create",
            session_id=sid,
            principal=identity.principal,
            profile=prof_spec.name,
            backend=record["backend"],
            model=eff_model,
            start_time=start_ts,
            extra_attrs={"ao.nested": capability.nested, "ao.workspace_uri": primary_uri},
        )
        return {
            "session": record,
            "capability_token": capability.token,
            "capability_grant": capability.public_summary(),
            "config_options": self._config_options(record),
            "ws_path": "/api/v1/acp",
            "events_path": f"/api/v1/sessions/{sid}/events",
            "commands_path": f"/api/v1/sessions/{sid}/commands",
        }

    def list_sessions(
        self,
        identity: Identity,
        *,
        status: str | None = None,
        profile: str | None = None,
        include_all: bool = False,
    ) -> list[dict[str, Any]]:
        owner_filter: str | None = identity.principal
        if include_all and identity.has(APPROVER):
            owner_filter = None
        return self.store.list_interactive_sessions(
            owner_principal=owner_filter,
            status=status,
            profile=profile,
        )

    def get_session(self, identity: Identity, session_id: str) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        grants = self.store.list_interactive_grants(session_id, active_only=True, now=self._clock())
        return {**sess, "active_grants": grants}

    async def checkpoint_session(
        self,
        identity: Identity,
        session_id: str,
        *,
        hibernate: bool = False,
    ) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        if sess["status"] in ("stopped", "failed"):
            raise InteractiveSessionError(409, "session_not_active", f"cannot checkpoint session in status {sess['status']!r}")
        start_ts = self._clock()
        res = await self.hatchet.checkpoint_lease(
            session_id,
            sess["hatchet_run_id"],
            hibernate=hibernate,
        )
        next_status = "hibernated" if (hibernate or res.hibernated) else sess["status"]
        updated = self.store.update_interactive_session(
            session_id,
            status=next_status,
            checkpoint_ref=res.checkpoint_ref,
            sandbox_id="" if next_status == "hibernated" else None,
            broker_url="" if next_status == "hibernated" else None,
            touch_activity=not hibernate,
        )
        self._emit_event(
            session_id,
            "checkpoint",
            {
                "type": "checkpoint",
                "sessionId": updated["acp_session_id"],
                "checkpointRef": res.checkpoint_ref,
                "hibernated": next_status == "hibernated",
                "status": next_status,
            },
        )
        await self.otlp.emit_span(
            "interactive.session.checkpoint",
            session_id=session_id,
            principal=identity.principal,
            profile=updated["profile"],
            backend=updated["backend"],
            model=updated["model"],
            start_time=start_ts,
            extra_attrs={"ao.hibernated": next_status == "hibernated", "ao.checkpoint_ref": res.checkpoint_ref},
        )
        return {
            "session": updated,
            "checkpoint_ref": res.checkpoint_ref,
            "hibernated": next_status == "hibernated",
            "bytes_synced": res.bytes_synced,
        }

    async def stop_session(
        self,
        identity: Identity,
        session_id: str,
        *,
        reason: str = "",
    ) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        ckpt_ref = sess["checkpoint_ref"]
        if sess["status"] in ("running", "resuming"):
            res = await self.hatchet.stop_lease(session_id, sess["hatchet_run_id"], reason=reason or "stopped by user")
            if res.checkpoint_ref:
                ckpt_ref = res.checkpoint_ref
        updated = self.store.update_interactive_session(
            session_id,
            status="stopped",
            checkpoint_ref=ckpt_ref,
            sandbox_id="",
            broker_url="",
            metadata={"stop_reason": reason or "stopped by user"},
        )
        self._emit_event(
            session_id,
            "ended",
            {
                "type": "ended",
                "sessionId": updated["acp_session_id"],
                "status": "stopped",
                "checkpointRef": ckpt_ref,
                "reason": reason or "stopped by user",
            },
        )
        return {"session": updated, "checkpoint_ref": ckpt_ref}

    async def delete_session(self, identity: Identity, session_id: str) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        if sess["status"] in ("running", "resuming"):
            await self.hatchet.stop_lease(session_id, sess["hatchet_run_id"], reason="deleted by user")
        self.store.delete_interactive_session(session_id)
        self._subscribers.pop(session_id, None)
        self._active_turns.pop(session_id, None)
        return {"deleted": True, "id": session_id}

    async def grant_session(
        self,
        identity: Identity,
        session_id: str,
        *,
        grant_kind: str,
        target: str,
        ttl_seconds: int = 900,
        reason: str = "",
    ) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        clean_kind = grant_kind.strip().lower()
        # Protected path overrides require APPROVER role fail-closed.
        if clean_kind == "path" and not identity.has(APPROVER):
            raise InteractiveSessionError(
                403,
                "approver_required",
                "granting protected path exceptions requires the approver role",
            )
        if clean_kind == "scope" and not identity.has(APPROVER):
            # Non-approver owner cannot self-grant arbitrary external scopes.
            raise InteractiveSessionError(
                403,
                "approver_required",
                "granting additional external scopes requires the approver role",
            )
        try:
            grant_rec = self.store.record_interactive_grant(
                session_id=session_id,
                grant_kind=clean_kind,
                target=target,
                granted_by=identity.key,
                reason=reason,
                ttl_seconds=ttl_seconds,
            )
        except ExecutionStoreError as exc:
            raise InteractiveSessionError(exc.status, exc.code, exc.message) from exc

        active_grants = self.store.list_interactive_grants(session_id, active_only=True, now=self._clock())
        self._emit_event(
            session_id,
            "grant",
            {
                "type": "grant",
                "sessionId": sess["acp_session_id"],
                "grant": grant_rec,
            },
        )
        return {"grant": grant_rec, "active_grants": active_grants, "session_id": session_id}

    async def reap_idle_sessions(self) -> list[dict[str, Any]]:
        """Checkpoint and hibernate all running sessions that exceeded ``idle_timeout_seconds``."""
        idle_rows = self.store.list_idle_interactive_sessions(now=self._clock())
        hibernated: list[dict[str, Any]] = []
        for sess in idle_rows:
            sid = sess["id"]
            start_ts = self._clock()
            res = await self.hatchet.checkpoint_lease(sid, sess["hatchet_run_id"], hibernate=True)
            updated = self.store.update_interactive_session(
                sid,
                status="hibernated",
                checkpoint_ref=res.checkpoint_ref,
                sandbox_id="",
                broker_url="",
                metadata={"hibernation_reason": "idle_timeout"},
            )
            self._emit_event(
                sid,
                "hibernated",
                {
                    "type": "hibernated",
                    "sessionId": updated["acp_session_id"],
                    "checkpointRef": res.checkpoint_ref,
                    "reason": "idle_timeout",
                },
            )
            await self.otlp.emit_span(
                "interactive.session.hibernate",
                session_id=sid,
                principal=updated["owner_principal"],
                profile=updated["profile"],
                backend=updated["backend"],
                model=updated["model"],
                start_time=start_ts,
                extra_attrs={"ao.checkpoint_ref": res.checkpoint_ref, "ao.reason": "idle_timeout"},
            )
            hibernated.append(updated)
        return hibernated

    async def ensure_running(self, identity: Identity, session_id: str) -> tuple[dict[str, Any], bool]:
        """Return ``(session, resumed)``, transparently resuming a hibernated session via Hatchet."""
        sess = self._require_access(identity, session_id, allow_approver=True)
        if sess["status"] == "running":
            return sess, False
        if sess["status"] == "stopped":
            raise InteractiveSessionError(409, "session_stopped", f"session {session_id!r} is stopped")
        if sess["status"] not in ("hibernated", "creating", "resuming"):
            raise InteractiveSessionError(409, "session_unavailable", f"session {session_id!r} is in status {sess['status']!r}")

        start_ts = self._clock()
        self.store.update_interactive_session(session_id, status="resuming")
        resume_spec = {
            "session_id": session_id,
            "principal": sess["owner_principal"],
            "profile": sess["profile"],
            "workclass": sess["workclass"],
            "nested": sess["nested"],
            "workspace_uri": sess["workspace_uri"],
            "bindings": sess["workspace_bindings"],
            "model": sess["model"],
            "idle_timeout_seconds": sess["idle_timeout_seconds"],
            "preferred_worker_id": sess["worker_id"],
            "session_mode": SESSION_MODE_INTERACTIVE,
        }
        handle = await self.hatchet.resume_lease(resume_spec, sess["checkpoint_ref"])
        updated = self.store.update_interactive_session(
            session_id,
            status="running",
            backend=handle.backend,
            worker_id=handle.worker_id,
            hatchet_run_id=handle.hatchet_run_id,
            sandbox_id=handle.sandbox_id,
            broker_url=handle.broker_url,
            touch_activity=True,
            metadata={"resumed_from": sess["checkpoint_ref"]},
        )
        self._emit_event(
            session_id,
            "resumed",
            {
                "type": "resumed",
                "sessionId": updated["acp_session_id"],
                "checkpointRef": sess["checkpoint_ref"],
                "backend": updated["backend"],
                "workerId": updated["worker_id"],
                "status": "running",
            },
        )
        await self.otlp.emit_span(
            "interactive.session.resume",
            session_id=session_id,
            principal=identity.principal,
            profile=updated["profile"],
            backend=updated["backend"],
            model=updated["model"],
            start_time=start_ts,
            extra_attrs={"ao.resumed_from": sess["checkpoint_ref"]},
        )
        return updated, True

    async def set_config_option(
        self,
        identity: Identity,
        session_id: str,
        *,
        config_id: str,
        value: Any,
    ) -> list[dict[str, Any]]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        cid = config_id.strip()
        if cid == "model":
            model_val = str(value or "").strip()
            if not model_val:
                raise InteractiveSessionError(400, "invalid_model", "model value must not be empty")
            prof = self.profiles.get_profile(sess["profile"])
            if prof.allowed_models and model_val not in prof.allowed_models:
                raise InteractiveSessionError(403, "model_forbidden", f"model {model_val!r} is not allowed by profile {prof.name!r}")
            catalog = await self.list_models(identity, profile=sess["profile"])
            allowed_from_gw = {m["id"] for m in catalog["models"]}
            if (self.acp_gateway is not None or allowed_from_gw) and model_val not in allowed_from_gw:
                raise InteractiveSessionError(403, "model_not_entitled", f"model {model_val!r} is not entitled for {identity.principal}")
            prov = model_val.split("/", 1)[0] if "/" in model_val else sess["provider"]
            updated = self.store.update_interactive_session(session_id, model=model_val, provider=prov, touch_activity=True)
            self._emit_event(
                session_id,
                "update",
                {
                    "sessionId": updated["acp_session_id"],
                    "update": {
                        "sessionUpdate": "config_option_update",
                        "configOptions": self._config_options(updated, [m["id"] for m in catalog["models"]]),
                    },
                },
            )
            return self._config_options(updated, [m["id"] for m in catalog["models"]])

        if cid == "idle_timeout_seconds":
            try:
                seconds = int(value)
            except (TypeError, ValueError) as exc:
                raise InteractiveSessionError(400, "invalid_idle_timeout", "idle_timeout_seconds must be an integer") from exc
            updated = self.store.update_interactive_session(session_id, idle_timeout_seconds=seconds, touch_activity=True)
            return self._config_options(updated)

        raise InteractiveSessionError(400, "unknown_config_option", f"unsupported config option {cid!r}")

    def check_capability(
        self,
        session: Mapping[str, Any],
        *,
        tool: str = "",
        path: str = "",
        external_scope: str = "",
    ) -> tuple[bool, str]:
        active_grants = self.store.list_interactive_grants(
            str(session["id"]),
            active_only=True,
            now=self._clock(),
        )
        return evaluate_capability_action(
            session.get("capability_grant") or {},
            tool=tool,
            path=path,
            external_scope=external_scope,
            explicit_grants=active_grants,
            now=self._clock(),
        )

    async def execute_prompt(
        self,
        identity: Identity,
        session_id: str,
        *,
        prompt_text: str,
        tool_requests: Sequence[Mapping[str, Any]] = (),
        on_update: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        clean_text = prompt_text.strip()
        if not clean_text:
            raise InteractiveSessionError(400, "empty_prompt", "prompt text is required")

        sess, resumed = await self.ensure_running(identity, session_id)
        sess = self.store.update_interactive_session(session_id, touch_activity=True)
        start_ts = self._clock()

        turn = _ActiveTurn()
        self._active_turns[session_id] = turn

        async def emit_update(update_obj: dict[str, Any]) -> None:
            self._emit_event(
                session_id,
                "update",
                {"type": "update", "sessionId": sess["acp_session_id"], "update": update_obj},
            )
            if on_update is not None:
                await on_update(update_obj)

        denied: list[dict[str, Any]] = []
        allowed_tools: list[dict[str, Any]] = []
        try:
            # Enforce minted capability policy on any requested tool actions.
            for idx, treq in enumerate(tool_requests):
                tool_name = str(treq.get("tool") or "workspace_tool")
                tool_path = str(treq.get("path") or "")
                ext_scope = str(treq.get("external_scope") or "")
                ok, reason = self.check_capability(sess, tool=tool_name, path=tool_path, external_scope=ext_scope)
                call_id = str(treq.get("call_id") or f"call-{idx + 1}")
                if not ok:
                    denied.append({"call_id": call_id, "tool": tool_name, "path": tool_path, "external_scope": ext_scope, "reason": reason})
                    await emit_update(
                        {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": call_id,
                            "title": tool_name,
                            "status": "failed",
                            "content": [{"type": "content", "content": {"type": "text", "text": f"denied: {reason}"}}],
                        }
                    )
                else:
                    allowed_tools.append({"call_id": call_id, "tool": tool_name, "path": tool_path, "external_scope": ext_scope, "reason": reason})
                    await emit_update(
                        {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": call_id,
                            "title": tool_name,
                            "status": "completed",
                            "content": [{"type": "content", "content": {"type": "text", "text": reason}}],
                        }
                    )

            if denied:
                await self.otlp.emit_span(
                    "interactive.turn.denied",
                    session_id=session_id,
                    principal=identity.principal,
                    profile=sess["profile"],
                    backend=sess["backend"],
                    model=sess["model"],
                    start_time=start_ts,
                    status_error=denied[0]["reason"],
                    extra_attrs={"ao.resumed": resumed, "ao.denied_count": len(denied)},
                )
                return {
                    "stopReason": "refusal",
                    "resumed": resumed,
                    "denied": denied,
                    "allowed": allowed_tools,
                    "sessionMode": SESSION_MODE_INTERACTIVE,
                }

            if turn.cancel_event.is_set():
                return {"stopReason": "cancelled", "resumed": resumed, "sessionMode": SESSION_MODE_INTERACTIVE}

            if self._prompt_runner is not None or sess.get("broker_url"):
                coro = (
                    self._prompt_runner(sess, clean_text, emit_update)
                    if self._prompt_runner is not None
                    else self._forward_prompt_to_broker(sess, clean_text, emit_update, turn)
                )
                runner_task = asyncio.create_task(coro)
                cancel_task = asyncio.create_task(turn.cancel_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {runner_task, cancel_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if cancel_task in done and not runner_task.done():
                        runner_task.cancel()
                        await asyncio.gather(runner_task, return_exceptions=True)
                        result = {"stopReason": "cancelled"}
                    else:
                        result = await runner_task
                finally:
                    if not cancel_task.done():
                        cancel_task.cancel()
                        await asyncio.gather(cancel_task, return_exceptions=True)
            else:
                reply_text = f"[{sess['backend']}:{sess['profile']}] {clean_text}"
                await emit_update(
                    {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": reply_text},
                    }
                )
                result = {
                    "stopReason": "cancelled" if turn.cancel_event.is_set() else "end_turn",
                    "output": reply_text,
                    "usage": {"inputTokens": max(1, len(clean_text.split())), "outputTokens": max(1, len(reply_text.split()))},
                }

            if turn.cancel_event.is_set():
                result = {**result, "stopReason": "cancelled"}

            self.store.update_interactive_session(session_id, touch_activity=True)
            self._emit_event(
                session_id,
                "result",
                {"type": "result", "op": "prompt", "sessionId": sess["acp_session_id"], "result": result},
            )
            await self.otlp.emit_span(
                "interactive.turn",
                session_id=session_id,
                principal=identity.principal,
                profile=sess["profile"],
                backend=sess["backend"],
                model=sess["model"],
                start_time=start_ts,
                extra_attrs={
                    "ao.resumed": resumed,
                    "acp.turn.stop_reason": result.get("stopReason", "end_turn"),
                },
            )
            return {**result, "resumed": resumed, "allowed": allowed_tools, "sessionMode": SESSION_MODE_INTERACTIVE}
        finally:
            if self._active_turns.get(session_id) is turn:
                self._active_turns.pop(session_id, None)

    async def _forward_prompt_to_broker(
        self,
        sess: dict[str, Any],
        text: str,
        emit_update: Callable[[dict[str, Any]], Awaitable[None]],
        turn: _ActiveTurn,
    ) -> dict[str, Any]:
        broker_url = str(sess.get("broker_url") or "").rstrip("/")
        async with httpx.AsyncClient(base_url=broker_url, transport=self._broker_transport, timeout=30.0) as client:
            r = await client.post("/commands", json={"op": "prompt", "text": text})
            if r.status_code >= 400:
                raise InteractiveSessionError(502, "broker_error", f"acp-broker rejected prompt ({r.status_code}): {r.text}")
            body = r.json() if r.content else {}
        if turn.cancel_event.is_set():
            return {"stopReason": "cancelled"}
        if isinstance(body, dict) and body.get("message"):
            await emit_update(
                {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": str(body["message"])},
                }
            )
        return {"stopReason": "end_turn", "broker_state": body}

    async def cancel_prompt(self, identity: Identity, session_id: str) -> dict[str, Any]:
        sess = self._require_access(identity, session_id, allow_approver=True)
        turn = self._active_turns.get(session_id)
        if turn is not None:
            turn.cancel_event.set()
        if sess.get("broker_url") and sess["status"] == "running":
            try:
                async with httpx.AsyncClient(
                    base_url=str(sess["broker_url"]).rstrip("/"),
                    transport=self._broker_transport,
                    timeout=5.0,
                ) as client:
                    await client.post("/commands", json={"op": "interrupt"})
            except httpx.HTTPError:
                pass
        self._emit_event(
            session_id,
            "cancelled",
            {"type": "cancelled", "sessionId": sess["acp_session_id"]},
        )
        return {"cancelled": True, "session_id": session_id}

    async def send_broker_command(
        self,
        identity: Identity,
        session_id: str,
        cmd: Mapping[str, Any],
    ) -> dict[str, Any]:
        op = str(cmd.get("op") or "").strip().lower()
        if not op:
            raise InteractiveSessionError(400, "invalid_command", "command op is required")
        if op == "state":
            sess = self._require_access(identity, session_id, allow_approver=True)
            return {
                "type": "state",
                "floor": "human",
                "sessionId": sess["acp_session_id"],
                "sessionMode": SESSION_MODE_INTERACTIVE,
                "status": sess["status"],
                "backend": sess["backend"],
            }
        if op == "prompt":
            res = await self.execute_prompt(
                identity,
                session_id,
                prompt_text=str(cmd.get("text") or ""),
                tool_requests=cmd.get("tool_requests") or (),
            )
            return {"type": "result", "op": "prompt", "result": res}
        if op == "steer":
            text = str(cmd.get("text") or "").strip()
            if not text:
                raise InteractiveSessionError(400, "invalid_command", "steer requires text")
            sess, resumed = await self.ensure_running(identity, session_id)
            self._emit_event(session_id, "steer", {"type": "steer", "sessionId": sess["acp_session_id"], "text": text})
            return {"type": "state", "floor": "human", "sessionId": sess["acp_session_id"], "sessionMode": SESSION_MODE_INTERACTIVE, "resumed": resumed}
        if op in ("interrupt", "cancel", "takeover"):
            await self.cancel_prompt(identity, session_id)
            sess = self._require_access(identity, session_id, allow_approver=True)
            return {"type": "state", "floor": "human", "sessionId": sess["acp_session_id"], "sessionMode": SESSION_MODE_INTERACTIVE}
        if op == "permit":
            sess = self._require_access(identity, session_id, allow_approver=True)
            req_id = str(cmd.get("id") or "").strip()
            option = str(cmd.get("option") or "").strip()
            if not req_id or not option:
                raise InteractiveSessionError(400, "invalid_command", "permit requires id and option")
            self._emit_event(
                session_id,
                "permission_resolved",
                {"type": "permission_resolved", "id": req_id, "option": option, "resolvedBy": identity.principal},
            )
            return {"type": "permission_resolved", "id": req_id, "option": option, "sessionId": sess["acp_session_id"]}
        raise InteractiveSessionError(400, "unknown_command", f"unsupported command op {op!r}")

    async def subscribe_events(
        self,
        identity: Identity,
        session_id: str,
        *,
        last_event_id: int = 0,
        follow: bool = True,
    ) -> AsyncIterator[dict[str, Any]]:
        self._require_access(identity, session_id, allow_approver=True)
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)
        self._subscribers.setdefault(session_id, set()).add(q)
        try:
            history = self.store.list_interactive_events(session_id, after_seq=last_event_id)
            seen_seq = last_event_id
            for ev in history:
                seen_seq = max(seen_seq, int(ev["seq"]))
                yield ev
            if not follow:
                return
            while True:
                ev = await q.get()
                if int(ev["seq"]) <= seen_seq:
                    continue
                seen_seq = int(ev["seq"])
                yield ev
                if ev["event_type"] == "ended":
                    return
        finally:
            subs = self._subscribers.get(session_id)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._subscribers.pop(session_id, None)

    async def list_models(
        self,
        identity: Identity,
        *,
        profile: str | None = None,
    ) -> dict[str, Any]:
        """Return models entitled for ``identity`` from ``acp-gateway`` ``/v1/providers``."""
        allowed_models: set[str] | None = None
        if profile:
            prof = self.profiles.get_profile(profile)
            if prof.allowed_models:
                allowed_models = set(prof.allowed_models)

        providers_map: dict[str, list[str]] = {}
        entries: list[dict[str, Any]] = []
        if self.acp_gateway is not None:
            try:
                cat = await self.acp_gateway.providers(
                    principal=identity.principal,
                    groups=identity.groups,
                    session_mode=SESSION_MODE_INTERACTIVE,
                )
            except EgressError as exc:
                raise InteractiveSessionError(exc.status or 502, exc.code, exc.message) from exc
            raw_entries = cat.get("entries") or []
            if isinstance(raw_entries, list) and raw_entries:
                for entry in raw_entries:
                    if not isinstance(entry, Mapping):
                        continue
                    prov_id = str(entry.get("id") or "").strip()
                    models = [str(m).strip() for m in (entry.get("models") or []) if str(m).strip()]
                    if allowed_models is not None:
                        models = [m for m in models if m in allowed_models or f"{prov_id}/{m}" in allowed_models]
                    if not prov_id or not models:
                        continue
                    providers_map[prov_id] = models
                    entries.append({**dict(entry), "models": models})
            elif isinstance(cat.get("providers"), Mapping):
                for prov_id, raw_models in cat["providers"].items():
                    models = [str(m).strip() for m in (raw_models or []) if str(m).strip()]
                    if allowed_models is not None:
                        models = [m for m in models if m in allowed_models or f"{prov_id}/{m}" in allowed_models]
                    if models:
                        providers_map[str(prov_id)] = models
                        entries.append({"id": str(prov_id), "models": models, "available": True})
        else:
            default_prov = self.default_model.split("/", 1)[0] if "/" in self.default_model else "default"
            models = [self.default_model]
            if allowed_models is not None:
                models = [m for m in models if m in allowed_models]
            if models:
                providers_map[default_prov] = models
                entries.append(
                    {
                        "id": default_prov,
                        "adapter": "pi-http",
                        "scope": "org",
                        "billing_mode": "api",
                        "models": models,
                        "available": True,
                    }
                )

        flat_models: list[dict[str, Any]] = []
        for entry in entries:
            prov_id = str(entry.get("id") or "")
            for m in entry.get("models") or []:
                model_id = m if "/" in m else f"{prov_id}/{m}" if prov_id else m
                flat_models.append(
                    {
                        "id": model_id,
                        "model": m,
                        "provider": prov_id,
                        "scope": entry.get("scope", "org"),
                        "billing_mode": entry.get("billing_mode", "api"),
                        "adapter": entry.get("adapter", ""),
                        "available": bool(entry.get("available", True)),
                    }
                )
        return {
            "principal": identity.principal,
            "session_mode": SESSION_MODE_INTERACTIVE,
            "providers": providers_map,
            "entries": entries,
            "models": flat_models,
        }

    async def connect_provider(
        self,
        identity: Identity,
        *,
        provider: str,
        credential: str = "",
        account: str = "",
        opt_in_autonomous: bool = False,
        scopes: Sequence[str] = (),
    ) -> dict[str, Any]:
        clean_prov = provider.strip().lower()
        if not clean_prov:
            raise InteractiveSessionError(400, "invalid_provider", "provider is required")
        gw_meta: dict[str, Any] = {}
        if self.acp_gateway is not None:
            try:
                gw_meta = await self.acp_gateway.connect_provider(
                    principal=identity.principal,
                    provider=clean_prov,
                    credential=credential,
                    account=account,
                    opt_in_autonomous=opt_in_autonomous,
                    scopes=scopes,
                )
            except EgressError as exc:
                raise InteractiveSessionError(exc.status or 502, exc.code, exc.message) from exc
        # Never persist raw credential bytes in CNPG; store only connection metadata.
        rec = self.store.upsert_provider_connection(
            principal=identity.principal,
            provider=clean_prov,
            account=account or str(gw_meta.get("account") or identity.username or identity.sub),
            opt_in_autonomous=opt_in_autonomous,
            scopes=list(scopes),
            metadata={"gateway_synced": self.acp_gateway is not None},
        )
        return {"connection": rec, "gateway": gw_meta}

    async def revoke_provider(self, identity: Identity, *, provider: str) -> dict[str, Any]:
        clean_prov = provider.strip().lower()
        if not clean_prov:
            raise InteractiveSessionError(400, "invalid_provider", "provider is required")
        gw_meta: dict[str, Any] = {}
        if self.acp_gateway is not None:
            try:
                gw_meta = await self.acp_gateway.revoke_provider(
                    principal=identity.principal,
                    provider=clean_prov,
                )
            except EgressError as exc:
                raise InteractiveSessionError(exc.status or 502, exc.code, exc.message) from exc
        rec = self.store.revoke_provider_connection(principal=identity.principal, provider=clean_prov)
        return {"revoked": True, "provider": clean_prov, "connection": rec, "gateway": gw_meta}

    def list_providers(self, identity: Identity, *, include_revoked: bool = False) -> list[dict[str, Any]]:
        return self.store.list_provider_connections(principal=identity.principal, include_revoked=include_revoked)
