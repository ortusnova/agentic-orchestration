"""Thin ``ao`` operator CLI talking strictly to authenticated control-plane APIs.

Commands:
- ``ao goal`` (list / add / pause / resume / reprioritize)
- ``ao inbox`` (ranked pending Hatchet HITL gates, ``arch-boundary`` proposals,
  ``release-steward`` promotion PRs, and ``ops-triage`` Incident Briefs)
- ``ao approve <gate-id>`` / ``ao reject <gate-id>`` (audited runtime HITL
  resolution or signed-decision helper handoff)
- ``ao attach <workstream-id>`` (interactive SSE attach & steer stream to a
  workstream's live ``acp-broker`` session)

Requires zero local cluster kubeconfigs and zero LLM provider API keys on the
operator workstation.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import quote

import httpx

from .ao_interactive import (
    AsyncWSConnection,
    WebSocketClientError,
    default_credentials_path,
    derive_acp_ws_url,
    load_credentials,
    load_stored_token,
    run_acp_proxy,
    run_oidc_device_login,
    run_oidc_pkce_login,
)
from .ao_store import INBOX_KINDS, rank_inbox_items
from .oidc import OIDCError
from .egress import (
    aggregate_subscription_quota_pct,
    extract_billing_modes,
    extract_subscription_quotas,
    format_billing_usage,
    format_quota_status,
    format_tokens,
    match_subscription_quota,
    normalize_usage_subjects,
    subject_usage_sort_key,
)

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2
EXIT_AUTH = 3
EXIT_INTERRUPTED = 130

DEFAULT_TIMEOUT = 15.0
STREAM_TIMEOUT = 30.0


class ControlPlaneError(Exception):
    """Error returned by the control plane or transport layer."""

    def __init__(
        self,
        message: str,
        *,
        status: int = 0,
        code: str = "control_plane_error",
        detail: dict[str, Any] | None = None,
    ):
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.detail = dict(detail or {})


class AuthError(ControlPlaneError):
    """Authentication (401) or authorization (403) failure."""


class SignedDecisionHandoff(ControlPlaneError):
    """The control plane refused server-side signing and handed off a local
    ``planlib decide`` command."""

    def __init__(self, message: str, *, command: str, gate_id: str = "", decision: str = ""):
        super().__init__(
            message,
            status=409,
            code="signed_decisions",
            detail={"command": command, "gate_id": gate_id, "decision": decision},
        )
        self.command = command
        self.gate_id = gate_id
        self.decision = decision


@dataclass(frozen=True)
class SSEEvent:
    """One parsed Server-Sent Event frame."""

    event: str
    data: Any
    raw: str
    id: str | None = None


def _extract_error(response: httpx.Response) -> tuple[str, str, dict[str, Any]]:
    try:
        body = response.json()
    except ValueError:
        text = response.text.strip()
        return f"http_{response.status_code}", text or f"control plane returned HTTP {response.status_code}", {}
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict):
            code = str(err.get("code") or f"http_{response.status_code}")
            msg = str(err.get("message") or f"control plane returned HTTP {response.status_code}")
            return code, msg, err
        detail = body.get("detail")
        if isinstance(detail, dict):
            code = str(detail.get("code") or f"http_{response.status_code}")
            msg = str(detail.get("message") or f"control plane returned HTTP {response.status_code}")
            return code, msg, detail
        if isinstance(detail, str) and detail.strip():
            return f"http_{response.status_code}", detail.strip(), body
        if isinstance(body.get("message"), str) and body["message"].strip():
            return str(body.get("code") or f"http_{response.status_code}"), body["message"].strip(), body
    return f"http_{response.status_code}", f"control plane returned HTTP {response.status_code}", {}


def _redact(text: str, secrets: tuple[str, ...]) -> str:
    out = text
    for secret in secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out


class ControlPlaneClient:
    """Thin authenticated async HTTP client for ``/api/ao`` control-plane APIs."""

    def __init__(
        self,
        base_url: str,
        *,
        token: str = "",
        cookie: str = "",
        headers: dict[str, str] | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        clean_url = base_url.strip().rstrip("/")
        if not clean_url.startswith(("http://", "https://")):
            raise ValueError(f"invalid control-plane URL {base_url!r}: expected http:// or https://")
        self.base_url = clean_url
        self._secrets = tuple(s for s in (token.strip(), cookie.strip()) if s)
        req_headers = {"Accept": "application/json", **(headers or {})}
        if token.strip():
            req_headers["Authorization"] = f"Bearer {token.strip()}"
        cookies = {"workbench_session": cookie.strip()} if cookie.strip() else None
        self._client = httpx.AsyncClient(
            base_url=clean_url,
            headers=req_headers,
            cookies=cookies,
            timeout=httpx.Timeout(timeout),
            transport=transport,
        )
        self._stream_client = httpx.AsyncClient(
            base_url=clean_url,
            headers=req_headers,
            cookies=cookies,
            timeout=httpx.Timeout(STREAM_TIMEOUT, read=None),
            transport=transport,
        )

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._stream_client.aclose()

    async def __aenter__(self) -> "ControlPlaneClient":
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.aclose()

    def _raise_for_response(self, response: httpx.Response) -> None:
        if response.status_code < 400:
            return
        code, message, detail = _extract_error(response)
        safe_msg = _redact(message, self._secrets)
        if response.status_code in (401, 403):
            raise AuthError(safe_msg, status=response.status_code, code=code, detail=detail)
        if response.status_code == 409 and code == "signed_decisions" and detail.get("command"):
            raise SignedDecisionHandoff(
                safe_msg,
                command=str(detail["command"]),
                gate_id=str(detail.get("gate_id") or ""),
                decision=str(detail.get("decision") or ""),
            )
        raise ControlPlaneError(safe_msg, status=response.status_code, code=code, detail=detail)

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        try:
            response = await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            msg = _redact(f"cannot reach control plane ({type(exc).__name__}): {exc}", self._secrets)
            raise ControlPlaneError(msg, code="unreachable") from None
        self._raise_for_response(response)
        if not response.content:
            return {}
        try:
            body = response.json()
        except ValueError as exc:
            raise ControlPlaneError("control plane returned non-JSON response", status=response.status_code) from exc
        return body if isinstance(body, dict) else {"data": body}

    # Goals

    async def list_goals(self, *, status: str | None = None, project: str | None = None) -> dict[str, Any]:
        params: dict[str, str] = {}
        if status:
            params["status"] = status
        if project:
            params["project"] = project
        return await self._request("GET", "/api/ao/goals", params=params or None)

    async def add_goal(
        self,
        title: str,
        *,
        description: str = "",
        priority: int = 50,
        project: str = "",
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "title": title,
            "description": description,
            "priority": priority,
            "project": project,
            "tags": list(tags or []),
        }
        return await self._request("POST", "/api/ao/goals", json=payload)

    async def pause_goal(self, goal_id: str, *, reason: str = "") -> dict[str, Any]:
        return await self._request("POST", f"/api/ao/goals/{quote(goal_id, safe='')}/pause", json={"reason": reason})

    async def resume_goal(self, goal_id: str, *, reason: str = "") -> dict[str, Any]:
        return await self._request("POST", f"/api/ao/goals/{quote(goal_id, safe='')}/resume", json={"reason": reason})

    async def reprioritize_goal(self, goal_id: str, priority: int, *, reason: str = "") -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/ao/goals/{quote(goal_id, safe='')}/reprioritize",
            json={"priority": priority, "reason": reason},
        )

    # Inbox & Backlog

    async def list_inbox(
        self,
        *,
        kind: str | None = None,
        category: str | None = None,
        severity: str | None = None,
        project: str | None = None,
        include_resolved: bool = False,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if kind:
            params["kind"] = kind
        if category:
            params["category"] = category
        if severity:
            params["severity"] = severity
        if project:
            params["project"] = project
        if include_resolved:
            params["include_resolved"] = "true"
        try:
            return await self._request("GET", "/api/v1/inbox", params=params or None)
        except ControlPlaneError as exc:
            if exc.status != 404:
                raise
            # Graceful fallback for older control-plane servers exposing /api/ao/inbox only.
            legacy_params = {k: v for k, v in params.items() if k != "category"}
            return await self._request("GET", "/api/ao/inbox", params=legacy_params or None)

    async def backlog_next(self, *, project: str | None = None) -> dict[str, Any]:
        params = {"project": project} if project else None
        return await self._request("GET", "/api/v1/backlog/next", params=params)

    async def list_spec_prs(self, *, project: str | None = None, limit: int = 30) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": str(limit)}
        if project:
            params["project"] = project
        return await self._request("GET", "/api/v1/spec-prs", params=params)

    async def list_deliveries(
        self,
        *,
        project: str | None = None,
        change: str | None = None,
        plan_key: str | None = None,
        repository: str | None = None,
        source: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, str] = {}
        if project:
            params["project"] = project
        if change:
            params["change"] = change
        if plan_key:
            params["plan_key"] = plan_key
        if repository:
            params["repository"] = repository
        if source:
            params["source"] = source
        return await self._request("GET", "/api/v1/deliveries", params=params or None)

    # Usage & Quotas

    async def egress_usage(
        self,
        *,
        project: str | None = None,
        job: str | None = None,
        workstream_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, str] = {}
        if job:
            params["job"] = job
        if workstream_id:
            params["workstream_id"] = workstream_id
        path = (
            f"/api/projects/{quote(project, safe='')}/egress/usage"
            if project
            else "/api/egress/usage"
        )
        return await self._request("GET", path, params=params or None)

    # Gate approval / rejection

    async def decide_gate(
        self,
        gate_id: str,
        decision: str,
        *,
        reason: str = "",
        comment: str = "",
    ) -> dict[str, Any]:
        body = await self._request(
            "POST",
            f"/api/ao/gates/{quote(gate_id, safe='')}/decision",
            json={"decision": decision, "reason": reason, "comment": comment},
        )
        if body.get("status") == "handoff_required" or body.get("requires_signed_decision"):
            cmd = str(body.get("command") or "")
            if cmd:
                raise SignedDecisionHandoff(
                    str(body.get("message") or "this decision requires a local signed commit"),
                    command=cmd,
                    gate_id=gate_id,
                    decision=decision,
                )
        return body

    # Workstream attach & steer

    async def send_workstream_command(
        self,
        workstream_id: str,
        cmd: dict[str, Any],
        *,
        project: str | None = None,
    ) -> dict[str, Any]:
        params = {"project": project} if project else None
        return await self._request(
            "POST",
            f"/api/ao/workstreams/{quote(workstream_id, safe='')}/commands",
            params=params,
            json=cmd,
        )

    async def stream_workstream_events(
        self,
        workstream_id: str,
        *,
        last_event_id: str | None = None,
        project: str | None = None,
    ) -> AsyncIterator[SSEEvent]:
        headers = {"Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        params = {"project": project} if project else None
        path = f"/api/ao/workstreams/{quote(workstream_id, safe='')}/events"
        try:
            async with self._stream_client.stream("GET", path, headers=headers, params=params) as response:
                if response.status_code >= 400:
                    await response.aread()
                    self._raise_for_response(response)
                async for ev in parse_sse_lines(response.aiter_lines()):
                    yield ev
        except httpx.HTTPError as exc:
            msg = _redact(f"workstream stream failed ({type(exc).__name__}): {exc}", self._secrets)
            raise ControlPlaneError(msg, code="stream_error") from None

    # Interactive sandbox sessions & models

    async def create_interactive_session(
        self,
        *,
        profile: str = "standard",
        workspace_uri: str = "",
        bindings: list[dict[str, Any]] | None = None,
        model: str = "",
        nested: bool | None = None,
        idle_timeout_seconds: int | None = None,
        requested_scopes: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"profile": profile}
        if workspace_uri:
            payload["workspace_uri"] = workspace_uri
        if bindings:
            payload["bindings"] = bindings
        if model:
            payload["model"] = model
        if nested is not None:
            payload["nested"] = nested
        if idle_timeout_seconds is not None:
            payload["idle_timeout_seconds"] = idle_timeout_seconds
        if requested_scopes:
            payload["requested_scopes"] = list(requested_scopes)
        return await self._request("POST", "/api/v1/sessions", json=payload)

    async def list_interactive_sessions(
        self,
        *,
        status: str | None = None,
        profile: str | None = None,
        include_all: bool = False,
    ) -> dict[str, Any]:
        params: dict[str, str] = {}
        if status:
            params["status"] = status
        if profile:
            params["profile"] = profile
        if include_all:
            params["all"] = "true"
        return await self._request("GET", "/api/v1/sessions", params=params or None)

    async def get_interactive_session(self, session_id: str) -> dict[str, Any]:
        return await self._request("GET", f"/api/v1/sessions/{quote(session_id, safe='')}")

    async def delete_interactive_session(self, session_id: str) -> dict[str, Any]:
        return await self._request("DELETE", f"/api/v1/sessions/{quote(session_id, safe='')}")

    async def checkpoint_interactive_session(self, session_id: str, *, hibernate: bool = False) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/sessions/{quote(session_id, safe='')}/checkpoint",
            json={"hibernate": bool(hibernate)},
        )

    async def stop_interactive_session(self, session_id: str, *, reason: str = "") -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/sessions/{quote(session_id, safe='')}/stop",
            json={"reason": reason},
        )

    async def grant_interactive_session(
        self,
        session_id: str,
        *,
        grant_kind: str,
        target: str,
        ttl_seconds: int = 900,
        reason: str = "",
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/sessions/{quote(session_id, safe='')}/grant",
            json={
                "grant_kind": grant_kind,
                "target": target,
                "ttl_seconds": int(ttl_seconds),
                "reason": reason,
            },
        )

    async def send_interactive_command(self, session_id: str, cmd: dict[str, Any]) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/api/v1/sessions/{quote(session_id, safe='')}/commands",
            json=cmd,
        )

    async def stream_interactive_events(
        self,
        session_id: str,
        *,
        last_event_id: str | None = None,
        follow: bool = True,
    ) -> AsyncIterator[SSEEvent]:
        headers = {"Accept": "text/event-stream"}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        params = {"follow": "true" if follow else "false"}
        path = f"/api/v1/sessions/{quote(session_id, safe='')}/events"
        try:
            async with self._stream_client.stream("GET", path, headers=headers, params=params) as response:
                if response.status_code >= 400:
                    await response.aread()
                    self._raise_for_response(response)
                async for ev in parse_sse_lines(response.aiter_lines()):
                    yield ev
        except httpx.HTTPError as exc:
            msg = _redact(f"session stream failed ({type(exc).__name__}): {exc}", self._secrets)
            raise ControlPlaneError(msg, code="stream_error") from None

    async def list_models(self, *, profile: str | None = None) -> dict[str, Any]:
        params = {"profile": profile} if profile else None
        return await self._request("GET", "/api/v1/models", params=params)

    async def list_auth_providers(self, *, include_revoked: bool = False) -> dict[str, Any]:
        params = {"include_revoked": "true"} if include_revoked else None
        return await self._request("GET", "/api/v1/auth/providers", params=params)

    async def connect_auth_provider(
        self,
        provider: str,
        *,
        credential: str = "",
        account: str = "",
        opt_in_autonomous: bool = False,
        scopes: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "provider": provider,
            "account": account,
            "opt_in_autonomous": bool(opt_in_autonomous),
            "scopes": list(scopes or []),
        }
        if credential:
            payload["credential"] = credential
        return await self._request("POST", "/api/v1/auth/connect", json=payload)

    async def revoke_auth_provider(self, provider: str) -> dict[str, Any]:
        return await self._request("POST", "/api/v1/auth/revoke", json={"provider": provider})


async def parse_sse_lines(lines: AsyncIterator[str]) -> AsyncIterator[SSEEvent]:
    """Parse an async line iterator into ``SSEEvent`` records."""
    event_name = "message"
    event_id: str | None = None
    data_lines: list[str] = []

    def _build() -> SSEEvent:
        raw = "\n".join(data_lines)
        try:
            parsed: Any = json.loads(raw) if raw else {}
        except ValueError:
            parsed = raw
        return SSEEvent(event=event_name, data=parsed, raw=raw, id=event_id)

    async for line in lines:
        if line == "":
            if data_lines:
                yield _build()
            event_name = "message"
            event_id = None
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, sep, value = line.partition(":")
        if sep and value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_name = value or "message"
        elif field == "id":
            event_id = value
        elif field == "data":
            data_lines.append(value)
    if data_lines:
        yield _build()


def parse_attach_input(line: str) -> tuple[str, dict[str, Any] | None] | None:
    """Translate an interactive operator line into an ``acp-broker`` command
    or local ``detach`` action."""
    text = line.strip()
    if not text:
        return None
    if text in ("/detach", "/quit", "/exit"):
        return ("detach", None)
    if text == "/interrupt":
        return ("command", {"op": "interrupt"})
    if text == "/handback":
        return ("command", {"op": "handback"})
    if text == "/state":
        return ("command", {"op": "state"})
    if text.startswith("/permit "):
        option = text[len("/permit "):].strip()
        if option:
            return ("command", {"op": "permit", "option": option})
        return None
    if text.startswith("/prompt "):
        prompt_text = text[len("/prompt "):].strip()
        if prompt_text:
            return ("command", {"op": "prompt", "text": prompt_text})
        return None
    return ("command", {"op": "steer", "text": text})


def format_sse_event(ev: SSEEvent) -> str:
    """Render one SSE event from an attached ``acp-broker`` session for terminal display."""
    data = ev.data
    if ev.event == "run" and isinstance(data, dict):
        stage = data.get("stage") or "-"
        session_id = data.get("session_id") or "-"
        return f"[run] session={session_id} stage={stage}"
    if ev.event == "ended" and isinstance(data, dict):
        ident = data.get("identifier") or data.get("workstream_id") or ""
        return f"[ended] {ident}".strip()
    if ev.event == "transcript" and isinstance(data, dict):
        events = data.get("events") or []
        lines = [f"[transcript] {len(events)} recent event(s)"]
        for entry in events:
            if isinstance(entry, dict):
                txt = entry.get("text") or entry.get("tool_line") or ""
                if txt:
                    lines.append(f"  {txt}")
        return "\n".join(lines)
    if isinstance(data, dict):
        update = data.get("update")
        if isinstance(update, dict):
            inner = update.get("update") if isinstance(update.get("update"), dict) else update
            kind = inner.get("sessionUpdate") or data.get("type") or ev.event
            content = inner.get("content")
            if isinstance(content, dict) and isinstance(content.get("text"), str):
                if kind == "agent_message_chunk":
                    return content["text"]
                return f"[{kind}] {content['text']}"
            title = inner.get("title") or inner.get("toolName")
            if title:
                return f"[{kind}] {title}"
        if isinstance(data.get("text"), str):
            return data["text"]
        if isinstance(data.get("message"), str):
            return f"[{ev.event}] {data['message']}"
    return f"[{ev.event}] {ev.raw}"


def format_table(headers: list[str], rows: list[list[str]]) -> str:
    """Format an aligned plain-text table."""
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = [
        "  ".join(headers[i].ljust(widths[i]) for i in range(len(headers))).rstrip(),
        "  ".join("-" * widths[i] for i in range(len(headers))).rstrip(),
    ]
    for row in rows:
        lines.append("  ".join(row[i].ljust(widths[i]) for i in range(len(headers))).rstrip())
    return "\n".join(lines)


def _inbox_action_hint(item: dict[str, Any]) -> str:
    if item.get("status") != "pending":
        return str(item.get("status") or "-")
    if item.get("decision_mode") == "signed_git":
        return str(item.get("decision_command") or "planlib decide ...")
    if item.get("decision_mode") == "informational":
        return str(item.get("decision_command") or item.get("url") or "backlog")
    gate_id = item.get("gate_id") or item.get("id") or ""
    ws = item.get("workstream_id") or ""
    parts: list[str] = []
    if gate_id:
        parts.append(f"ao approve {gate_id}")
    if ws:
        parts.append(f"ao attach {ws}")
    return " | ".join(parts) if parts else (str(item.get("url") or "-"))


def format_inbox_table(items: list[dict[str, Any]]) -> str:
    if not items:
        return "No pending attention items."
    ranked = rank_inbox_items(items)
    rows: list[list[str]] = []
    for idx, item in enumerate(ranked, start=1):
        rows.append([
            str(idx),
            str(item.get("severity") or "medium").upper(),
            str(item.get("kind") or "-"),
            str(item.get("id") or "-"),
            str(item.get("workstream_id") or "-"),
            str(item.get("title") or "-"),
            _inbox_action_hint(item),
        ])
    return format_table(["#", "SEVERITY", "KIND", "ID", "WORKSTREAM", "TITLE", "ACTION"], rows)


def normalize_usage_report(data: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize a control-plane ``/api/.../egress/usage`` payload for CLI output.

    Preserves nullable ``cost_usd`` (never coercing ``None`` to ``0.0``),
    normalizes ``billing_mode`` to ``api`` | ``subscription`` | ``local``,
    and exposes ``window_tokens_used``, ``estimated_quota_used_pct``,
    ``calibration_samples``, and ``confidence`` on ``subscription_quotas``.
    """
    jobs = normalize_usage_subjects(data.get("jobs"), default_scope="job")
    workstreams = normalize_usage_subjects(data.get("workstreams"), default_scope="workstream")
    base = {
        **dict(data),
        "jobs": jobs,
        "workstreams": workstreams,
        "overrides": list(data.get("overrides") or []) if isinstance(data.get("overrides"), list) else [],
    }
    quotas = extract_subscription_quotas(base)
    billing_modes = extract_billing_modes(base)
    return {
        **base,
        "subscription_quotas": quotas,
        "billing_modes": billing_modes,
    }


def format_usage_report(data: Mapping[str, Any]) -> str:
    """Render billing modes, subscription quotas, and job/workstream usage as plain-text tables."""
    norm = normalize_usage_report(data)
    configured = bool(norm.get("configured")) or bool(norm.get("acp_gateway_configured"))
    quotas: list[dict[str, Any]] = norm.get("subscription_quotas") or []
    billing_modes: dict[str, dict[str, Any]] = norm.get("billing_modes") or {}
    jobs = sorted((norm.get("jobs") or {}).values(), key=subject_usage_sort_key)
    workstreams = sorted((norm.get("workstreams") or {}).values(), key=subject_usage_sort_key)

    if not configured and not quotas and not billing_modes and not jobs and not workstreams:
        return "LLM usage telemetry is not configured."

    sections: list[str] = []
    warnings = norm.get("warnings") or []
    if warnings:
        sections.append("\n".join(f"! {w}" for w in warnings))

    if billing_modes:
        sub_pct, sub_samples = aggregate_subscription_quota_pct(quotas)
        bm_rows: list[list[str]] = []
        for mode, bm in sorted(billing_modes.items()):
            tokens = bm.get("total_tokens", 0)
            usage = format_billing_usage(
                mode,
                cost_usd=bm.get("cost_usd"),
                total_tokens=tokens,
                estimated_quota_used_pct=sub_pct if mode == "subscription" else None,
                calibration_samples=sub_samples if mode == "subscription" else 0,
            )
            bm_rows.append([mode, format_tokens(tokens), str(bm.get("requests", 0)), usage])
        sections.append("Billing Modes\n" + format_table(["MODE", "TOKENS", "REQUESTS", "USAGE / SPEND"], bm_rows))

    if quotas:
        q_rows: list[list[str]] = []
        for q in quotas:
            cap = q.get("estimated_window_capacity_tokens")
            pct = q.get("estimated_quota_used_pct")
            samples = q.get("calibration_samples", 0)
            win_tokens = q.get("window_tokens_used", q.get("tokens_consumed_in_window", 0))
            q_rows.append(
                [
                    f"{q['provider']}/{q['account']}/{q['model']}",
                    format_tokens(win_tokens),
                    format_tokens(cap) if cap is not None else "n/a",
                    format_quota_status(pct, samples),
                    str(q.get("confidence", "uncalibrated")),
                    str(samples),
                ]
            )
        sections.append(
            "Subscription Quotas\n"
            + format_table(
                ["BUCKET", "WINDOW TOKENS", "EST. CAPACITY", "QUOTA", "CONFIDENCE", "SAMPLES"],
                q_rows,
            )
        )

    def _subject_usage_str(sub: Mapping[str, Any]) -> str:
        mode = sub.get("billing_mode", "api")
        pct = sub.get("estimated_quota_used_pct")
        samples = sub.get("calibration_samples", 0)
        if mode == "subscription" and pct is None:
            matched = match_subscription_quota(sub, quotas)
            if matched is not None:
                pct = matched.get("estimated_quota_used_pct")
                samples = matched.get("calibration_samples", 0)
        return format_billing_usage(
            mode,
            cost_usd=sub.get("cost_usd"),
            total_tokens=sub.get("total_tokens", 0),
            estimated_quota_used_pct=pct,
            calibration_samples=samples,
            limit_usd=sub.get("limit_usd") if mode == "api" else None,
        )

    if jobs:
        j_rows = [
            [
                str(j.get("id") or "-"),
                str(j.get("workstream_id") or j.get("id") or "-"),
                str(j.get("billing_mode") or "api"),
                format_tokens(j.get("total_tokens", 0)),
                _subject_usage_str(j),
                str(j.get("stop_reason") or "blocked") if j.get("blocked") else "ok",
            ]
            for j in jobs
        ]
        sections.append(
            "Jobs\n" + format_table(["JOB", "WORKSTREAM", "MODE", "TOKENS", "USAGE / SPEND", "STATUS"], j_rows)
        )

    if workstreams:
        ws_rows = [
            [
                str(ws.get("id") or "-"),
                str(ws.get("billing_mode") or "api"),
                format_tokens(ws.get("total_tokens", 0)),
                _subject_usage_str(ws),
                str(ws.get("stop_reason") or "blocked") if ws.get("blocked") else "ok",
            ]
            for ws in workstreams
        ]
        sections.append(
            "Workstreams\n" + format_table(["WORKSTREAM", "MODE", "TOKENS", "USAGE / SPEND", "STATUS"], ws_rows)
        )

    return "\n\n".join(sections) if sections else "No LLM usage recorded yet."


def format_goals_table(goals: list[dict[str, Any]]) -> str:
    if not goals:
        return "No goals found."
    rows = [
        [
            str(g.get("priority", 50)),
            str(g.get("status") or "active"),
            str(g.get("id") or "-"),
            str(g.get("project") or "-"),
            str(g.get("title") or "-"),
        ]
        for g in goals
    ]
    return format_table(["PRIORITY", "STATUS", "ID", "PROJECT", "TITLE"], rows)


def _read_token(args: argparse.Namespace, env: Mapping[str, str]) -> str:
    if getattr(args, "token", None):
        return str(args.token).strip()
    token_file = getattr(args, "token_file", None) or env.get("AO_API_TOKEN_FILE", "").strip()
    if token_file:
        path = Path(token_file).expanduser()
        try:
            return path.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise ValueError(f"cannot read token file {path}: {exc}") from exc
    env_tok = env.get("AO_API_TOKEN", "").strip()
    if env_tok:
        return env_tok
    creds_file = getattr(args, "credentials_file", None)
    return load_stored_token(env, credentials_file=creds_file)


def _parse_headers(values: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw in values:
        name, sep, val = raw.partition(":")
        if not sep or not name.strip():
            raise ValueError(f"invalid --header {raw!r}: expected 'Name: Value'")
        out[name.strip()] = val.strip()
    return out


def _build_parser() -> argparse.ArgumentParser:
    # Shared flags accepted both globally and on individual subcommands.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", dest="json_output", action="store_true", default=argparse.SUPPRESS,
                        help="emit machine-readable JSON output")
    common.add_argument("--project", default=argparse.SUPPRESS, help="optional project slug filter/scope")

    parser = argparse.ArgumentParser(
        prog="ao",
        description="Thin operator CLI for autonomous-ops control-plane workflows.",
    )
    parser.add_argument("--url", default=None, help="control-plane base URL (default: $AO_CONTROL_PLANE_URL)")
    parser.add_argument("--token", default=None, help="bearer API token (default: $AO_API_TOKEN)")
    parser.add_argument("--token-file", default=None, help="file containing bearer API token (default: $AO_API_TOKEN_FILE)")
    parser.add_argument("--credentials-file", default=None, help="path to ao OIDC credentials.json (default: $XDG_CONFIG_HOME/ao/credentials.json)")
    parser.add_argument("--cookie", default=None, help="workbench_session cookie value (default: $AO_SESSION_COOKIE)")
    parser.add_argument("--header", action="append", default=[], metavar="NAME:VALUE",
                        help="extra HTTP header for reverse-proxy auth (repeatable)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="HTTP request timeout in seconds")
    parser.add_argument("--project", default=None, help="optional default project slug")
    parser.add_argument("--json", dest="json_output", action="store_true", default=False,
                        help="emit machine-readable JSON output")

    sub = parser.add_subparsers(dest="command", required=True)

    # ao goal
    goal = sub.add_parser("goal", help="manage operator goals in the control plane")
    goal_sub = goal.add_subparsers(dest="goal_action", required=True)

    g_list = goal_sub.add_parser("list", parents=[common], help="list goals")
    g_list.add_argument("--status", choices=["active", "paused", "completed", "cancelled"], default=None)

    g_add = goal_sub.add_parser("add", parents=[common], help="add a new goal")
    g_add.add_argument("title", help="short goal title")
    g_add.add_argument("--description", default="", help="detailed goal description")
    g_add.add_argument("--priority", type=int, default=50, help="numeric priority (lower = higher urgency, default 50)")
    g_add.add_argument("--tag", action="append", default=[], dest="tags", help="tag for the goal (repeatable)")

    g_pause = goal_sub.add_parser("pause", parents=[common], help="pause a goal")
    g_pause.add_argument("goal_id", help="goal identifier")
    g_pause.add_argument("--reason", default="", help="reason for pausing")

    g_resume = goal_sub.add_parser("resume", parents=[common], help="resume a paused goal")
    g_resume.add_argument("goal_id", help="goal identifier")
    g_resume.add_argument("--reason", default="", help="reason for resuming")

    g_reprio = goal_sub.add_parser("reprioritize", parents=[common], help="change a goal's numeric priority")
    g_reprio.add_argument("goal_id", help="goal identifier")
    g_reprio.add_argument("priority_pos", nargs="?", type=int, default=None, metavar="PRIORITY",
                          help="new numeric priority")
    g_reprio.add_argument("--priority", "-p", dest="priority_opt", type=int, default=None,
                          help="new numeric priority")
    g_reprio.add_argument("--reason", default="", help="reason for reprioritizing")

    # ao inbox
    inbox = sub.add_parser("inbox", parents=[common], help="show unified ranked human-attention & backlog inbox")
    inbox.add_argument("--kind", choices=list(INBOX_KINDS), default=None, help="filter by attention item kind")
    inbox.add_argument("--category", choices=["runtime", "backlog"], default=None,
                       help="filter by attention item category (runtime or backlog)")
    inbox.add_argument("--severity", choices=["critical", "high", "medium", "low"], default=None,
                       help="filter by severity")
    inbox.add_argument("--all", dest="include_resolved", action="store_true",
                       help="include already resolved items")

    # ao spec-prs
    spec_prs = sub.add_parser(
        "spec-prs",
        parents=[common],
        help="list open spec-store PRs ready for review and one-step signed-merge approval",
    )
    spec_prs.add_argument("--limit", type=int, default=30, help="maximum PRs to fetch (default 30)")

    # ao usage / quotas
    usage = sub.add_parser(
        "usage",
        aliases=["quotas"],
        parents=[common],
        help="show LLM billing modes, token totals, API spend, and subscription quota calibration",
    )
    usage.add_argument("--job", default=None, help="filter usage to a specific job identifier")
    usage.add_argument("--workstream", dest="workstream_id", default=None, help="filter usage to a specific workstream")

    # ao approve / ao reject
    for action_name, help_text in (
        ("approve", "approve a pending runtime HITL gate (or show signed-decision handoff)"),
        ("reject", "reject a pending runtime HITL gate (or show signed-decision handoff)"),
    ):
        dec = sub.add_parser(action_name, parents=[common], help=help_text)
        dec.add_argument("gate_id", help="gate or inbox item identifier")
        dec.add_argument("--reason", default="", help="audit reason for the decision")
        dec.add_argument("--comment", default="", help="optional operator comment")

    # ao attach
    attach = sub.add_parser("attach", parents=[common], help="attach interactively to a live workstream acp-broker session")
    attach.add_argument("workstream_id", help="workstream or issue identifier")
    attach.add_argument("--steer", default=None, help="send a steering message to the session")
    attach.add_argument("--interrupt", action="store_true", help="send an interrupt command to the live session and exit")
    attach.add_argument("--last-event-id", default=None, help="resume SSE stream from this Last-Event-ID")
    attach.add_argument("--read-only", action="store_true", help="stream events without accepting stdin steering or sending SIGINT interrupts")
    attach.add_argument("--no-follow", action="store_true", help="do not follow SSE events after --steer")

    # ao login (Authentik OIDC PKCE / Device Authorization Flow)
    login_cmd = sub.add_parser("login", parents=[common], help="authenticate with Authentik OIDC (PKCE or device flow)")
    login_cmd.add_argument("--issuer", default=None, help="Authentik OIDC issuer URL (default: $AO_OIDC_ISSUER)")
    login_cmd.add_argument("--client-id", default=None, help="OIDC client ID (default: $AO_OIDC_CLIENT_ID)")
    login_cmd.add_argument("--client-secret", default="", help="optional OIDC client secret (default: $AO_OIDC_CLIENT_SECRET)")
    login_cmd.add_argument("--scopes", default=None, help="OIDC scopes (default: 'openid profile email groups')")
    login_cmd.add_argument("--redirect-uri", default="", help="explicit PKCE redirect URI (default: ephemeral loopback)")
    login_cmd.add_argument("--flow", choices=["pkce", "device"], default="pkce", help="OIDC login flow (pkce or device)")
    login_cmd.add_argument("--device", action="store_true", help="shorthand for --flow device")
    login_cmd.add_argument("--code", default="", help="manual authorization code for headless PKCE exchange")
    login_cmd.add_argument("--state", default="", help="manual state matching --code")
    login_cmd.add_argument("--status", action="store_true", help="show stored login status without re-authenticating")

    # ao session (interactive sandbox session lifecycle)
    sess_cmd = sub.add_parser("session", help="manage durable interactive sandbox sessions")
    sess_sub = sess_cmd.add_subparsers(dest="session_action", required=True)

    s_create = sess_sub.add_parser("create", aliases=["new", "start"], parents=[common], help="create an interactive sandbox session")
    s_create.add_argument("--profile", default="standard", help="session profile name (default: standard)")
    s_create.add_argument("--workspace", dest="workspace_uri", default="", help="primary workspace URI (git://, scratch://, or files://)")
    s_create.add_argument("--binding", action="append", default=[], dest="bindings", metavar="URI[:MODE[:MOUNT]]",
                          help="workspace binding (repeatable)")
    s_create.add_argument("--model", default="", help="initial model identifier")
    s_create.add_argument("--nested", action="store_true", default=None, help="request nested smolvm sandbox on taichi")
    s_create.add_argument("--no-nested", dest="nested", action="store_false", help="force non-nested gVisor warm pool")
    s_create.add_argument("--idle-timeout", type=int, default=None, help="idle hibernation timeout in seconds")
    s_create.add_argument("--scope", action="append", default=[], dest="requested_scopes", help="requested external scope (repeatable)")

    s_list = sess_sub.add_parser("list", aliases=["ls"], parents=[common], help="list interactive sandbox sessions")
    s_list.add_argument("--status", default=None, help="filter by status")
    s_list.add_argument("--profile", default=None, help="filter by profile")
    s_list.add_argument("--all", dest="include_all", action="store_true", help="include all users' sessions (approver only)")

    s_get = sess_sub.add_parser("get", aliases=["show", "inspect"], parents=[common], help="inspect one interactive session")
    s_get.add_argument("session_id", help="interactive session identifier")

    s_ckpt = sess_sub.add_parser("checkpoint", parents=[common], help="checkpoint (and optionally hibernate) a session")
    s_ckpt.add_argument("session_id", help="interactive session identifier")
    s_ckpt.add_argument("--hibernate", action="store_true", help="hibernate the sandbox after checkpointing")

    s_stop = sess_sub.add_parser("stop", parents=[common], help="gracefully checkpoint and stop a session")
    s_stop.add_argument("session_id", help="interactive session identifier")
    s_stop.add_argument("--reason", default="", help="reason for stopping")

    s_del = sess_sub.add_parser("delete", aliases=["rm"], parents=[common], help="delete an interactive session")
    s_del.add_argument("session_id", help="interactive session identifier")

    s_grant = sess_sub.add_parser("grant", parents=[common], help="grant a temporary scope or path exception on a session")
    s_grant.add_argument("session_id", help="interactive session identifier")
    s_grant.add_argument("--kind", choices=["scope", "path", "permission"], default="scope", help="grant kind")
    s_grant.add_argument("--target", required=True, help="scope name or protected path to grant")
    s_grant.add_argument("--ttl", type=int, default=900, help="grant lifetime in seconds (default: 900)")
    s_grant.add_argument("--reason", default="", help="audit reason for the grant")

    s_attach = sess_sub.add_parser("attach", parents=[common], help="send prompts/commands or tail SSE events of an interactive session")
    s_attach.add_argument("session_id", help="interactive session identifier")
    s_attach.add_argument("--prompt", default=None, help="send a human prompt directly (auto-resumes if hibernated)")
    s_attach.add_argument("--steer", default=None, help="send a steer message")
    s_attach.add_argument("--interrupt", action="store_true", help="cancel the active turn")
    s_attach.add_argument("--last-event-id", default=None, help="resume SSE events after sequence id")
    s_attach.add_argument("--no-follow", action="store_true", help="replay existing events without following live updates")

    s_models = sess_sub.add_parser("models", parents=[common], help="list entitled models for interactive sessions")
    s_models.add_argument("--profile", default=None, help="optional session profile filter")

    # ao auth (personal provider connect / revoke)
    auth_cmd = sub.add_parser("auth", help="manage personal LLM provider connections in acp-gateway/OpenBao")
    auth_sub = auth_cmd.add_subparsers(dest="auth_action", required=True)

    a_conn = auth_sub.add_parser("connect", parents=[common], help="connect a personal provider credential")
    a_conn.add_argument("provider", help="provider name (e.g. claude-sub, openai, anthropic)")
    a_conn.add_argument("--credential", default="", help="provider credential/token (prefer --credential-file)")
    a_conn.add_argument("--credential-file", default="", help="file holding the provider credential")
    a_conn.add_argument("--account", default="", help="optional account label")
    a_conn.add_argument("--opt-in-autonomous", action="store_true", help="opt in to delegated autonomous use")
    a_conn.add_argument("--scope", action="append", default=[], dest="scopes", help="scope tag (repeatable)")

    a_rev = auth_sub.add_parser("revoke", parents=[common], help="revoke a connected personal provider credential")
    a_rev.add_argument("provider", help="provider name to revoke")

    a_st = auth_sub.add_parser("status", aliases=["list"], parents=[common], help="list connected personal providers")
    a_st.add_argument("--all", dest="include_revoked", action="store_true", help="include revoked connections")

    # ao acp-proxy (stdio-to-WebSocket ACP shim)
    proxy_cmd = sub.add_parser(
        "acp-proxy",
        parents=[common],
        help="transparent stdio-to-WebSocket ACP shim for local editors and acp-ui",
    )
    proxy_cmd.add_argument("--ws-url", default="", help="explicit ws(s)://.../api/v1/acp URL (default: derived from --url)")

    return parser


async def _run_goal(client: ControlPlaneClient, args: argparse.Namespace, project: str, stdout: TextIO) -> int:
    as_json = bool(getattr(args, "json_output", False))
    action = args.goal_action
    if action == "list":
        data = await client.list_goals(status=args.status, project=project or None)
        goals = data.get("goals") or []
        if as_json:
            print(json.dumps({"goals": goals, "total": len(goals)}, indent=2), file=stdout)
        else:
            print(format_goals_table(goals), file=stdout)
        return EXIT_OK

    if action == "add":
        data = await client.add_goal(
            args.title,
            description=args.description,
            priority=args.priority,
            project=project,
            tags=args.tags,
        )
        goal = data.get("goal") or data
        if as_json:
            print(json.dumps(goal, indent=2), file=stdout)
        else:
            print(f"Added goal {goal.get('id')} (priority={goal.get('priority')}): {goal.get('title')}", file=stdout)
        return EXIT_OK

    if action == "pause":
        data = await client.pause_goal(args.goal_id, reason=args.reason)
        goal = data.get("goal") or data
        if as_json:
            print(json.dumps(goal, indent=2), file=stdout)
        else:
            print(f"Paused goal {goal.get('id')}: {goal.get('title')}", file=stdout)
        return EXIT_OK

    if action == "resume":
        data = await client.resume_goal(args.goal_id, reason=args.reason)
        goal = data.get("goal") or data
        if as_json:
            print(json.dumps(goal, indent=2), file=stdout)
        else:
            print(f"Resumed goal {goal.get('id')}: {goal.get('title')}", file=stdout)
        return EXIT_OK

    if action == "reprioritize":
        priority = args.priority_opt if args.priority_opt is not None else args.priority_pos
        if priority is None:
            raise ValueError("reprioritize requires a numeric priority (positional or --priority)")
        data = await client.reprioritize_goal(args.goal_id, priority, reason=args.reason)
        goal = data.get("goal") or data
        if as_json:
            print(json.dumps(goal, indent=2), file=stdout)
        else:
            print(f"Reprioritized goal {goal.get('id')} -> priority {goal.get('priority')}", file=stdout)
        return EXIT_OK

    raise ValueError(f"unsupported goal action {action!r}")


async def _run_inbox(client: ControlPlaneClient, args: argparse.Namespace, project: str, stdout: TextIO) -> int:
    as_json = bool(getattr(args, "json_output", False))
    data = await client.list_inbox(
        kind=args.kind,
        category=getattr(args, "category", None),
        severity=args.severity,
        project=project or None,
        include_resolved=bool(args.include_resolved),
    )
    items = rank_inbox_items(list(data.get("items") or []))
    counts = data.get("counts") or {"total": len(items)}
    if as_json:
        print(json.dumps({"items": items, "counts": counts}, indent=2), file=stdout)
    else:
        print(format_inbox_table(items), file=stdout)
    return EXIT_OK


async def _run_usage(client: ControlPlaneClient, args: argparse.Namespace, project: str, stdout: TextIO) -> int:
    as_json = bool(getattr(args, "json_output", False))
    raw = await client.egress_usage(
        project=project or None,
        job=getattr(args, "job", None),
        workstream_id=getattr(args, "workstream_id", None),
    )
    normalized = normalize_usage_report(raw)
    if as_json:
        print(json.dumps(normalized, indent=2), file=stdout)
    else:
        print(format_usage_report(normalized), file=stdout)
    return EXIT_OK


async def _run_decision(
    client: ControlPlaneClient,
    args: argparse.Namespace,
    stdout: TextIO,
) -> int:
    as_json = bool(getattr(args, "json_output", False))
    decision = args.command  # "approve" or "reject"
    try:
        result = await client.decide_gate(
            args.gate_id,
            decision,
            reason=args.reason,
            comment=args.comment,
        )
    except SignedDecisionHandoff as handoff:
        payload = {
            "status": "handoff_required",
            "gate_id": handoff.gate_id or args.gate_id,
            "decision": handoff.decision or decision,
            "message": handoff.message,
            "command": handoff.command,
        }
        if as_json:
            print(json.dumps(payload, indent=2), file=stdout)
        else:
            print(f"Signed-decision handoff required for {payload['gate_id']}:", file=stdout)
            print(f"  {handoff.message}", file=stdout)
            print(f"  Run locally: {handoff.command}", file=stdout)
        return EXIT_OK

    if as_json:
        print(json.dumps(result, indent=2), file=stdout)
    else:
        actor = result.get("actor") or {}
        actor_label = actor.get("name") or actor.get("key") or "operator"
        audit_id = result.get("audit_id")
        audit_part = f" (audit #{audit_id})" if audit_id is not None else ""
        print(f"Gate {result.get('gate_id', args.gate_id)} {decision}d by {actor_label}{audit_part}.", file=stdout)
    return EXIT_OK


async def _run_attach(
    client: ControlPlaneClient,
    args: argparse.Namespace,
    project: str,
    *,
    stdin: TextIO | None,
    explicit_stdin: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    as_json = bool(getattr(args, "json_output", False))
    ws_id = args.workstream_id
    proj = project or None

    if args.interrupt:
        resp = await client.send_workstream_command(ws_id, {"op": "interrupt"}, project=proj)
        if as_json:
            print(json.dumps({"workstream_id": ws_id, "op": "interrupt", "response": resp}, indent=2), file=stdout)
        else:
            print(f"Sent interrupt to {ws_id}.", file=stdout)
        return EXIT_OK

    if args.steer:
        resp = await client.send_workstream_command(ws_id, {"op": "steer", "text": args.steer}, project=proj)
        if args.no_follow:
            if as_json:
                print(json.dumps({"workstream_id": ws_id, "op": "steer", "response": resp}, indent=2), file=stdout)
            else:
                print(f"Sent steer to {ws_id}.", file=stdout)
            return EXIT_OK

    stop_event = asyncio.Event()
    interrupted = False
    input_error: list[BaseException] = []

    async def handle_input_line(raw_line: str) -> None:
        parsed = parse_attach_input(raw_line)
        if parsed is None:
            return
        action, cmd = parsed
        if action == "detach":
            stop_event.set()
            return
        if cmd is not None:
            await client.send_workstream_command(ws_id, cmd, project=proj)
            if not as_json:
                print(f"[ao] sent {cmd['op']} to {ws_id}", file=stderr)

    async def consume_stream() -> None:
        nonlocal interrupted
        try:
            async for ev in client.stream_workstream_events(
                ws_id,
                last_event_id=args.last_event_id,
                project=proj,
            ):
                if stop_event.is_set():
                    break
                if as_json:
                    print(
                        json.dumps({"id": ev.id, "event": ev.event, "data": ev.data}, separators=(",", ":")),
                        file=stdout,
                        flush=True,
                    )
                else:
                    print(format_sse_event(ev), file=stdout, flush=True)
                if ev.event == "ended":
                    break
        except KeyboardInterrupt:
            interrupted = True
            stop_event.set()

    async def consume_non_tty_stdin(stream: TextIO) -> None:
        nonlocal interrupted
        try:
            for line in stream:
                if stop_event.is_set():
                    break
                await handle_input_line(line)
                await asyncio.sleep(0)
        except KeyboardInterrupt:
            interrupted = True
            stop_event.set()
        except BaseException as exc:
            if not isinstance(exc, asyncio.CancelledError):
                input_error.append(exc)
                stop_event.set()

    loop = asyncio.get_running_loop()
    sigint_installed = False

    def _on_sigint() -> None:
        nonlocal interrupted
        interrupted = True
        stop_event.set()

    try:
        loop.add_signal_handler(signal.SIGINT, _on_sigint)
        sigint_installed = True
    except (NotImplementedError, RuntimeError, ValueError):
        sigint_installed = False

    reader_fd: int | None = None
    tty_queue: asyncio.Queue[str | None] | None = None
    input_task: asyncio.Task[None] | None = None

    if not args.read_only and stdin is not None:
        is_tty = False
        try:
            is_tty = bool(stdin.isatty())
        except (OSError, ValueError):
            is_tty = False
        if is_tty:
            try:
                reader_fd = stdin.fileno()
                tty_queue = asyncio.Queue()

                def _on_readable() -> None:
                    line = stdin.readline()
                    assert tty_queue is not None
                    if not line:
                        tty_queue.put_nowait(None)
                    else:
                        tty_queue.put_nowait(line)

                loop.add_reader(reader_fd, _on_readable)

                async def _consume_tty() -> None:
                    nonlocal interrupted
                    assert tty_queue is not None
                    try:
                        while not stop_event.is_set():
                            line = await tty_queue.get()
                            if line is None:
                                return
                            await handle_input_line(line)
                    except KeyboardInterrupt:
                        interrupted = True
                        stop_event.set()
                    except BaseException as exc:
                        if not isinstance(exc, asyncio.CancelledError):
                            input_error.append(exc)
                            stop_event.set()

                input_task = asyncio.create_task(_consume_tty())
            except (OSError, ValueError, NotImplementedError):
                reader_fd = None
        elif explicit_stdin:
            input_task = asyncio.create_task(consume_non_tty_stdin(stdin))

    stream_task = asyncio.create_task(consume_stream())
    stop_waiter = asyncio.create_task(stop_event.wait())
    try:
        wait_set: set[asyncio.Task[Any]] = {stream_task, stop_waiter}
        done, _pending = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)
        if stream_task in done:
            # Propagate any stream error cleanly.
            stream_task.result()
        if input_task is not None and explicit_stdin and not stop_event.is_set():
            # Allow explicitly injected test input lines to finish cleanly.
            await input_task
        if input_error:
            raise input_error[0]
    except KeyboardInterrupt:
        interrupted = True
    finally:
        if sigint_installed:
            loop.remove_signal_handler(signal.SIGINT)
        if reader_fd is not None:
            loop.remove_reader(reader_fd)
        for task in (stream_task, stop_waiter, input_task):
            if task is None:
                continue
            if not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, KeyboardInterrupt):
                    pass
            elif not task.cancelled():
                task.exception()

    if interrupted:
        if not args.read_only:
            try:
                await client.send_workstream_command(ws_id, {"op": "interrupt"}, project=proj)
                print(f"[ao] sent interrupt to {ws_id}; detached", file=stderr)
            except ControlPlaneError as exc:
                print(f"[ao] detached (interrupt failed: {exc.message})", file=stderr)
        else:
            print(f"[ao] detached from {ws_id}", file=stderr)
        return EXIT_INTERRUPTED

    return EXIT_OK


async def _run_spec_prs(
    client: ControlPlaneClient,
    args: argparse.Namespace,
    project: str,
    out: TextIO,
) -> int:
    doc = await client.list_spec_prs(project=project or None, limit=args.limit)
    if args.json_output:
        print(json.dumps(doc, indent=2, sort_keys=True), file=out)
        return EXIT_OK
    pulls = doc.get("pulls") or []
    repo = doc.get("repository") or "(unconfigured)"
    if not pulls:
        print(f"No open spec PRs in {repo}.", file=out)
        return EXIT_OK
    print(f"Open spec PRs ({repo}):", file=out)
    for pr in pulls:
        changes = ", ".join(pr.get("changes") or []) or "-"
        draft = " [draft]" if pr.get("draft") else ""
        print(f"  #{pr['number']}{draft}  {pr['title']}  (changes: {changes})", file=out)
        if pr.get("url"):
            print(f"      url:     {pr['url']}", file=out)
        if pr.get("approve_command"):
            print(f"      approve: {pr['approve_command']}", file=out)
    return EXIT_OK


def _parse_binding_arg(raw: str) -> dict[str, Any]:
    """Parse ``URI[:MODE[:MOUNT]]`` without breaking the ``scheme://`` colon."""
    text = raw.strip()
    if "://" not in text:
        raise ValueError(f"invalid --binding {raw!r}: expected scheme://...[:mode[:mount]]")
    scheme, rest = text.split("://", 1)
    parts = rest.split(":")
    uri = f"{scheme}://{parts[0]}"
    out: dict[str, Any] = {"uri": uri}
    if len(parts) >= 2 and parts[1].strip():
        out["mode"] = parts[1].strip()
    if len(parts) >= 3 and parts[2].strip():
        out["mount_path"] = parts[2].strip()
    return out


def _format_sessions_table(sessions: list[dict[str, Any]]) -> str:
    if not sessions:
        return "No interactive sessions found."
    rows = [
        [
            str(s.get("id") or "-"),
            str(s.get("status") or "-"),
            str(s.get("profile") or "-"),
            str(s.get("backend") or "-"),
            str(s.get("model") or "-"),
            str(s.get("workspace_uri") or "-"),
        ]
        for s in sessions
    ]
    return format_table(["ID", "STATUS", "PROFILE", "BACKEND", "MODEL", "WORKSPACE"], rows)


async def _run_login(
    args: argparse.Namespace,
    env: Mapping[str, str],
    *,
    stdout: TextIO,
    stderr: TextIO,
    oidc_transport: httpx.AsyncBaseTransport | None = None,
    authorize_callback: Callable[[str], Awaitable[tuple[str, str]]] | None = None,
    poll_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> int:
    as_json = bool(getattr(args, "json_output", False))
    creds_path = (
        Path(args.credentials_file).expanduser()
        if getattr(args, "credentials_file", None)
        else default_credentials_path(env)
    )
    if args.status:
        creds = load_credentials(creds_path)
        safe = {k: v for k, v in creds.items() if k not in ("id_token", "access_token", "refresh_token")}
        safe["authenticated"] = bool(creds.get("id_token") or creds.get("access_token"))
        safe["credentials_file"] = str(creds_path)
        if as_json:
            print(json.dumps(safe, indent=2), file=stdout)
        else:
            if safe["authenticated"]:
                print(
                    f"Signed in as {safe.get('username') or safe.get('sub') or 'user'} "
                    f"(issuer={safe.get('issuer')}, flow={safe.get('flow')})",
                    file=stdout,
                )
            else:
                print("Not signed in.", file=stdout)
        return EXIT_OK

    issuer = (args.issuer or env.get("AO_OIDC_ISSUER") or "").strip().rstrip("/")
    client_id = (args.client_id or env.get("AO_OIDC_CLIENT_ID") or "ao-cli").strip()
    client_secret = (args.client_secret or env.get("AO_OIDC_CLIENT_SECRET") or "").strip()
    scopes = (args.scopes or env.get("AO_OIDC_SCOPES") or "openid profile email groups").strip()
    if not issuer:
        print("ao: --issuer or AO_OIDC_ISSUER is required for `ao login`", file=stderr)
        return EXIT_USAGE

    flow = "device" if (args.device or args.flow == "device") else "pkce"
    try:
        if flow == "device":
            record = await run_oidc_device_login(
                issuer=issuer,
                client_id=client_id,
                client_secret=client_secret,
                scopes=scopes,
                credentials_path=creds_path,
                transport=oidc_transport,
                poll_sleep=poll_sleep,
                stdout=stdout,
                stderr=stderr,
            )
        else:
            record = await run_oidc_pkce_login(
                issuer=issuer,
                client_id=client_id,
                client_secret=client_secret,
                scopes=scopes,
                redirect_uri=args.redirect_uri,
                credentials_path=creds_path,
                transport=oidc_transport,
                authorize_callback=authorize_callback,
                manual_code=args.code,
                manual_state=args.state,
                stdout=stdout,
                stderr=stderr,
            )
    except OIDCError as exc:
        print(f"ao: login failed: {exc}", file=stderr)
        return EXIT_AUTH

    summary = {
        "signed_in": True,
        "flow": record["flow"],
        "issuer": record["issuer"],
        "sub": record["sub"],
        "username": record["username"],
        "email": record["email"],
        "groups": record["groups"],
        "expires_at": record["expires_at"],
        "credentials_file": str(creds_path),
    }
    if as_json:
        print(json.dumps(summary, indent=2), file=stdout)
    else:
        who = summary["username"] or summary["sub"] or "operator"
        print(f"Signed in as {who} via {summary['flow']} flow (saved to {creds_path}).", file=stdout)
    return EXIT_OK


async def _run_session(client: ControlPlaneClient, args: argparse.Namespace, stdout: TextIO) -> int:
    as_json = bool(getattr(args, "json_output", False))
    action = args.session_action

    if action in ("create", "new", "start"):
        bindings = [_parse_binding_arg(b) for b in (args.bindings or [])]
        data = await client.create_interactive_session(
            profile=args.profile,
            workspace_uri=args.workspace_uri,
            bindings=bindings or None,
            model=args.model,
            nested=args.nested,
            idle_timeout_seconds=args.idle_timeout,
            requested_scopes=args.requested_scopes or None,
        )
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            s = data.get("session") or data
            print(
                f"Created session {s.get('id')} (profile={s.get('profile')}, backend={s.get('backend')}, "
                f"status={s.get('status')}, workspace={s.get('workspace_uri')})",
                file=stdout,
            )
        return EXIT_OK

    if action in ("list", "ls"):
        data = await client.list_interactive_sessions(
            status=args.status,
            profile=args.profile,
            include_all=bool(args.include_all),
        )
        sessions = list(data.get("sessions") or [])
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            print(_format_sessions_table(sessions), file=stdout)
        return EXIT_OK

    if action in ("get", "show", "inspect"):
        data = await client.get_interactive_session(args.session_id)
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            s = data.get("session") or data
            print(
                f"Session {s.get('id')}: status={s.get('status')} profile={s.get('profile')} "
                f"backend={s.get('backend')} model={s.get('model')} workspace={s.get('workspace_uri')}",
                file=stdout,
            )
        return EXIT_OK

    if action == "checkpoint":
        data = await client.checkpoint_interactive_session(args.session_id, hibernate=bool(args.hibernate))
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            state = "hibernated" if data.get("hibernated") else "checkpointed"
            print(f"Session {args.session_id} {state} (checkpoint={data.get('checkpoint_ref')}).", file=stdout)
        return EXIT_OK

    if action == "stop":
        data = await client.stop_interactive_session(args.session_id, reason=args.reason)
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            print(f"Stopped session {args.session_id}.", file=stdout)
        return EXIT_OK

    if action in ("delete", "rm"):
        data = await client.delete_interactive_session(args.session_id)
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            print(f"Deleted session {args.session_id}.", file=stdout)
        return EXIT_OK

    if action == "grant":
        data = await client.grant_interactive_session(
            args.session_id,
            grant_kind=args.kind,
            target=args.target,
            ttl_seconds=args.ttl,
            reason=args.reason,
        )
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            g = data.get("grant") or {}
            print(f"Granted {g.get('grant_kind')} {g.get('target')!r} on {args.session_id} (id={g.get('id')}).", file=stdout)
        return EXIT_OK

    if action == "attach":
        if args.interrupt:
            resp = await client.send_interactive_command(args.session_id, {"op": "interrupt"})
            print(json.dumps(resp, indent=2) if as_json else f"Cancelled turn on {args.session_id}.", file=stdout)
            return EXIT_OK
        if args.prompt:
            resp = await client.send_interactive_command(args.session_id, {"op": "prompt", "text": args.prompt})
            print(json.dumps(resp, indent=2) if as_json else f"Prompt completed on {args.session_id}.", file=stdout)
            if args.no_follow:
                return EXIT_OK
        if args.steer:
            resp = await client.send_interactive_command(args.session_id, {"op": "steer", "text": args.steer})
            if args.no_follow:
                print(json.dumps(resp, indent=2) if as_json else f"Sent steer to {args.session_id}.", file=stdout)
                return EXIT_OK
        async for ev in client.stream_interactive_events(
            args.session_id,
            last_event_id=args.last_event_id,
            follow=not bool(args.no_follow),
        ):
            if as_json:
                print(json.dumps({"id": ev.id, "event": ev.event, "data": ev.data}, separators=(",", ":")), file=stdout, flush=True)
            else:
                print(format_sse_event(ev), file=stdout, flush=True)
            if ev.event == "ended":
                break
        return EXIT_OK

    if action == "models":
        data = await client.list_models(profile=args.profile)
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            models = list(data.get("models") or [])
            if not models:
                print("No models available.", file=stdout)
            else:
                rows = [
                    [
                        str(m.get("id") or "-"),
                        str(m.get("provider") or "-"),
                        str(m.get("scope") or "-"),
                        str(m.get("billing_mode") or "-"),
                    ]
                    for m in models
                ]
                print(format_table(["MODEL", "PROVIDER", "SCOPE", "BILLING"], rows), file=stdout)
        return EXIT_OK

    raise ValueError(f"unsupported session action {action!r}")


async def _run_auth(client: ControlPlaneClient, args: argparse.Namespace, stdout: TextIO) -> int:
    as_json = bool(getattr(args, "json_output", False))
    action = args.auth_action
    if action == "connect":
        credential = (args.credential or "").strip()
        if not credential and args.credential_file:
            path = Path(args.credential_file).expanduser()
            try:
                credential = path.read_text(encoding="utf-8").strip()
            except OSError as exc:
                raise ValueError(f"cannot read credential file {path}: {exc}") from exc
        data = await client.connect_auth_provider(
            args.provider,
            credential=credential,
            account=args.account,
            opt_in_autonomous=bool(args.opt_in_autonomous),
            scopes=args.scopes,
        )
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            conn = data.get("connection") or {}
            print(f"Connected provider {conn.get('provider', args.provider)} (status={conn.get('status', 'connected')}).", file=stdout)
        return EXIT_OK

    if action == "revoke":
        data = await client.revoke_auth_provider(args.provider)
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            print(f"Revoked provider {args.provider}.", file=stdout)
        return EXIT_OK

    if action in ("status", "list"):
        data = await client.list_auth_providers(include_revoked=bool(args.include_revoked))
        if as_json:
            print(json.dumps(data, indent=2), file=stdout)
        else:
            provs = list(data.get("providers") or [])
            if not provs:
                print("No connected providers.", file=stdout)
            else:
                rows = [
                    [
                        str(p.get("provider") or "-"),
                        str(p.get("status") or "-"),
                        str(p.get("account") or "-"),
                        "yes" if p.get("opt_in_autonomous") else "no",
                    ]
                    for p in provs
                ]
                print(format_table(["PROVIDER", "STATUS", "ACCOUNT", "AUTONOMOUS"], rows), file=stdout)
        return EXIT_OK

    raise ValueError(f"unsupported auth action {action!r}")


async def run_async(
    argv: list[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    oidc_transport: httpx.AsyncBaseTransport | None = None,
    authorize_callback: Callable[[str], Awaitable[tuple[str, str]]] | None = None,
    poll_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ws_factory: Callable[[str, Mapping[str, str]], Awaitable[AsyncWSConnection]] | None = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Async entrypoint for the ``ao`` CLI (injectable for offline tests)."""
    active_env = os.environ if env is None else env
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    explicit_stdin = stdin is not None
    in_stream = sys.stdin if stdin is None else stdin

    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else EXIT_USAGE
        return code

    if args.command == "login":
        return await _run_login(
            args,
            active_env,
            stdout=out,
            stderr=err,
            oidc_transport=oidc_transport or transport,
            authorize_callback=authorize_callback,
            poll_sleep=poll_sleep,
        )

    try:
        token = _read_token(args, active_env)
        extra_headers = _parse_headers(args.header)
    except ValueError as exc:
        print(f"ao: {exc}", file=err)
        return EXIT_USAGE

    cookie = (args.cookie or active_env.get("AO_SESSION_COOKIE") or "").strip()

    if args.command == "acp-proxy":
        raw_target = (
            args.ws_url
            or args.url
            or active_env.get("AO_ACP_WS_URL")
            or active_env.get("AO_CONTROL_PLANE_URL")
            or active_env.get("WORKBENCH_URL")
            or ""
        ).strip()
        if not raw_target:
            print("ao: --ws-url or --url (or AO_CONTROL_PLANE_URL) is required for `ao acp-proxy`", file=err)
            return EXIT_USAGE
        try:
            ws_url = derive_acp_ws_url(raw_target)
        except ValueError as exc:
            print(f"ao: {exc}", file=err)
            return EXIT_USAGE
        ws_headers = dict(extra_headers)
        if token:
            ws_headers["Authorization"] = f"Bearer {token}"
        if cookie:
            ws_headers["Cookie"] = f"workbench_session={cookie}"
        try:
            return await run_acp_proxy(
                ws_url,
                headers=ws_headers,
                stdin=in_stream,
                stdout=out,
                ws_factory=ws_factory,
            )
        except WebSocketClientError as exc:
            print(f"ao: acp-proxy connection failed: {exc}", file=err)
            return EXIT_AUTH if "401" in str(exc) or "403" in str(exc) else EXIT_ERROR
        except KeyboardInterrupt:
            return EXIT_INTERRUPTED

    base_url = (args.url or active_env.get("AO_CONTROL_PLANE_URL") or active_env.get("WORKBENCH_URL") or "").strip()
    if not base_url:
        print(
            "ao: control-plane URL is required (pass --url or set AO_CONTROL_PLANE_URL)",
            file=err,
        )
        return EXIT_USAGE

    project = (getattr(args, "project", None) or active_env.get("AO_PROJECT") or "").strip()

    try:
        client = ControlPlaneClient(
            base_url,
            token=token,
            cookie=cookie,
            headers=extra_headers,
            timeout=args.timeout,
            transport=transport,
        )
    except ValueError as exc:
        print(f"ao: {exc}", file=err)
        return EXIT_USAGE

    try:
        async with client:
            if args.command == "goal":
                return await _run_goal(client, args, project, out)
            if args.command == "inbox":
                return await _run_inbox(client, args, project, out)
            if args.command == "spec-prs":
                return await _run_spec_prs(client, args, project, out)
            if args.command in ("usage", "quotas"):
                return await _run_usage(client, args, project, out)
            if args.command in ("approve", "reject"):
                return await _run_decision(client, args, out)
            if args.command == "session":
                return await _run_session(client, args, out)
            if args.command == "auth":
                return await _run_auth(client, args, out)
            if args.command == "attach":
                return await _run_attach(
                    client,
                    args,
                    project,
                    stdin=in_stream,
                    explicit_stdin=explicit_stdin,
                    stdout=out,
                    stderr=err,
                )
            print(f"ao: unknown command {args.command!r}", file=err)
            return EXIT_USAGE
    except AuthError as exc:
        label = "authentication failed" if exc.status == 401 else "permission denied"
        print(f"ao: {label} (HTTP {exc.status}): {exc.message}", file=err)
        return EXIT_AUTH
    except ControlPlaneError as exc:
        status_part = f" (HTTP {exc.status})" if exc.status else ""
        print(f"ao: error{status_part}: {exc.message}", file=err)
        return EXIT_ERROR
    except ValueError as exc:
        print(f"ao: {exc}", file=err)
        return EXIT_USAGE
    except KeyboardInterrupt:
        print("ao: interrupted", file=err)
        return EXIT_INTERRUPTED


def main(
    argv: list[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Console-script entrypoint for ``ao``."""
    try:
        return asyncio.run(
            run_async(
                argv,
                env=env,
                transport=transport,
                stdin=stdin,
                stdout=stdout,
                stderr=stderr,
            )
        )
    except KeyboardInterrupt:
        err = sys.stderr if stderr is None else stderr
        print("ao: interrupted", file=err)
        return EXIT_INTERRUPTED


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
