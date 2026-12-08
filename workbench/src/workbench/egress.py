"""cp-egress control API client: live LLM spend inspection and audited budget overrides."""

from __future__ import annotations

from typing import Any

import httpx


class EgressError(Exception):
    """cp-egress answered with an error, or could not be reached."""

    def __init__(self, status: int, code: str, message: str, body: dict[str, Any] | None = None):
        super().__init__(f"{code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.body = body or {}


class EgressClient:
    """Server-side client for cp-egress's authenticated /v1/usage and /v1/budget-override endpoints."""

    def __init__(
        self,
        base_url: str,
        token: str,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 10.0,
    ):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._client = httpx.AsyncClient(base_url=base_url, headers=headers, transport=transport, timeout=timeout)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kwargs) -> dict[str, Any]:
        try:
            r = await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise EgressError(0, "egress_unreachable", f"cannot reach cp-egress: {exc}") from exc
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code >= 400:
            msg = r.text.strip() or f"cp-egress returned HTTP {r.status_code}"
            if isinstance(body, dict) and isinstance(body.get("error"), dict):
                msg = body["error"].get("message") or msg
            raise EgressError(r.status_code, "egress_error", msg, body if isinstance(body, dict) else None)
        return body if isinstance(body, dict) else {}

    async def usage(self, *, job: str | None = None, workstream_id: str | None = None) -> dict[str, Any]:
        params = {}
        if job:
            params["job"] = job
        if workstream_id:
            params["workstream_id"] = workstream_id
        return await self._request("GET", "/v1/usage", params=params or None)

    async def budget_override(
        self,
        *,
        job: str = "",
        workstream_id: str = "",
        add_usd: float = 0.0,
        add_tokens: int = 0,
        reset_runaway: bool = False,
        operator: str,
        reason: str,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "operator": operator,
            "reason": reason,
        }
        if job:
            payload["job"] = job
        if workstream_id:
            payload["workstream_id"] = workstream_id
        if add_usd:
            payload["add_usd"] = add_usd
        if add_tokens:
            payload["add_tokens"] = add_tokens
        if reset_runaway:
            payload["reset_runaway"] = True
        return await self._request("POST", "/v1/budget-override", json=payload)
