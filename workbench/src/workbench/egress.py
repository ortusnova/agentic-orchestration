"""cp-egress and acp-gateway control API clients: live LLM spend, subscription quota calibration, and budget overrides."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import httpx

VALID_BILLING_MODES = frozenset({"api", "subscription", "local"})
VALID_QUOTA_CONFIDENCE = frozenset({"uncalibrated", "low", "medium", "high"})


class EgressError(Exception):
    """cp-egress or acp-gateway answered with an error, or could not be reached."""

    def __init__(self, status: int, code: str, message: str, body: dict[str, Any] | None = None):
        super().__init__(f"{code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.body = body or {}


def normalize_billing_mode(raw: Any, *, default: str = "api") -> str:
    """Normalize a billing_mode string ('metered' -> 'api', else 'api'|'subscription'|'local')."""
    if not isinstance(raw, str):
        return default
    val = raw.strip().lower()
    if not val:
        return default
    if val == "metered":
        return "api"
    return val if val in VALID_BILLING_MODES else default


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return int(value)
    return default


def _as_opt_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, float) and math.isfinite(value) and value > 0:
        return int(round(value))
    return None


def _as_opt_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    return None


def _confidence_for_samples(samples: int) -> str:
    if samples <= 0:
        return "uncalibrated"
    if samples < 3:
        return "low"
    if samples < 6:
        return "medium"
    return "high"


def normalize_subscription_quota(entry: Mapping[str, Any], *, source: str = "") -> dict[str, Any]:
    """Normalize a subscription_quotas (or legacy subscription_windows) record into a uniform dict."""
    provider = str(entry.get("provider") or "default").strip() or "default"
    account = str(entry.get("account") or "default").strip() or "default"
    model = str(entry.get("model") or "unknown").strip() or "unknown"
    billing_mode = normalize_billing_mode(entry.get("billing_mode"), default="subscription")

    input_tokens = max(0, _as_int(entry.get("input_tokens")))
    output_tokens = max(0, _as_int(entry.get("output_tokens")))
    cache_read_tokens = max(0, _as_int(entry.get("cache_read_tokens")))
    cache_write_tokens = max(0, _as_int(entry.get("cache_write_tokens")))
    computed_total = input_tokens + output_tokens + cache_read_tokens + cache_write_tokens
    total_tokens = max(0, _as_int(entry.get("total_tokens"), computed_total))
    tokens_consumed = max(0, _as_int(entry.get("tokens_consumed_in_window"), total_tokens))

    calibration_samples = max(0, _as_int(entry.get("calibration_samples")))
    raw_conf = str(entry.get("confidence") or "").strip().lower()
    confidence = raw_conf if raw_conf in VALID_QUOTA_CONFIDENCE else _confidence_for_samples(calibration_samples)

    seed_tokens = _as_opt_int(entry.get("estimated_window_tokens"))
    capacity_tokens = _as_opt_int(entry.get("estimated_window_capacity_tokens"))
    if capacity_tokens is None and calibration_samples == 0 and seed_tokens is not None:
        capacity_tokens = seed_tokens

    used_pct = _as_opt_float(entry.get("estimated_quota_used_pct"))
    if used_pct is None and capacity_tokens is not None and capacity_tokens > 0:
        used_pct = round((tokens_consumed / capacity_tokens) * 100.0, 2)
    elif used_pct is not None:
        used_pct = round(used_pct, 2)

    recent_trips: list[dict[str, Any]] = []
    raw_trips = entry.get("recent_trips")
    if isinstance(raw_trips, list):
        for trip in raw_trips:
            if not isinstance(trip, Mapping):
                continue
            recent_trips.append(
                {
                    "tokens_consumed_in_window": max(0, _as_int(trip.get("tokens_consumed_in_window"))),
                    "window_elapsed": str(trip.get("window_elapsed") or ""),
                    "window_elapsed_seconds": max(0, _as_int(trip.get("window_elapsed_seconds"))),
                    "observed_cooldown": str(trip.get("observed_cooldown") or ""),
                    "observed_cooldown_seconds": max(0, _as_int(trip.get("observed_cooldown_seconds"))),
                    "timestamp": str(trip.get("timestamp") or ""),
                }
            )

    out: dict[str, Any] = {
        "provider": provider,
        "account": account,
        "model": model,
        "billing_mode": billing_mode,
        "window": str(entry.get("window") or ""),
        "window_seconds": max(0, _as_int(entry.get("window_seconds"))),
        "window_started_at": str(entry.get("window_started_at") or ""),
        "window_resets_at": str(entry.get("window_resets_at") or ""),
        "window_elapsed_seconds": max(0, _as_int(entry.get("window_elapsed_seconds"))),
        "active": bool(entry.get("active")),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_read_tokens": cache_read_tokens,
        "cache_write_tokens": cache_write_tokens,
        "tokens_consumed_in_window": tokens_consumed,
        "total_tokens": total_tokens,
        "requests": max(0, _as_int(entry.get("requests"))),
        "estimated_window_tokens": seed_tokens,
        "estimated_window_capacity_tokens": capacity_tokens,
        "estimated_quota_used_pct": used_pct,
        "calibration_samples": calibration_samples,
        "confidence": confidence,
        "trip_count": max(0, _as_int(entry.get("trip_count"))),
        "last_trip_at": str(entry.get("last_trip_at")) if entry.get("last_trip_at") else None,
        "last_observed_cooldown": str(entry.get("last_observed_cooldown") or ""),
        "last_observed_cooldown_seconds": max(0, _as_int(entry.get("last_observed_cooldown_seconds"))),
        "recent_trips": recent_trips,
        "updated_at": str(entry.get("updated_at") or ""),
    }
    if source:
        out["source"] = source
    elif isinstance(entry.get("source"), str) and entry["source"].strip():
        out["source"] = entry["source"].strip()
    return out


def extract_subscription_quotas(payload: Mapping[str, Any] | None, *, source: str = "") -> list[dict[str, Any]]:
    """Extract normalized subscription quota entries from a cp-egress /v1/usage or acp-gateway /v1/acp/status payload."""
    if not isinstance(payload, Mapping):
        return []
    usage_obj = payload.get("usage") if isinstance(payload.get("usage"), Mapping) else None

    raw_list: Any = None
    for candidate in (
        payload.get("subscription_quotas"),
        usage_obj.get("subscription_quotas") if usage_obj is not None else None,
        payload.get("subscription_windows"),
        usage_obj.get("subscription_windows") if usage_obj is not None else None,
    ):
        if isinstance(candidate, list) and candidate:
            raw_list = candidate
            break
    if not isinstance(raw_list, list):
        return []

    out = [
        normalize_subscription_quota(item, source=source)
        for item in raw_list
        if isinstance(item, Mapping)
    ]
    out.sort(key=lambda q: (q.get("source", ""), q["provider"], q["account"], q["model"]))
    return out


def extract_billing_modes(payload: Mapping[str, Any] | None) -> dict[str, dict[str, Any]]:
    """Extract normalized billing_mode summaries from /v1/usage or /v1/acp/status, preserving nullable cost_usd."""
    if not isinstance(payload, Mapping):
        return {}
    usage_obj = payload.get("usage") if isinstance(payload.get("usage"), Mapping) else None

    raw_modes: Any = None
    for candidate in (
        payload.get("billing_modes"),
        usage_obj.get("billing_modes") if usage_obj is not None else None,
    ):
        if isinstance(candidate, Mapping) and candidate:
            raw_modes = candidate
            break

    out: dict[str, dict[str, Any]] = {}
    if isinstance(raw_modes, Mapping):
        for raw_key, raw_entry in raw_modes.items():
            if not isinstance(raw_entry, Mapping):
                continue
            mode = normalize_billing_mode(raw_entry.get("billing_mode") or raw_key, default="api")
            entry = out.setdefault(
                mode,
                {
                    "billing_mode": mode,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cache_read_tokens": 0,
                    "cache_write_tokens": 0,
                    "total_tokens": 0,
                    "requests": 0,
                    "job_count": 0,
                    "cost_usd": None,
                },
            )
            entry["input_tokens"] += max(0, _as_int(raw_entry.get("input_tokens")))
            entry["output_tokens"] += max(0, _as_int(raw_entry.get("output_tokens")))
            entry["cache_read_tokens"] += max(0, _as_int(raw_entry.get("cache_read_tokens")))
            entry["cache_write_tokens"] += max(0, _as_int(raw_entry.get("cache_write_tokens")))
            entry["total_tokens"] += max(0, _as_int(raw_entry.get("total_tokens")))
            entry["requests"] += max(0, _as_int(raw_entry.get("requests")))
            entry["job_count"] += max(0, _as_int(raw_entry.get("job_count")))
            if mode == "api":
                cost = _as_opt_float(raw_entry.get("cost_usd"))
                if cost is not None:
                    entry["cost_usd"] = round((entry["cost_usd"] or 0.0) + cost, 6)
        return dict(sorted(out.items()))

    # Graceful fallback for older servers exposing jobs without billing_modes.
    jobs: Any = payload.get("jobs")
    if not isinstance(jobs, Mapping) and usage_obj is not None:
        jobs = usage_obj.get("jobs")
    if not isinstance(jobs, Mapping):
        return {}
    for job in jobs.values():
        if not isinstance(job, Mapping):
            continue
        mode = normalize_billing_mode(job.get("billing_mode"), default="api")
        entry = out.setdefault(
            mode,
            {
                "billing_mode": mode,
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "cache_write_tokens": 0,
                "total_tokens": 0,
                "requests": 0,
                "job_count": 0,
                "cost_usd": None,
            },
        )
        entry["input_tokens"] += max(0, _as_int(job.get("input_tokens")))
        entry["output_tokens"] += max(0, _as_int(job.get("output_tokens")))
        entry["cache_read_tokens"] += max(0, _as_int(job.get("cache_read_tokens")))
        entry["cache_write_tokens"] += max(0, _as_int(job.get("cache_write_tokens")))
        entry["total_tokens"] += max(0, _as_int(job.get("total_tokens")))
        entry["requests"] += max(0, _as_int(job.get("requests")))
        entry["job_count"] += 1
        if mode == "api":
            cost = _as_opt_float(job.get("cost_usd"))
            if cost is not None:
                entry["cost_usd"] = round((entry["cost_usd"] or 0.0) + cost, 6)
    return dict(sorted(out.items()))


def merge_billing_modes(*summaries: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Merge multiple billing_mode summary maps, preserving null cost_usd for subscription and local modes."""
    merged: dict[str, dict[str, Any]] = {}
    for summary in summaries:
        if not isinstance(summary, Mapping):
            continue
        for raw_key, raw_entry in summary.items():
            if not isinstance(raw_entry, Mapping):
                continue
            mode = normalize_billing_mode(raw_entry.get("billing_mode") or raw_key, default="api")
            dst = merged.setdefault(
                mode,
                {
                    "billing_mode": mode,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cache_read_tokens": 0,
                    "cache_write_tokens": 0,
                    "total_tokens": 0,
                    "requests": 0,
                    "job_count": 0,
                    "cost_usd": None,
                },
            )
            dst["input_tokens"] += max(0, _as_int(raw_entry.get("input_tokens")))
            dst["output_tokens"] += max(0, _as_int(raw_entry.get("output_tokens")))
            dst["cache_read_tokens"] += max(0, _as_int(raw_entry.get("cache_read_tokens")))
            dst["cache_write_tokens"] += max(0, _as_int(raw_entry.get("cache_write_tokens")))
            dst["total_tokens"] += max(0, _as_int(raw_entry.get("total_tokens")))
            dst["requests"] += max(0, _as_int(raw_entry.get("requests")))
            dst["job_count"] += max(0, _as_int(raw_entry.get("job_count")))
            if mode == "api":
                cost = _as_opt_float(raw_entry.get("cost_usd"))
                if cost is not None:
                    dst["cost_usd"] = round((dst["cost_usd"] or 0.0) + cost, 6)
    return dict(sorted(merged.items()))


class ACPGatewayClient:
    """Server-side client for acp-gateway's /v1/acp/status telemetry and quota calibration endpoint."""

    def __init__(
        self,
        base_url: str,
        token: str = "",
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 10.0,
    ):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._base_url = base_url.rstrip("/")
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            headers=headers,
            transport=transport,
            timeout=timeout,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def status(self) -> dict[str, Any]:
        try:
            r = await self._client.get("/v1/acp/status")
        except httpx.HTTPError as exc:
            raise EgressError(0, "acp_gateway_unreachable", f"cannot reach acp-gateway: {exc}") from exc
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code >= 400:
            msg = r.text.strip() or f"acp-gateway returned HTTP {r.status_code}"
            if isinstance(body, dict):
                err_val = body.get("error")
                if isinstance(err_val, dict):
                    msg = err_val.get("message") or msg
                elif isinstance(err_val, str) and err_val.strip():
                    msg = err_val.strip()
            raise EgressError(
                r.status_code,
                "acp_gateway_error",
                msg,
                body if isinstance(body, dict) else None,
            )
        return body if isinstance(body, dict) else {}

    async def subscription_quotas(self) -> list[dict[str, Any]]:
        data = await self.status()
        return extract_subscription_quotas(data, source="acp-gateway")


class EgressClient:
    """Server-side client for cp-egress's /v1/usage and /v1/budget-override endpoints,
    with optional acp-gateway /v1/acp/status ingestion for subscription quota calibration."""

    def __init__(
        self,
        base_url: str,
        token: str,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 10.0,
        *,
        acp_gateway_url: str = "",
        acp_gateway_token: str = "",
        acp_gateway_transport: httpx.AsyncBaseTransport | None = None,
    ):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._client = httpx.AsyncClient(base_url=base_url, headers=headers, transport=transport, timeout=timeout)
        self._acp_gateway: ACPGatewayClient | None = None
        clean_acp_url = (acp_gateway_url or "").strip().rstrip("/")
        if clean_acp_url or acp_gateway_transport is not None:
            self._acp_gateway = ACPGatewayClient(
                clean_acp_url or "http://acp-gateway.local",
                acp_gateway_token or token,
                transport=acp_gateway_transport,
                timeout=timeout,
            )

    async def aclose(self) -> None:
        await self._client.aclose()
        if self._acp_gateway is not None:
            await self._acp_gateway.aclose()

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

    async def acp_status(self) -> dict[str, Any] | None:
        if self._acp_gateway is None:
            return None
        return await self._acp_gateway.status()

    async def subscription_telemetry(
        self,
        *,
        job: str | None = None,
        workstream_id: str | None = None,
    ) -> dict[str, Any]:
        """Ingest normalized subscription_quotas and billing_modes from cp-egress and optional acp-gateway.

        Degrades gracefully when one source is unreachable, surfacing warnings rather than failing.
        """
        warnings: list[str] = []
        egress_data: dict[str, Any] | None = None
        acp_data: dict[str, Any] | None = None
        egress_ok = False
        acp_ok = False

        try:
            egress_data = await self.usage(job=job, workstream_id=workstream_id)
            egress_ok = True
        except EgressError as exc:
            warnings.append(f"cp-egress: {exc}")

        if self._acp_gateway is not None:
            try:
                acp_data = await self._acp_gateway.status()
                acp_ok = True
            except EgressError as exc:
                warnings.append(f"acp-gateway: {exc}")

        quotas = extract_subscription_quotas(egress_data, source="cp-egress") + extract_subscription_quotas(
            acp_data, source="acp-gateway"
        )
        quotas.sort(key=lambda q: (q.get("source", ""), q["provider"], q["account"], q["model"]))
        billing_modes = merge_billing_modes(
            extract_billing_modes(egress_data),
            extract_billing_modes(acp_data),
        )
        acp_breaker = acp_data.get("breaker") if isinstance(acp_data, dict) and isinstance(acp_data.get("breaker"), dict) else None
        return {
            "subscription_quotas": quotas,
            "billing_modes": billing_modes,
            "acp_breaker": acp_breaker,
            "sources": {
                "cp_egress": {"available": egress_ok},
                "acp_gateway": {"configured": self._acp_gateway is not None, "available": acp_ok},
            },
            "warnings": warnings,
        }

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
