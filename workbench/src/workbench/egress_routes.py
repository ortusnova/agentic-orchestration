"""HTTP routes proxying cp-egress's live LLM spend usage and operator budget overrides."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from .auth import APPROVER, PLANNER, Identity
from .egress import (
    ACPGatewayClient,
    EgressClient,
    EgressError,
    extract_billing_modes,
    extract_subscription_quotas,
    merge_billing_modes,
    normalize_subject_usage,
    normalize_usage_subjects,
)
from .projects import ProjectManager

log = logging.getLogger(__name__)


class BudgetOverrideBody(BaseModel):
    job: str = ""
    workstream_id: str = ""
    add_usd: float = 0.0
    add_tokens: int = 0
    reset_runaway: bool = False
    reason: str = ""


def egress_router(
    projects: ProjectManager,
    egress: EgressClient | None,
    require_role,
    *,
    acp_gateway: ACPGatewayClient | None = None,
) -> APIRouter:
    router = APIRouter()
    planner = require_role(PLANNER)
    approver = require_role(APPROVER)

    def _egress_failure(exc: EgressError) -> HTTPException:
        status = exc.status if 400 <= exc.status < 500 else 502
        return HTTPException(status_code=status, detail={"code": exc.code, "message": exc.message})

    def _validate_override(body: BudgetOverrideBody) -> tuple[str, str, str]:
        job = body.job.strip()
        ws = body.workstream_id.strip()
        reason = body.reason.strip()
        if (not job and not ws) or (job and ws):
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_override", "message": "specify exactly one of job or workstream_id"},
            )
        if not reason:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_override", "message": "reason is required"},
            )
        if body.add_usd < 0 or body.add_tokens < 0:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_override", "message": "add_usd and add_tokens must be non-negative"},
            )
        if body.add_usd == 0 and body.add_tokens == 0 and not body.reset_runaway:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_override", "message": "specify add_usd, add_tokens, or reset_runaway"},
            )
        return job, ws, reason

    async def _fetch_usage(job: str | None = None, workstream_id: str | None = None) -> dict[str, Any]:
        if egress is None and acp_gateway is None:
            return {"configured": False, "jobs": {}, "workstreams": {}, "overrides": []}
        data: dict[str, Any] = {}
        warnings: list[str] = []
        egress_exc: EgressError | None = None
        if egress is not None:
            try:
                data = await egress.usage(job=job, workstream_id=workstream_id)
            except EgressError as exc:
                egress_exc = exc
                if acp_gateway is None:
                    raise _egress_failure(exc) from exc
                warnings.append(f"cp-egress: {exc}")

        acp_data: dict[str, Any] | None = None
        if acp_gateway is not None:
            try:
                acp_data = await acp_gateway.status()
            except EgressError as exc:
                if egress is None or egress_exc is not None:
                    raise _egress_failure(egress_exc or exc) from exc
                warnings.append(f"acp-gateway: {exc}")

        normalized_jobs = normalize_usage_subjects(data.get("jobs"), default_scope="job")
        normalized_workstreams = normalize_usage_subjects(data.get("workstreams"), default_scope="workstream")
        normalized_data = {
            **data,
            "jobs": normalized_jobs,
            "workstreams": normalized_workstreams,
            "overrides": list(data.get("overrides") or []) if isinstance(data.get("overrides"), list) else [],
        }

        if acp_gateway is None:
            quotas = extract_subscription_quotas(normalized_data, source="cp-egress")
            billing_modes = extract_billing_modes(normalized_data)
            return {
                "configured": True,
                **normalized_data,
                "subscription_quotas": quotas,
                "billing_modes": billing_modes,
            }

        quotas = extract_subscription_quotas(normalized_data if data else None, source="cp-egress") + extract_subscription_quotas(
            acp_data, source="acp-gateway"
        )
        quotas.sort(key=lambda q: (q.get("source", ""), q["provider"], q["account"], q["model"]))
        billing_modes = merge_billing_modes(
            extract_billing_modes(normalized_data if data else None),
            extract_billing_modes(acp_data),
        )
        out: dict[str, Any] = {
            "configured": egress is not None,
            "acp_gateway_configured": True,
            **normalized_data,
            "subscription_quotas": quotas,
            "billing_modes": billing_modes,
        }
        if isinstance(acp_data, dict) and isinstance(acp_data.get("breaker"), dict):
            out["acp_breaker"] = acp_data["breaker"]
        if warnings:
            out["warnings"] = warnings
        return out

    async def _apply_override(body: BudgetOverrideBody, who: Identity) -> dict[str, Any]:
        if egress is None:
            raise HTTPException(
                status_code=501,
                detail={"code": "egress_unconfigured", "message": "WORKBENCH_EGRESS_URL is not configured"},
            )
        job, ws, reason = _validate_override(body)
        operator = who.name or who.email or who.key
        try:
            result = await egress.budget_override(
                job=job,
                workstream_id=ws,
                add_usd=body.add_usd,
                add_tokens=body.add_tokens,
                reset_runaway=body.reset_runaway,
                operator=operator,
                reason=reason,
            )
        except EgressError as exc:
            raise _egress_failure(exc) from exc
        log.info(
            "egress budget override by %s for %s: add_usd=%.4f add_tokens=%d reset_runaway=%s",
            who.key,
            job or ws,
            body.add_usd,
            body.add_tokens,
            body.reset_runaway,
        )
        if isinstance(result.get("subject"), dict):
            scope = "job" if job else "workstream"
            result = {
                **result,
                "subject": normalize_subject_usage(
                    result["subject"],
                    default_id=job or ws,
                    default_scope=scope,
                ),
            }
        return {"ok": True, "by": who.public(), **result}

    @router.get("/api/egress/usage")
    async def global_usage(
        job: str | None = None,
        workstream_id: str | None = None,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        return await _fetch_usage(job=job, workstream_id=workstream_id)

    @router.post("/api/egress/budget-override")
    async def global_override(body: BudgetOverrideBody, who: Identity = Depends(approver)) -> dict[str, Any]:
        return await _apply_override(body, who)

    @router.get("/api/projects/{slug}/egress/usage")
    async def project_usage(
        slug: str,
        job: str | None = None,
        workstream_id: str | None = None,
        _who: Identity = Depends(planner),
    ) -> dict[str, Any]:
        projects.get(slug)
        return await _fetch_usage(job=job, workstream_id=workstream_id)

    @router.post("/api/projects/{slug}/egress/budget-override")
    async def project_override(
        slug: str,
        body: BudgetOverrideBody,
        who: Identity = Depends(approver),
    ) -> dict[str, Any]:
        rt = projects.get(slug)
        if not rt.config.sync_enabled:
            raise HTTPException(
                status_code=409,
                detail={"code": "sync_disabled", "message": "this workbench is read-only (WORKBENCH_SYNC=0)"},
            )
        result = await _apply_override(body, who)
        if rt.registry is not None and body.job.strip():
            summary = f"+${body.add_usd:.2f}" if body.add_usd else ""
            if body.add_tokens:
                summary = f"{summary} +{body.add_tokens} tok".strip()
            if body.reset_runaway:
                summary = f"{summary} reset_runaway".strip()
            await asyncio.to_thread(
                rt.registry.record_command,
                rt.project.id,
                body.job.strip(),
                None,
                "budget_override",
                f"{summary}: {body.reason.strip()}".strip(": "),
                who.key,
                who.name,
            )
        return result

    return router
