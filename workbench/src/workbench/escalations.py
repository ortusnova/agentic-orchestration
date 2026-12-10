"""Lightweight, pluggable escalation push notification emitter.

Fires strictly when a human-attention inbox item is created:
- ``incident_brief`` / ``escalation`` (ops-triage Incident Briefs & escalations)
- ``release_promotion`` (prod promotion ready from release-steward)
- ``arch_boundary`` (arch-boundary proposals)
- ``hitl_gate`` (pending Hatchet HITL gates requiring operator action)

Supports generic JSON ``webhook``, ``ntfy``, and ``pushover`` HTTP POST
backends (plus custom pluggable backends), with bounded retries on transient
failures and TTL-based deduplication. Secrets and endpoint credentials are
never logged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Protocol

import httpx

log = logging.getLogger(__name__)

# Canonical inbox item kinds that require human attention on creation.
ATTENTION_KINDS = frozenset({"hitl_gate", "incident_brief", "escalation", "release_promotion", "arch_boundary"})
# Non-prod promotion environments that must NOT trigger escalation pushes.
_NON_PROD_ENVS = frozenset({"dev", "development", "local", "preview", "stage", "staging", "test", "qa"})
# Built-in backend names accepted by configuration.
ESCALATION_KINDS = ("webhook", "ntfy", "pushover")

PUSHOVER_API_URL = "https://api.pushover.net/1/messages.json"
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 0.25
DEFAULT_BACKOFF_MAX = 4.0
DEFAULT_DEDUP_TTL_SECONDS = 3600.0
DEFAULT_TIMEOUT_SECONDS = 10.0

_RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})

_NTFY_PRIORITY = {
    "critical": "urgent",
    "high": "high",
    "medium": "default",
    "low": "low",
}

_PUSHOVER_PRIORITY = {
    "critical": 1,
    "high": 1,
    "medium": 0,
    "low": -1,
}

_NTFY_TAGS = {
    "incident_brief": "rotating_light,ops-triage",
    "escalation": "rotating_light,escalation",
    "release_promotion": "rocket,release-steward",
    "arch_boundary": "triangular_ruler,arch-boundary",
    "hitl_gate": "hand,hitl",
}


@dataclass(frozen=True)
class PreparedPost:
    """One HTTP POST request built by an escalation backend."""

    url: str
    headers: dict[str, str]
    json_body: dict[str, Any] | None = None
    content: bytes | None = None
    form_data: dict[str, Any] | None = None


@dataclass(frozen=True)
class EmitResult:
    """Outcome of emitting (or suppressing) an escalation notification."""

    sent: bool
    deduplicated: bool = False
    attempts: int = 0
    status_code: int | None = None
    reason: str = ""
    dedup_key: str = ""
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sent": self.sent,
            "deduplicated": self.deduplicated,
            "attempts": self.attempts,
            "status_code": self.status_code,
            "reason": self.reason,
            "dedup_key": self.dedup_key,
            "error": self.error,
        }


class EscalationBackend(Protocol):
    """Pluggable backend that formats an attention item into an HTTP POST."""

    kind: str

    def prepare(self, item: dict[str, Any], dedup_key: str) -> PreparedPost: ...


def normalize_severity(value: Any) -> str:
    raw = str(value or "medium").strip().lower()
    if raw in ("critical", "urgent", "p0", "sev0", "sev1"):
        return "critical"
    if raw in ("high", "p1", "sev2"):
        return "high"
    if raw in ("low", "p3", "p4", "info"):
        return "low"
    return "medium"


def item_dedup_key(item: dict[str, Any]) -> str:
    """Stable deduplication key for a human-attention inbox item."""
    explicit = str(item.get("dedup_key") or "").strip()
    if explicit:
        return explicit
    kind = str(item.get("kind") or "unknown").strip().lower()
    item_id = str(item.get("id") or item.get("gate_id") or "").strip()
    if item_id:
        return f"{kind}:{item_id}"
    title = str(item.get("title") or "").strip()
    workstream = str(item.get("workstream_id") or "").strip()
    return f"{kind}:{workstream}:{title}"


def should_notify(item: dict[str, Any], *, event: str = "created") -> tuple[bool, str]:
    """Return ``(True, "human_attention")`` strictly when a human-attention
    inbox item is created (escalation, prod promotion ready, arch-boundary
    proposal, or pending HITL gate). Any non-creation event, resolved item,
    non-prod promotion, or non-attention item is suppressed."""
    if str(event or "").strip().lower() != "created":
        return False, "not_created_event"
    if not isinstance(item, dict):
        return False, "invalid_item"
    status = str(item.get("status") or "pending").strip().lower()
    if status != "pending":
        return False, "not_pending"
    if item.get("requires_human") is False:
        return False, "does_not_require_human"
    kind = str(item.get("kind") or "").strip().lower()
    if kind not in ATTENTION_KINDS:
        return False, "not_attention_kind"
    if kind == "release_promotion":
        if item.get("prod_ready") is False:
            return False, "not_prod_promotion"
        env = str(item.get("environment") or "").strip().lower()
        if env and env in _NON_PROD_ENVS:
            return False, "not_prod_promotion"
    return True, "human_attention"


def format_title(item: dict[str, Any]) -> str:
    kind = str(item.get("kind") or "attention").strip().lower()
    sev = normalize_severity(item.get("severity")).upper()
    title = str(item.get("title") or item.get("id") or "Human attention required").strip()
    return f"[{sev}] {kind}: {title}"


def format_message(item: dict[str, Any]) -> str:
    lines: list[str] = []
    summary = str(item.get("summary") or "").strip()
    if summary:
        lines.append(summary)
    details: list[str] = []
    if item.get("id"):
        details.append(f"id={item['id']}")
    if item.get("source"):
        details.append(f"source={item['source']}")
    if item.get("workstream_id"):
        details.append(f"workstream={item['workstream_id']}")
    if item.get("gate_id"):
        details.append(f"gate={item['gate_id']}")
    if details:
        lines.append(" | ".join(details))
    if item.get("url"):
        lines.append(str(item["url"]))
    return "\n".join(lines) or str(item.get("title") or "Human attention required")


class WebhookBackend:
    """Generic JSON HTTP POST webhook backend."""

    kind = "webhook"

    def __init__(self, url: str, *, token: str = "", headers: dict[str, str] | None = None):
        if not url.strip().startswith(("http://", "https://")):
            raise ValueError("webhook backend requires an http(s) URL")
        self._url = url.strip()
        self._token = token.strip()
        self._headers = dict(headers or {})

    def prepare(self, item: dict[str, Any], dedup_key: str) -> PreparedPost:
        headers = {"Content-Type": "application/json", "X-AO-Dedup-Key": dedup_key, **self._headers}
        if self._token:
            headers.setdefault("Authorization", f"Bearer {self._token}")
        severity = normalize_severity(item.get("severity"))
        body = {
            "event_type": "attention.created",
            "dedup_key": dedup_key,
            "id": str(item.get("id") or ""),
            "kind": str(item.get("kind") or ""),
            "source": str(item.get("source") or ""),
            "severity": severity,
            "title": str(item.get("title") or ""),
            "summary": str(item.get("summary") or ""),
            "workstream_id": str(item.get("workstream_id") or ""),
            "gate_id": str(item.get("gate_id") or ""),
            "project": str(item.get("project") or ""),
            "url": str(item.get("url") or ""),
            "created_at": item.get("created_at"),
            "text": format_message(item),
        }
        return PreparedPost(url=self._url, headers=headers, json_body=body)


class NtfyBackend:
    """ntfy-compatible HTTP POST backend (topic URL + standard ntfy headers)."""

    kind = "ntfy"

    def __init__(self, url: str, *, token: str = "", headers: dict[str, str] | None = None):
        if not url.strip().startswith(("http://", "https://")):
            raise ValueError("ntfy backend requires an http(s) topic URL")
        self._url = url.strip()
        self._token = token.strip()
        self._headers = dict(headers or {})

    def prepare(self, item: dict[str, Any], dedup_key: str) -> PreparedPost:
        sev = normalize_severity(item.get("severity"))
        kind = str(item.get("kind") or "").strip().lower()
        headers = {
            "Title": format_title(item).replace("\r", " ").replace("\n", " "),
            "Priority": _NTFY_PRIORITY.get(sev, "default"),
            "Tags": _NTFY_TAGS.get(kind, "bell"),
            "X-AO-Dedup-Key": dedup_key,
            **self._headers,
        }
        url = str(item.get("url") or "").strip()
        if url.startswith(("http://", "https://")):
            headers["Click"] = url
        if self._token:
            headers.setdefault("Authorization", f"Bearer {self._token}")
        return PreparedPost(
            url=self._url,
            headers=headers,
            content=format_message(item).encode("utf-8"),
        )


class PushoverBackend:
    """Pushover-compatible HTTP POST backend."""

    kind = "pushover"

    def __init__(self, token: str, user: str, *, url: str = PUSHOVER_API_URL):
        if not token.strip():
            raise ValueError("pushover backend requires an application token")
        if not user.strip():
            raise ValueError("pushover backend requires a user key")
        if not url.strip().startswith(("http://", "https://")):
            raise ValueError("pushover backend requires an http(s) URL")
        self._token = token.strip()
        self._user = user.strip()
        self._url = url.strip()

    def prepare(self, item: dict[str, Any], dedup_key: str) -> PreparedPost:
        sev = normalize_severity(item.get("severity"))
        data: dict[str, Any] = {
            "token": self._token,
            "user": self._user,
            "title": format_title(item)[:250],
            "message": format_message(item)[:1024],
            "priority": _PUSHOVER_PRIORITY.get(sev, 0),
        }
        url = str(item.get("url") or "").strip()
        if url.startswith(("http://", "https://")):
            data["url"] = url
        return PreparedPost(
            url=self._url,
            headers={"X-AO-Dedup-Key": dedup_key},
            form_data=data,
        )


BackendFactory = Callable[..., EscalationBackend]

_BACKENDS: dict[str, BackendFactory] = {
    "webhook": lambda *, url="", token="", headers=None, **_extra: WebhookBackend(url, token=token, headers=headers),
    "ntfy": lambda *, url="", token="", headers=None, **_extra: NtfyBackend(url, token=token, headers=headers),
    "pushover": lambda *, url="", token="", user="", **_extra: PushoverBackend(
        token, user, url=url or PUSHOVER_API_URL
    ),
}


def register_backend(kind: str, factory: BackendFactory) -> None:
    """Register a custom pluggable escalation backend by name."""
    name = kind.strip().lower()
    if not name:
        raise ValueError("backend kind must be non-empty")
    _BACKENDS[name] = factory


def build_backend(kind: str, **kwargs: Any) -> EscalationBackend:
    """Instantiate a registered escalation backend by kind."""
    name = kind.strip().lower()
    factory = _BACKENDS.get(name)
    if factory is None:
        raise ValueError(f"unknown escalation backend {kind!r}; expected one of {', '.join(sorted(_BACKENDS))}")
    return factory(**kwargs)


class EscalationEmitter:
    """Async escalation push emitter with strict filtering, bounded retries, and dedup."""

    def __init__(
        self,
        backend: EscalationBackend,
        *,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        backoff_max: float = DEFAULT_BACKOFF_MAX,
        dedup_ttl_seconds: float = DEFAULT_DEDUP_TTL_SECONDS,
        dedup_path: Path | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if dedup_ttl_seconds < 0:
            raise ValueError("dedup_ttl_seconds must be >= 0")
        self.backend = backend
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.dedup_ttl_seconds = dedup_ttl_seconds
        self.dedup_path = dedup_path
        self.clock = clock
        self._sleep = sleep
        self._client = httpx.AsyncClient(transport=transport, timeout=timeout)
        self._lock = asyncio.Lock()
        self._delivered: dict[str, float] = self._load_dedup()

    async def aclose(self) -> None:
        await self._client.aclose()

    def _load_dedup(self) -> dict[str, float]:
        if self.dedup_path is None or not self.dedup_path.exists():
            return {}
        try:
            raw = json.loads(self.dedup_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            log.warning("could not load escalation dedup state from %s: %s", self.dedup_path, exc)
            return {}
        if not isinstance(raw, dict):
            return {}
        out: dict[str, float] = {}
        for k, v in raw.items():
            if isinstance(k, str) and isinstance(v, (int, float)) and not isinstance(v, bool):
                out[k] = float(v)
        return out

    def _save_dedup(self) -> None:
        if self.dedup_path is None:
            return
        try:
            self.dedup_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.dedup_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self._delivered, indent=1, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self.dedup_path)
        except OSError as exc:
            log.warning("could not persist escalation dedup state to %s: %s", self.dedup_path, exc)

    def _prune(self, now: float) -> None:
        if self.dedup_ttl_seconds <= 0:
            self._delivered.clear()
            return
        cutoff = now - self.dedup_ttl_seconds
        expired = [k for k, ts in self._delivered.items() if ts <= cutoff]
        for k in expired:
            del self._delivered[k]

    async def emit(self, item: dict[str, Any], *, event: str = "created") -> EmitResult:
        """Emit an escalation push notification if ``item`` is a newly created
        human-attention inbox item and has not been delivered within the dedup window."""
        ok, reason = should_notify(item, event=event)
        if not ok:
            return EmitResult(sent=False, deduplicated=False, attempts=0, reason=reason)

        key = item_dedup_key(item)
        async with self._lock:
            now = self.clock()
            self._prune(now)
            prev = self._delivered.get(key)
            if prev is not None and self.dedup_ttl_seconds > 0 and (now - prev) < self.dedup_ttl_seconds:
                return EmitResult(
                    sent=False,
                    deduplicated=True,
                    attempts=0,
                    reason="deduplicated",
                    dedup_key=key,
                )

            post = self.backend.prepare(item, key)
            max_attempts = self.max_retries + 1
            last_status: int | None = None
            last_error: str | None = None

            for attempt in range(1, max_attempts + 1):
                try:
                    kwargs: dict[str, Any] = {"headers": post.headers}
                    if post.json_body is not None:
                        kwargs["json"] = post.json_body
                    elif post.form_data is not None:
                        kwargs["data"] = post.form_data
                    elif post.content is not None:
                        kwargs["content"] = post.content
                    response = await self._client.post(post.url, **kwargs)
                    last_status = response.status_code
                except httpx.HTTPError as exc:
                    last_status = None
                    last_error = f"{self.backend.kind}: transport error ({type(exc).__name__})"
                    if attempt < max_attempts:
                        delay = min(self.backoff_max, self.backoff_base * (2 ** (attempt - 1)))
                        await self._sleep(delay)
                        continue
                    log.warning("escalation emit failed for %s after %d attempt(s): %s", key, attempt, last_error)
                    return EmitResult(
                        sent=False,
                        deduplicated=False,
                        attempts=attempt,
                        status_code=None,
                        reason="delivery_failed",
                        dedup_key=key,
                        error=last_error,
                    )

                if 200 <= response.status_code < 300:
                    self._delivered[key] = self.clock()
                    self._save_dedup()
                    log.info("escalation emit delivered via %s for %s (attempt %d)", self.backend.kind, key, attempt)
                    return EmitResult(
                        sent=True,
                        deduplicated=False,
                        attempts=attempt,
                        status_code=response.status_code,
                        reason="delivered",
                        dedup_key=key,
                    )

                last_error = f"{self.backend.kind}: endpoint returned HTTP {response.status_code}"
                if response.status_code in _RETRYABLE_STATUS and attempt < max_attempts:
                    delay = min(self.backoff_max, self.backoff_base * (2 ** (attempt - 1)))
                    await self._sleep(delay)
                    continue
                log.warning("escalation emit refused for %s (HTTP %d, attempt %d)", key, response.status_code, attempt)
                return EmitResult(
                    sent=False,
                    deduplicated=False,
                    attempts=attempt,
                    status_code=response.status_code,
                    reason="delivery_failed",
                    dedup_key=key,
                    error=last_error,
                )

            return EmitResult(
                sent=False,
                deduplicated=False,
                attempts=max_attempts,
                status_code=last_status,
                reason="delivery_failed",
                dedup_key=key,
                error=last_error,
            )
