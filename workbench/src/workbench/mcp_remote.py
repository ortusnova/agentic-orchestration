"""Thin stdio/HTTP remote subagent MCP server and durable task engine.

Design D1 & D2 (`factory-remote-subagent-mcp`):
- Exposes MCP JSON-RPC 2.0 tools (`dispatch_task`, `task_status`, `task_events`,
  `cancel_task`, `list_tasks`) over Streamable HTTP (`POST /mcp/remote`) and
  newline-delimited `--transport stdio`.
- Enforces `workclasses.json` fail-closed before any dispatch: `protected_paths`
  glob matching (including hard-invariant mandatory protected paths), path
  traversal (`..`) and absolute path rejection, `scope.repos`, budget bounds
  (USD, wall clock, retries, spawn depth, concurrency), and `arch-boundary`
  refusal without server-verified signed approval.
- Computes deterministic capability routing:
  - `nested: true` or `requires_kvm: true` -> `smolvm` worker labels strictly
    excluding `k8s-sandbox` and `gvisor`.
  - lightweight `nested: false` -> `k8s-sandbox` (`gVisor`) preferred with
    `smolvm` eligibility.
- Persists task records durably in CNPG/SQLite `execution_store` (`workstreams`
  table) so tasks survive laptop sleep, client disconnect, and workbench
  restarts.
- Backs execution via Hatchet v1 workflow trigger/status/cancel REST APIs (or
  optional control-plane `spawn_workstream` MCP submission).
- Tails live or buffered `acp-broker` SSE events and canonical transcripts with
  secret redaction.
- Propagates W3C `traceparent`, `workstream.id`, and `correlation_id` across
  Hatchet, `acp-broker`, `execution_store`, and optional OpenObserve OTLP/HTTP
  trace exports.
"""

from __future__ import annotations

import asyncio
import copy
import fnmatch
import hmac
import json
import logging
import math
import os
import posixpath
import re
import secrets
import sys
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TextIO
from urllib.parse import quote, urlparse

import httpx

from .execution_store import ExecutionStore, ExecutionStoreError

log = logging.getLogger(__name__)

MCP_PROTOCOL_VERSION = "2025-06-18"
MCP_SERVER_NAME = "workbench-remote-subagent"
MCP_SERVER_VERSION = "1.0.0"

RPC_PARSE_ERROR = -32700
RPC_INVALID_REQUEST = -32600
RPC_METHOD_NOT_FOUND = -32601
RPC_INVALID_PARAMS = -32602
RPC_INTERNAL_ERROR = -32603
RPC_UNAUTHORIZED = -32001
RPC_FORBIDDEN = -32003
RPC_NOT_FOUND = -32004
RPC_LIMIT_EXCEEDED = -32029
RPC_BACKEND_ERROR = -32050

BACKEND_SMOLVM = "smolvm"
BACKEND_K8S_SANDBOX = "k8s-sandbox"
BACKEND_GVISOR = "gvisor"
KNOWN_BACKENDS = (BACKEND_SMOLVM, BACKEND_K8S_SANDBOX, BACKEND_GVISOR)

PRESET_ARCH_BOUNDARY = "arch-boundary"

# Hard-invariant protected path globs matching control-plane/internal/workclass/schema.go.
MANDATORY_PROTECTED_PATHS: tuple[str, ...] = (
    "**/workclass*.json",
    "**/workclass*.yaml",
    "**/workclass*.yml",
    "control-plane/internal/workclass/**",
    ".github/workflows/**",
    ".forgejo/workflows/**",
    "**/nono/**",
)

ACTIVE_WORKSTREAM_STATUSES = frozenset({"queued", "running", "waiting_hitl"})
TERMINAL_WORKSTREAM_STATUSES = frozenset({"completed", "failed", "cancelled"})

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_TRACEPARENT_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)")
_DURATION_UNITS: dict[str, float] = {
    "ns": 1e-9,
    "us": 1e-6,
    "µs": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
}

# Embedded generic upstream WorkClass presets matching control-plane/internal/workclass/presets/*.json.
_DEFAULT_PRESETS: dict[str, dict[str, Any]] = {
    "autonomous-feature": {
        "id": "autonomous-feature",
        "description": "Approved feature and story implementation delivered through automated verification and merge gates.",
        "deliverable_adapter": "engineering",
        "triggers": ["human_signed", "spawned", "manual"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "signed_approval", "ship": "auto_merge"},
        "verification_bar": {
            "require_tests": True,
            "require_lint": True,
            "require_ci": True,
            "require_criteria_review": True,
        },
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 15.0,
            "max_wall_clock": "1h30m",
            "max_retries": 3,
            "max_open_prs": 5,
            "max_spawn_depth": 2,
            "concurrency": 3,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "human_review",
        },
    },
    "arch-boundary": {
        "id": "arch-boundary",
        "description": "Architecture, security-boundary, and policy-governance changes requiring signed human approval.",
        "deliverable_adapter": "engineering",
        "triggers": ["human_signed"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "signed_approval", "ship": "signed_approval"},
        "verification_bar": {
            "require_tests": True,
            "require_lint": True,
            "require_ci": True,
            "require_criteria_review": True,
        },
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 25.0,
            "max_wall_clock": "2h",
            "max_retries": 2,
            "max_open_prs": 2,
            "max_spawn_depth": 1,
            "concurrency": 1,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "halt",
        },
    },
    "ops-triage": {
        "id": "ops-triage",
        "description": "Read-only operational diagnostics and incident triage producing a report or spawning a repair workstream.",
        "deliverable_adapter": "ops",
        "triggers": ["alert", "manual", "schedule", "webhook"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "auto", "ship": "report_only"},
        "verification_bar": {},
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 5.0,
            "max_wall_clock": "20m",
            "max_retries": 2,
            "max_open_prs": 1,
            "max_spawn_depth": 2,
            "concurrency": 4,
        },
        "escalation": {
            "on_failure": "notify",
            "on_budget_exceed": "notify",
            "on_policy_denial": "human_review",
        },
    },
    "ops-repair": {
        "id": "ops-repair",
        "description": "Targeted operational remediation and bugfix changes gated by review before merge.",
        "deliverable_adapter": "engineering",
        "triggers": ["alert", "spawned", "manual", "ci_failure"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "human_approval", "ship": "pr_review"},
        "verification_bar": {
            "require_tests": True,
            "require_lint": True,
            "require_ci": True,
            "require_criteria_review": True,
        },
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 10.0,
            "max_wall_clock": "45m",
            "max_retries": 2,
            "max_open_prs": 3,
            "max_spawn_depth": 1,
            "concurrency": 2,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "human_review",
        },
    },
    "release-steward": {
        "id": "release-steward",
        "description": "Release preparation, changelog verification, and promotion requiring explicit human approval.",
        "deliverable_adapter": "engineering",
        "triggers": ["manual", "schedule", "drift"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "human_approval", "ship": "signed_approval"},
        "verification_bar": {
            "require_tests": True,
            "require_lint": True,
            "require_ci": True,
            "require_criteria_review": True,
            "require_live_proof": True,
        },
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 12.0,
            "max_wall_clock": "1h",
            "max_retries": 2,
            "max_open_prs": 2,
            "max_spawn_depth": 1,
            "concurrency": 1,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "halt",
        },
    },
    "spec-steward": {
        "id": "spec-steward",
        "description": "Maintains specifications and reconciles spec drift via pull requests for human review.",
        "deliverable_adapter": "planning",
        "triggers": ["drift", "manual", "schedule", "pr_review"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "auto", "ship": "pr_review"},
        "verification_bar": {"require_lint": True, "require_criteria_review": True},
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 8.0,
            "max_wall_clock": "40m",
            "max_retries": 2,
            "max_open_prs": 3,
            "max_spawn_depth": 1,
            "concurrency": 2,
        },
        "escalation": {
            "on_failure": "notify",
            "on_budget_exceed": "halt",
            "on_policy_denial": "human_review",
        },
    },
    "planner-steward": {
        "id": "planner-steward",
        "description": "Breaks down initiatives into reviewable stories and dependency graphs in the planning store.",
        "deliverable_adapter": "planning",
        "triggers": ["manual", "issue", "spawned", "schedule"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "auto", "ship": "pr_review"},
        "verification_bar": {"require_lint": True, "require_criteria_review": True},
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 10.0,
            "max_wall_clock": "45m",
            "max_retries": 2,
            "max_open_prs": 3,
            "max_spawn_depth": 2,
            "concurrency": 2,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "human_review",
        },
    },
    "research-spike": {
        "id": "research-spike",
        "description": "Time-boxed read-only technical investigation producing a structured research brief.",
        "deliverable_adapter": "research",
        "triggers": ["manual", "spawned", "issue"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "auto", "ship": "report_only"},
        "verification_bar": {},
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 6.0,
            "max_wall_clock": "30m",
            "max_retries": 1,
            "max_open_prs": 1,
            "max_spawn_depth": 1,
            "concurrency": 4,
        },
        "escalation": {
            "on_failure": "notify",
            "on_budget_exceed": "notify",
            "on_policy_denial": "notify",
        },
    },
    "upstream-contribution": {
        "id": "upstream-contribution",
        "description": "External upstream open-source contribution requiring explicit human approval and PR review.",
        "deliverable_adapter": "engineering",
        "triggers": ["manual", "human_signed"],
        "lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
        "gates": {"pre_execute": "human_approval", "ship": "pr_review"},
        "verification_bar": {
            "require_tests": True,
            "require_lint": True,
            "require_ci": True,
            "require_criteria_review": True,
        },
        "scope": {"repos": [], "protected_paths": list(MANDATORY_PROTECTED_PATHS)},
        "budget": {
            "max_usd": 12.0,
            "max_wall_clock": "1h",
            "max_retries": 2,
            "max_open_prs": 2,
            "max_spawn_depth": 1,
            "concurrency": 1,
        },
        "escalation": {
            "on_failure": "human_review",
            "on_budget_exceed": "halt",
            "on_policy_denial": "halt",
        },
    },
}


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class RemoteTaskError(Exception):
    """Structured error raised by remote subagent operations."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        reason: str = "",
        violations: list[dict[str, Any]] | None = None,
        details: dict[str, Any] | None = None,
    ):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.reason = reason or code
        self.violations = list(violations or [])
        self.details = dict(details or {})

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "reason": self.reason,
        }
        if self.violations:
            out["violations"] = self.violations
        if self.details:
            out["details"] = self.details
        return out

    def rpc_code(self) -> int:
        if self.status == 401:
            return RPC_UNAUTHORIZED
        if self.status == 403:
            return RPC_FORBIDDEN
        if self.status == 404:
            return RPC_NOT_FOUND
        if self.status == 429:
            return RPC_LIMIT_EXCEEDED
        if self.status == 400:
            return RPC_INVALID_PARAMS
        return RPC_BACKEND_ERROR


class WorkClassPolicyError(Exception):
    """Raised when a workclasses.json overlay cannot be parsed or fails invariants."""


class PathValidationError(ValueError):
    """Raised when a path is malformed or attempts traversal."""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason
        self.message = message


# ---------------------------------------------------------------------------
# Secret redaction
# ---------------------------------------------------------------------------

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
        "[REDACTED_PRIVATE_KEY]",
    ),
    (re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1[REDACTED]"),
    (re.compile(r"(?i)\b(Basic\s+)[A-Za-z0-9+/=]{8,}"), r"\1[REDACTED]"),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b"), "[REDACTED]"),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), "[REDACTED]"),
    (re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{16,}\b"), "[REDACTED]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED]"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b"), "[REDACTED]"),
    (
        re.compile(
            r'(?i)(\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|'
            r'viewer[_-]?token|hatchet[_-]?token|operator[_-]?token|auth[_-]?token|'
            r'session[_-]?token|password|passwd|secret|token)\s*[:=]\s*["\']?)([^\s"\',;}\]]{4,})'
        ),
        r"\1[REDACTED]",
    ),
)


class SecretRedactor:
    """Scrubs configured raw credentials and common secret patterns from text and JSON."""

    def __init__(self, *secrets_values: str):
        cleaned = sorted({s.strip() for s in secrets_values if s and len(s.strip()) >= 4}, key=len, reverse=True)
        self._literals: tuple[str, ...] = tuple(cleaned)

    def add(self, *secrets_values: str) -> None:
        merged = set(self._literals)
        for s in secrets_values:
            if s and len(s.strip()) >= 4:
                merged.add(s.strip())
        self._literals = tuple(sorted(merged, key=len, reverse=True))

    def scrub(self, text: str) -> str:
        if not text:
            return text
        out = text
        for literal in self._literals:
            if literal in out:
                out = out.replace(literal, "[REDACTED]")
        for pattern, repl in _SECRET_PATTERNS:
            out = pattern.sub(repl, out)
        return out

    def scrub_value(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.scrub(value)
        if isinstance(value, list):
            return [self.scrub_value(item) for item in value]
        if isinstance(value, tuple):
            return [self.scrub_value(item) for item in value]
        if isinstance(value, dict):
            return {str(k): self.scrub_value(v) for k, v in value.items()}
        return value


# ---------------------------------------------------------------------------
# W3C traceparent / OpenObserve OTLP correlation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TraceContext:
    """W3C traceparent context plus workstream/correlation identifiers."""

    trace_id: str
    span_id: str
    flags: str = "01"
    parent_span_id: str = ""
    correlation_id: str = ""

    @property
    def traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.flags}"

    def child(self) -> "TraceContext":
        return TraceContext(
            trace_id=self.trace_id,
            span_id=secrets.token_hex(8),
            flags=self.flags,
            parent_span_id=self.span_id,
            correlation_id=self.correlation_id,
        )


def parse_traceparent(raw: str | None) -> TraceContext | None:
    if not raw:
        return None
    m = _TRACEPARENT_RE.fullmatch(raw.strip().lower())
    if not m:
        return None
    version, trace_id, span_id, flags = m.groups()
    if version == "ff" or trace_id == "0" * 32 or span_id == "0" * 16:
        return None
    return TraceContext(trace_id=trace_id, span_id=span_id, flags=flags)


def resolve_trace_context(
    traceparent: str | None = None,
    correlation_id: str | None = None,
) -> TraceContext:
    """Parse an incoming W3C traceparent (deriving a child span) or mint a fresh root."""
    corr = (correlation_id or "").strip() or f"corr-{secrets.token_hex(8)}"
    parsed = parse_traceparent(traceparent)
    if parsed is not None:
        return TraceContext(
            trace_id=parsed.trace_id,
            span_id=secrets.token_hex(8),
            flags=parsed.flags,
            parent_span_id=parsed.span_id,
            correlation_id=corr,
        )
    return TraceContext(
        trace_id=secrets.token_hex(16),
        span_id=secrets.token_hex(8),
        flags="01",
        parent_span_id="",
        correlation_id=corr,
    )


# ---------------------------------------------------------------------------
# Path canonicalization & deterministic O(P*N) glob matching
# ---------------------------------------------------------------------------


def _has_control_chars(s: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in s)


def _has_windows_drive(s: str) -> bool:
    return len(s) >= 2 and s[1] == ":" and s[0].isascii() and s[0].isalpha()


def canonicalize_path(raw: str) -> str:
    """Validate and canonicalize a repo-relative path fail-closed.

    Rejects empty strings, control characters, backslashes, absolute paths,
    trailing slashes, drive prefixes, and any `..` traversal segment.
    """
    if not isinstance(raw, str) or not raw or not raw.strip():
        raise PathValidationError("malformed_path", "empty path is not allowed")
    if _has_control_chars(raw):
        raise PathValidationError("malformed_path", f"path {raw!r} contains control characters")
    if "\\" in raw:
        raise PathValidationError("malformed_path", f"path {raw!r} contains backslash separator")
    if raw.startswith("/"):
        raise PathValidationError("malformed_path", f"absolute path {raw!r} is not allowed")
    if raw.endswith("/"):
        raise PathValidationError("malformed_path", f"path {raw!r} must not end with '/'")
    if _has_windows_drive(raw):
        raise PathValidationError("malformed_path", f"drive-prefixed path {raw!r} is not allowed")
    for seg in raw.split("/"):
        if seg == "..":
            raise PathValidationError("path_traversal", f"path {raw!r} contains '..' traversal segment")
    clean = posixpath.normpath(raw)
    if clean in ("", ".", "..") or clean.startswith("../") or clean.startswith("/"):
        raise PathValidationError("path_traversal", f"path {raw!r} resolves outside repository ({clean!r})")
    return clean


def validate_glob(pattern: str) -> None:
    """Validate a protected_paths glob pattern fail-closed."""
    if not isinstance(pattern, str) or not pattern or pattern.strip() != pattern:
        raise WorkClassPolicyError("glob pattern must be non-empty without leading or trailing whitespace")
    if _has_control_chars(pattern):
        raise WorkClassPolicyError(f"glob pattern {pattern!r} contains control characters")
    if "\\" in pattern:
        raise WorkClassPolicyError(f"glob pattern {pattern!r} must use '/' separators, not '\\'")
    if pattern.startswith("/") or pattern.endswith("/"):
        raise WorkClassPolicyError(f"glob pattern {pattern!r} must be relative without leading or trailing '/'")
    if _has_windows_drive(pattern):
        raise WorkClassPolicyError(f"glob pattern {pattern!r} must not include a drive prefix")
    for seg in pattern.split("/"):
        if seg == "":
            raise WorkClassPolicyError(f"glob pattern {pattern!r} contains empty segment '//'")
        if seg in (".", ".."):
            raise WorkClassPolicyError(f"glob pattern {pattern!r} must not contain {seg!r} segment")
        if "**" in seg and seg != "**":
            raise WorkClassPolicyError(f"glob segment {seg!r}: '**' must be a standalone path segment")
        if "[" in seg and "]" not in seg:
            raise WorkClassPolicyError(f"glob segment {seg!r}: unclosed character class")


def _match_canonical_glob(pattern: str, canonical_path: str) -> bool:
    pat_segs = pattern.split("/")
    path_segs = canonical_path.split("/")
    p_len = len(pat_segs)
    n_len = len(path_segs)

    prev = [False] * (n_len + 1)
    curr = [False] * (n_len + 1)
    prev[0] = True

    for i in range(1, p_len + 1):
        curr = [False] * (n_len + 1)
        pat = pat_segs[i - 1]
        if pat == "**":
            curr[0] = prev[0]
            for j in range(1, n_len + 1):
                curr[j] = prev[j] or curr[j - 1]
        else:
            for j in range(1, n_len + 1):
                if prev[j - 1] and fnmatch.fnmatchcase(path_segs[j - 1], pat):
                    curr[j] = True
        prev = curr
    return prev[n_len]


def match_glob(pattern: str, raw_path: str) -> bool:
    validate_glob(pattern)
    clean = canonicalize_path(raw_path)
    return _match_canonical_glob(pattern, clean)


def parse_go_duration(raw: Any) -> float:
    """Parse a Go duration string such as '30m', '1h30m', or '45s' into seconds."""
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        if math.isnan(raw) or math.isinf(raw) or raw <= 0:
            raise WorkClassPolicyError(f"duration must be positive: {raw!r}")
        return float(raw)
    if not isinstance(raw, str) or not raw.strip():
        raise WorkClassPolicyError(f"duration must be a non-empty Go duration string: {raw!r}")
    text = raw.strip()
    pos = 0
    total = 0.0
    for match in _DURATION_TOKEN_RE.finditer(text):
        if match.start() != pos:
            raise WorkClassPolicyError(f"invalid duration {raw!r}")
        total += float(match.group(1)) * _DURATION_UNITS[match.group(2)]
        pos = match.end()
    if pos != len(text) or total <= 0:
        raise WorkClassPolicyError(f"invalid duration {raw!r}")
    return total


# ---------------------------------------------------------------------------
# WorkClass Catalog & fail-closed Policy Engine
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WorkClassBudget:
    max_usd: float
    max_wall_clock_seconds: float
    max_retries: int
    max_open_prs: int
    max_spawn_depth: int
    concurrency: int


@dataclass(frozen=True)
class WorkClassScope:
    repos: tuple[str, ...]
    protected_paths: tuple[str, ...]


@dataclass(frozen=True)
class WorkClassGates:
    pre_execute: str
    ship: str


@dataclass(frozen=True)
class WorkClassDef:
    id: str
    description: str
    deliverable_adapter: str
    triggers: tuple[str, ...]
    gates: WorkClassGates
    scope: WorkClassScope
    budget: WorkClassBudget


def _append_unique(base: list[str], extra: list[str] | tuple[str, ...]) -> list[str]:
    out = list(base)
    seen = set(out)
    for item in extra:
        if item not in seen:
            out.append(item)
            seen.add(item)
    return out


def _compile_workclass(wc_id: str, doc: dict[str, Any], global_protected: list[str]) -> WorkClassDef:
    if not _SLUG_RE.fullmatch(wc_id):
        raise WorkClassPolicyError(f"invalid workclass id {wc_id!r}")
    declared_id = doc.get("id")
    if declared_id is not None and str(declared_id) != wc_id:
        raise WorkClassPolicyError(f"workclass {wc_id!r} declares mismatched id {declared_id!r}")
    adapter = str(doc.get("deliverable_adapter") or "engineering").strip()
    if not adapter:
        raise WorkClassPolicyError(f"workclass {wc_id!r}: deliverable_adapter is required")
    triggers = tuple(str(t).strip() for t in (doc.get("triggers") or []) if str(t).strip())
    gates_raw = doc.get("gates") or {}
    if not isinstance(gates_raw, dict):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: gates must be an object")
    pre_execute = str(gates_raw.get("pre_execute") or "auto").strip()
    ship = str(gates_raw.get("ship") or "pr_review").strip()
    if wc_id == PRESET_ARCH_BOUNDARY:
        if pre_execute not in ("signed_approval", "deny"):
            raise WorkClassPolicyError(
                f"workclass {wc_id!r}: hard invariant violation: pre_execute gate {pre_execute!r} weakens mandatory signed_approval"
            )
        if ship not in ("signed_approval", "deny"):
            raise WorkClassPolicyError(
                f"workclass {wc_id!r}: hard invariant violation: ship gate {ship!r} weakens mandatory signed_approval"
            )

    scope_raw = doc.get("scope") or {}
    if not isinstance(scope_raw, dict):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: scope must be an object")
    repos_raw = scope_raw.get("repos") or []
    if not isinstance(repos_raw, list):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: scope.repos must be a list")
    repos = tuple(str(r).strip() for r in repos_raw if str(r).strip())

    prot_raw = scope_raw.get("protected_paths")
    if prot_raw is None:
        prot_list = list(MANDATORY_PROTECTED_PATHS)
    else:
        if not isinstance(prot_raw, list):
            raise WorkClassPolicyError(f"workclass {wc_id!r}: scope.protected_paths must be a list")
        prot_list = [str(p) for p in prot_raw]

    add_prot = scope_raw.get("add_protected_paths") or []
    if not isinstance(add_prot, list):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: scope.add_protected_paths must be a list")
    prot_list = _append_unique(prot_list, [str(p) for p in add_prot])

    rem_prot = scope_raw.get("remove_protected_paths") or []
    if not isinstance(rem_prot, list):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: scope.remove_protected_paths must be a list")
    mandatory_set = set(MANDATORY_PROTECTED_PATHS)
    for rem in rem_prot:
        if str(rem) in mandatory_set:
            raise WorkClassPolicyError(
                f"workclass {wc_id!r}: cannot remove mandatory protected path {rem!r}"
            )
    rem_set = {str(r) for r in rem_prot}
    prot_list = [p for p in prot_list if p not in rem_set]

    # Enforce hard-invariant mandatory protected paths & global overlay protected_paths.
    for mp in MANDATORY_PROTECTED_PATHS:
        if mp not in prot_list:
            raise WorkClassPolicyError(
                f"workclass {wc_id!r}: hard invariant violation: mandatory protected_paths pattern {mp!r} is missing"
            )
    prot_list = _append_unique(prot_list, global_protected)
    for pat in prot_list:
        validate_glob(pat)

    budget_raw = doc.get("budget") or {}
    if not isinstance(budget_raw, dict):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: budget must be an object")
    raw_max_usd = budget_raw.get("max_usd", 0)
    if isinstance(raw_max_usd, bool):
        raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.max_usd must be a number")
    try:
        max_usd = float(raw_max_usd)
    except (TypeError, ValueError) as exc:
        raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.max_usd must be a number") from exc
    if math.isnan(max_usd) or math.isinf(max_usd) or max_usd <= 0:
        raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.max_usd must be > 0")
    max_wall_clock = parse_go_duration(budget_raw.get("max_wall_clock", "30m"))

    def _budget_int(key: str) -> int:
        raw_val = budget_raw.get(key, 0)
        if isinstance(raw_val, bool):
            raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.{key} must be an integer")
        try:
            val = int(raw_val)
        except (TypeError, ValueError) as exc:
            raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.{key} must be an integer") from exc
        if val <= 0:
            raise WorkClassPolicyError(f"workclass {wc_id!r}: budget.{key} must be > 0")
        return val

    max_retries = _budget_int("max_retries")
    max_open_prs = _budget_int("max_open_prs")
    max_spawn_depth = _budget_int("max_spawn_depth")
    concurrency = _budget_int("concurrency")

    return WorkClassDef(
        id=wc_id,
        description=str(doc.get("description") or "").strip(),
        deliverable_adapter=adapter,
        triggers=triggers,
        gates=WorkClassGates(pre_execute=pre_execute, ship=ship),
        scope=WorkClassScope(repos=repos, protected_paths=tuple(prot_list)),
        budget=WorkClassBudget(
            max_usd=max_usd,
            max_wall_clock_seconds=max_wall_clock,
            max_retries=max_retries,
            max_open_prs=max_open_prs,
            max_spawn_depth=max_spawn_depth,
            concurrency=concurrency,
        ),
    )


def _merge_workclass_patch(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(base)
    for key in ("id", "description", "deliverable_adapter", "triggers", "lifecycle", "verification_bar", "escalation"):
        if key in patch and patch[key] is not None:
            merged[key] = copy.deepcopy(patch[key])
    for nested_key in ("gates", "scope", "budget"):
        if nested_key in patch and patch[nested_key] is not None:
            if not isinstance(patch[nested_key], dict):
                raise WorkClassPolicyError(f"{nested_key} patch must be a JSON object")
            target = dict(merged.get(nested_key) or {})
            for k, v in patch[nested_key].items():
                if v is not None:
                    target[k] = copy.deepcopy(v)
            merged[nested_key] = target
    return merged


class WorkClassCatalog:
    """Validated immutable WorkClass catalog supporting deployment overlays."""

    def __init__(self, classes: dict[str, WorkClassDef], *, version: str = "v1", node: str = ""):
        self.version = version
        self.node = node
        self._classes = dict(classes)

    def get(self, workclass_id: str) -> WorkClassDef | None:
        return self._classes.get(workclass_id.strip())

    def ids(self) -> list[str]:
        return sorted(self._classes)

    @classmethod
    def default_presets(cls) -> "WorkClassCatalog":
        classes = {
            wc_id: _compile_workclass(wc_id, copy.deepcopy(doc), [])
            for wc_id, doc in _DEFAULT_PRESETS.items()
        }
        return cls(classes, version="v1")

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, merge_presets: bool = True) -> "WorkClassCatalog":
        if not isinstance(raw, dict):
            raise WorkClassPolicyError("workclasses.json root must be a JSON object")
        version = str(raw.get("version") or "v1").strip()
        if version != "v1":
            raise WorkClassPolicyError(f"unsupported workclasses version {version!r} (want 'v1')")
        node = str(raw.get("node") or "").strip()
        if node and not _SLUG_RE.fullmatch(node):
            raise WorkClassPolicyError(f"invalid node identifier {node!r}")
        global_prot_raw = raw.get("protected_paths") or []
        if not isinstance(global_prot_raw, list):
            raise WorkClassPolicyError("top-level protected_paths must be a list")
        global_prot = [str(p) for p in global_prot_raw]
        for pat in global_prot:
            validate_glob(pat)

        base_docs: dict[str, dict[str, Any]] = copy.deepcopy(_DEFAULT_PRESETS) if merge_presets else {}
        overlay_classes = raw.get("workclasses")
        if overlay_classes is not None:
            if not isinstance(overlay_classes, dict):
                raise WorkClassPolicyError("workclasses must be a JSON object")
            for wc_id, patch in overlay_classes.items():
                if not isinstance(patch, dict):
                    raise WorkClassPolicyError(f"workclass {wc_id!r} must be a JSON object")
                if wc_id in base_docs:
                    base_docs[wc_id] = _merge_workclass_patch(base_docs[wc_id], patch)
                else:
                    base_docs[wc_id] = copy.deepcopy(patch)

        compiled = {
            wc_id: _compile_workclass(wc_id, doc, global_prot)
            for wc_id, doc in sorted(base_docs.items())
        }
        return cls(compiled, version=version, node=node)

    @classmethod
    def from_file(cls, path: Path | str, *, merge_presets: bool = True) -> "WorkClassCatalog":
        file_path = Path(path)
        try:
            text = file_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise WorkClassPolicyError(f"cannot read workclasses file {file_path}: {exc}") from exc
        if len(text.encode("utf-8")) > 1 << 20:
            raise WorkClassPolicyError(f"workclasses file {file_path} exceeds 1 MiB")
        try:
            parsed = json.loads(text)
        except ValueError as exc:
            raise WorkClassPolicyError(f"invalid JSON in {file_path}: {exc}") from exc
        return cls.from_dict(parsed, merge_presets=merge_presets)


def _repo_allowed(repo: str, allowed: tuple[str, ...]) -> bool:
    if not allowed:
        return True
    if "*" in allowed:
        return True
    return bool(repo) and repo in allowed


# ---------------------------------------------------------------------------
# Deterministic Capability Routing
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CapabilityRouting:
    """Deterministic worker-label placement computed for a remote task."""

    deploy_env: str
    runtime_class: str  # "smolvm" or "gvisor_or_smolvm"
    backend: str  # hard backend ("smolvm" when nested/kvm, else "" or explicit pin)
    preferred_backend: str  # "smolvm" or "k8s-sandbox"
    allowed_backends: tuple[str, ...]
    excluded_backends: tuple[str, ...]
    nested: bool
    requires_kvm: bool
    desired_worker_labels: dict[str, dict[str, Any]]
    labels: dict[str, str]
    step_requirements: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "deploy_env": self.deploy_env,
            "runtime_class": self.runtime_class,
            "backend": self.backend,
            "preferred_backend": self.preferred_backend,
            "allowed_backends": list(self.allowed_backends),
            "excluded_backends": list(self.excluded_backends),
            "nested": self.nested,
            "requires_kvm": self.requires_kvm,
            "desired_worker_labels": self.desired_worker_labels,
            "labels": self.labels,
            "step_requirements": self.step_requirements,
        }


def compute_capability_routing(
    *,
    deploy_env: str,
    nested: bool = False,
    requires_kvm: bool = False,
    backend: str = "",
    gpu: str = "",
    os_name: str = "",
    arch: str = "",
    min_cpu: int | None = None,
    min_mem_gib: int | None = None,
    min_disk_gib: int | None = None,
    preferred_worker_id: str = "",
) -> CapabilityRouting:
    """Deterministically route nested/KVM vs lightweight remote tasks to Hatchet worker labels.

    - ``nested=True`` or ``requires_kvm=True``: strictly targets ``smolvm``
      workers (``backend=smolvm``, ``kvm=true``, plus ``nested=true`` when
      nested), explicitly excluding ``k8s-sandbox`` and ``gvisor``.
    - Lightweight (``nested=False`` and ``requires_kvm=False``): targets
      ``k8s-sandbox`` (``gVisor``) with soft affinity preference and allows
      ``smolvm`` fallback (unless caller pins an explicit backend).
    """
    clean_env = (deploy_env or "").strip() or "prod"
    clean_backend = (backend or "").strip().lower()
    if clean_backend and clean_backend not in KNOWN_BACKENDS:
        raise RemoteTaskError(
            400,
            "invalid_backend",
            f"backend {clean_backend!r} must be one of {', '.join(KNOWN_BACKENDS)}",
        )

    needs_smolvm = bool(nested or requires_kvm)
    if needs_smolvm and clean_backend in (BACKEND_K8S_SANDBOX, BACKEND_GVISOR):
        raise RemoteTaskError(
            403,
            "incompatible_capability_routing",
            f"nested/KVM tasks cannot target {clean_backend!r}; smolvm with KVM is required",
        )

    desired: dict[str, dict[str, Any]] = {
        "deploy_env": {"value": clean_env, "required": True, "comparator": "EQUAL"},
        "pressure_gate_open": {"value": "true", "required": True, "comparator": "EQUAL"},
    }
    flat_labels: dict[str, str] = {
        "deploy_env": clean_env,
        "pressure_gate_open": "true",
    }
    step_req: dict[str, Any] = {
        "deploy_env": clean_env,
        "nested": bool(nested),
    }

    if needs_smolvm:
        runtime_class = "smolvm"
        hard_backend = BACKEND_SMOLVM
        preferred_backend = BACKEND_SMOLVM
        allowed_backends = (BACKEND_SMOLVM,)
        excluded_backends = (BACKEND_K8S_SANDBOX, BACKEND_GVISOR)

        desired["backend"] = {"value": BACKEND_SMOLVM, "required": True, "comparator": "EQUAL"}
        desired["kvm"] = {"value": "true", "required": True, "comparator": "EQUAL"}
        flat_labels["backend"] = BACKEND_SMOLVM
        flat_labels["kvm"] = "true"
        if nested:
            desired["nested"] = {"value": "true", "required": True, "comparator": "EQUAL"}
            flat_labels["nested"] = "true"
        step_req["backend"] = BACKEND_SMOLVM
        step_req["required_labels"] = dict(flat_labels)
    else:
        runtime_class = "gvisor_or_smolvm"
        if clean_backend:
            hard_backend = clean_backend
            preferred_backend = clean_backend
            allowed_backends = (clean_backend,)
            excluded_backends = tuple(b for b in KNOWN_BACKENDS if b != clean_backend)
            desired["backend"] = {"value": clean_backend, "required": True, "comparator": "EQUAL"}
            flat_labels["backend"] = clean_backend
            step_req["backend"] = clean_backend
        else:
            hard_backend = ""
            preferred_backend = BACKEND_K8S_SANDBOX
            allowed_backends = (BACKEND_K8S_SANDBOX, BACKEND_GVISOR, BACKEND_SMOLVM)
            excluded_backends = ()
            desired["backend"] = {
                "value": BACKEND_K8S_SANDBOX,
                "required": False,
                "weight": 100,
                "comparator": "EQUAL",
            }
            desired["nested"] = {
                "value": "false",
                "required": False,
                "weight": 50,
                "comparator": "EQUAL",
            }
            flat_labels["preferred_backend"] = BACKEND_K8S_SANDBOX
            flat_labels["nested"] = "false"

    if gpu.strip():
        desired["gpu"] = {"value": gpu.strip(), "required": True, "comparator": "EQUAL"}
        flat_labels["gpu"] = gpu.strip()
        step_req["gpu"] = gpu.strip()
    if os_name.strip():
        desired["os"] = {"value": os_name.strip(), "required": True, "comparator": "EQUAL"}
        flat_labels["os"] = os_name.strip()
        step_req["os"] = os_name.strip()
    if arch.strip():
        desired["arch"] = {"value": arch.strip(), "required": True, "comparator": "EQUAL"}
        flat_labels["arch"] = arch.strip()
        step_req["arch"] = arch.strip()
    if min_cpu is not None:
        if min_cpu < 0:
            raise RemoteTaskError(400, "invalid_request", "min_cpu must be >= 0")
        if min_cpu > 0:
            desired["cpu"] = {"value": int(min_cpu), "required": True, "comparator": "GREATER_THAN_OR_EQUAL"}
            step_req["min_cpu"] = int(min_cpu)
    if min_mem_gib is not None:
        if min_mem_gib < 0:
            raise RemoteTaskError(400, "invalid_request", "min_mem_gib must be >= 0")
        if min_mem_gib > 0:
            desired["mem_gib"] = {"value": int(min_mem_gib), "required": True, "comparator": "GREATER_THAN_OR_EQUAL"}
            step_req["min_mem_gib"] = int(min_mem_gib)
    if min_disk_gib is not None:
        if min_disk_gib < 0:
            raise RemoteTaskError(400, "invalid_request", "min_disk_gib must be >= 0")
        if min_disk_gib > 0:
            desired["disk_gib"] = {"value": int(min_disk_gib), "required": True, "comparator": "GREATER_THAN_OR_EQUAL"}
            step_req["min_disk_gib"] = int(min_disk_gib)
    if preferred_worker_id.strip():
        desired["worker_id"] = {
            "value": preferred_worker_id.strip(),
            "required": False,
            "weight": 80,
            "comparator": "EQUAL",
        }
        step_req["preferred_worker_id"] = preferred_worker_id.strip()

    return CapabilityRouting(
        deploy_env=clean_env,
        runtime_class=runtime_class,
        backend=hard_backend,
        preferred_backend=preferred_backend,
        allowed_backends=allowed_backends,
        excluded_backends=excluded_backends,
        nested=bool(nested),
        requires_kvm=bool(requires_kvm),
        desired_worker_labels=desired,
        labels=flat_labels,
        step_requirements=step_req,
    )


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _read_secret(env: dict[str, str], var: str, *fallbacks: str) -> str:
    for name in (var, *fallbacks):
        val = env.get(name, "").strip()
        if val:
            return val
        path_raw = env.get(f"{name}_FILE", "").strip()
        if path_raw:
            try:
                content = Path(path_raw).expanduser().read_text(encoding="utf-8").strip()
            except OSError as exc:
                raise WorkClassPolicyError(f"cannot read secret file {name}_FILE ({path_raw}): {exc}") from exc
            if content:
                return content
    return ""


@dataclass(frozen=True)
class RemoteMCPConfig:
    """Configuration for the remote subagent MCP server and API."""

    hatchet_url: str = ""
    hatchet_tenant: str = ""
    hatchet_token: str = field(default="", repr=False)
    control_plane_mcp_url: str = ""
    control_plane_mcp_token: str = field(default="", repr=False)
    control_plane_worker_identity: str = "workbench-remote-mcp"
    workclasses_path: str = ""
    acp_broker_url: str = ""
    acp_broker_token: str = field(default="", repr=False)
    acp_transcript_url: str = ""
    acp_transcript_token: str = field(default="", repr=False)
    deploy_env: str = "prod"
    otlp_endpoint: str = ""
    otlp_token: str = field(default="", repr=False)
    operator_token: str = field(default="", repr=False)
    request_timeout: float = 15.0

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "RemoteMCPConfig":
        e = dict(os.environ if env is None else env)
        return cls(
            hatchet_url=(e.get("WORKBENCH_HATCHET_URL") or e.get("HATCHET_URL") or "").strip().rstrip("/"),
            hatchet_tenant=(e.get("WORKBENCH_HATCHET_TENANT") or e.get("HATCHET_TENANT") or "").strip(),
            hatchet_token=_read_secret(e, "WORKBENCH_HATCHET_TOKEN", "HATCHET_TOKEN"),
            control_plane_mcp_url=(e.get("WORKBENCH_CONTROL_PLANE_MCP_URL") or "").strip().rstrip("/"),
            control_plane_mcp_token=_read_secret(e, "WORKBENCH_CONTROL_PLANE_MCP_TOKEN", "WORKBENCH_SORTIE_TOKEN"),
            control_plane_worker_identity=(
                e.get("WORKBENCH_CONTROL_PLANE_WORKER_IDENTITY") or "workbench-remote-mcp"
            ).strip(),
            workclasses_path=(e.get("WORKBENCH_WORKCLASSES_PATH") or e.get("WORKCLASSES_PATH") or "").strip(),
            acp_broker_url=(e.get("WORKBENCH_ACP_BROKER_URL") or "").strip().rstrip("/"),
            acp_broker_token=_read_secret(e, "WORKBENCH_ACP_BROKER_TOKEN"),
            acp_transcript_url=(e.get("WORKBENCH_ACP_TRANSCRIPT_URL") or "").strip().rstrip("/"),
            acp_transcript_token=_read_secret(e, "WORKBENCH_ACP_TRANSCRIPT_TOKEN", "WORKBENCH_ACP_BROKER_TOKEN"),
            deploy_env=(e.get("WORKBENCH_DEPLOY_ENV") or e.get("DEPLOY_ENV") or "prod").strip(),
            otlp_endpoint=(
                e.get("WORKBENCH_OTLP_ENDPOINT") or e.get("OTEL_EXPORTER_OTLP_ENDPOINT") or ""
            ).strip().rstrip("/"),
            otlp_token=_read_secret(e, "WORKBENCH_OTLP_TOKEN", "WORKBENCH_OPENOBSERVE_TOKEN"),
            operator_token=_read_secret(e, "WORKBENCH_OPERATOR_TOKEN"),
        )


# ---------------------------------------------------------------------------
# Hatchet v1 REST Client & Optional Control-Plane spawn_workstream Client
# ---------------------------------------------------------------------------


def _first_string_field(data: dict[str, Any], *paths: str) -> str:
    for path in paths:
        cur: Any = data
        ok = True
        for seg in path.split("."):
            if not isinstance(cur, dict) or seg not in cur:
                ok = False
                break
            cur = cur[seg]
        if ok and isinstance(cur, str) and cur.strip():
            return cur.strip()
    return ""


def normalize_hatchet_status(raw: str | None) -> str:
    """Map Hatchet v1 workflow run states into ExecutionStore WORKSTREAM_STATUSES."""
    val = (raw or "").strip().lower()
    if val in ("queued", "pending", "scheduled", "created"):
        return "queued"
    if val in ("running", "in_progress", "started", "active"):
        return "running"
    if val in ("waiting", "waiting_hitl", "paused", "suspended"):
        return "waiting_hitl"
    if val in ("completed", "succeeded", "success", "done"):
        return "completed"
    if val in ("failed", "error", "errored", "timed_out", "timeout"):
        return "failed"
    if val in ("cancelled", "canceled", "aborted", "terminated"):
        return "cancelled"
    return "queued"


def _validate_tenant(tenant: str) -> str:
    clean = (tenant or "").strip()
    if not clean or ".." in clean or any(ch in clean for ch in "/\\?#% \t\r\n"):
        raise RemoteTaskError(503, "hatchet_misconfigured", f"invalid Hatchet tenant {tenant!r}")
    return clean


class HatchetClient:
    """Async Hatchet v1 workflow trigger / status / cancel REST client."""

    def __init__(
        self,
        base_url: str,
        tenant: str,
        token: str,
        *,
        redactor: SecretRedactor,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 15.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.tenant = tenant.strip()
        self.token = token.strip()
        self.redactor = redactor
        self._transport = transport
        self._timeout = timeout
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(transport=self._transport, timeout=self._timeout)
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    def _headers(self, trace: TraceContext, workstream_id: str) -> dict[str, str]:
        child = trace.child()
        hdrs = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "traceparent": child.traceparent,
            "X-Workstream-Id": workstream_id,
            "X-Correlation-Id": child.correlation_id,
        }
        if self.token:
            hdrs["Authorization"] = f"Bearer {self.token}"
        return hdrs

    async def trigger_workflow(
        self,
        *,
        workflow_name: str,
        workflow_input: dict[str, Any],
        additional_metadata: dict[str, str],
        desired_worker_labels: dict[str, dict[str, Any]],
        trace: TraceContext,
        workstream_id: str,
    ) -> dict[str, Any]:
        tenant = _validate_tenant(self.tenant)
        wf = workflow_name.strip() or "engineering"
        url = f"{self.base_url}/api/v1/tenants/{quote(tenant, safe='')}/workflows/{quote(wf, safe='')}/trigger"
        payload = {
            "input": workflow_input,
            "additionalMetadata": additional_metadata,
            "desiredWorkerLabels": desired_worker_labels,
        }
        try:
            resp = await self._client().post(url, json=payload, headers=self._headers(trace, workstream_id))
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "hatchet_unreachable",
                self.redactor.scrub(f"hatchet trigger request failed: {exc}"),
            ) from exc
        if resp.status_code < 200 or resp.status_code >= 300:
            snippet = self.redactor.scrub(resp.text.strip())[:256]
            raise RemoteTaskError(
                502,
                "hatchet_submit_failed",
                f"hatchet API returned HTTP {resp.status_code}: {snippet}",
            )
        try:
            body = resp.json() if resp.content else {}
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        run_id = _first_string_field(body, "metadata.id", "workflowRunId", "workflow_run_id", "run_id", "id")
        raw_status = _first_string_field(body, "status", "state") or "QUEUED"
        return {
            "workflow_run_id": run_id,
            "workflow_name": wf,
            "hatchet_status": raw_status,
            "status": normalize_hatchet_status(raw_status),
            "raw": self.redactor.scrub_value(body),
        }

    async def get_run_status(
        self,
        workflow_run_id: str,
        *,
        trace: TraceContext,
        workstream_id: str,
    ) -> dict[str, Any]:
        tenant = _validate_tenant(self.tenant)
        run_id = workflow_run_id.strip()
        if not run_id:
            raise RemoteTaskError(400, "missing_workflow_run_id", "workflow_run_id is empty")
        url = f"{self.base_url}/api/v1/tenants/{quote(tenant, safe='')}/workflow-runs/{quote(run_id, safe='')}"
        try:
            resp = await self._client().get(url, headers=self._headers(trace, workstream_id))
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "hatchet_unreachable",
                self.redactor.scrub(f"hatchet status request failed: {exc}"),
            ) from exc
        if resp.status_code == 404:
            raise RemoteTaskError(404, "hatchet_run_not_found", f"hatchet run {run_id!r} was not found")
        if resp.status_code < 200 or resp.status_code >= 300:
            snippet = self.redactor.scrub(resp.text.strip())[:256]
            raise RemoteTaskError(
                502,
                "hatchet_status_failed",
                f"hatchet status API returned HTTP {resp.status_code}: {snippet}",
            )
        try:
            body = resp.json() if resp.content else {}
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        raw_status = _first_string_field(body, "status", "state", "run.status") or "RUNNING"
        return {
            "workflow_run_id": run_id,
            "hatchet_status": raw_status,
            "status": normalize_hatchet_status(raw_status),
            "worker_host": _first_string_field(body, "worker_host", "workerHost", "workerId", "worker.id"),
            "session_id": _first_string_field(body, "session_id", "sessionId", "metadata.session_id"),
            "broker_url": _first_string_field(body, "broker_url", "brokerUrl", "broker.http_url"),
            "branch": _first_string_field(body, "branch", "output.branch"),
            "pr_ref": _first_string_field(body, "pr_ref", "prRef", "output.pr_ref"),
            "output": self.redactor.scrub_value(body.get("output")),
            "error": self.redactor.scrub(_first_string_field(body, "error", "errorMessage")),
            "raw": self.redactor.scrub_value(body),
        }

    async def cancel_run(
        self,
        workflow_run_id: str,
        *,
        trace: TraceContext,
        workstream_id: str,
        reason: str = "",
    ) -> dict[str, Any]:
        tenant = _validate_tenant(self.tenant)
        run_id = workflow_run_id.strip()
        if not run_id:
            raise RemoteTaskError(400, "missing_workflow_run_id", "workflow_run_id is empty")
        headers = self._headers(trace, workstream_id)
        batch_url = f"{self.base_url}/api/v1/tenants/{quote(tenant, safe='')}/workflow-runs/cancel"
        payload: dict[str, Any] = {"workflowRunIds": [run_id]}
        if reason:
            payload["reason"] = reason
        try:
            resp = await self._client().post(batch_url, json=payload, headers=headers)
            if resp.status_code in (404, 405):
                single_url = (
                    f"{self.base_url}/api/v1/tenants/{quote(tenant, safe='')}"
                    f"/workflow-runs/{quote(run_id, safe='')}/cancel"
                )
                resp = await self._client().post(single_url, json={"reason": reason} if reason else {}, headers=headers)
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "hatchet_unreachable",
                self.redactor.scrub(f"hatchet cancel request failed: {exc}"),
            ) from exc
        if resp.status_code < 200 or resp.status_code >= 300:
            snippet = self.redactor.scrub(resp.text.strip())[:256]
            raise RemoteTaskError(
                502,
                "hatchet_cancel_failed",
                f"hatchet cancel API returned HTTP {resp.status_code}: {snippet}",
            )
        try:
            body = resp.json() if resp.content else {}
        except ValueError:
            body = {}
        return {"cancelled": True, "workflow_run_id": run_id, "raw": self.redactor.scrub_value(body)}


class ControlPlaneSpawnClient:
    """Optional control-plane MCP `spawn_workstream` client."""

    def __init__(
        self,
        mcp_url: str,
        token: str,
        *,
        worker_identity: str = "workbench-remote-mcp",
        redactor: SecretRedactor,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 15.0,
    ):
        self.mcp_url = mcp_url.rstrip("/")
        self.token = token.strip()
        self.worker_identity = worker_identity.strip() or "workbench-remote-mcp"
        self.redactor = redactor
        self._transport = transport
        self._timeout = timeout
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(transport=self._transport, timeout=self._timeout)
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def spawn_workstream(
        self,
        arguments: dict[str, Any],
        *,
        trace: TraceContext,
        workstream_id: str,
    ) -> dict[str, Any]:
        child = trace.child()
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "X-Sortie-Worker-Identity": self.worker_identity,
            "traceparent": child.traceparent,
            "X-Workstream-Id": workstream_id,
            "X-Correlation-Id": child.correlation_id,
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        rpc_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "spawn_workstream", "arguments": arguments},
        }
        try:
            resp = await self._client().post(self.mcp_url, json=rpc_req, headers=headers)
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "control_plane_unreachable",
                self.redactor.scrub(f"control-plane spawn_workstream failed: {exc}"),
            ) from exc
        try:
            body = resp.json() if resp.content else {}
        except ValueError:
            body = {}
        if resp.status_code in (401, 403):
            msg = self.redactor.scrub(
                str((body.get("error") or {}).get("message") or resp.text.strip()[:200] or "spawn refused")
            )
            raise RemoteTaskError(resp.status_code, "control_plane_denied", msg)
        if resp.status_code < 200 or resp.status_code >= 300 or "error" in body:
            err_msg = self.redactor.scrub(
                str((body.get("error") or {}).get("message") or resp.text.strip()[:200])
            )
            raise RemoteTaskError(
                502,
                "control_plane_spawn_failed",
                f"control-plane spawn_workstream failed (HTTP {resp.status_code}): {err_msg}",
            )
        result = body.get("result") or {}
        content = result.get("content") or []
        parsed: dict[str, Any] = {}
        if content and isinstance(content, list) and isinstance(content[0], dict):
            text = content[0].get("text") or ""
            try:
                maybe = json.loads(text)
                if isinstance(maybe, dict):
                    parsed = maybe
            except ValueError:
                parsed = {"text": text}
        return self.redactor.scrub_value(parsed)


# ---------------------------------------------------------------------------
# acp-broker Event & Transcript Tailer (with secret redaction)
# ---------------------------------------------------------------------------


def _parse_sse_lines(lines: list[str]) -> list[dict[str, Any]]:
    """Parse SSE text lines into structured event objects."""
    events: list[dict[str, Any]] = []
    event_id: str | None = None
    event_type = "message"
    data_lines: list[str] = []

    def flush() -> None:
        nonlocal event_id, event_type, data_lines
        if not data_lines and event_id is None:
            return
        raw_data = "\n".join(data_lines)
        parsed_data: Any = raw_data
        if raw_data:
            try:
                parsed_data = json.loads(raw_data)
            except ValueError:
                parsed_data = raw_data
        seq: int | None = None
        if event_id is not None and event_id.isdigit():
            seq = int(event_id)
        elif isinstance(parsed_data, dict) and isinstance(parsed_data.get("seq"), int):
            seq = parsed_data["seq"]
        entry: dict[str, Any] = {
            "event": event_type,
            "data": parsed_data,
        }
        if seq is not None:
            entry["seq"] = seq
        if event_id is not None:
            entry["id"] = event_id
        if isinstance(parsed_data, dict) and parsed_data.get("time"):
            entry["time"] = parsed_data["time"]
        events.append(entry)
        event_id = None
        event_type = "message"
        data_lines = []

    for line in lines:
        if line == "":
            flush()
            continue
        if line.startswith(":"):
            continue
        field_name, sep, value = line.partition(":")
        if not sep:
            continue
        if value.startswith(" "):
            value = value[1:]
        if field_name == "id":
            event_id = value
        elif field_name == "event":
            event_type = value or "message"
        elif field_name == "data":
            data_lines.append(value)
    flush()
    return events


class ACPBrokerEventClient:
    """Tails live SSE events or canonical transcripts from acp-broker with secret redaction."""

    def __init__(
        self,
        *,
        default_broker_url: str = "",
        broker_token: str = "",
        transcript_url: str = "",
        transcript_token: str = "",
        redactor: SecretRedactor,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 10.0,
    ):
        self.default_broker_url = default_broker_url.rstrip("/")
        self.broker_token = broker_token.strip()
        self.transcript_url = transcript_url.rstrip("/")
        self.transcript_token = (transcript_token or broker_token).strip()
        self.redactor = redactor
        self._transport = transport
        self._timeout = httpx.Timeout(timeout, read=timeout)
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
                follow_redirects=False,
            )
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    def _validate_url(self, raw_url: str) -> str:
        parsed = urlparse(raw_url.strip())
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise RemoteTaskError(400, "invalid_broker_url", f"invalid broker URL {raw_url!r}")
        if parsed.username is not None or parsed.password is not None:
            raise RemoteTaskError(400, "invalid_broker_url", "broker URL must not embed credentials")
        return raw_url.strip().rstrip("/")

    async def fetch_events(
        self,
        *,
        workstream_id: str,
        session_id: str = "",
        broker_url: str = "",
        since_seq: int | None = None,
        limit: int = 100,
        trace: TraceContext,
        send_auth: bool = True,
    ) -> tuple[str, list[dict[str, Any]], bool]:
        """Fetch redacted events from live acp-broker or canonical transcript store.

        Returns ``(source, events, has_more)``.
        """
        target_broker = (broker_url or self.default_broker_url).strip().rstrip("/")
        if target_broker:
            try:
                source, events, has_more = await self._fetch_from_broker(
                    broker_url=self._validate_url(target_broker),
                    workstream_id=workstream_id,
                    since_seq=since_seq,
                    limit=limit,
                    trace=trace,
                    send_auth=send_auth,
                )
                return source, events, has_more
            except RemoteTaskError:
                if not self.transcript_url:
                    raise

        if self.transcript_url:
            return await self._fetch_from_transcript_store(
                workstream_id=workstream_id,
                session_id=session_id,
                since_seq=since_seq,
                limit=limit,
                trace=trace,
            )

        return "buffered", [], False

    async def _fetch_from_broker(
        self,
        *,
        broker_url: str,
        workstream_id: str,
        since_seq: int | None,
        limit: int,
        trace: TraceContext,
        send_auth: bool = True,
    ) -> tuple[str, list[dict[str, Any]], bool]:
        child = trace.child()
        headers = {
            "Accept": "text/event-stream, application/json",
            "traceparent": child.traceparent,
            "X-Workstream-Id": workstream_id,
            "X-Correlation-Id": child.correlation_id,
        }
        if send_auth and self.broker_token:
            headers["Authorization"] = f"Bearer {self.broker_token}"
        if since_seq is not None and since_seq > 0:
            headers["Last-Event-ID"] = str(since_seq)
        url = f"{broker_url}/events"
        params: dict[str, Any] = {}
        if since_seq is not None:
            params["since_seq"] = since_seq
        if limit > 0:
            params["limit"] = limit

        collected: list[dict[str, Any]] = []
        has_more = False
        try:
            async with self._client().stream("GET", url, headers=headers, params=params) as resp:
                if resp.status_code < 200 or resp.status_code >= 300:
                    body = (await resp.aread()).decode("utf-8", errors="replace")
                    raise RemoteTaskError(
                        502,
                        "broker_error",
                        f"acp-broker returned HTTP {resp.status_code}: {self.redactor.scrub(body[:200])}",
                    )
                ctype = (resp.headers.get("content-type") or "").lower()
                if "application/json" in ctype:
                    raw_body = await resp.aread()
                    parsed = json.loads(raw_body.decode("utf-8", errors="replace") or "{}")
                    raw_events = parsed.get("events") if isinstance(parsed, dict) else parsed
                    if isinstance(raw_events, list):
                        for ev in raw_events:
                            if not isinstance(ev, dict):
                                continue
                            seq = ev.get("seq")
                            if since_seq is not None and isinstance(seq, int) and seq <= since_seq:
                                continue
                            collected.append(self.redactor.scrub_value(ev))
                else:
                    buf: list[str] = []
                    async for line in resp.aiter_lines():
                        buf.append(line)
                        if line == "":
                            batch = _parse_sse_lines(buf)
                            buf = []
                            for ev in batch:
                                seq = ev.get("seq")
                                if since_seq is not None and isinstance(seq, int) and seq <= since_seq:
                                    continue
                                collected.append(self.redactor.scrub_value(ev))
                            if len(collected) > limit:
                                has_more = True
                                collected = collected[:limit]
                                break
                    if buf and len(collected) < limit:
                        for ev in _parse_sse_lines(buf):
                            seq = ev.get("seq")
                            if since_seq is not None and isinstance(seq, int) and seq <= since_seq:
                                continue
                            collected.append(self.redactor.scrub_value(ev))
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "broker_unreachable",
                self.redactor.scrub(f"acp-broker unreachable: {exc}"),
            ) from exc

        if len(collected) > limit:
            has_more = True
            collected = collected[:limit]
        return "acp-broker", collected, has_more

    async def _fetch_from_transcript_store(
        self,
        *,
        workstream_id: str,
        session_id: str,
        since_seq: int | None,
        limit: int,
        trace: TraceContext,
    ) -> tuple[str, list[dict[str, Any]], bool]:
        child = trace.child()
        headers = {
            "Accept": "application/json",
            "traceparent": child.traceparent,
            "X-Workstream-Id": workstream_id,
            "X-Correlation-Id": child.correlation_id,
        }
        if self.transcript_token:
            headers["Authorization"] = f"Bearer {self.transcript_token}"

        ws_enc = quote(workstream_id, safe="")
        sid = session_id.strip()
        try:
            if not sid:
                list_url = f"{self.transcript_url}/v1/workstreams/{ws_enc}/sessions"
                r_list = await self._client().get(list_url, headers=headers)
                if r_list.status_code == 404:
                    return "transcript-store", [], False
                if r_list.status_code < 200 or r_list.status_code >= 300:
                    raise RemoteTaskError(
                        502,
                        "transcript_store_error",
                        f"transcript store returned HTTP {r_list.status_code}",
                    )
                sessions = (r_list.json() or {}).get("sessions") or []
                if not sessions:
                    return "transcript-store", [], False
                sid = str(sessions[-1].get("session_id") or sessions[-1].get("id") or "").strip()
                if not sid:
                    return "transcript-store", [], False

            sess_url = f"{self.transcript_url}/v1/workstreams/{ws_enc}/sessions/{quote(sid, safe='')}"
            r_sess = await self._client().get(sess_url, headers=headers)
            if r_sess.status_code == 404:
                return "transcript-store", [], False
            if r_sess.status_code < 200 or r_sess.status_code >= 300:
                raise RemoteTaskError(
                    502,
                    "transcript_store_error",
                    f"transcript store returned HTTP {r_sess.status_code}",
                )
            doc = r_sess.json() or {}
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "transcript_store_unreachable",
                self.redactor.scrub(f"transcript store unreachable: {exc}"),
            ) from exc

        raw_events = doc.get("events") if isinstance(doc, dict) else []
        out: list[dict[str, Any]] = []
        for idx, ev in enumerate(raw_events if isinstance(raw_events, list) else [], start=1):
            if not isinstance(ev, dict):
                continue
            seq = ev.get("seq") if isinstance(ev.get("seq"), int) else idx
            if since_seq is not None and seq <= since_seq:
                continue
            item = dict(ev)
            item.setdefault("seq", seq)
            out.append(self.redactor.scrub_value(item))
        has_more = len(out) > limit
        return "transcript-store", out[:limit], has_more

    async def stream_sse(
        self,
        *,
        workstream_id: str,
        broker_url: str = "",
        last_event_id: str | None = None,
        trace: TraceContext,
        send_auth: bool = True,
    ) -> AsyncIterator[bytes]:
        """Stream live SSE bytes from acp-broker with secret redaction applied per line."""
        target = (broker_url or self.default_broker_url).strip().rstrip("/")
        if not target:
            return
        url = f"{self._validate_url(target)}/events"
        child = trace.child()
        headers = {
            "Accept": "text/event-stream",
            "traceparent": child.traceparent,
            "X-Workstream-Id": workstream_id,
            "X-Correlation-Id": child.correlation_id,
        }
        if send_auth and self.broker_token:
            headers["Authorization"] = f"Bearer {self.broker_token}"
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        try:
            async with self._client().stream("GET", url, headers=headers) as resp:
                if resp.status_code != 200:
                    raise RemoteTaskError(
                        502,
                        "broker_error",
                        f"acp-broker returned HTTP {resp.status_code}",
                    )
                async for line in resp.aiter_lines():
                    scrubbed = self.redactor.scrub(line)
                    yield f"{scrubbed}\n".encode("utf-8")
        except httpx.HTTPError as exc:
            raise RemoteTaskError(
                502,
                "broker_unreachable",
                self.redactor.scrub(f"acp-broker unreachable: {exc}"),
            ) from exc


# ---------------------------------------------------------------------------
# OpenObserve OTLP/HTTP Trace Exporter (optional, non-blocking best-effort)
# ---------------------------------------------------------------------------


class OTLPTraceExporter:
    """Lightweight OTLP/HTTP JSON span exporter for OpenObserve trace correlation."""

    def __init__(
        self,
        endpoint: str,
        *,
        token: str = "",
        redactor: SecretRedactor,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 5.0,
    ):
        self.endpoint = endpoint.rstrip("/")
        self.token = token.strip()
        self.redactor = redactor
        self._transport = transport
        self._timeout = timeout
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(transport=self._transport, timeout=self._timeout)
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def emit_span(
        self,
        *,
        name: str,
        trace: TraceContext,
        start_time_ns: int,
        end_time_ns: int,
        attributes: dict[str, Any],
        status_ok: bool = True,
    ) -> bool:
        if not self.endpoint:
            return False
        url = self.endpoint if self.endpoint.endswith("/v1/traces") else f"{self.endpoint}/v1/traces"
        otlp_attrs = []
        for k, v in sorted(attributes.items()):
            if v is None or v == "":
                continue
            if isinstance(v, bool):
                val_obj: dict[str, Any] = {"boolValue": v}
            elif isinstance(v, int):
                val_obj = {"intValue": str(v)}
            elif isinstance(v, float):
                val_obj = {"doubleValue": v}
            else:
                val_obj = {"stringValue": self.redactor.scrub(str(v))}
            otlp_attrs.append({"key": k, "value": val_obj})
        span: dict[str, Any] = {
            "traceId": trace.trace_id,
            "spanId": trace.span_id,
            "name": name,
            "kind": 2,  # SPAN_KIND_SERVER
            "startTimeUnixNano": str(start_time_ns),
            "endTimeUnixNano": str(max(end_time_ns, start_time_ns + 1)),
            "attributes": otlp_attrs,
            "status": {"code": 1 if status_ok else 2},
        }
        if trace.parent_span_id:
            span["parentSpanId"] = trace.parent_span_id
        payload = {
            "resourceSpans": [
                {
                    "resource": {
                        "attributes": [
                            {"key": "service.name", "value": {"stringValue": MCP_SERVER_NAME}},
                        ]
                    },
                    "scopeSpans": [
                        {
                            "scope": {"name": "workbench.mcp_remote", "version": MCP_SERVER_VERSION},
                            "spans": [span],
                        }
                    ],
                }
            ]
        }
        headers = {
            "Content-Type": "application/json",
            "traceparent": trace.traceparent,
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            resp = await self._client().post(url, json=payload, headers=headers)
            return 200 <= resp.status_code < 300
        except httpx.HTTPError as exc:
            log.debug("OTLP trace export failed (best-effort): %s", self.redactor.scrub(str(exc)))
            return False


# ---------------------------------------------------------------------------
# Caller Context & Core Remote Subagent Service
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CallerContext:
    actor_id: str
    actor_name: str
    roles: tuple[str, ...] = ("planner",)
    auth_mode: str = "token"


SignedApprovalVerifier = Callable[[dict[str, Any], CallerContext], bool]


def _iso_now(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class RemoteSubagentService:
    """Policy-enforced, durable remote subagent orchestrator."""

    def __init__(
        self,
        *,
        execution_store: ExecutionStore,
        config: RemoteMCPConfig | None = None,
        catalog: WorkClassCatalog | None = None,
        catalog_error: str = "",
        hatchet: HatchetClient | None = None,
        control_plane: ControlPlaneSpawnClient | None = None,
        broker: ACPBrokerEventClient | None = None,
        otlp: OTLPTraceExporter | None = None,
        signed_approval_verifier: SignedApprovalVerifier | None = None,
        hatchet_transport: httpx.AsyncBaseTransport | None = None,
        broker_transport: httpx.AsyncBaseTransport | None = None,
        control_plane_transport: httpx.AsyncBaseTransport | None = None,
        otlp_transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.config = config or RemoteMCPConfig()
        self.store = execution_store
        self.clock = clock
        self._signed_approval_verifier = signed_approval_verifier

        self.redactor = SecretRedactor(
            self.config.hatchet_token,
            self.config.control_plane_mcp_token,
            self.config.acp_broker_token,
            self.config.acp_transcript_token,
            self.config.otlp_token,
            self.config.operator_token,
        )

        self.catalog_error = catalog_error
        if catalog is not None:
            self.catalog: WorkClassCatalog | None = catalog
        elif catalog_error:
            self.catalog = None
        elif self.config.workclasses_path:
            try:
                self.catalog = WorkClassCatalog.from_file(self.config.workclasses_path)
            except WorkClassPolicyError as exc:
                self.catalog = None
                self.catalog_error = str(exc)
        else:
            self.catalog = WorkClassCatalog.default_presets()

        if hatchet is not None:
            self.hatchet: HatchetClient | None = hatchet
            if hatchet.token:
                self.redactor.add(hatchet.token)
        elif self.config.hatchet_url and self.config.hatchet_tenant:
            self.hatchet = HatchetClient(
                self.config.hatchet_url,
                self.config.hatchet_tenant,
                self.config.hatchet_token,
                redactor=self.redactor,
                transport=hatchet_transport,
                timeout=self.config.request_timeout,
            )
        else:
            self.hatchet = None

        if control_plane is not None:
            self.control_plane: ControlPlaneSpawnClient | None = control_plane
            if control_plane.token:
                self.redactor.add(control_plane.token)
        elif self.config.control_plane_mcp_url:
            self.control_plane = ControlPlaneSpawnClient(
                self.config.control_plane_mcp_url,
                self.config.control_plane_mcp_token,
                worker_identity=self.config.control_plane_worker_identity,
                redactor=self.redactor,
                transport=control_plane_transport,
                timeout=self.config.request_timeout,
            )
        else:
            self.control_plane = None

        if broker is not None:
            self.broker = broker
            if broker.broker_token:
                self.redactor.add(broker.broker_token)
            if broker.transcript_token:
                self.redactor.add(broker.transcript_token)
        else:
            self.broker = ACPBrokerEventClient(
                default_broker_url=self.config.acp_broker_url,
                broker_token=self.config.acp_broker_token,
                transcript_url=self.config.acp_transcript_url,
                transcript_token=self.config.acp_transcript_token,
                redactor=self.redactor,
                transport=broker_transport,
                timeout=self.config.request_timeout,
            )

        if otlp is not None:
            self.otlp: OTLPTraceExporter | None = otlp
            if otlp.token:
                self.redactor.add(otlp.token)
        elif self.config.otlp_endpoint:
            self.otlp = OTLPTraceExporter(
                self.config.otlp_endpoint,
                token=self.config.otlp_token,
                redactor=self.redactor,
                transport=otlp_transport,
            )
        else:
            self.otlp = None

    async def aclose(self) -> None:
        if self.hatchet is not None:
            await self.hatchet.aclose()
        if self.control_plane is not None:
            await self.control_plane.aclose()
        if self.broker is not None:
            await self.broker.aclose()
        if self.otlp is not None:
            await self.otlp.aclose()

    # ------------------------------------------------------------------
    # Policy evaluation (fail-closed)
    # ------------------------------------------------------------------

    def _evaluate_policy(
        self,
        args: dict[str, Any],
        caller: CallerContext,
    ) -> tuple[WorkClassDef, list[str], bool]:
        if self.catalog is None:
            detail = f" ({self.catalog_error})" if self.catalog_error else ""
            raise RemoteTaskError(
                403,
                "policy_unavailable",
                f"workclasses.json policy catalog is not loaded; refusing dispatch fail-closed{detail}",
            )

        wc_id = str(args.get("workclass") or args.get("work_class") or "").strip()
        if not wc_id:
            raise RemoteTaskError(400, "invalid_request", "workclass is required")
        wc = self.catalog.get(wc_id)
        if wc is None:
            raise RemoteTaskError(403, "unknown_workclass", f"unknown workclass {wc_id!r}")

        if wc.gates.pre_execute == "deny":
            raise RemoteTaskError(
                403,
                "gate_denied",
                f"workclass {wc.id!r}: pre_execute gate is set to deny",
            )

        # Signed approval MUST be server-verified; never trust raw client booleans alone.
        signed_approved = False
        if self._signed_approval_verifier is not None:
            try:
                signed_approved = bool(self._signed_approval_verifier(args, caller))
            except Exception as exc:
                raise RemoteTaskError(
                    403,
                    "signed_approval_verification_failed",
                    self.redactor.scrub(f"signed approval verification failed fail-closed: {exc}"),
                ) from exc

        if wc.id == PRESET_ARCH_BOUNDARY and not signed_approved:
            raise RemoteTaskError(
                403,
                "signed_approval_required",
                f"workclass {PRESET_ARCH_BOUNDARY!r} requires server-verified signed human approval",
            )

        trigger = str(args.get("trigger") or "").strip()
        if trigger and wc.triggers and trigger not in wc.triggers:
            raise RemoteTaskError(
                403,
                "trigger_not_allowed",
                f"workclass {wc.id!r}: trigger {trigger!r} is not allowed (allowed: {', '.join(wc.triggers)})",
            )

        repo = str(args.get("repo") or args.get("repository") or "").strip()
        if wc.scope.repos and not _repo_allowed(repo, wc.scope.repos):
            raise RemoteTaskError(
                403,
                "repo_out_of_scope",
                f"workclass {wc.id!r}: repository {repo!r} is outside scope.repos",
            )

        raw_paths = args.get("target_paths")
        if raw_paths is None:
            raw_paths = args.get("paths") or []
        if not isinstance(raw_paths, list):
            raise RemoteTaskError(400, "invalid_request", "target_paths must be a list of relative file paths")

        canonical_paths: list[str] = []
        violations: list[dict[str, Any]] = []
        all_protected = _append_unique(list(wc.scope.protected_paths), MANDATORY_PROTECTED_PATHS)

        for raw_p in raw_paths:
            try:
                canon = canonicalize_path(raw_p if isinstance(raw_p, str) else "")
            except PathValidationError as exc:
                violations.append({"raw_path": str(raw_p), "reason": exc.reason, "message": exc.message})
                continue
            canonical_paths.append(canon)
            if not (wc.id == PRESET_ARCH_BOUNDARY and signed_approved):
                for pat in all_protected:
                    try:
                        matched = match_glob(pat, canon)
                    except (WorkClassPolicyError, PathValidationError):
                        matched = True  # fail closed on any pattern anomaly
                    if matched:
                        violations.append(
                            {
                                "raw_path": raw_p,
                                "canonical_path": canon,
                                "pattern": pat,
                                "reason": "protected_path_violation",
                                "message": (
                                    f"path {canon!r} matches protected_paths pattern {pat!r} "
                                    f"without {PRESET_ARCH_BOUNDARY} signed approval"
                                ),
                            }
                        )
                        break

        if violations:
            top_reason = "protected_path_violation"
            for v in violations:
                if v["reason"] == "path_traversal":
                    top_reason = "path_traversal"
                    break
                if v["reason"] == "malformed_path":
                    top_reason = "malformed_path"
            raise RemoteTaskError(
                403,
                top_reason,
                f"workclass {wc.id!r}: {len(violations)} path policy violation(s): {violations[0]['message']}",
                reason=top_reason,
                violations=violations,
            )

        # Budget & concurrency bounds (fail-closed)
        estimated_usd = self._parse_non_negative_float(args.get("estimated_usd"), "estimated_usd")
        requested_max_usd = self._parse_non_negative_float(args.get("max_usd"), "max_usd")
        effective_usd = max(estimated_usd, requested_max_usd)
        if effective_usd > wc.budget.max_usd:
            raise RemoteTaskError(
                403,
                "budget_usd_exceeded",
                f"workclass {wc.id!r}: requested USD ${effective_usd:.4f} exceeds budget.max_usd ${wc.budget.max_usd:.4f}",
            )

        req_wall = self._parse_non_negative_float(args.get("max_wall_clock_seconds"), "max_wall_clock_seconds")
        if args.get("max_wall_clock"):
            try:
                req_wall = max(req_wall, parse_go_duration(args["max_wall_clock"]))
            except WorkClassPolicyError as exc:
                raise RemoteTaskError(400, "invalid_request", str(exc)) from exc
        if req_wall > wc.budget.max_wall_clock_seconds:
            raise RemoteTaskError(
                403,
                "wall_clock_exceeded",
                f"workclass {wc.id!r}: requested wall clock {req_wall:g}s exceeds budget.max_wall_clock {wc.budget.max_wall_clock_seconds:g}s",
            )

        spawn_depth = self._parse_non_negative_int(args.get("spawn_depth"), "spawn_depth")
        if spawn_depth > wc.budget.max_spawn_depth:
            raise RemoteTaskError(
                403,
                "spawn_depth_exceeded",
                f"workclass {wc.id!r}: spawn_depth {spawn_depth} exceeds max_spawn_depth {wc.budget.max_spawn_depth}",
            )

        req_retries = self._parse_non_negative_int(args.get("max_retries"), "max_retries")
        if req_retries > wc.budget.max_retries:
            raise RemoteTaskError(
                403,
                "retries_limit_exceeded",
                f"workclass {wc.id!r}: max_retries {req_retries} exceeds budget.max_retries {wc.budget.max_retries}",
            )

        active_same_wc = self._count_active_tasks_for_workclass(wc.id)
        if active_same_wc >= wc.budget.concurrency:
            raise RemoteTaskError(
                403,
                "concurrency_limit_exceeded",
                f"workclass {wc.id!r}: active remote tasks ({active_same_wc}) reached concurrency limit ({wc.budget.concurrency})",
            )

        return wc, canonical_paths, signed_approved

    @staticmethod
    def _parse_non_negative_float(raw: Any, field_name: str) -> float:
        if raw is None or raw == "":
            return 0.0
        if isinstance(raw, bool):
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be a number")
        try:
            val = float(raw)
        except (TypeError, ValueError) as exc:
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be a number") from exc
        if math.isnan(val) or math.isinf(val) or val < 0:
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be finite and >= 0")
        return val

    @staticmethod
    def _parse_non_negative_int(raw: Any, field_name: str) -> int:
        if raw is None or raw == "":
            return 0
        if isinstance(raw, bool):
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be an integer")
        try:
            val = int(raw)
        except (TypeError, ValueError) as exc:
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be an integer") from exc
        if val < 0:
            raise RemoteTaskError(400, "invalid_request", f"{field_name} must be >= 0")
        return val

    @staticmethod
    def _parse_bool(raw: Any, field_name: str, *, default: bool = False) -> bool:
        if raw is None:
            return default
        if isinstance(raw, bool):
            return raw
        raise RemoteTaskError(400, "invalid_request", f"{field_name} must be a boolean")

    def _count_active_tasks_for_workclass(self, workclass_id: str) -> int:
        rows = self.store.list_workstreams()
        count = 0
        for row in rows:
            meta = row.get("metadata") or {}
            if not meta.get("remote_task"):
                continue
            if meta.get("workclass_id") == workclass_id and row.get("status") in ACTIVE_WORKSTREAM_STATUSES:
                count += 1
        return count

    # ------------------------------------------------------------------
    # Tool 1: dispatch_task
    # ------------------------------------------------------------------

    async def dispatch_task(
        self,
        args: dict[str, Any],
        *,
        caller: CallerContext,
        incoming_traceparent: str | None = None,
    ) -> dict[str, Any]:
        start_ns = time.time_ns()
        trace = resolve_trace_context(
            traceparent=str(args.get("traceparent") or "") or incoming_traceparent,
            correlation_id=str(args.get("correlation_id") or ""),
        )
        wc, canonical_paths, signed_approved = self._evaluate_policy(args, caller)

        title = str(args.get("title") or "").strip()
        prompt = str(args.get("prompt") or "").strip()
        description = str(args.get("description") or "").strip()
        if not title and prompt:
            title = prompt.splitlines()[0][:120].strip()
        if not title:
            raise RemoteTaskError(400, "invalid_request", "title or prompt is required")

        nested = self._parse_bool(args.get("nested"), "nested", default=False)
        requires_kvm = self._parse_bool(args.get("requires_kvm"), "requires_kvm", default=False)
        deploy_env = str(args.get("deploy_env") or self.config.deploy_env or "prod").strip()
        min_cpu = self._parse_non_negative_int(args.get("min_cpu"), "min_cpu") if args.get("min_cpu") is not None else None
        min_mem_gib = (
            self._parse_non_negative_int(args.get("min_mem_gib"), "min_mem_gib")
            if args.get("min_mem_gib") is not None
            else None
        )
        min_disk_gib = (
            self._parse_non_negative_int(args.get("min_disk_gib"), "min_disk_gib")
            if args.get("min_disk_gib") is not None
            else None
        )
        routing = compute_capability_routing(
            deploy_env=deploy_env,
            nested=nested,
            requires_kvm=requires_kvm,
            backend=str(args.get("backend") or ""),
            gpu=str(args.get("gpu") or ""),
            os_name=str(args.get("os") or ""),
            arch=str(args.get("arch") or ""),
            min_cpu=min_cpu,
            min_mem_gib=min_mem_gib,
            min_disk_gib=min_disk_gib,
            preferred_worker_id=str(args.get("preferred_worker_id") or ""),
        )

        repo = str(args.get("repo") or args.get("repository") or "").strip()
        branch = str(args.get("branch") or "").strip()
        project = str(args.get("project") or "").strip()
        plan_key = str(args.get("plan_key") or "").strip()
        workflow_name = str(args.get("workflow_name") or wc.deliverable_adapter).strip()
        if workflow_name not in (wc.deliverable_adapter, wc.id):
            raise RemoteTaskError(
                403,
                "workflow_not_allowed",
                f"workflow_name {workflow_name!r} is not bound to workclass {wc.id!r}",
            )
        caller_broker_url = str(args.get("broker_url") or "").strip().rstrip("/")
        broker_url_untrusted = False
        if caller_broker_url:
            broker_url = self.broker._validate_url(caller_broker_url)
            if self.config.acp_broker_url:
                p_caller = urlparse(broker_url)
                p_cfg = urlparse(self.config.acp_broker_url)
                broker_url_untrusted = (p_caller.scheme, p_caller.netloc) != (p_cfg.scheme, p_cfg.netloc)
            else:
                broker_url_untrusted = True
        else:
            broker_url = self.config.acp_broker_url.strip().rstrip("/")
        estimated_usd = self._parse_non_negative_float(args.get("estimated_usd"), "estimated_usd")
        user_meta = args.get("metadata") if isinstance(args.get("metadata"), dict) else {}
        user_input = args.get("input") if isinstance(args.get("input"), dict) else {}

        task_id = f"rtask-{secrets.token_hex(6)}"
        workstream_id = task_id

        # Authoritative metadata: control-plane lineage keys cannot be overwritten by caller metadata.
        stamped_meta: dict[str, str] = {
            str(k): str(v) for k, v in user_meta.items() if isinstance(k, str)
        }
        stamped_meta.update(
            {
                "workstream.id": workstream_id,
                "correlation_id": trace.correlation_id,
                "traceparent": trace.traceparent,
                "trace_id": trace.trace_id,
                "workclass": wc.id,
                "deploy_env": deploy_env,
                "nested": "true" if nested else "false",
                "requires_kvm": "true" if requires_kvm else "false",
                "routing.runtime_class": routing.runtime_class,
                "routing.preferred_backend": routing.preferred_backend,
                "routing.backend": routing.backend or routing.preferred_backend,
                "actor": caller.actor_id,
            }
        )

        wf_input: dict[str, Any] = {
            "task_id": task_id,
            "workstream_id": workstream_id,
            "workclass_id": wc.id,
            "deliverable_adapter": wc.deliverable_adapter,
            "title": title,
            "prompt": prompt,
            "description": description,
            "repo": repo,
            "branch": branch,
            "project": project,
            "plan_key": plan_key,
            "target_paths": canonical_paths,
            "estimated_usd": estimated_usd,
            "deploy_env": deploy_env,
            "nested": nested,
            "requires_kvm": requires_kvm,
            "backend": routing.backend,
            "routing": routing.as_dict(),
            "step_requirements": routing.step_requirements,
            "correlation": {
                "workstream_id": workstream_id,
                "correlation_id": trace.correlation_id,
                "traceparent": trace.traceparent,
                "trace_id": trace.trace_id,
                "span_id": trace.span_id,
                "deploy_env": deploy_env,
            },
            "input": user_input,
        }

        dispatch_backend = ""
        workflow_run_id = ""
        hatchet_status = "QUEUED"
        norm_status = "queued"

        if self.hatchet is not None:
            dispatch_backend = "hatchet"
            receipt = await self.hatchet.trigger_workflow(
                workflow_name=workflow_name,
                workflow_input=wf_input,
                additional_metadata=stamped_meta,
                desired_worker_labels=routing.desired_worker_labels,
                trace=trace,
                workstream_id=workstream_id,
            )
            workflow_run_id = receipt["workflow_run_id"]
            hatchet_status = receipt["hatchet_status"]
            norm_status = receipt["status"]
        elif self.control_plane is not None:
            dispatch_backend = "control_plane_mcp"
            cp_args = {
                "workclass": wc.id,
                "title": title,
                "description": description or prompt,
                "repo": repo,
                "target_paths": canonical_paths,
                "estimated_usd": estimated_usd,
                "correlation_id": trace.correlation_id,
                "workflow_name": workflow_name,
                "metadata": stamped_meta,
                "input": wf_input,
            }
            cp_res = await self.control_plane.spawn_workstream(
                cp_args,
                trace=trace,
                workstream_id=workstream_id,
            )
            workflow_run_id = _first_string_field(
                cp_res, "workflow_run_id", "workflowRunId", "run_id", "workstream_id"
            )
            hatchet_status = str(cp_res.get("status") or "QUEUED")
            norm_status = normalize_hatchet_status(hatchet_status)
        else:
            raise RemoteTaskError(
                503,
                "dispatcher_not_configured",
                "neither Hatchet nor control-plane spawn_workstream backend is configured",
            )

        now = self.clock()
        buffered_events = [
            {
                "seq": 1,
                "event": "dispatched",
                "time": _iso_now(now),
                "data": {
                    "task_id": task_id,
                    "workstream_id": workstream_id,
                    "workclass_id": wc.id,
                    "workflow_run_id": workflow_run_id,
                    "runtime_class": routing.runtime_class,
                    "backend": routing.backend or routing.preferred_backend,
                },
            }
        ]
        meta_doc: dict[str, Any] = {
            "remote_task": True,
            "task_id": task_id,
            "workstream_id": workstream_id,
            "workclass_id": wc.id,
            "workflow_name": workflow_name,
            "workflow_run_id": workflow_run_id,
            "hatchet_tenant": self.hatchet.tenant if self.hatchet else "",
            "hatchet_status": hatchet_status,
            "dispatch_backend": dispatch_backend,
            "title": title,
            "prompt": self.redactor.scrub(prompt),
            "description": self.redactor.scrub(description),
            "target_paths": canonical_paths,
            "signed_approval_verified": signed_approved,
            "estimated_usd": estimated_usd,
            "deploy_env": deploy_env,
            "nested": nested,
            "requires_kvm": requires_kvm,
            "routing": routing.as_dict(),
            "traceparent": trace.traceparent,
            "trace_id": trace.trace_id,
            "span_id": trace.span_id,
            "correlation_id": trace.correlation_id,
            "broker_url": broker_url,
            "broker_url_untrusted": broker_url_untrusted,
            "actor": {"id": caller.actor_id, "name": caller.actor_name},
            "buffered_events": buffered_events,
        }

        row = await asyncio.to_thread(
            self.store.upsert_workstream,
            workstream_id=workstream_id,
            project=project,
            plan_key=plan_key,
            kind=wc.deliverable_adapter,
            status=norm_status,
            repository=repo,
            branch=branch,
            metadata=meta_doc,
        )

        if self.otlp is not None:
            await self.otlp.emit_span(
                name="remote_mcp.dispatch_task",
                trace=trace,
                start_time_ns=start_ns,
                end_time_ns=time.time_ns(),
                attributes={
                    "workstream.id": workstream_id,
                    "correlation_id": trace.correlation_id,
                    "workclass.id": wc.id,
                    "routing.runtime_class": routing.runtime_class,
                    "routing.backend": routing.backend or routing.preferred_backend,
                    "routing.nested": nested,
                    "routing.requires_kvm": requires_kvm,
                    "hatchet.workflow_run_id": workflow_run_id,
                    "deploy.env": deploy_env,
                },
                status_ok=True,
            )

        return self._format_task(row)

    # ------------------------------------------------------------------
    # Tool 2: task_status
    # ------------------------------------------------------------------

    async def task_status(
        self,
        task_id: str,
        *,
        refresh: bool = True,
        incoming_traceparent: str | None = None,
    ) -> dict[str, Any]:
        clean_id = (task_id or "").strip()
        if not clean_id:
            raise RemoteTaskError(400, "invalid_request", "task_id is required")
        row = await asyncio.to_thread(self.store.get_workstream, clean_id)
        if row is None or not (row.get("metadata") or {}).get("remote_task"):
            raise RemoteTaskError(404, "task_not_found", f"remote task {clean_id!r} was not found")

        meta = dict(row.get("metadata") or {})
        trace = resolve_trace_context(
            traceparent=incoming_traceparent or meta.get("traceparent"),
            correlation_id=meta.get("correlation_id"),
        )
        run_id = str(meta.get("workflow_run_id") or "").strip()
        hatchet_synced = False
        hatchet_sync_error = ""

        if refresh and self.hatchet is not None and run_id and row["status"] not in TERMINAL_WORKSTREAM_STATUSES:
            try:
                live = await self.hatchet.get_run_status(run_id, trace=trace, workstream_id=clean_id)
                hatchet_synced = True
                meta["hatchet_status"] = live["hatchet_status"]
                if live.get("broker_url"):
                    meta["broker_url"] = live["broker_url"]
                    meta["broker_url_untrusted"] = False
                if live.get("output") is not None:
                    meta["output"] = live["output"]
                if live.get("error"):
                    meta["error"] = live["error"]
                if live["status"] != row["status"]:
                    buf = list(meta.get("buffered_events") or [])
                    next_seq = (max((e.get("seq", 0) for e in buf if isinstance(e, dict)), default=0)) + 1
                    buf.append(
                        {
                            "seq": next_seq,
                            "event": "status",
                            "time": _iso_now(self.clock()),
                            "data": {"status": live["status"], "hatchet_status": live["hatchet_status"]},
                        }
                    )
                    meta["buffered_events"] = buf[-200:]
                row = await asyncio.to_thread(
                    self.store.upsert_workstream,
                    workstream_id=clean_id,
                    kind=row["kind"],
                    status=live["status"],
                    branch=live.get("branch") or "",
                    pr_ref=live.get("pr_ref") or "",
                    worker_host=live.get("worker_host") or "",
                    session_id=live.get("session_id") or "",
                    metadata=meta,
                )
            except RemoteTaskError as exc:
                hatchet_sync_error = self.redactor.scrub(exc.message)

        doc = self._format_task(row)
        doc["hatchet_synced"] = hatchet_synced
        if hatchet_sync_error:
            doc["hatchet_sync_error"] = hatchet_sync_error
        return doc

    # ------------------------------------------------------------------
    # Tool 3: task_events
    # ------------------------------------------------------------------

    async def task_events(
        self,
        task_id: str,
        *,
        since_seq: int | None = None,
        limit: int = 100,
        incoming_traceparent: str | None = None,
    ) -> dict[str, Any]:
        clean_id = (task_id or "").strip()
        if not clean_id:
            raise RemoteTaskError(400, "invalid_request", "task_id is required")
        if limit < 1 or limit > 1000:
            raise RemoteTaskError(400, "invalid_request", "limit must be between 1 and 1000")
        row = await asyncio.to_thread(self.store.get_workstream, clean_id)
        if row is None or not (row.get("metadata") or {}).get("remote_task"):
            raise RemoteTaskError(404, "task_not_found", f"remote task {clean_id!r} was not found")

        meta = dict(row.get("metadata") or {})
        trace = resolve_trace_context(
            traceparent=incoming_traceparent or meta.get("traceparent"),
            correlation_id=meta.get("correlation_id"),
        )
        broker_url = str(meta.get("broker_url") or self.config.acp_broker_url or "").strip()
        session_id = str(row.get("session_id") or "").strip()

        source = "buffered"
        events: list[dict[str, Any]] = []
        has_more = False
        if broker_url or self.broker.transcript_url:
            try:
                source, events, has_more = await self.broker.fetch_events(
                    workstream_id=clean_id,
                    session_id=session_id,
                    broker_url=broker_url,
                    since_seq=since_seq,
                    limit=limit,
                    trace=trace,
                    send_auth=not bool(meta.get("broker_url_untrusted")),
                )
            except RemoteTaskError:
                # Fall back to durable buffered lifecycle events if broker is offline
                source = "buffered"
                events = []

        if not events and source == "buffered":
            buffered = [
                self.redactor.scrub_value(e)
                for e in (meta.get("buffered_events") or [])
                if isinstance(e, dict)
                and (since_seq is None or not isinstance(e.get("seq"), int) or e["seq"] > since_seq)
            ]
            has_more = len(buffered) > limit
            events = buffered[:limit]

        next_cursor: str | None = None
        if events:
            last = events[-1]
            if isinstance(last.get("seq"), int):
                next_cursor = str(last["seq"])
            elif last.get("id") is not None:
                next_cursor = str(last["id"])

        return {
            "task_id": clean_id,
            "workstream_id": clean_id,
            "source": source,
            "events": events,
            "next_cursor": next_cursor,
            "has_more": has_more,
            "traceparent": meta.get("traceparent") or trace.traceparent,
            "correlation_id": meta.get("correlation_id") or trace.correlation_id,
        }

    # ------------------------------------------------------------------
    # Tool 4: cancel_task
    # ------------------------------------------------------------------

    async def cancel_task(
        self,
        task_id: str,
        *,
        caller: CallerContext,
        reason: str = "",
        incoming_traceparent: str | None = None,
    ) -> dict[str, Any]:
        start_ns = time.time_ns()
        clean_id = (task_id or "").strip()
        if not clean_id:
            raise RemoteTaskError(400, "invalid_request", "task_id is required")
        row = await asyncio.to_thread(self.store.get_workstream, clean_id)
        if row is None or not (row.get("metadata") or {}).get("remote_task"):
            raise RemoteTaskError(404, "task_not_found", f"remote task {clean_id!r} was not found")

        meta = dict(row.get("metadata") or {})
        trace = resolve_trace_context(
            traceparent=incoming_traceparent or meta.get("traceparent"),
            correlation_id=meta.get("correlation_id"),
        )
        run_id = str(meta.get("workflow_run_id") or "").strip()
        hatchet_cancelled = False

        if row["status"] == "cancelled":
            doc = self._format_task(row)
            doc["hatchet_cancelled"] = False
            doc["cancel_reason"] = str(meta.get("cancel_reason") or reason.strip() or "cancelled by operator")
            return doc

        if row["status"] in ("completed", "failed"):
            raise RemoteTaskError(
                409,
                "task_already_terminal",
                f"remote task {clean_id!r} is already in terminal status {row['status']!r}",
            )

        if self.hatchet is not None and run_id:
            await self.hatchet.cancel_run(
                run_id,
                trace=trace,
                workstream_id=clean_id,
                reason=reason.strip(),
            )
            hatchet_cancelled = True

        now = self.clock()
        clean_reason = reason.strip() or "cancelled by operator"
        meta["hatchet_status"] = "CANCELLED"
        meta["cancelled_by"] = caller.actor_id
        meta["cancel_reason"] = clean_reason
        meta["cancelled_at"] = now
        buf = list(meta.get("buffered_events") or [])
        next_seq = (max((e.get("seq", 0) for e in buf if isinstance(e, dict)), default=0)) + 1
        buf.append(
            {
                "seq": next_seq,
                "event": "cancelled",
                "time": _iso_now(now),
                "data": {"cancelled_by": caller.actor_id, "reason": clean_reason},
            }
        )
        meta["buffered_events"] = buf[-200:]

        updated = await asyncio.to_thread(
            self.store.upsert_workstream,
            workstream_id=clean_id,
            kind=row["kind"],
            status="cancelled",
            metadata=meta,
        )

        if self.otlp is not None:
            await self.otlp.emit_span(
                name="remote_mcp.cancel_task",
                trace=trace,
                start_time_ns=start_ns,
                end_time_ns=time.time_ns(),
                attributes={
                    "workstream.id": clean_id,
                    "correlation_id": trace.correlation_id,
                    "hatchet.workflow_run_id": run_id,
                    "cancel.reason": clean_reason,
                },
                status_ok=True,
            )

        doc = self._format_task(updated)
        doc["hatchet_cancelled"] = hatchet_cancelled
        doc["cancel_reason"] = clean_reason
        return doc

    # ------------------------------------------------------------------
    # Tool 5: list_tasks
    # ------------------------------------------------------------------

    async def list_tasks(
        self,
        *,
        status: str | None = None,
        workclass: str | None = None,
        repo: str | None = None,
        project: str | None = None,
        nested: bool | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        if limit < 1 or limit > 500:
            raise RemoteTaskError(400, "invalid_request", "limit must be between 1 and 500")
        rows = await asyncio.to_thread(
            self.store.list_workstreams,
            project=project or None,
            status=status or None,
        )
        clean_wc = (workclass or "").strip()
        clean_repo = (repo or "").strip()
        tasks: list[dict[str, Any]] = []
        for row in rows:
            meta = row.get("metadata") or {}
            if not meta.get("remote_task"):
                continue
            if clean_wc and meta.get("workclass_id") != clean_wc:
                continue
            if clean_repo and row.get("repository") != clean_repo:
                continue
            if nested is not None and bool(meta.get("nested", False)) != nested:
                continue
            tasks.append(self._format_task(row))
        total = len(tasks)
        return {"tasks": tasks[:limit], "total": total}

    def _format_task(self, row: dict[str, Any]) -> dict[str, Any]:
        meta = row.get("metadata") or {}
        doc: dict[str, Any] = {
            "task_id": row["id"],
            "workstream_id": row["id"],
            "status": row["status"],
            "workclass_id": meta.get("workclass_id") or "",
            "workflow_name": meta.get("workflow_name") or row["kind"],
            "workflow_run_id": meta.get("workflow_run_id") or "",
            "hatchet_status": meta.get("hatchet_status") or "",
            "dispatch_backend": meta.get("dispatch_backend") or "",
            "title": meta.get("title") or "",
            "repository": row["repository"],
            "branch": row["branch"],
            "pr_ref": row["pr_ref"],
            "project": row["project"],
            "plan_key": row["plan_key"],
            "worker_host": row["worker_host"],
            "session_id": row["session_id"],
            "deploy_env": meta.get("deploy_env") or "",
            "nested": bool(meta.get("nested", False)),
            "requires_kvm": bool(meta.get("requires_kvm", False)),
            "routing": meta.get("routing") or {},
            "target_paths": meta.get("target_paths") or [],
            "traceparent": meta.get("traceparent") or "",
            "trace_id": meta.get("trace_id") or "",
            "correlation_id": meta.get("correlation_id") or "",
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "completed_at": row["completed_at"],
        }
        if meta.get("output") is not None:
            doc["output"] = meta["output"]
        if meta.get("error"):
            doc["error"] = meta["error"]
        if meta.get("cancelled_by"):
            doc["cancelled_by"] = meta["cancelled_by"]
            doc["cancel_reason"] = meta.get("cancel_reason") or ""
        return self.redactor.scrub_value(doc)


# ---------------------------------------------------------------------------
# MCP JSON-RPC 2.0 Protocol Server (Streamable HTTP + stdio)
# ---------------------------------------------------------------------------


def tool_descriptors() -> list[dict[str, Any]]:
    """MCP tools/list schema descriptors for the 5 remote subagent tools."""
    return [
        {
            "name": "dispatch_task",
            "description": (
                "Dispatch a durable remote subagent task via Hatchet (or control-plane spawn_workstream) "
                "with fail-closed workclasses.json policy enforcement, deterministic capability routing "
                "(nested/KVM -> smolvm excluding k8s-sandbox; lightweight -> gVisor/smolvm), CNPG/SQLite "
                "execution_store persistence, and OpenObserve traceparent propagation."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workclass": {"type": "string", "description": "WorkClass ID from workclasses.json."},
                    "title": {"type": "string", "description": "Short human-readable task title."},
                    "prompt": {"type": "string", "description": "Task instructions for the remote subagent."},
                    "description": {"type": "string", "description": "Optional detailed description."},
                    "repo": {"type": "string", "description": "Target repository (owner/repo) checked against scope.repos."},
                    "branch": {"type": "string", "description": "Optional Git branch name."},
                    "project": {"type": "string", "description": "Optional workbench project slug."},
                    "plan_key": {"type": "string", "description": "Optional story plan_key."},
                    "target_paths": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Repository-relative paths intended to be modified (checked against protected_paths).",
                    },
                    "nested": {
                        "type": "boolean",
                        "default": False,
                        "description": "True for nested VM workloads (ENV=vm rehearsal); routes exclusively to smolvm.",
                    },
                    "requires_kvm": {
                        "type": "boolean",
                        "default": False,
                        "description": "True when KVM is required; routes exclusively to smolvm.",
                    },
                    "backend": {"type": "string", "description": "Optional explicit sandbox backend (smolvm, k8s-sandbox, gvisor)."},
                    "deploy_env": {"type": "string", "description": "Target deploy_env (defaults to server deploy_env)."},
                    "estimated_usd": {"type": "number", "description": "Estimated USD spend checked against budget.max_usd."},
                    "max_usd": {"type": "number", "description": "Requested max USD bound."},
                    "max_wall_clock_seconds": {"type": "number", "description": "Requested wall clock bound in seconds."},
                    "max_retries": {"type": "integer", "description": "Requested retry count bound."},
                    "spawn_depth": {"type": "integer", "description": "Spawn recursion depth."},
                    "trigger": {"type": "string", "description": "Optional trigger kind validated against WorkClass triggers."},
                    "workflow_name": {"type": "string", "description": "Optional Hatchet workflow name."},
                    "broker_url": {"type": "string", "description": "Optional acp-broker HTTP URL for event tailing."},
                    "correlation_id": {"type": "string", "description": "Optional correlation identifier."},
                    "traceparent": {"type": "string", "description": "Optional W3C traceparent header value."},
                    "metadata": {"type": "object", "description": "Optional string metadata."},
                    "input": {"type": "object", "description": "Optional extra workflow input."},
                },
                "required": ["workclass", "title"],
            },
            "annotations": {
                "readOnlyHint": False,
                "destructiveHint": False,
                "idempotentHint": False,
                "openWorldHint": False,
            },
        },
        {
            "name": "task_status",
            "description": "Return durable status for a remote task, refreshing live status from Hatchet when available.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": {"type": "string", "description": "Remote task / workstream ID."},
                    "refresh": {"type": "boolean", "default": True, "description": "Refresh status from Hatchet."},
                },
                "required": ["task_id"],
            },
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        },
        {
            "name": "task_events",
            "description": "Tail live or buffered acp-broker events and transcripts for a remote task with secrets redacted.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": {"type": "string", "description": "Remote task / workstream ID."},
                    "since_seq": {"type": "integer", "description": "Return events with seq > since_seq."},
                    "cursor": {"type": "string", "description": "Opaque cursor from prior task_events response."},
                    "limit": {"type": "integer", "default": 100, "description": "Maximum events to return (1..1000)."},
                },
                "required": ["task_id"],
            },
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        },
        {
            "name": "cancel_task",
            "description": "Cancel a running or queued remote task in Hatchet and persist cancelled state in execution_store.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "task_id": {"type": "string", "description": "Remote task / workstream ID."},
                    "reason": {"type": "string", "description": "Optional cancellation reason."},
                },
                "required": ["task_id"],
            },
            "annotations": {
                "readOnlyHint": False,
                "destructiveHint": True,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        },
        {
            "name": "list_tasks",
            "description": "List durable remote tasks from execution_store with optional status, workclass, repo, project, and nested filters.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "status": {"type": "string", "description": "Filter by status (queued, running, waiting_hitl, completed, failed, cancelled)."},
                    "workclass": {"type": "string", "description": "Filter by WorkClass ID."},
                    "repo": {"type": "string", "description": "Filter by repository."},
                    "project": {"type": "string", "description": "Filter by project slug."},
                    "nested": {"type": "boolean", "description": "Filter by nested capability flag."},
                    "limit": {"type": "integer", "default": 50, "description": "Maximum tasks to return (1..500)."},
                },
            },
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        },
    ]


def _valid_rpc_id(rpc_id: Any) -> bool:
    if rpc_id is None:
        return True
    if isinstance(rpc_id, bool):
        return False
    return isinstance(rpc_id, (str, int, float))


class RemoteMCPServer:
    """MCP JSON-RPC 2.0 protocol handler supporting both Streamable HTTP and stdio."""

    def __init__(
        self,
        service: RemoteSubagentService,
        *,
        require_stdio_auth: bool = False,
        stdio_auth_token: str = "",
    ):
        self.service = service
        self.require_stdio_auth = require_stdio_auth
        self.stdio_auth_token = stdio_auth_token.strip()
        if self.stdio_auth_token:
            self.service.redactor.add(self.stdio_auth_token)

    async def handle_jsonrpc(
        self,
        raw_body: bytes | str,
        *,
        caller: CallerContext,
        incoming_traceparent: str | None = None,
    ) -> tuple[int, dict[str, Any] | None]:
        """Process one JSON-RPC 2.0 request.

        Returns ``(http_status, response_dict_or_none)``. When ``response`` is
        ``None`` (e.g. a JSON-RPC notification), HTTP returns 202 and stdio
        emits no output line.
        """
        text = raw_body.decode("utf-8", errors="replace") if isinstance(raw_body, (bytes, bytearray)) else raw_body
        stripped = text.strip()
        if not stripped:
            return 200, {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": RPC_PARSE_ERROR, "message": "empty JSON-RPC payload"},
            }
        try:
            payload = json.loads(stripped)
        except ValueError:
            return 200, {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": RPC_PARSE_ERROR, "message": "parse error"},
            }

        if isinstance(payload, list):
            return 200, {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": RPC_INVALID_REQUEST, "message": "batch JSON-RPC requests are not supported"},
            }
        if not isinstance(payload, dict):
            return 200, {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": RPC_INVALID_REQUEST, "message": "invalid JSON-RPC 2.0 request"},
            }

        has_id = "id" in payload
        rpc_id = payload.get("id")
        if payload.get("jsonrpc") != "2.0" or not isinstance(payload.get("method"), str) or not payload["method"] or not _valid_rpc_id(rpc_id):
            return 200, {
                "jsonrpc": "2.0",
                "id": rpc_id if _valid_rpc_id(rpc_id) else None,
                "error": {"code": RPC_INVALID_REQUEST, "message": "invalid JSON-RPC 2.0 request"},
            }

        method = payload["method"]
        params = payload.get("params")
        notification = not has_id

        if method in ("notifications/initialized", "notifications/cancelled"):
            return 202, None

        if method == "initialize":
            result = {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": MCP_SERVER_NAME, "version": MCP_SERVER_VERSION},
                "instructions": (
                    "Workbench remote subagent MCP server. Dispatches durable capability-routed "
                    "Hatchet tasks under fail-closed workclasses.json policy and tails redacted acp-broker events."
                ),
            }
            return (202, None) if notification else (200, {"jsonrpc": "2.0", "id": rpc_id, "result": result})

        if method == "ping":
            return (202, None) if notification else (200, {"jsonrpc": "2.0", "id": rpc_id, "result": {}})

        if method == "tools/list":
            result = {"tools": tool_descriptors()}
            return (202, None) if notification else (200, {"jsonrpc": "2.0", "id": rpc_id, "result": result})

        if method == "tools/call":
            if not isinstance(params, dict):
                err = {"code": RPC_INVALID_PARAMS, "message": "tools/call params must be an object"}
                return (202, None) if notification else (400, {"jsonrpc": "2.0", "id": rpc_id, "error": err})
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if arguments is None:
                arguments = {}
            if not isinstance(tool_name, str) or not isinstance(arguments, dict):
                err = {"code": RPC_INVALID_PARAMS, "message": "tools/call requires string name and object arguments"}
                return (202, None) if notification else (400, {"jsonrpc": "2.0", "id": rpc_id, "error": err})
            meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
            tp = str(meta.get("traceparent") or "") or incoming_traceparent
            try:
                tool_data = await self._dispatch_tool(tool_name, arguments, caller=caller, incoming_traceparent=tp)
            except RemoteTaskError as exc:
                err_obj = {
                    "code": exc.rpc_code(),
                    "message": self.service.redactor.scrub(exc.message),
                    "data": {**self.service.redactor.scrub_value(exc.as_dict()), "http_status": exc.status},
                }
                return exc.status, {"jsonrpc": "2.0", "id": rpc_id, "error": err_obj}
            except ExecutionStoreError as exc:
                err_obj = {
                    "code": RPC_BACKEND_ERROR,
                    "message": self.service.redactor.scrub(exc.message),
                    "data": {"code": exc.code, "http_status": exc.status},
                }
                return exc.status, {"jsonrpc": "2.0", "id": rpc_id, "error": err_obj}

            scrubbed = self.service.redactor.scrub_value(tool_data)
            result = {
                "content": [{"type": "text", "text": json.dumps(scrubbed, separators=(",", ":"))}],
                "structuredContent": scrubbed,
                "isError": False,
            }
            return (202, None) if notification else (200, {"jsonrpc": "2.0", "id": rpc_id, "result": result})

        if notification:
            return 202, None
        return 200, {
            "jsonrpc": "2.0",
            "id": rpc_id,
            "error": {"code": RPC_METHOD_NOT_FOUND, "message": f"method not found: {method}"},
        }

    async def _dispatch_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        caller: CallerContext,
        incoming_traceparent: str | None,
    ) -> dict[str, Any]:
        if name == "dispatch_task":
            return await self.service.dispatch_task(
                arguments,
                caller=caller,
                incoming_traceparent=incoming_traceparent,
            )
        if name == "task_status":
            tid = str(arguments.get("task_id") or arguments.get("workstream_id") or "")
            refresh = RemoteSubagentService._parse_bool(arguments.get("refresh"), "refresh", default=True)
            return await self.service.task_status(
                tid,
                refresh=refresh,
                incoming_traceparent=incoming_traceparent,
            )
        if name == "task_events":
            tid = str(arguments.get("task_id") or arguments.get("workstream_id") or "")
            since_raw = arguments.get("since_seq")
            if since_raw is None and arguments.get("cursor") is not None:
                since_raw = arguments.get("cursor")
            since_seq: int | None = None
            if since_raw is not None and str(since_raw).strip() != "":
                if isinstance(since_raw, bool):
                    raise RemoteTaskError(400, "invalid_request", "since_seq/cursor must be an integer")
                try:
                    since_seq = int(since_raw)
                except (TypeError, ValueError) as exc:
                    raise RemoteTaskError(400, "invalid_request", "since_seq/cursor must be an integer") from exc
            limit_raw = arguments.get("limit", 100)
            if isinstance(limit_raw, bool):
                raise RemoteTaskError(400, "invalid_request", "limit must be an integer")
            try:
                limit = int(limit_raw)
            except (TypeError, ValueError) as exc:
                raise RemoteTaskError(400, "invalid_request", "limit must be an integer") from exc
            return await self.service.task_events(
                tid,
                since_seq=since_seq,
                limit=limit,
                incoming_traceparent=incoming_traceparent,
            )
        if name == "cancel_task":
            tid = str(arguments.get("task_id") or arguments.get("workstream_id") or "")
            reason = str(arguments.get("reason") or "")
            return await self.service.cancel_task(
                tid,
                caller=caller,
                reason=reason,
                incoming_traceparent=incoming_traceparent,
            )
        if name == "list_tasks":
            limit_raw = arguments.get("limit", 50)
            if isinstance(limit_raw, bool):
                raise RemoteTaskError(400, "invalid_request", "limit must be an integer")
            try:
                limit = int(limit_raw)
            except (TypeError, ValueError) as exc:
                raise RemoteTaskError(400, "invalid_request", "limit must be an integer") from exc
            nested_raw = arguments.get("nested")
            nested_filter = (
                RemoteSubagentService._parse_bool(nested_raw, "nested")
                if nested_raw is not None
                else None
            )
            return await self.service.list_tasks(
                status=str(arguments.get("status") or "") or None,
                workclass=str(arguments.get("workclass") or "") or None,
                repo=str(arguments.get("repo") or arguments.get("repository") or "") or None,
                project=str(arguments.get("project") or "") or None,
                nested=nested_filter,
                limit=limit,
            )
        raise RemoteTaskError(400, "unknown_tool", f"unknown tool {name!r}")

    def _check_stdio_auth(self, line: str) -> RemoteTaskError | None:
        if not self.require_stdio_auth:
            return None
        if not self.stdio_auth_token:
            return RemoteTaskError(401, "unauthorized", "stdio authentication token is not configured")
        try:
            doc = json.loads(line)
        except ValueError:
            return None  # let JSON-RPC parser emit parse error
        if not isinstance(doc, dict):
            return None
        if doc.get("method") in ("initialize", "notifications/initialized", "notifications/cancelled", "ping"):
            return None
        params = doc.get("params") if isinstance(doc.get("params"), dict) else {}
        meta = params.get("_meta") if isinstance(params.get("_meta"), dict) else {}
        auth_header = str(meta.get("authorization") or "")
        scheme, _, tok = auth_header.partition(" ")
        if scheme.lower() != "bearer" or not tok or not hmac.compare_digest(self.stdio_auth_token.encode(), tok.strip().encode()):
            return RemoteTaskError(401, "unauthorized", "missing or invalid bearer token for stdio MCP call")
        return None

    async def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
        *,
        caller: CallerContext | None = None,
    ) -> int:
        """Serve newline-delimited MCP JSON-RPC 2.0 over stdin/stdout."""
        inp = stdin if stdin is not None else sys.stdin
        out = stdout if stdout is not None else sys.stdout
        actor = caller or CallerContext(actor_id="stdio|operator", actor_name="Local stdio operator", roles=("planner", "approver"), auth_mode="stdio")
        while True:
            line = await asyncio.to_thread(inp.readline)
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue
            auth_err = self._check_stdio_auth(stripped)
            if auth_err is not None:
                try:
                    parsed = json.loads(stripped)
                    rpc_id = parsed.get("id") if isinstance(parsed, dict) and _valid_rpc_id(parsed.get("id")) else None
                except ValueError:
                    rpc_id = None
                resp = {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {
                        "code": RPC_UNAUTHORIZED,
                        "message": auth_err.message,
                        "data": {**auth_err.as_dict(), "http_status": 401},
                    },
                }
                out.write(json.dumps(resp, separators=(",", ":")) + "\n")
                out.flush()
                continue
            _, resp_obj = await self.handle_jsonrpc(stripped, caller=actor)
            if resp_obj is not None:
                out.write(json.dumps(resp_obj, separators=(",", ":")) + "\n")
                out.flush()
        return 0


async def serve_stdio_http_bridge(
    *,
    workbench_url: str,
    token: str,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout: float = 30.0,
) -> int:
    """Thin laptop stdio bridge forwarding MCP JSON-RPC 2.0 lines to `POST {workbench_url}/mcp/remote`."""
    inp = stdin if stdin is not None else sys.stdin
    out = stdout if stdout is not None else sys.stdout
    endpoint = workbench_url.rstrip("/")
    if not endpoint.endswith("/mcp/remote"):
        endpoint = f"{endpoint}/mcp/remote"
    redactor = SecretRedactor(token)
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if token.strip():
        headers["Authorization"] = f"Bearer {token.strip()}"
    async with httpx.AsyncClient(transport=transport, timeout=timeout) as client:
        while True:
            line = await asyncio.to_thread(inp.readline)
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue
            try:
                resp = await client.post(endpoint, content=stripped.encode("utf-8"), headers=headers)
            except httpx.HTTPError as exc:
                rpc_id: Any = None
                try:
                    parsed_req = json.loads(stripped)
                    if isinstance(parsed_req, dict) and _valid_rpc_id(parsed_req.get("id")):
                        rpc_id = parsed_req.get("id")
                except ValueError:
                    rpc_id = None
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "error": {
                        "code": RPC_BACKEND_ERROR,
                        "message": redactor.scrub(f"remote MCP bridge error: {exc}"),
                    },
                }
                out.write(json.dumps(err_resp, separators=(",", ":")) + "\n")
                out.flush()
                continue
            if resp.status_code == 202 or not resp.content.strip():
                continue
            body_text = redactor.scrub(resp.text.strip())
            out.write(body_text + "\n")
            out.flush()
    return 0
