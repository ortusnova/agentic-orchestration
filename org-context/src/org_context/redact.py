"""Credential redaction and byte-bounded JSON formatting for org-context."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

REDACTED_VALUE = "[REDACTED]"
REDACTED_PRIVATE_KEY = "[REDACTED_PRIVATE_KEY]"

_RE_PEM_KEY = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.DOTALL,
)
_RE_URL_USERINFO = re.compile(r"((?:https?|postgres(?:ql)?|git)://)([^/\s:@]+):([^/\s@]+)@")
_RE_AUTH_SCHEME = re.compile(
    r"(?i)\b(bearer|basic|token)\s+[A-Za-z0-9._~+/=-]{6,}"
)
_RE_GITHUB_TOKEN = re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{8,}\b")
_RE_GITHUB_PAT = re.compile(r"\bgithub_pat_[A-Za-z0-9_]{8,}\b")
_RE_GITLAB_PAT = re.compile(r"\bglpat-[A-Za-z0-9_-]{8,}\b")
_RE_API_KEY_PREFIX = re.compile(r"\b(?:sk-(?:ant-|proj-)?|hf_|gsk_)[A-Za-z0-9_-]{8,}\b")
_RE_GOOGLE_KEY = re.compile(r"\bAIza[0-9A-Za-z_-]{16,}\b")
_RE_SLACK_TOKEN = re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{8,}\b")
_RE_AWS_KEY = re.compile(r"\bAKIA[0-9A-Z]{16}\b")
_RE_JWT = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
_RE_KV_SECRET = re.compile(
    r"(?i)\b("
    r"password|passwd|secret|token|api[_-]?key|access[_-]?token|"
    r"refresh[_-]?token|client[_-]?secret|private[_-]?key|authorization|dsn"
    r")([\"']?\s*[:=]\s*[\"']?)([^\s\"',;&}\]]+)"
)

_NON_SECRET_METRIC_KEYS: frozenset[str] = frozenset(
    {
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
        "total_tokens",
        "limit_tokens",
        "override_tokens",
        "add_tokens",
        "job_max_tokens",
        "workstream_max_tokens",
        "token_count",
        "tokens_used",
        "remaining_tokens",
        "filtered_secrets",
    }
)

_EXACT_SENSITIVE_KEYS: frozenset[str] = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "secrets",
        "token",
        "access_token",
        "refresh_token",
        "id_token",
        "api_key",
        "apikey",
        "private_key",
        "client_secret",
        "authorization",
        "proxy_authorization",
        "proxy-authorization",
        "cookie",
        "set_cookie",
        "set-cookie",
        "credential",
        "credentials",
        "kubeconfig",
        "tls.key",
        "tls_key",
        "signing_key",
        "master_key",
        "bearer",
        "basic_auth",
        "connection_string",
        "dsn",
        "x-api-key",
        "x-auth-token",
        "private-token",
    }
)

_SENSITIVE_KEY_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "private_key",
    "api_key",
    "apikey",
    "credential",
    "authorization",
    "cookie",
    "access_token",
    "refresh_token",
    "auth_token",
    "bearer_token",
    "client_secret",
)

_SECRET_ENV_NAMES: tuple[str, ...] = (
    "ORG_CONTEXT_FORGEJO_TOKEN",
    "ORG_CONTEXT_GIT_TOKEN",
    "ORG_CONTEXT_SORTIE_CONTROL_TOKEN",
    "ORG_CONTEXT_OPERATOR_TOKEN",
    "ORG_CONTEXT_EGRESS_TOKEN",
    "ORG_CONTEXT_OPERATOR_PROXY_SECRET",
)

_SECRET_FILE_ENV_NAMES: tuple[str, ...] = (
    "ORG_CONTEXT_FORGEJO_TOKEN_FILE",
    "ORG_CONTEXT_GIT_TOKEN_FILE",
    "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE",
    "ORG_CONTEXT_OPERATOR_TOKEN_FILE",
    "ORG_CONTEXT_EGRESS_TOKEN_FILE",
    "ORG_CONTEXT_OPERATOR_PROXY_SECRET_FILE",
)


def is_sensitive_key(key: str) -> bool:
    """Return True if a JSON object key name is likely to hold credential material."""
    lower = key.strip().lower()
    if lower in _NON_SECRET_METRIC_KEYS:
        return False
    if lower in _EXACT_SENSITIVE_KEYS:
        return True
    if any(sub in lower for sub in _SENSITIVE_KEY_SUBSTRINGS):
        return True
    return lower.endswith("_token") or lower.endswith("-token")


def sanitize_url(raw_url: str) -> str:
    """Strip embedded userinfo credentials from HTTP(S)/Git/Postgres URLs."""
    text = raw_url.strip()
    if not text:
        return ""
    parsed = urlparse(text)
    if (
        parsed.scheme
        and parsed.netloc
        and (parsed.username is not None or parsed.password is not None)
    ):
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port is not None else ""
        return urlunparse(parsed._replace(netloc=f"{host}{port}"))
    return _RE_URL_USERINFO.sub(rf"\1{REDACTED_VALUE}@", text)


def collect_env_secrets(env: Mapping[str, str] | None = None) -> list[str]:
    """Collect configured literal secrets (tokens, DB passwords) from env for redaction."""
    env_map = os.environ if env is None else env
    found: list[str] = []
    for name in _SECRET_ENV_NAMES:
        val = env_map.get(name, "").strip()
        if len(val) >= 4:
            found.append(val)
    for name in _SECRET_FILE_ENV_NAMES:
        raw_path = env_map.get(name, "").strip()
        if not raw_path:
            continue
        try:
            content = Path(raw_path).read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if len(content) >= 4:
            found.append(content)
    db_url = env_map.get("ORG_CONTEXT_DATABASE_URL", "").strip()
    if db_url:
        parsed = urlparse(db_url)
        if parsed.password and len(parsed.password) >= 4:
            found.append(parsed.password)
    return found


class Redactor:
    """Scrubs configured literal secrets and credential patterns from outbound payloads."""

    def __init__(self, secrets: Iterable[str] = ()) -> None:
        unique = {
            s.strip()
            for s in secrets
            if isinstance(s, str) and len(s.strip()) >= 4
        }
        # Replace longest literals first so shorter substrings do not leave fragments.
        self._literals = tuple(sorted(unique, key=lambda s: (-len(s), s)))

    def with_secrets(self, extra_secrets: Iterable[str]) -> Redactor:
        """Return a new Redactor combining existing and additional literal secrets."""
        return Redactor((*self._literals, *extra_secrets))

    def scrub_text(self, text: str) -> str:
        """Scrub literal secrets and credential patterns from a string."""
        if not text:
            return ""
        out = text
        for secret in self._literals:
            if secret in out:
                out = out.replace(secret, REDACTED_VALUE)
        out = _RE_PEM_KEY.sub(REDACTED_PRIVATE_KEY, out)
        out = _RE_URL_USERINFO.sub(rf"\1{REDACTED_VALUE}@", out)
        out = _RE_AUTH_SCHEME.sub(rf"\1 {REDACTED_VALUE}", out)
        out = _RE_GITHUB_TOKEN.sub(REDACTED_VALUE, out)
        out = _RE_GITHUB_PAT.sub(REDACTED_VALUE, out)
        out = _RE_GITLAB_PAT.sub(REDACTED_VALUE, out)
        out = _RE_API_KEY_PREFIX.sub(REDACTED_VALUE, out)
        out = _RE_GOOGLE_KEY.sub(REDACTED_VALUE, out)
        out = _RE_SLACK_TOKEN.sub(REDACTED_VALUE, out)
        out = _RE_AWS_KEY.sub(REDACTED_VALUE, out)
        out = _RE_JWT.sub(REDACTED_VALUE, out)

        def _kv_replace(match: re.Match[str]) -> str:
            val = match.group(3)
            if val == REDACTED_VALUE or val.startswith("[REDACTED"):
                return match.group(0)
            return f"{match.group(1)}{match.group(2)}{REDACTED_VALUE}"

        return _RE_KV_SECRET.sub(_kv_replace, out)

    def scrub_value(self, value: Any) -> Any:
        """Recursively scrub strings and sensitive keys in JSON-compatible values."""
        if value is None or isinstance(value, (bool, int, float)):
            return value
        if isinstance(value, str):
            return self.scrub_text(value)
        if isinstance(value, Mapping):
            cleaned: dict[str, Any] = {}
            for raw_k, raw_v in value.items():
                key = str(raw_k)
                if is_sensitive_key(key):
                    if isinstance(raw_v, (bool, int, float)) and "token" in key.lower():
                        cleaned[key] = raw_v
                    else:
                        cleaned[key] = REDACTED_VALUE
                else:
                    cleaned[key] = self.scrub_value(raw_v)
            return cleaned
        if isinstance(value, (list, tuple)):
            return [self.scrub_value(item) for item in value]
        return self.scrub_text(str(value))


def truncate_utf8_bytes(text: str, max_bytes: int) -> str:
    """Truncate text so its UTF-8 encoding is at most ``max_bytes`` bytes."""
    if max_bytes <= 0 or not text:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def _encode_json(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def format_bounded_json(
    value: Any,
    *,
    max_bytes: int,
    redactor: Redactor | None = None,
) -> str:
    """Redact ``value`` and serialize as UTF-8 JSON strictly bounded to ``max_bytes``."""
    effective_max = max(128, int(max_bytes))
    scrubber = redactor or Redactor()
    redacted = scrubber.scrub_value(value)

    encoded = _encode_json(redacted)
    if len(encoded) <= effective_max:
        return encoded.decode("utf-8")

    orig_bytes = len(encoded)
    if isinstance(redacted, dict):
        cp: dict[str, Any] = dict(redacted)
        cp["truncated"] = True
        cp["original_bytes"] = orig_bytes
        cp["max_bytes"] = effective_max

        for field in ("content", "excerpt", "body", "output"):
            raw_field = cp.get(field)
            if isinstance(raw_field, str) and raw_field:
                cp[field] = ""
                overhead = len(_encode_json(cp))
                budget = effective_max - overhead - 16
                while budget > 0:
                    cp[field] = truncate_utf8_bytes(raw_field, budget)
                    cand = _encode_json(cp)
                    if len(cand) <= effective_max:
                        return cand.decode("utf-8")
                    next_budget = (budget * 3) // 4
                    budget = next_budget if next_budget < budget else budget - 1
                cp[field] = ""

        for slice_field in ("hits", "chunks", "sources", "items"):
            arr = cp.get(slice_field)
            if not isinstance(arr, list) or not arr:
                continue
            total = len(arr)
            lo, hi = 0, total
            best = 0
            while lo <= hi:
                mid = (lo + hi) // 2
                cp[slice_field] = arr[:mid]
                cp["returned"] = mid
                cp["total"] = total
                cand = _encode_json(cp)
                if len(cand) <= effective_max:
                    best = mid
                    lo = mid + 1
                else:
                    hi = mid - 1
            cp[slice_field] = arr[:best]
            cp["returned"] = best
            cp["total"] = total
            cand = _encode_json(cp)
            if len(cand) <= effective_max:
                return cand.decode("utf-8")

    envelope: dict[str, Any] = {
        "truncated": True,
        "original_bytes": orig_bytes,
        "max_bytes": effective_max,
        "preview": "",
    }
    base_len = len(_encode_json(envelope))
    budget = effective_max - base_len - 16
    raw_text = encoded.decode("utf-8", errors="ignore")
    while budget > 0:
        envelope["preview"] = truncate_utf8_bytes(raw_text, budget)
        cand = _encode_json(envelope)
        if len(cand) <= effective_max:
            return cand.decode("utf-8")
        next_budget = (budget * 3) // 4
        budget = next_budget if next_budget < budget else budget - 1

    envelope.pop("preview", None)
    return _encode_json(envelope).decode("utf-8")
