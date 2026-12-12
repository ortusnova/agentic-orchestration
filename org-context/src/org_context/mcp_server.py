"""Permission-scoped MCP Streamable HTTP JSON-RPC 2.0 server for org-context."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import httpx

from .acl import (
    SCOPE_OPERATOR_PRIVATE,
    SPACE_PREFIX,
    ACLValidationError,
    CallerACL,
    normalize_principal,
    validate_acl_scope,
    validate_group,
    validate_namespace,
    validate_space_id,
    workstream_scope,
)
from .redact import (
    Redactor,
    collect_env_secrets,
    format_bounded_json,
    sanitize_url,
)
from .search import HybridSearcher
from .store import ContextStore

MCP_PROTOCOL_VERSION = "2025-06-18"
SERVER_NAME = "org-context"
SERVER_VERSION = "0.1.0"
DEFAULT_ROUTE_PATH = "/mcp/org-context"
DEFAULT_IDENTITY_HEADER = "X-Sortie-Worker-Identity"
DEFAULT_ALLOWED_FLOWS: tuple[str, ...] = ("mcp", "egress")
DEFAULT_MAX_REQUEST_BYTES = 1 << 20  # 1 MiB
DEFAULT_MAX_RESPONSE_BYTES = 64 << 10  # 64 KiB
DEFAULT_INTROSPECT_TIMEOUT = 10.0

ENV_SORTIE_URL = "ORG_CONTEXT_SORTIE_URL"
ENV_SORTIE_CONTROL_TOKEN = "ORG_CONTEXT_SORTIE_CONTROL_TOKEN"
ENV_SORTIE_CONTROL_TOKEN_FILE = "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE"
ENV_IDENTITY_HEADER = "ORG_CONTEXT_IDENTITY_HEADER"
ENV_ALLOWED_FLOWS = "ORG_CONTEXT_ALLOWED_FLOWS"
ENV_OPERATOR_TOKEN = "ORG_CONTEXT_OPERATOR_TOKEN"
ENV_OPERATOR_TOKEN_FILE = "ORG_CONTEXT_OPERATOR_TOKEN_FILE"
ENV_TRUST_OPERATOR_PROXY = "ORG_CONTEXT_TRUST_OPERATOR_PROXY"
ENV_TRUST_USER_PROXY = "ORG_CONTEXT_TRUST_USER_PROXY"
ENV_OPERATOR_USER_HEADER = "ORG_CONTEXT_OPERATOR_USER_HEADER"
ENV_OPERATOR_GROUPS_HEADER = "ORG_CONTEXT_OPERATOR_GROUPS_HEADER"
ENV_OPERATOR_GROUPS = "ORG_CONTEXT_OPERATOR_GROUPS"
ENV_OPERATOR_PROXY_SECRET = "ORG_CONTEXT_OPERATOR_PROXY_SECRET"
ENV_OPERATOR_PROXY_SECRET_FILE = "ORG_CONTEXT_OPERATOR_PROXY_SECRET_FILE"

RPC_PARSE_ERROR = -32700
RPC_INVALID_REQUEST = -32600
RPC_METHOD_NOT_FOUND = -32601
RPC_INVALID_PARAMS = -32602
RPC_INTERNAL_ERROR = -32603
RPC_UNAUTHORIZED = -32001
RPC_FORBIDDEN = -32003
RPC_NOT_FOUND = -32004

TOOL_SEARCH_ORG_CONTEXT = "search_org_context"
TOOL_GET_CONTEXT_DOC = "get_context_doc"
TOOL_LIST_CONTEXT_SOURCES = "list_context_sources"

_READ_ONLY_ANNOTATIONS: dict[str, bool] = {
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
}

logger = logging.getLogger("org_context.mcp")


class AuthError(PermissionError):
    """HTTP-level authentication or authorization refusal."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = int(status)
        self.message = message


class IntrospectionUnavailableError(RuntimeError):
    """Raised when Sortie token introspection cannot be reached (maps to 503)."""


class BadArgsError(ValueError):
    """Raised when MCP tool arguments fail schema validation."""


class ForbiddenToolError(PermissionError):
    """Raised when a tool call requests resources/scopes outside caller authority."""


class DocumentNotFoundError(LookupError):
    """Raised when a requested document does not exist or is outside caller scope."""


@dataclass(frozen=True)
class SortieGrant:
    """Verified job-token grant returned by Sortie ``POST /api/v1/tokens/introspect``."""

    job: str
    attempt: int
    flow: str
    workstream_id: str = ""
    allowed_mcp: tuple[str, ...] = ()
    principal: str = ""
    groups: tuple[str, ...] = ()

    @property
    def effective_workstream(self) -> str:
        ws = self.workstream_id.strip()
        return ws if ws else self.job.strip()


@dataclass(frozen=True)
class CallerPrincipal:
    """Authenticated caller principal and bound fail-closed ``CallerACL``."""

    subject: str
    auth_kind: Literal["worker_token", "operator_token", "operator_proxy", "user_proxy"]
    acl: CallerACL
    is_operator: bool
    job: str = ""
    attempt: int = 0
    flow: str = ""
    workstream_id: str = ""
    allowed_mcp: tuple[str, ...] = ()
    principal: str = ""
    groups: tuple[str, ...] = ()


class SortieIntrospector:
    """Client for Sortie's ``POST /api/v1/tokens/introspect`` endpoint."""

    def __init__(
        self,
        sortie_url: str,
        control_token: str,
        *,
        timeout_seconds: float = DEFAULT_INTROSPECT_TIMEOUT,
        transport: httpx.BaseTransport | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        cleaned_url = sortie_url.strip().rstrip("/")
        parsed = urlparse(cleaned_url)
        if (
            parsed.scheme not in ("http", "https")
            or not parsed.netloc
            or parsed.username is not None
            or parsed.password is not None
        ):
            raise ValueError(
                f"sortie_url must be an http(s) URL without userinfo, got {sortie_url!r}"
            )
        cleaned_tok = control_token.strip()
        if not cleaned_tok:
            raise ValueError("Sortie control_token is required")
        self._introspect_url = f"{cleaned_url}/api/v1/tokens/introspect"
        self._control_token = cleaned_tok
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.Client(timeout=timeout_seconds, transport=transport)
        )

    @property
    def control_token(self) -> str:
        return self._control_token

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def introspect(self, token: str) -> SortieGrant | None:
        """Introspect a worker job token; return ``None`` on 404 or raise on outage."""
        cleaned = token.strip()
        if not cleaned:
            return None
        try:
            resp = self._client.post(
                self._introspect_url,
                json={"token": cleaned},
                headers={
                    "Authorization": f"Bearer {self._control_token}",
                    "Content-Type": "application/json",
                },
            )
        except httpx.HTTPError as exc:
            raise IntrospectionUnavailableError(
                f"Sortie introspection request failed: {exc}"
            ) from exc

        if resp.status_code == HTTPStatus.NOT_FOUND:
            return None
        if resp.status_code != HTTPStatus.OK:
            raise IntrospectionUnavailableError(
                f"Sortie introspection returned HTTP {resp.status_code}"
            )
        try:
            data = resp.json()
        except ValueError as exc:
            raise IntrospectionUnavailableError(
                "Sortie introspection returned invalid JSON"
            ) from exc
        if not isinstance(data, dict):
            raise IntrospectionUnavailableError("Sortie introspection body is not an object")

        raw_allowed = data.get("allowed_mcp") or ()
        if not isinstance(raw_allowed, list):
            raw_allowed = ()
        raw_groups = data.get("groups") or ()
        if isinstance(raw_groups, str):
            parsed_groups = tuple(sorted(_parse_groups(raw_groups)))
        elif isinstance(raw_groups, list):
            parsed_groups = tuple(sorted({str(g).strip() for g in raw_groups if str(g).strip()}))
        else:
            parsed_groups = ()
        raw_principal = str(data.get("principal") or data.get("user") or "").strip()
        return SortieGrant(
            job=str(data.get("job", "")),
            attempt=int(data.get("attempt", 0) or 0),
            flow=str(data.get("flow", "")),
            workstream_id=str(data.get("workstream_id", "")),
            allowed_mcp=tuple(str(item) for item in raw_allowed if str(item).strip()),
            principal=raw_principal,
            groups=parsed_groups,
        )


def _header_values(headers: Any, name: str) -> list[str]:
    target = name.lower()
    if hasattr(headers, "get_all"):
        # email.message.Message (BaseHTTPRequestHandler.headers)
        vals: list[str] = []
        for k, v in headers.items():
            if k.lower() == target:
                vals.append(str(v))
        return vals
    if hasattr(headers, "get_list"):
        # httpx.Headers
        return [str(v) for v in headers.get_list(name, split_commas=False)]
    if isinstance(headers, Mapping):
        for k, v in headers.items():
            if str(k).lower() == target:
                return [str(v)]
        return []
    return [str(v) for k, v in headers if str(k).lower() == target]


def _first_header(headers: Any, name: str) -> str:
    vals = _header_values(headers, name)
    return vals[0].strip() if vals else ""


def _extract_single_bearer(headers: Any) -> tuple[str, bool, bool]:
    """Return ``(token, ok, had_header)`` enforcing a single valid Bearer header."""
    vals = _header_values(headers, "Authorization")
    if not vals:
        return ("", False, False)
    if len(vals) != 1:
        return ("", False, True)
    raw = vals[0]
    if len(raw) <= 7 or raw[:7].lower() != "bearer ":
        return ("", False, True)
    tok = raw[7:].strip()
    if not tok:
        return ("", False, True)
    return (tok, True, True)


def _parse_groups(raw: str) -> set[str]:
    if not raw.strip():
        return set()
    return {part.strip() for part in raw.replace("|", ",").split(",") if part.strip()}


def _sha256_digest(text: str) -> bytes:
    return hashlib.sha256(text.encode("utf-8")).digest()


def _matches_any_digest(candidate: str, digests: Sequence[bytes]) -> bool:
    cand_digest = _sha256_digest(candidate)
    matched = False
    for expected in digests:
        if hmac.compare_digest(cand_digest, expected):
            matched = True
    return matched


@dataclass
class AuthenticatorConfig:
    """Configuration for fail-closed caller authentication and scope binding."""

    introspector: SortieIntrospector | None = None
    introspect_fn: Callable[[str], SortieGrant | None] | None = None
    identity_header: str = DEFAULT_IDENTITY_HEADER
    allowed_flows: tuple[str, ...] = DEFAULT_ALLOWED_FLOWS
    server_name: str = SERVER_NAME
    operator_tokens: tuple[str, ...] = ()
    trust_operator_proxy: bool = False
    trust_user_proxy: bool = False
    operator_proxy_user_header: str = "X-authentik-username"
    operator_proxy_groups_header: str = "X-authentik-groups"
    operator_proxy_groups: tuple[str, ...] = ("operators", "approvers")
    operator_proxy_secret: str | None = None
    operator_proxy_secret_header: str = "X-Org-Context-Proxy-Secret"


def _read_secret_value(direct: str | None, file_path: str | None) -> str | None:
    if file_path:
        cleaned = file_path.strip()
        if cleaned:
            val = Path(cleaned).read_text(encoding="utf-8").strip()
            return val or None
    if direct:
        cleaned = direct.strip()
        return cleaned or None
    return None


def authenticator_config_from_env(
    env: Mapping[str, str] | None = None,
) -> AuthenticatorConfig:
    """Build ``AuthenticatorConfig`` from ``ORG_CONTEXT_*`` environment variables."""
    env_map = os.environ if env is None else env
    sortie_url = env_map.get(ENV_SORTIE_URL, "").strip()
    sortie_ctrl = _read_secret_value(
        env_map.get(ENV_SORTIE_CONTROL_TOKEN),
        env_map.get(ENV_SORTIE_CONTROL_TOKEN_FILE),
    )
    introspector: SortieIntrospector | None = None
    if sortie_url and sortie_ctrl:
        introspector = SortieIntrospector(sortie_url, sortie_ctrl)

    op_token = _read_secret_value(
        env_map.get(ENV_OPERATOR_TOKEN),
        env_map.get(ENV_OPERATOR_TOKEN_FILE),
    )
    op_tokens = (op_token,) if op_token else ()

    raw_flows = env_map.get(ENV_ALLOWED_FLOWS, "").strip()
    allowed_flows = (
        tuple(f.strip() for f in raw_flows.split(",") if f.strip())
        if raw_flows
        else DEFAULT_ALLOWED_FLOWS
    )
    trust_proxy = env_map.get(ENV_TRUST_OPERATOR_PROXY, "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    trust_user_proxy = env_map.get(ENV_TRUST_USER_PROXY, "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    raw_groups = env_map.get(ENV_OPERATOR_GROUPS, "").strip()
    op_groups = (
        tuple(g.strip() for g in raw_groups.split(",") if g.strip())
        if raw_groups
        else ("operators", "approvers")
    )
    proxy_secret = _read_secret_value(
        env_map.get(ENV_OPERATOR_PROXY_SECRET),
        env_map.get(ENV_OPERATOR_PROXY_SECRET_FILE),
    )
    return AuthenticatorConfig(
        introspector=introspector,
        identity_header=(
            env_map.get(ENV_IDENTITY_HEADER, DEFAULT_IDENTITY_HEADER).strip()
            or DEFAULT_IDENTITY_HEADER
        ),
        allowed_flows=allowed_flows,
        operator_tokens=op_tokens,
        trust_operator_proxy=trust_proxy,
        trust_user_proxy=trust_user_proxy,
        operator_proxy_user_header=(
            env_map.get(ENV_OPERATOR_USER_HEADER, "X-authentik-username").strip()
            or "X-authentik-username"
        ),
        operator_proxy_groups_header=(
            env_map.get(ENV_OPERATOR_GROUPS_HEADER, "X-authentik-groups").strip()
            or "X-authentik-groups"
        ),
        operator_proxy_groups=op_groups,
        operator_proxy_secret=proxy_secret,
    )


class OrgContextAuthenticator:
    """Fail-closed authenticator for Pomerium+Sortie job tokens and operator scopes."""

    def __init__(self, config: AuthenticatorConfig) -> None:
        self._cfg = config
        self._introspect = (
            config.introspect_fn
            if config.introspect_fn is not None
            else (config.introspector.introspect if config.introspector is not None else None)
        )
        self._operator_digests = tuple(
            _sha256_digest(tok.strip())
            for tok in config.operator_tokens
            if tok and tok.strip()
        )
        self._proxy_secret_digest = (
            _sha256_digest(config.operator_proxy_secret.strip())
            if config.operator_proxy_secret and config.operator_proxy_secret.strip()
            else None
        )

    @property
    def secret_values(self) -> list[str]:
        secrets: list[str] = []
        if self._cfg.introspector is not None:
            secrets.append(self._cfg.introspector.control_token)
        secrets.extend(t for t in self._cfg.operator_tokens if t)
        if self._cfg.operator_proxy_secret:
            secrets.append(self._cfg.operator_proxy_secret)
        return secrets

    def authenticate(self, headers: Any) -> CallerPrincipal:
        """Authenticate headers fail-closed and return a bound ``CallerPrincipal``."""
        worker = _first_header(headers, self._cfg.identity_header)
        token, bearer_ok, had_auth = _extract_single_bearer(headers)

        # 1. Sandboxed worker path (Pomerium X-Sortie-Worker-Identity present).
        if worker:
            if not bearer_ok:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "missing or invalid bearer job token",
                )
            if self._introspect is None:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "job-token introspection is not configured",
                )
            try:
                grant = self._introspect(token)
            except IntrospectionUnavailableError as exc:
                raise AuthError(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "token introspection temporarily unavailable",
                ) from exc

            if grant is None:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "unknown or expired job token",
                )
            if grant.flow not in self._cfg.allowed_flows:
                raise AuthError(
                    HTTPStatus.FORBIDDEN,
                    f"job token flow {grant.flow!r} is not permitted for org-context MCP",
                )
            if grant.allowed_mcp and self._cfg.server_name not in grant.allowed_mcp:
                raise AuthError(
                    HTTPStatus.FORBIDDEN,
                    f"job token is not scoped for MCP server {self._cfg.server_name!r}",
                )

            try:
                norm_principal = (
                    normalize_principal(grant.principal) if grant.principal.strip() else ""
                )
                norm_groups = tuple(sorted({validate_group(g) for g in grant.groups if g.strip()}))
            except ACLValidationError as exc:
                raise AuthError(
                    HTTPStatus.FORBIDDEN,
                    f"invalid principal or group in token grant: {exc}",
                ) from exc

            ws_id = grant.effective_workstream
            if ws_id:
                try:
                    acl = CallerACL.for_workstream(
                        ws_id,
                        include_public=True,
                        principal=norm_principal,
                        groups=norm_groups,
                    )
                except ACLValidationError as exc:
                    raise AuthError(
                        HTTPStatus.FORBIDDEN,
                        f"invalid workstream scope in token grant: {exc}",
                    ) from exc
            else:
                acl = CallerACL.for_public(principal=norm_principal, groups=norm_groups)

            if SCOPE_OPERATOR_PRIVATE in acl.scopes:  # pragma: no cover - defensive invariant
                raise AuthError(
                    HTTPStatus.FORBIDDEN,
                    "operator-private scope is strictly denied to sandbox job tokens",
                )

            return CallerPrincipal(
                subject=worker,
                auth_kind="worker_token",
                acl=acl,
                is_operator=False,
                job=grant.job,
                attempt=grant.attempt,
                flow=grant.flow,
                workstream_id=ws_id,
                allowed_mcp=grant.allowed_mcp,
                principal=norm_principal,
                groups=norm_groups,
            )

        # 2. Operator Bearer token path (no worker identity header).
        if had_auth:
            if not bearer_ok:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "missing or invalid bearer token",
                )
            if not self._operator_digests:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "missing worker identity header",
                )
            if not _matches_any_digest(token, self._operator_digests):
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "invalid bearer token",
                )
            extra_ws = _parse_workstreams_header(
                _first_header(headers, "X-Org-Context-Workstreams")
            )
            return CallerPrincipal(
                subject="operator",
                auth_kind="operator_token",
                acl=CallerACL.for_operator(workstream_ids=extra_ws, include_public=True),
                is_operator=True,
            )

        # 3. Reverse-proxy forward-auth path (Authentik operator or user proxy).
        if self._cfg.trust_operator_proxy or self._cfg.trust_user_proxy:
            if self._proxy_secret_digest is not None:
                got_secret = _first_header(headers, self._cfg.operator_proxy_secret_header)
                if not got_secret or not hmac.compare_digest(
                    _sha256_digest(got_secret),
                    self._proxy_secret_digest,
                ):
                    raise AuthError(
                        HTTPStatus.UNAUTHORIZED,
                        "missing or invalid operator proxy secret",
                    )

            user = _first_header(headers, self._cfg.operator_proxy_user_header)
            if not user:
                raise AuthError(
                    HTTPStatus.UNAUTHORIZED,
                    "missing operator proxy identity header",
                )
            groups = _parse_groups(
                _first_header(headers, self._cfg.operator_proxy_groups_header)
            )
            try:
                norm_principal = normalize_principal(user)
                norm_groups = tuple(sorted({validate_group(g) for g in groups if g.strip()}))
            except ACLValidationError as exc:
                raise AuthError(
                    HTTPStatus.FORBIDDEN,
                    f"invalid proxy identity or group: {exc}",
                ) from exc

            allowed_groups = set(self._cfg.operator_proxy_groups)
            is_op = bool(
                self._cfg.trust_operator_proxy
                and (not allowed_groups or bool(groups & allowed_groups))
            )
            if is_op:
                extra_ws = _parse_workstreams_header(
                    _first_header(headers, "X-Org-Context-Workstreams")
                )
                return CallerPrincipal(
                    subject=user,
                    auth_kind="operator_proxy",
                    acl=CallerACL.for_operator(
                        workstream_ids=extra_ws,
                        include_public=True,
                        principal=norm_principal,
                        groups=norm_groups,
                    ),
                    is_operator=True,
                    principal=norm_principal,
                    groups=norm_groups,
                )

            if self._cfg.trust_user_proxy:
                return CallerPrincipal(
                    subject=user,
                    auth_kind="user_proxy",
                    acl=CallerACL.for_user(
                        norm_principal,
                        norm_groups,
                        include_public=True,
                    ),
                    is_operator=False,
                    principal=norm_principal,
                    groups=norm_groups,
                )

            raise AuthError(
                HTTPStatus.FORBIDDEN,
                "operator proxy caller lacks authorized operator group",
            )

        raise AuthError(
            HTTPStatus.UNAUTHORIZED,
            "authentication required",
        )


def _parse_workstreams_header(raw: str) -> tuple[str, ...]:
    if not raw:
        return ()
    items = [part.strip() for part in raw.split(",") if part.strip()]
    for ws in items:
        try:
            workstream_scope(ws)
        except ACLValidationError as exc:
            raise AuthError(
                HTTPStatus.BAD_REQUEST,
                f"invalid workstream identifier in header: {exc}",
            ) from exc
    return tuple(items)


def _opt_str(args: Mapping[str, Any], key: str) -> str:
    val = args.get(key)
    if val is None:
        return ""
    if not isinstance(val, str):
        raise BadArgsError(f"{key!r} must be a string")
    return val.strip()


def _req_str(args: Mapping[str, Any], key: str) -> str:
    val = _opt_str(args, key)
    if not val:
        raise BadArgsError(f"missing required {key!r}")
    return val


def _opt_int(
    args: Mapping[str, Any],
    key: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    val = args.get(key)
    if val is None:
        return default
    if isinstance(val, bool):
        raise BadArgsError(f"{key!r} must be an integer")
    if isinstance(val, int):
        parsed = val
    elif isinstance(val, float) and val.is_integer():
        parsed = int(val)
    elif isinstance(val, str) and val.strip():
        try:
            parsed = int(val.strip())
        except ValueError as exc:
            raise BadArgsError(f"{key!r} must be an integer") from exc
    else:
        raise BadArgsError(f"{key!r} must be an integer")

    if parsed < minimum:
        return minimum
    if parsed > maximum:
        return maximum
    return parsed


def _opt_str_list(args: Mapping[str, Any], key: str) -> list[str] | None:
    val = args.get(key)
    if val is None:
        return None
    if not isinstance(val, list):
        raise BadArgsError(f"{key!r} must be an array of strings")
    out: list[str] = []
    for elem in val:
        if not isinstance(elem, str):
            raise BadArgsError(f"{key!r} elements must be strings")
        cleaned = elem.strip()
        if cleaned:
            out.append(cleaned)
    return out


def _valid_rpc_id(rpc_id: Any) -> bool:
    if rpc_id is None:
        return True
    if isinstance(rpc_id, bool):
        return False
    return isinstance(rpc_id, (str, int, float))


@dataclass
class MCPServerConfig:
    """Configuration for ``OrgContextMCPServer``."""

    route_path: str = DEFAULT_ROUTE_PATH
    max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES
    extra_secrets: tuple[str, ...] = ()


def tool_descriptors() -> list[dict[str, Any]]:
    """Return MCP 2025-06-18 tool descriptors for org-context (all read-only)."""
    return [
        {
            "name": TOOL_SEARCH_ORG_CONTEXT,
            "description": (
                "Hybrid pgvector + full-text RRF search over indexed organizational "
                "context (Forgejo repos, specs, ADRs, runbooks) scoped strictly to "
                "caller ACL."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Natural language or keyword search query.",
                    },
                    "source_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of context source IDs to filter.",
                    },
                    "acl_scope": {
                        "type": "string",
                        "description": (
                            "Optional ACL scope filter within caller authority "
                            "(operator-private is denied to sandbox job tokens)."
                        ),
                    },
                    "workstream_id": {
                        "type": "string",
                        "description": "Optional workstream ID filter within caller authority.",
                    },
                    "namespace": {
                        "type": "string",
                        "description": "Optional namespace filter within caller authority.",
                    },
                    "space_id": {
                        "type": "string",
                        "description": (
                            "Optional OpenCloud Space ID filter (strictly enforced against "
                            "caller's verified principal and Authentik groups)."
                        ),
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum search hits to return (default 10, max 50).",
                    },
                },
                "required": ["query"],
            },
            "annotations": dict(_READ_ONLY_ANNOTATIONS),
        },
        {
            "name": TOOL_GET_CONTEXT_DOC,
            "description": (
                "Fetch an authorized organizational context document and its ordered "
                "chunks by doc_id or (source_id, path), respecting caller ACL scope."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "doc_id": {
                        "type": "string",
                        "description": "Document ID returned by search_org_context.",
                    },
                    "source_id": {
                        "type": "string",
                        "description": "Context source ID (used with path).",
                    },
                    "path": {
                        "type": "string",
                        "description": "Repository-relative path within source_id.",
                    },
                    "max_chunks": {
                        "type": "integer",
                        "description": "Maximum chunks to include (default 50, max 200).",
                    },
                },
            },
            "annotations": dict(_READ_ONLY_ANNOTATIONS),
        },
        {
            "name": TOOL_LIST_CONTEXT_SOURCES,
            "description": (
                "List indexed organizational context sources (Forgejo repositories, "
                "specs, docs, runbooks) visible within caller ACL scope."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source_type": {
                        "type": "string",
                        "description": (
                            "Optional source_type filter (git, specs, docs, runbook, webdav)."
                        ),
                    },
                    "namespace": {
                        "type": "string",
                        "description": "Optional namespace filter within caller authority.",
                    },
                    "space_id": {
                        "type": "string",
                        "description": (
                            "Optional OpenCloud Space ID filter within caller authority."
                        ),
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum sources to return (default 50, max 200).",
                    },
                },
            },
            "annotations": dict(_READ_ONLY_ANNOTATIONS),
        },
    ]


class OrgContextMCPServer:
    """Permission-scoped MCP Streamable HTTP JSON-RPC 2.0 server."""

    def __init__(
        self,
        store: ContextStore,
        searcher: HybridSearcher,
        *,
        authenticator: OrgContextAuthenticator | None = None,
        config: MCPServerConfig | None = None,
        redactor: Redactor | None = None,
    ) -> None:
        cfg = config or MCPServerConfig()
        route = cfg.route_path.strip().rstrip("/") or DEFAULT_ROUTE_PATH
        if not route.startswith("/"):
            raise ValueError(f"route_path must start with '/', got {cfg.route_path!r}")

        self._store = store
        self._searcher = searcher
        self._auth = authenticator
        self._route_path = route
        self._max_request_bytes = max(1024, int(cfg.max_request_bytes))
        self._max_response_bytes = max(256, int(cfg.max_response_bytes))

        secret_pool = list(collect_env_secrets())
        secret_pool.extend(cfg.extra_secrets)
        if authenticator is not None:
            secret_pool.extend(authenticator.secret_values)
        base_redactor = redactor or Redactor()
        self._redactor = base_redactor.with_secrets(secret_pool)
        self._descriptors = tool_descriptors()

    @property
    def route_path(self) -> str:
        return self._route_path

    @property
    def redactor(self) -> Redactor:
        return self._redactor

    def matches_mcp_path(self, path: str) -> bool:
        clean = path.split("?", 1)[0].rstrip("/") or "/"
        return clean in (
            self._route_path,
            f"{self._route_path}/mcp",
            "/mcp",
            "/",
        )

    def handle_http(
        self,
        method: str,
        path: str,
        headers: Any,
        body: bytes,
    ) -> tuple[int, dict[str, str], bytes]:
        """Process one HTTP request and return ``(status, headers, body_bytes)``."""
        clean_path = path.split("?", 1)[0].rstrip("/") or "/"
        upper_method = method.upper()

        if clean_path == "/healthz" and upper_method in ("GET", "HEAD"):
            payload = {"status": "ok", "server": SERVER_NAME, "version": SERVER_VERSION}
            raw = b"" if upper_method == "HEAD" else json.dumps(payload).encode("utf-8")
            return (
                HTTPStatus.OK,
                {"Content-Type": "application/json", "Cache-Control": "no-store"},
                raw,
            )

        if clean_path == "/readyz" and upper_method in ("GET", "HEAD"):
            try:
                self._store.applied_migrations()
            except Exception as exc:
                err_msg = self._redactor.scrub_text(str(exc))
                payload = {"status": "unavailable", "error": err_msg}
                raw = b"" if upper_method == "HEAD" else json.dumps(payload).encode("utf-8")
                return (
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"Content-Type": "application/json", "Cache-Control": "no-store"},
                    raw,
                )
            payload = {"status": "ready", "backend": self._store.backend_name}
            raw = b"" if upper_method == "HEAD" else json.dumps(payload).encode("utf-8")
            return (
                HTTPStatus.OK,
                {"Content-Type": "application/json", "Cache-Control": "no-store"},
                raw,
            )

        if not self.matches_mcp_path(clean_path):
            return (
                HTTPStatus.NOT_FOUND,
                {"Content-Type": "application/json", "Cache-Control": "no-store"},
                json.dumps({"error": "not found"}).encode("utf-8"),
            )

        if self._auth is None:
            return self._rpc_response(
                HTTPStatus.UNAUTHORIZED,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_UNAUTHORIZED,
                        "message": "unauthorized: authenticator not configured",
                    },
                },
                extra_headers={"WWW-Authenticate": 'Bearer realm="org-context-mcp"'},
            )

        try:
            caller = self._auth.authenticate(headers)
        except AuthError as exc:
            resp_headers: dict[str, str] = {}
            if exc.status == HTTPStatus.UNAUTHORIZED:
                resp_headers["WWW-Authenticate"] = 'Bearer realm="org-context-mcp"'
            if exc.status == HTTPStatus.SERVICE_UNAVAILABLE:
                resp_headers["Retry-After"] = "1"
            rpc_code = (
                RPC_FORBIDDEN if exc.status == HTTPStatus.FORBIDDEN else RPC_UNAUTHORIZED
            )
            return self._rpc_response(
                exc.status,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": rpc_code,
                        "message": self._redactor.scrub_text(exc.message),
                        "data": {"http_status": exc.status},
                    },
                },
                extra_headers=resp_headers,
            )

        if upper_method in ("PUT", "PATCH", "DELETE"):
            return self._rpc_response(
                HTTPStatus.FORBIDDEN,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_FORBIDDEN,
                        "message": (
                            f"forbidden: mutating HTTP verb {upper_method} is rejected "
                            f"on read-only MCP server {SERVER_NAME}"
                        ),
                        "data": {
                            "http_status": int(HTTPStatus.FORBIDDEN),
                            "code": "mutating_verb_forbidden",
                        },
                    },
                },
            )

        if upper_method != "POST":
            return self._rpc_response(
                HTTPStatus.METHOD_NOT_ALLOWED,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_INVALID_REQUEST,
                        "message": "method not allowed: POST required for MCP JSON-RPC",
                    },
                },
                extra_headers={"Allow": "POST"},
            )

        if len(body) > self._max_request_bytes:
            return self._rpc_response(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_INVALID_REQUEST,
                        "message": "request body too large",
                    },
                },
            )

        trimmed = body.lstrip()
        if trimmed.startswith(b"["):
            return self._rpc_response(
                HTTPStatus.OK,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_INVALID_REQUEST,
                        "message": "batch JSON-RPC requests are not supported",
                    },
                },
            )

        try:
            req = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return self._rpc_response(
                HTTPStatus.OK,
                {
                    "jsonrpc": "2.0",
                    "error": {"code": RPC_PARSE_ERROR, "message": "parse error"},
                },
            )

        if not isinstance(req, dict):
            return self._rpc_response(
                HTTPStatus.OK,
                {
                    "jsonrpc": "2.0",
                    "error": {
                        "code": RPC_INVALID_REQUEST,
                        "message": "invalid JSON-RPC 2.0 request",
                    },
                },
            )

        has_id = "id" in req
        rpc_id = req.get("id")
        method_name = req.get("method")
        if (
            req.get("jsonrpc") != "2.0"
            or not isinstance(method_name, str)
            or not method_name
            or (has_id and not _valid_rpc_id(rpc_id))
        ):
            return self._rpc_response(
                HTTPStatus.OK,
                {
                    "jsonrpc": "2.0",
                    "id": rpc_id if (has_id and _valid_rpc_id(rpc_id)) else None,
                    "error": {
                        "code": RPC_INVALID_REQUEST,
                        "message": "invalid JSON-RPC 2.0 request",
                    },
                },
            )

        status, resp_obj = self._dispatch_rpc(caller, req, has_id=has_id)
        if resp_obj is None:
            return (HTTPStatus.ACCEPTED, {"Cache-Control": "no-store"}, b"")
        return self._rpc_response(status, resp_obj)

    def _rpc_response(
        self,
        status: int,
        payload: dict[str, Any],
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        headers = {"Content-Type": "application/json", "Cache-Control": "no-store"}
        if extra_headers:
            headers.update(extra_headers)
        return (int(status), headers, json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    def _dispatch_rpc(
        self,
        caller: CallerPrincipal,
        req: dict[str, Any],
        *,
        has_id: bool,
    ) -> tuple[int, dict[str, Any] | None]:
        notification = not has_id or req.get("id") is None
        rpc_id = req.get("id")
        method_name = req["method"]

        if method_name in ("notifications/initialized", "notifications/cancelled"):
            return (HTTPStatus.ACCEPTED, None)

        resp: dict[str, Any] = {"jsonrpc": "2.0", "id": rpc_id}

        if method_name == "initialize":
            resp["result"] = {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                "instructions": (
                    "Read-only permission-scoped organizational context MCP server "
                    "backed by pgvector + tsvector RRF hybrid search. Enforces caller "
                    "ACL scope fail-closed and exposes zero raw repository credentials."
                ),
            }
        elif method_name == "ping":
            resp["result"] = {}
        elif method_name == "tools/list":
            resp["result"] = {"tools": self._descriptors}
        elif method_name == "tools/call":
            status, result, rpc_error = self._call_tool(caller, req.get("params"))
            if rpc_error is not None:
                resp["error"] = rpc_error
                if notification and status != HTTPStatus.FORBIDDEN:
                    return (HTTPStatus.ACCEPTED, None)
                return (status, resp)
            resp["result"] = result
        else:
            if notification:
                return (HTTPStatus.ACCEPTED, None)
            resp["error"] = {"code": RPC_METHOD_NOT_FOUND, "message": "method not found"}

        if notification:
            return (HTTPStatus.ACCEPTED, None)
        return (HTTPStatus.OK, resp)

    def _call_tool(
        self,
        caller: CallerPrincipal,
        params: Any,
    ) -> tuple[int, dict[str, Any] | None, dict[str, Any] | None]:
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return (
                HTTPStatus.OK,
                None,
                {"code": RPC_INVALID_PARAMS, "message": "invalid params: expected object"},
            )
        tool_name = params.get("name")
        if not isinstance(tool_name, str) or not tool_name:
            return (
                HTTPStatus.OK,
                None,
                {"code": RPC_INVALID_PARAMS, "message": "invalid params: missing tool name"},
            )
        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return (
                HTTPStatus.OK,
                None,
                {
                    "code": RPC_INVALID_PARAMS,
                    "message": "invalid params: arguments must be an object",
                },
            )

        handlers = {
            TOOL_SEARCH_ORG_CONTEXT: self._tool_search_org_context,
            TOOL_GET_CONTEXT_DOC: self._tool_get_context_doc,
            TOOL_LIST_CONTEXT_SOURCES: self._tool_list_context_sources,
        }
        handler = handlers.get(tool_name)
        if handler is None:
            return (
                HTTPStatus.OK,
                None,
                {"code": RPC_INVALID_PARAMS, "message": f"unknown tool {tool_name!r}"},
            )

        try:
            payload = handler(caller, arguments)
        except BadArgsError as exc:
            return (
                HTTPStatus.OK,
                None,
                {
                    "code": RPC_INVALID_PARAMS,
                    "message": self._redactor.scrub_text(str(exc)),
                },
            )
        except ForbiddenToolError as exc:
            return (
                HTTPStatus.FORBIDDEN,
                None,
                {
                    "code": RPC_FORBIDDEN,
                    "message": self._redactor.scrub_text(str(exc)),
                    "data": {"http_status": int(HTTPStatus.FORBIDDEN), "code": "forbidden"},
                },
            )
        except DocumentNotFoundError as exc:
            return (
                HTTPStatus.NOT_FOUND,
                None,
                {
                    "code": RPC_NOT_FOUND,
                    "message": self._redactor.scrub_text(str(exc)),
                    "data": {"http_status": int(HTTPStatus.NOT_FOUND), "code": "not_found"},
                },
            )
        except Exception as exc:
            logger.warning("org-context MCP tool %s failed: %s", tool_name, exc)
            err_text = format_bounded_json(
                {"error": str(exc)},
                max_bytes=self._max_response_bytes,
                redactor=self._redactor,
            )
            return (
                HTTPStatus.OK,
                {"content": [{"type": "text", "text": err_text}], "isError": True},
                None,
            )

        text = format_bounded_json(
            payload,
            max_bytes=self._max_response_bytes,
            redactor=self._redactor,
        )
        return (HTTPStatus.OK, {"content": [{"type": "text", "text": text}]}, None)

    def _effective_acl(
        self,
        caller: CallerPrincipal,
        args: Mapping[str, Any],
    ) -> CallerACL:
        # Reject any attempt by a caller to spoof principal or group attributes in tool args.
        for forbidden_key in ("principal", "owner_principal", "groups", "allowed_groups"):
            if forbidden_key in args and args.get(forbidden_key) is not None:
                raise ForbiddenToolError(
                    f"argument {forbidden_key!r} cannot be overridden; "
                    "identity is bound by authentication"
                )

        req_scope = _opt_str(args, "acl_scope") or _opt_str(args, "scope")
        req_ws = _opt_str(args, "workstream_id")
        req_ns = _opt_str(args, "namespace")
        req_space = _opt_str(args, "space_id")

        if req_scope:
            try:
                norm_scope = validate_acl_scope(req_scope)
            except ACLValidationError as exc:
                raise BadArgsError(str(exc)) from exc
        else:
            norm_scope = ""

        if req_ws:
            try:
                ws_scope = workstream_scope(req_ws)
            except ACLValidationError as exc:
                raise BadArgsError(str(exc)) from exc
            if norm_scope and norm_scope != ws_scope:
                raise BadArgsError(
                    f"conflicting acl_scope {norm_scope!r} and workstream_id {req_ws!r}"
                )
            norm_scope = ws_scope

        space_ids: frozenset[str] | None = caller.acl.space_ids
        if req_space:
            try:
                norm_space = validate_space_id(req_space)
            except ACLValidationError as exc:
                raise BadArgsError(str(exc)) from exc
            if space_ids is not None and norm_space not in space_ids:
                raise ForbiddenToolError(f"space_id {norm_space!r} is outside caller authority")
            space_ids = frozenset({norm_space})

        if norm_scope.startswith(SPACE_PREFIX):
            scope_space = norm_scope[len(SPACE_PREFIX) :]
            if req_space and scope_space != norm_space:
                raise BadArgsError(
                    f"conflicting acl_scope {norm_scope!r} and space_id {req_space!r}"
                )
            if caller.acl.space_ids is not None and scope_space not in caller.acl.space_ids:
                raise ForbiddenToolError(f"acl_scope {norm_scope!r} is outside caller authority")
            space_ids = frozenset({scope_space})
            norm_scope = ""
        elif norm_scope and req_space:
            raise BadArgsError(
                f"conflicting non-space acl_scope {norm_scope!r} and space_id {req_space!r}"
            )

        if req_ns:
            try:
                norm_ns = validate_namespace(req_ns)
            except ACLValidationError as exc:
                raise BadArgsError(str(exc)) from exc
            if caller.acl.namespaces is not None and norm_ns not in caller.acl.namespaces:
                raise ForbiddenToolError(
                    f"namespace {norm_ns!r} is outside caller authority"
                )
            namespaces: frozenset[str] | None = frozenset({norm_ns})
        else:
            namespaces = caller.acl.namespaces

        # When the caller explicitly narrows to a non-space scope (e.g. "public" or
        # "workstream:<id>"), omit space identity so space records do not widen results.
        eff_principal = "" if norm_scope else caller.acl.principal
        eff_groups = frozenset() if norm_scope else caller.acl.groups
        eff_space_ids = None if norm_scope else space_ids

        # Enforce sandbox fail-closed invariants before allowing any scope filter.
        if not caller.is_operator:
            if norm_scope == SCOPE_OPERATOR_PRIVATE:
                raise ForbiddenToolError(
                    "operator-private scope is strictly denied to sandbox job tokens"
                )
            if norm_scope and norm_scope not in caller.acl.scopes:
                raise ForbiddenToolError(
                    f"acl_scope {norm_scope!r} is outside caller authority"
                )
            scopes = frozenset({norm_scope}) if norm_scope else caller.acl.scopes
            return CallerACL(
                scopes=scopes,
                namespaces=namespaces,
                principal=eff_principal,
                groups=eff_groups,
                space_ids=eff_space_ids,
            )

        # Authenticated operators can narrow to public, operator-private, or an
        # explicit workstream ID, while space access remains bound strictly to
        # their verified principal and Authentik groups.
        if norm_scope:
            return CallerACL(
                scopes=frozenset({norm_scope}),
                namespaces=namespaces,
                principal=eff_principal,
                groups=eff_groups,
                space_ids=eff_space_ids,
            )
        return CallerACL(
            scopes=caller.acl.scopes,
            namespaces=namespaces,
            principal=eff_principal,
            groups=eff_groups,
            space_ids=eff_space_ids,
        )

    def _tool_list_context_sources(
        self,
        caller: CallerPrincipal,
        args: Mapping[str, Any],
    ) -> dict[str, Any]:
        eff_acl = self._effective_acl(caller, args)
        source_type = _opt_str(args, "source_type") or None
        limit = _opt_int(args, "limit", default=50, minimum=1, maximum=200)
        all_sources = self._store.list_sources(acl=eff_acl, source_type=source_type)
        trimmed = all_sources[:limit]
        formatted = [
            {
                "id": src.id,
                "name": src.name,
                "source_type": src.source_type,
                "uri": sanitize_url(src.uri),
                "acl_scope": src.acl_scope,
                "namespace": src.namespace,
                "space_id": src.space_id,
                "owner_principal": src.owner_principal,
                "allowed_groups": list(src.allowed_groups),
                "metadata": src.metadata,
                "updated_at": src.updated_at.isoformat() if src.updated_at else None,
            }
            for src in trimmed
        ]
        return {
            "sources": formatted,
            "returned": len(formatted),
            "total": len(all_sources),
            "caller": {
                "subject": caller.subject,
                "auth_kind": caller.auth_kind,
                "scopes": list(eff_acl.sorted_scopes()),
                "principal": caller.principal,
                "groups": list(caller.groups),
            },
        }

    def _tool_search_org_context(
        self,
        caller: CallerPrincipal,
        args: Mapping[str, Any],
    ) -> dict[str, Any]:
        query = _req_str(args, "query")
        eff_acl = self._effective_acl(caller, args)
        source_ids = _opt_str_list(args, "source_ids")
        limit = _opt_int(args, "limit", default=10, minimum=1, maximum=50)

        hits = self._searcher.search(
            query,
            acl=eff_acl,
            limit=limit,
            source_ids=source_ids,
        )
        formatted_hits: list[dict[str, Any]] = []
        for hit in hits:
            chunk = hit.chunk
            meta = dict(chunk.metadata)
            formatted_hits.append(
                {
                    "doc_id": chunk.document_id,
                    "chunk_id": chunk.id,
                    "source_id": chunk.source_id,
                    "chunk_index": chunk.chunk_index,
                    "title": chunk.title,
                    "uri": sanitize_url(chunk.uri),
                    "path": str(meta.get("path", "")),
                    "heading": str(meta.get("heading_path") or meta.get("heading") or ""),
                    "doc_type": str(meta.get("doc_type", "")),
                    "acl_scope": chunk.acl_scope,
                    "namespace": chunk.namespace,
                    "space_id": chunk.space_id,
                    "owner_principal": chunk.owner_principal,
                    "allowed_groups": list(chunk.allowed_groups),
                    "excerpt": chunk.content,
                    "rrf_score": round(hit.rrf_score, 6),
                    "vector_score": (
                        round(hit.vector_score, 6) if hit.vector_score is not None else None
                    ),
                    "fts_score": (
                        round(hit.fts_score, 6) if hit.fts_score is not None else None
                    ),
                    "metadata": meta,
                }
            )
        return {
            "query": query,
            "hits": formatted_hits,
            "returned": len(formatted_hits),
            "scopes": list(eff_acl.sorted_scopes()),
        }

    def _tool_get_context_doc(
        self,
        caller: CallerPrincipal,
        args: Mapping[str, Any],
    ) -> dict[str, Any]:
        doc_id = _opt_str(args, "doc_id") or _opt_str(args, "document_id")
        source_id = _opt_str(args, "source_id")
        path = _opt_str(args, "path")
        max_chunks = _opt_int(args, "max_chunks", default=50, minimum=1, maximum=200)

        if not doc_id and not (source_id and path):
            raise BadArgsError("provide 'doc_id' or both 'source_id' and 'path'")

        eff_acl = self._effective_acl(caller, args)

        if doc_id:
            doc = self._store.get_document(doc_id, acl=eff_acl)
        else:
            doc = self._store.get_document_by_external_id(source_id, path, acl=eff_acl)

        if doc is None:
            raise DocumentNotFoundError(
                "document not found or not accessible in caller scope"
            )

        if not caller.is_operator and doc.acl_scope == SCOPE_OPERATOR_PRIVATE:  # pragma: no cover
            raise ForbiddenToolError(
                "operator-private documents are denied to sandbox job tokens"
            )

        chunks = self._store.list_chunks(doc.id, acl=eff_acl, limit=max_chunks)
        source = self._store.get_source(doc.source_id, acl=eff_acl)

        formatted_chunks = [
            {
                "chunk_id": ch.id,
                "chunk_index": ch.chunk_index,
                "heading": str(
                    ch.metadata.get("heading_path") or ch.metadata.get("heading") or ""
                ),
                "start_line": ch.metadata.get("start_line"),
                "end_line": ch.metadata.get("end_line"),
                "content": ch.content,
            }
            for ch in chunks
        ]
        return {
            "doc_id": doc.id,
            "source_id": doc.source_id,
            "source_name": source.name if source is not None else doc.source_id,
            "path": doc.external_id,
            "title": doc.title,
            "uri": sanitize_url(doc.uri),
            "content_hash": doc.content_hash,
            "acl_scope": doc.acl_scope,
            "namespace": doc.namespace,
            "space_id": doc.space_id,
            "owner_principal": doc.owner_principal,
            "allowed_groups": list(doc.allowed_groups),
            "metadata": doc.metadata,
            "content": "\n\n".join(ch.content for ch in chunks),
            "chunks": formatted_chunks,
            "chunk_count": len(formatted_chunks),
        }


class _QuietThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        mcp_app: OrgContextMCPServer,
    ) -> None:
        self.mcp_app = mcp_app
        super().__init__(server_address, _MCPRequestHandler)


class _MCPRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: _QuietThreadingHTTPServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        logger.debug("http %s - %s", self.address_string(), format % args)

    def _dispatch(self, method: str) -> None:
        raw_len = self.headers.get("Content-Length")
        body = b""
        if raw_len is not None:
            try:
                content_len = int(raw_len)
            except ValueError:
                self._send(
                    HTTPStatus.BAD_REQUEST,
                    {"Content-Type": "application/json"},
                    b'{"error":"invalid Content-Length"}',
                )
                return
            if content_len < 0:
                self._send(
                    HTTPStatus.BAD_REQUEST,
                    {"Content-Type": "application/json"},
                    b'{"error":"invalid Content-Length"}',
                )
                return
            max_bytes = self.server.mcp_app._max_request_bytes
            if content_len > max_bytes:
                body = self.rfile.read(min(content_len, max_bytes + 1))
            else:
                body = self.rfile.read(content_len)
        elif self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            body = self._read_chunked_bounded(self.server.mcp_app._max_request_bytes + 1)

        status, resp_headers, resp_body = self.server.mcp_app.handle_http(
            method,
            self.path,
            self.headers,
            body,
        )
        self._send(status, resp_headers, resp_body)

    def _read_chunked_bounded(self, max_read: int) -> bytes:
        chunks: list[bytes] = []
        total = 0
        while True:
            size_line = self.rfile.readline(128)
            if not size_line:
                break
            try:
                chunk_size = int(size_line.split(b";", 1)[0].strip(), 16)
            except ValueError:
                break
            if chunk_size == 0:
                while True:
                    trailer = self.rfile.readline(128)
                    if not trailer or trailer in (b"\r\n", b"\n"):
                        break
                break
            data = self.rfile.read(chunk_size)
            self.rfile.read(2)  # trailing CRLF
            total += len(data)
            chunks.append(data)
            if total >= max_read:
                break
        return b"".join(chunks)

    def _send(self, status: int, headers: Mapping[str, str], body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_HEAD(self) -> None:
        self._dispatch("HEAD")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_PUT(self) -> None:
        self._dispatch("PUT")

    def do_PATCH(self) -> None:
        self._dispatch("PATCH")

    def do_DELETE(self) -> None:
        self._dispatch("DELETE")


def create_http_server(
    mcp_app: OrgContextMCPServer,
    *,
    host: str = "127.0.0.1",
    port: int = 8090,
) -> ThreadingHTTPServer:
    """Create a multi-threaded HTTP server serving ``OrgContextMCPServer``."""
    return _QuietThreadingHTTPServer((host, port), mcp_app)


def run_http_server(
    mcp_app: OrgContextMCPServer,
    *,
    host: str = "127.0.0.1",
    port: int = 8090,
    stop_event: threading.Event | None = None,
) -> None:
    """Run ``OrgContextMCPServer`` until interrupted or ``stop_event`` is set."""
    server = create_http_server(mcp_app, host=host, port=port)
    if stop_event is not None:
        watcher = threading.Thread(
            target=_wait_and_shutdown,
            args=(server, stop_event),
            daemon=True,
        )
        watcher.start()
    try:
        server.serve_forever()
    finally:
        server.server_close()


def _wait_and_shutdown(server: ThreadingHTTPServer, stop_event: threading.Event) -> None:
    stop_event.wait()
    server.shutdown()
