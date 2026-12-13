"""Interactive ``session_profiles`` capability minting (``workclasses.json`` ∩ Authentik ``groups``).

Mints least-privilege HMAC-signed capability tokens for interactive sandbox
sessions:
- Intersects ``workclasses.json`` (protected paths, repo scope, budgets) with
  ``session_profiles`` and the authenticated caller's Authentik ``groups``.
- Auto-allows ``/workspace`` tools inside the leased sandbox while failing
  closed on ``protected_paths`` and unapproved external scopes.
- Validates ``git://``, ``scratch://``, and ``files://`` workspace bindings
  fail-closed (delegating ``files://`` bindings to ``FilesPolicyEngine``).
"""

from __future__ import annotations

import fnmatch
import json
import posixpath
import re
import secrets
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import yaml
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from .auth import APPROVER, Identity
from .files_policy import (
    DEFAULT_MAX_WORKSPACE_MB,
    DEFAULT_TOKEN_TTL_SECONDS,
    FILES_SCHEME,
    HARD_MAX_WORKSPACE_MB,
    MAX_TOKEN_TTL_SECONDS,
    MIN_TOKEN_TTL_SECONDS,
    FilesBindingError,
    FilesBindingRequest,
    FilesPolicyEngine,
)

SUPPORTED_WORKSPACE_SCHEMES: frozenset[str] = frozenset({"git", "scratch", "files"})
VALID_MODES: frozenset[str] = frozenset({"ro", "rw"})

DEFAULT_PROTECTED_PATHS: tuple[str, ...] = (
    "**/workclass*.json",
    "**/workclass*.yaml",
    "**/workclass*.yml",
    "control-plane/internal/workclass/**",
    ".github/workflows/**",
    ".forgejo/workflows/**",
    "**/nono/**",
)

_GIT_HOST_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9.-]{0,127}$")
_GIT_SEG_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")
_GIT_REF_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$")
_SCRATCH_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
_MOUNT_PATH_RE = re.compile(r"^/[a-zA-Z0-9._/-]{1,128}$")
_SCOPE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")


class SessionProfileError(Exception):
    """Fail-closed policy refusal for an interactive session request."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = int(status)
        self.code = code
        self.message = message

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message}


def _has_unsafe_chars(value: str) -> bool:
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F or ch == "\\" for ch in value):
        return True
    lower = value.lower()
    return any(seq in lower for seq in ("%2e", "%2f", "%5c", "%00", "%25"))


def validate_mount_path(mount_path: str) -> str:
    cleaned = (mount_path or "").strip() or "/workspace"
    if _has_unsafe_chars(cleaned) or ".." in cleaned or "//" in cleaned:
        raise SessionProfileError(400, "invalid_mount_path", f"unsafe mount_path {mount_path!r}")
    if not _MOUNT_PATH_RE.fullmatch(cleaned) or posixpath.normpath(cleaned) != cleaned:
        raise SessionProfileError(400, "invalid_mount_path", f"non-canonical mount_path {mount_path!r}")
    return cleaned


def validate_workspace_uri(raw: str) -> tuple[str, str]:
    """Validate a workspace URI (``git://``, ``scratch://``, or ``files://``) fail-closed.

    Returns ``(scheme, canonical_uri)``.
    """
    if not isinstance(raw, str) or not raw.strip():
        raise SessionProfileError(400, "invalid_workspace_uri", "workspace URI is required")
    trimmed = raw.strip()
    if _has_unsafe_chars(trimmed):
        raise SessionProfileError(400, "path_traversal", f"unsafe characters in workspace URI {raw!r}")

    parts = urlsplit(trimmed)
    scheme = parts.scheme.lower()
    if scheme not in SUPPORTED_WORKSPACE_SCHEMES:
        raise SessionProfileError(
            400,
            "unsupported_workspace_scheme",
            f"unsupported workspace scheme {scheme!r}; expected one of git, scratch, files",
        )
    if parts.username is not None or parts.password is not None:
        raise SessionProfileError(400, "invalid_workspace_uri", "embedded credentials are forbidden in workspace URI")
    if parts.query or parts.fragment or "?" in trimmed or "#" in trimmed:
        raise SessionProfileError(400, "invalid_workspace_uri", "query strings and fragments are forbidden in workspace URI")
    if ":" in parts.netloc:
        raise SessionProfileError(400, "invalid_workspace_uri", "ports are forbidden in workspace URI")

    if scheme == "scratch":
        name = parts.netloc
        if parts.path not in ("", "/"):
            raise SessionProfileError(400, "invalid_workspace_uri", "subpaths are forbidden in scratch:// URI")
        if not _SCRATCH_NAME_RE.fullmatch(name) or ".." in name:
            raise SessionProfileError(400, "invalid_workspace_uri", f"invalid scratch name {name!r}")
        return "scratch", f"scratch://{name}"

    if scheme == "git":
        host = parts.netloc
        if not _GIT_HOST_RE.fullmatch(host) or ".." in host:
            raise SessionProfileError(400, "invalid_workspace_uri", f"invalid git host {host!r}")
        path_body = parts.path.lstrip("/").rstrip("/")
        if not path_body or "//" in path_body:
            raise SessionProfileError(
                400,
                "invalid_workspace_uri",
                "git:// URI must have the form git://<host>/<owner>/<repo>[@<ref>]",
            )
        segs = path_body.split("/")
        if len(segs) != 2:
            raise SessionProfileError(
                400,
                "invalid_workspace_uri",
                "git:// URI must have the form git://<host>/<owner>/<repo>[@<ref>]",
            )
        owner = unquote(segs[0])
        if not _GIT_SEG_RE.fullmatch(owner) or ".." in owner:
            raise SessionProfileError(400, "invalid_workspace_uri", f"invalid git owner {owner!r}")
        repo_and_ref = unquote(segs[1])
        repo, sep, ref = repo_and_ref.partition("@")
        repo = repo[:-4] if repo.endswith(".git") else repo
        if not _GIT_SEG_RE.fullmatch(repo) or ".." in repo:
            raise SessionProfileError(400, "invalid_workspace_uri", f"invalid git repo {repo!r}")
        if sep:
            if not ref or ref.startswith("-") or ".." in ref or not _GIT_REF_RE.fullmatch(ref):
                raise SessionProfileError(400, "invalid_workspace_uri", f"invalid git ref {ref!r}")
            return "git", f"git://{host}/{owner}/{repo}@{ref}"
        return "git", f"git://{host}/{owner}/{repo}"

    # files:// validation is performed strictly by FilesPolicyEngine; do basic
    # structural validation here too so canonical URI is available.
    from .files_policy import parse_files_uri

    try:
        parsed = parse_files_uri(trimmed)
    except FilesBindingError as exc:
        raise SessionProfileError(exc.status, exc.code, exc.message) from None
    return FILES_SCHEME, parsed.canonical_uri


@dataclass(frozen=True)
class WorkclassSpec:
    """Subset of ``workclasses.json`` used to bound interactive capabilities."""

    id: str
    description: str = ""
    repos: tuple[str, ...] = ()
    protected_paths: tuple[str, ...] = DEFAULT_PROTECTED_PATHS
    max_usd: float = 15.0
    max_wall_clock: str = "1h30m"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "WorkclassSpec":
        scope = data.get("scope") if isinstance(data.get("scope"), Mapping) else {}
        budget = data.get("budget") if isinstance(data.get("budget"), Mapping) else {}
        raw_protected = scope.get("protected_paths")
        if isinstance(raw_protected, (list, tuple)):
            base_protected = [str(p).strip() for p in raw_protected if str(p).strip()]
        else:
            base_protected = list(DEFAULT_PROTECTED_PATHS)
        raw_add = scope.get("add_protected_paths")
        if isinstance(raw_add, (list, tuple)):
            base_protected.extend(str(p).strip() for p in raw_add if str(p).strip())
        protected = tuple(dict.fromkeys(base_protected))
        raw_repos = scope.get("repos")
        repos = tuple(str(r).strip() for r in raw_repos if str(r).strip()) if isinstance(raw_repos, (list, tuple)) else ()
        return cls(
            id=str(data.get("id") or "").strip(),
            description=str(data.get("description") or "").strip(),
            repos=repos,
            protected_paths=protected,
            max_usd=float(budget.get("max_usd", 15.0) or 15.0),
            max_wall_clock=str(budget.get("max_wall_clock") or "1h30m"),
        )


@dataclass(frozen=True)
class InteractiveSessionProfile:
    """Declarative policy profile for interactive sandbox sessions."""

    name: str
    workclass: str = "autonomous-feature"
    allowed_groups: tuple[str, ...] = ()
    allowed_schemes: frozenset[str] = SUPPORTED_WORKSPACE_SCHEMES
    allowed_modes: frozenset[str] = frozenset({"ro", "rw"})
    allow_nested: bool = False
    default_nested: bool = False
    auto_allow_workspace_tools: bool = True
    auto_allow_paths: tuple[str, ...] = ("/workspace",)
    protected_paths: tuple[str, ...] = ()
    allowed_external_scopes: frozenset[str] = frozenset()
    group_external_scopes: Mapping[str, frozenset[str]] = field(default_factory=dict)
    allowed_models: tuple[str, ...] = ()
    max_workspace_mb: int = DEFAULT_MAX_WORKSPACE_MB
    idle_timeout_seconds: int = 900
    token_ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS

    @classmethod
    def from_dict(cls, name: str, data: Mapping[str, Any]) -> "InteractiveSessionProfile":
        schemes_raw = data.get("allowed_schemes")
        schemes = (
            frozenset(str(s).strip().lower() for s in schemes_raw if str(s).strip())
            if isinstance(schemes_raw, (list, tuple, set, frozenset))
            else SUPPORTED_WORKSPACE_SCHEMES
        )
        modes_raw = data.get("allowed_modes")
        modes = (
            frozenset(str(m).strip().lower() for m in modes_raw if str(m).strip())
            if isinstance(modes_raw, (list, tuple, set, frozenset))
            else frozenset({"ro", "rw"})
        )
        ext_raw = data.get("allowed_external_scopes") or ()
        ext_scopes = frozenset(str(s).strip() for s in ext_raw if str(s).strip())
        group_scopes_raw = data.get("group_external_scopes") or {}
        group_scopes: dict[str, frozenset[str]] = {}
        if isinstance(group_scopes_raw, Mapping):
            for grp, scopes in group_scopes_raw.items():
                if isinstance(scopes, (list, tuple, set, frozenset)):
                    group_scopes[str(grp).strip()] = frozenset(str(s).strip() for s in scopes if str(s).strip())
        return cls(
            name=name.strip(),
            workclass=str(data.get("workclass") or "autonomous-feature").strip(),
            allowed_groups=tuple(str(g).strip() for g in (data.get("allowed_groups") or data.get("required_groups") or ()) if str(g).strip()),
            allowed_schemes=schemes,
            allowed_modes=modes,
            allow_nested=bool(data.get("allow_nested", False)),
            default_nested=bool(data.get("default_nested", False)),
            auto_allow_workspace_tools=bool(data.get("auto_allow_workspace_tools", True)),
            auto_allow_paths=tuple(str(p).strip() for p in (data.get("auto_allow_paths") or ("/workspace",)) if str(p).strip()),
            protected_paths=tuple(str(p).strip() for p in (data.get("protected_paths") or ()) if str(p).strip()),
            allowed_external_scopes=ext_scopes,
            group_external_scopes=group_scopes,
            allowed_models=tuple(str(m).strip() for m in (data.get("allowed_models") or ()) if str(m).strip()),
            max_workspace_mb=min(HARD_MAX_WORKSPACE_MB, max(1, int(data.get("max_workspace_mb", DEFAULT_MAX_WORKSPACE_MB)))),
            idle_timeout_seconds=max(1, int(data.get("idle_timeout_seconds", 900))),
            token_ttl_seconds=max(
                MIN_TOKEN_TTL_SECONDS,
                min(MAX_TOKEN_TTL_SECONDS, int(data.get("token_ttl_seconds", DEFAULT_TOKEN_TTL_SECONDS))),
            ),
        )


def default_workclasses() -> dict[str, WorkclassSpec]:
    """Built-in workclass baselines matching ``control-plane/internal/workclass/presets``."""
    return {
        "autonomous-feature": WorkclassSpec(
            id="autonomous-feature",
            description="Interactive feature development bounded by protected paths.",
            protected_paths=DEFAULT_PROTECTED_PATHS,
            max_usd=15.0,
        ),
        "research-spike": WorkclassSpec(
            id="research-spike",
            description="Read-mostly exploration and scratch prototyping.",
            protected_paths=DEFAULT_PROTECTED_PATHS,
            max_usd=10.0,
        ),
        "ops-triage": WorkclassSpec(
            id="ops-triage",
            description="Read-only operational diagnostics.",
            protected_paths=DEFAULT_PROTECTED_PATHS,
            max_usd=8.0,
        ),
    }


def default_session_profiles() -> dict[str, InteractiveSessionProfile]:
    """Default interactive session profiles when no custom policy file is supplied."""
    return {
        "standard": InteractiveSessionProfile(
            name="standard",
            workclass="autonomous-feature",
            allowed_groups=(),
            allowed_schemes=SUPPORTED_WORKSPACE_SCHEMES,
            allowed_modes=frozenset({"ro", "rw"}),
            allow_nested=False,
            default_nested=False,
            allowed_external_scopes=frozenset({"git:read", "git:push", "mcp:org-context"}),
            group_external_scopes={
                "eng": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "developers": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "approvers": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "plan-approvers": frozenset({"git:read", "git:push", "mcp:org-context"}),
            },
            idle_timeout_seconds=900,
        ),
        "nested": InteractiveSessionProfile(
            name="nested",
            workclass="autonomous-feature",
            allowed_groups=(),
            allowed_schemes=SUPPORTED_WORKSPACE_SCHEMES,
            allowed_modes=frozenset({"ro", "rw"}),
            allow_nested=True,
            default_nested=True,
            allowed_external_scopes=frozenset({"git:read", "git:push", "mcp:org-context"}),
            group_external_scopes={
                "eng": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "developers": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "approvers": frozenset({"git:read", "git:push", "mcp:org-context"}),
                "plan-approvers": frozenset({"git:read", "git:push", "mcp:org-context"}),
            },
            idle_timeout_seconds=900,
        ),
        "research": InteractiveSessionProfile(
            name="research",
            workclass="research-spike",
            allowed_groups=(),
            allowed_schemes=SUPPORTED_WORKSPACE_SCHEMES,
            allowed_modes=frozenset({"ro", "rw"}),
            allow_nested=False,
            default_nested=False,
            allowed_external_scopes=frozenset({"git:read", "mcp:org-context"}),
            group_external_scopes={
                "eng": frozenset({"git:read", "mcp:org-context"}),
                "research": frozenset({"git:read", "mcp:org-context"}),
                "approvers": frozenset({"git:read", "mcp:org-context"}),
                "plan-approvers": frozenset({"git:read", "mcp:org-context"}),
            },
            idle_timeout_seconds=900,
        ),
        "readonly": InteractiveSessionProfile(
            name="readonly",
            workclass="ops-triage",
            allowed_groups=(),
            allowed_schemes=SUPPORTED_WORKSPACE_SCHEMES,
            allowed_modes=frozenset({"ro"}),
            allow_nested=False,
            default_nested=False,
            auto_allow_workspace_tools=True,
            allowed_external_scopes=frozenset({"git:read"}),
            group_external_scopes={
                "eng": frozenset({"git:read"}),
                "approvers": frozenset({"git:read"}),
                "plan-approvers": frozenset({"git:read"}),
            },
            idle_timeout_seconds=900,
        ),
    }


@dataclass(frozen=True)
class MintedSessionCapability:
    """Signed least-privilege capability grant for one interactive session."""

    grant_id: str
    session_id: str
    principal: str
    groups: tuple[str, ...]
    profile: str
    workclass: str
    nested: bool
    backend: str
    bindings: tuple[dict[str, Any], ...]
    auto_allow_workspace_tools: bool
    auto_allow_paths: tuple[str, ...]
    protected_paths: tuple[str, ...]
    external_scopes: tuple[str, ...]
    issued_at: int
    expires_at: int
    token: str

    def public_summary(self) -> dict[str, Any]:
        """Serializable capability metadata without raw secret token."""
        return {
            "grant_id": self.grant_id,
            "session_id": self.session_id,
            "principal": self.principal,
            "groups": list(self.groups),
            "profile": self.profile,
            "workclass": self.workclass,
            "nested": self.nested,
            "backend": self.backend,
            "bindings": list(self.bindings),
            "auto_allow_workspace_tools": self.auto_allow_workspace_tools,
            "auto_allow_paths": list(self.auto_allow_paths),
            "protected_paths": list(self.protected_paths),
            "external_scopes": list(self.external_scopes),
            "issued_at": self.issued_at,
            "expires_at": self.expires_at,
        }

    def as_dict(self) -> dict[str, Any]:
        return {**self.public_summary(), "token": self.token}


def _match_glob(rel_path: str, pattern: str) -> bool:
    clean = rel_path.lstrip("/")
    if clean.startswith("workspace/"):
        clean = clean[len("workspace/"):]
    pat = pattern.lstrip("/")
    if fnmatch.fnmatch(clean, pat):
        return True
    if pat.startswith("**/"):
        tail = pat[3:]
        if fnmatch.fnmatch(clean, tail):
            return True
        if "/" in clean and fnmatch.fnmatch(clean.split("/")[-1], tail):
            return True
    if pat.endswith("/**"):
        prefix = pat[:-3].rstrip("/")
        if clean == prefix or clean.startswith(prefix + "/"):
            return True
    if "/**/" in pat:
        head, tail = pat.split("/**/", 1)
        if fnmatch.fnmatch(clean, f"{head}/{tail}"):
            return True
        parts = clean.split("/")
        for i in range(len(parts)):
            if fnmatch.fnmatch("/".join(parts[i:]), tail):
                return True
    return False


def _normalize_target_path(raw_path: str) -> str:
    cleaned = raw_path.strip()
    if not cleaned:
        return ""
    if _has_unsafe_chars(cleaned):
        return ""
    norm = posixpath.normpath(cleaned)
    return norm


def evaluate_capability_action(
    grant: Mapping[str, Any],
    *,
    tool: str = "",
    path: str = "",
    external_scope: str = "",
    explicit_grants: Sequence[Mapping[str, Any]] = (),
    now: float | None = None,
) -> tuple[bool, str]:
    """Evaluate a tool/path/external-scope request against a minted session capability grant.

    Policy invariants:
    1. Any path matching ``protected_paths`` FAILS CLOSED unless an active,
       non-expired explicit ``path`` grant covers it.
    2. Any requested ``external_scope`` FAILS CLOSED unless it is present in the
       minted ``external_scopes`` (intersection of ``workclasses.json``,
       ``session_profiles``, and Authentik ``groups``) OR covered by an active
       explicit ``scope`` grant.
    3. Workspace tools operating inside ``auto_allow_paths`` (default ``/workspace``)
       with no protected-path violation and no unapproved external scope are
       AUTO-ALLOWED.
    4. Any path outside ``auto_allow_paths`` FAILS CLOSED unless explicitly granted.
    """
    check_now = time.time() if now is None else float(now)

    active_scope_grants: set[str] = set()
    active_path_grants: set[str] = set()
    for eg in explicit_grants:
        if eg.get("revoked_at") is not None:
            continue
        exp = float(eg.get("expires_at") or 0.0)
        if exp <= check_now:
            continue
        kind = str(eg.get("grant_kind") or "").lower()
        target = str(eg.get("target") or "").strip()
        if kind == "scope" and target:
            active_scope_grants.add(target)
        elif kind == "path" and target:
            active_path_grants.add(target)

    # 1. External scope check (fail-closed)
    clean_scope = external_scope.strip()
    if clean_scope:
        allowed_scopes = {str(s).strip() for s in (grant.get("external_scopes") or []) if str(s).strip()}
        if clean_scope not in allowed_scopes and clean_scope not in active_scope_grants:
            return False, f"external scope {clean_scope!r} is not approved for this session"

    # 2. Path check (protected_paths fail-closed, /workspace auto-allow)
    if path.strip():
        norm_path = _normalize_target_path(path)
        if not norm_path or ".." in norm_path.split("/"):
            return False, f"path {path!r} failed canonical confinement"

        protected = [str(p) for p in (grant.get("protected_paths") or []) if str(p)]
        rel_for_glob = norm_path
        for root in grant.get("auto_allow_paths") or ["/workspace"]:
            clean_root = str(root).rstrip("/")
            if norm_path == clean_root:
                rel_for_glob = ""
                break
            if norm_path.startswith(clean_root + "/"):
                rel_for_glob = norm_path[len(clean_root) + 1 :]
                break

        for pat in protected:
            if _match_glob(rel_for_glob or norm_path, pat):
                # Check explicit path grant override
                if norm_path in active_path_grants or rel_for_glob in active_path_grants or any(
                    _match_glob(rel_for_glob or norm_path, gp) for gp in active_path_grants
                ):
                    break
                return False, f"path {norm_path!r} matches protected_paths rule {pat!r}"

        auto_paths = [str(p).rstrip("/") for p in (grant.get("auto_allow_paths") or ["/workspace"]) if str(p).strip()]
        in_workspace = any(norm_path == ap or norm_path.startswith(ap + "/") for ap in auto_paths)
        if not in_workspace:
            if norm_path not in active_path_grants and rel_for_glob not in active_path_grants:
                return False, f"path {norm_path!r} is outside allowed workspace mount"

        if bool(grant.get("auto_allow_workspace_tools", True)):
            return True, f"auto-allowed workspace tool {tool or 'action'} on {norm_path}"
        return False, "auto_allow_workspace_tools is disabled for this profile"

    if clean_scope:
        return True, f"external scope {clean_scope!r} approved"
    if bool(grant.get("auto_allow_workspace_tools", True)):
        return True, f"auto-allowed workspace tool {tool or 'action'}"
    return False, "action requires explicit approval"


class SessionProfileEngine:
    """Loads ``workclasses.json`` + ``session_profiles`` and mints session capability tokens."""

    def __init__(
        self,
        secret_key: str,
        *,
        workclasses: Mapping[str, WorkclassSpec] | None = None,
        profiles: Mapping[str, InteractiveSessionProfile] | None = None,
        files_policy: FilesPolicyEngine | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not secret_key:
            raise ValueError("secret_key is required")
        self._workclasses = dict(default_workclasses() if workclasses is None else workclasses)
        self._profiles = dict(default_session_profiles() if profiles is None else profiles)
        self._files_policy = files_policy
        self._clock = clock
        self._serializer = URLSafeTimedSerializer(secret_key, salt="workbench-interactive-capability")

    @classmethod
    def from_files(
        cls,
        secret_key: str,
        *,
        workclasses_file: Path | None = None,
        session_profiles_file: Path | None = None,
        files_policy: FilesPolicyEngine | None = None,
        clock: Callable[[], float] = time.time,
    ) -> "SessionProfileEngine":
        wcs = default_workclasses()
        if workclasses_file is not None:
            raw = workclasses_file.read_text(encoding="utf-8")
            parsed = yaml.safe_load(raw) if workclasses_file.suffix.lower() in (".yaml", ".yml") else json.loads(raw)
            if isinstance(parsed, Mapping):
                items = parsed.get("workclasses") if "workclasses" in parsed else parsed
                if isinstance(items, list):
                    for entry in items:
                        if isinstance(entry, Mapping) and entry.get("id"):
                            wc = WorkclassSpec.from_dict(entry)
                            wcs[wc.id] = wc
                elif isinstance(items, Mapping):
                    for wc_id, entry in items.items():
                        if isinstance(entry, Mapping):
                            wc = WorkclassSpec.from_dict({"id": wc_id, **entry})
                            wcs[wc.id] = wc
            elif isinstance(parsed, list):
                for entry in parsed:
                    if isinstance(entry, Mapping) and entry.get("id"):
                        wc = WorkclassSpec.from_dict(entry)
                        wcs[wc.id] = wc

        profiles = default_session_profiles()
        if session_profiles_file is not None:
            raw = session_profiles_file.read_text(encoding="utf-8")
            parsed = yaml.safe_load(raw) if session_profiles_file.suffix.lower() in (".yaml", ".yml") else json.loads(raw)
            if isinstance(parsed, Mapping):
                raw_profs = parsed.get("session_profiles") if "session_profiles" in parsed else parsed
                if isinstance(raw_profs, Mapping):
                    profiles = {}
                    for pname, pcfg in raw_profs.items():
                        if isinstance(pcfg, Mapping):
                            profiles[str(pname).strip()] = InteractiveSessionProfile.from_dict(str(pname), pcfg)

        return cls(
            secret_key,
            workclasses=wcs,
            profiles=profiles,
            files_policy=files_policy,
            clock=clock,
        )

    def get_profile(self, name: str) -> InteractiveSessionProfile:
        clean = (name or "").strip()
        prof = self._profiles.get(clean)
        if prof is None:
            raise SessionProfileError(403, "unknown_session_profile", f"session profile {name!r} is not configured")
        return prof

    def list_profiles(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for name in sorted(self._profiles):
            p = self._profiles[name]
            out.append(
                {
                    "name": p.name,
                    "workclass": p.workclass,
                    "allowed_groups": list(p.allowed_groups),
                    "allowed_schemes": sorted(p.allowed_schemes),
                    "allowed_modes": sorted(p.allowed_modes),
                    "allow_nested": p.allow_nested,
                    "default_nested": p.default_nested,
                    "idle_timeout_seconds": p.idle_timeout_seconds,
                }
            )
        return out

    def mint_capability(
        self,
        identity: Identity,
        *,
        profile_name: str,
        session_id: str,
        workspace_uri: str = "",
        bindings: Sequence[Mapping[str, Any]] = (),
        nested: bool | None = None,
        requested_scopes: Sequence[str] = (),
        model: str = "",
    ) -> tuple[InteractiveSessionProfile, MintedSessionCapability]:
        """Intersect ``workclasses.json`` + ``session_profiles`` + Authentik ``groups``
        and mint a least-privilege signed capability token fail-closed."""
        principal = identity.principal
        if not principal:
            raise SessionProfileError(401, "missing_principal", "authenticated principal is required")

        profile = self.get_profile(profile_name)
        wc = self._workclasses.get(profile.workclass)
        if wc is None:
            raise SessionProfileError(
                403,
                "unknown_workclass",
                f"workclass {profile.workclass!r} referenced by profile {profile.name!r} is not defined",
            )

        user_groups = frozenset(g.strip() for g in identity.groups if g.strip())
        if profile.allowed_groups:
            if not (user_groups & frozenset(profile.allowed_groups)):
                raise SessionProfileError(
                    403,
                    "profile_group_required",
                    f"profile {profile.name!r} requires membership in one of {list(profile.allowed_groups)}",
                )

        effective_nested = profile.default_nested if nested is None else bool(nested)
        if effective_nested and not profile.allow_nested:
            raise SessionProfileError(
                403,
                "nested_forbidden",
                f"profile {profile.name!r} does not permit nested=true smolvm sandboxes",
            )

        if model.strip() and profile.allowed_models and model.strip() not in profile.allowed_models:
            raise SessionProfileError(
                403,
                "model_forbidden",
                f"model {model!r} is not permitted by profile {profile.name!r}",
            )

        # Normalize & validate workspace bindings
        raw_bindings = list(bindings)
        if not raw_bindings and workspace_uri.strip():
            raw_bindings = [{"uri": workspace_uri.strip(), "mode": "rw" if "rw" in profile.allowed_modes else "ro", "mount_path": "/workspace"}]
        if not raw_bindings:
            raise SessionProfileError(400, "missing_workspace", "at least one workspace URI or binding is required")

        validated_bindings: list[dict[str, Any]] = []
        files_reqs: list[FilesBindingRequest] = []
        for entry in raw_bindings:
            uri = str(entry.get("uri") or "").strip()
            mode = str(entry.get("mode") or ("rw" if "rw" in profile.allowed_modes else "ro")).strip().lower()
            mount_path = validate_mount_path(str(entry.get("mount_path") or "/workspace"))
            max_mb = int(entry.get("max_workspace_mb") or profile.max_workspace_mb)
            if max_mb <= 0 or max_mb > profile.max_workspace_mb:
                raise SessionProfileError(
                    400,
                    "workspace_size_exceeds_profile",
                    f"max_workspace_mb {max_mb} exceeds profile limit {profile.max_workspace_mb}",
                )
            if mode not in VALID_MODES or mode not in profile.allowed_modes:
                raise SessionProfileError(
                    403,
                    "mode_not_allowed",
                    f"workspace mode {mode!r} is not permitted by profile {profile.name!r}",
                )
            scheme, canonical = validate_workspace_uri(uri)
            if scheme not in profile.allowed_schemes:
                raise SessionProfileError(
                    403,
                    "scheme_not_allowed",
                    f"workspace scheme {scheme!r} is not permitted by profile {profile.name!r}",
                )
            if scheme == "git" and wc.repos:
                # Enforce workclass repo allowlist if non-empty.
                parts = urlsplit(canonical)
                repo_slug = parts.path.lstrip("/").split("@", 1)[0]
                if repo_slug not in wc.repos:
                    raise SessionProfileError(
                        403,
                        "repo_not_allowed",
                        f"repository {repo_slug!r} is outside workclass {wc.id!r} repo scope",
                    )
            if scheme == FILES_SCHEME:
                files_reqs.append(
                    FilesBindingRequest(
                        uri=canonical,
                        mode=mode,
                        mount_path=mount_path,
                        max_workspace_mb=max_mb,
                    )
                )
            validated_bindings.append(
                {
                    "scheme": scheme,
                    "uri": canonical,
                    "mode": mode,
                    "mount_path": mount_path,
                    "max_workspace_mb": max_mb,
                }
            )

        if files_reqs:
            if self._files_policy is None:
                raise SessionProfileError(
                    403,
                    "files_policy_unconfigured",
                    "files:// workspace binding requires files_policy configuration",
                )
            try:
                self._files_policy.validate_bindings(identity, profile.name, files_reqs)
            except FilesBindingError as exc:
                raise SessionProfileError(exc.status, exc.code, exc.message) from None

        # Compute intersected external scopes = profile.allowed_external_scopes ∩ union(group_external_scopes[g])
        group_granted: set[str] = set()
        if profile.group_external_scopes:
            for g in user_groups:
                group_granted.update(profile.group_external_scopes.get(g, frozenset()))
            if not user_groups and identity.has(APPROVER) and identity.mode in ("local", "token"):
                # Local/operator-token mode without OIDC groups inherits profile ceiling.
                group_granted.update(profile.allowed_external_scopes)
            effective_scopes = profile.allowed_external_scopes & group_granted
        else:
            effective_scopes = set(profile.allowed_external_scopes)

        # If caller explicitly asked for external scopes, fail closed on any unapproved scope.
        for req_scope in requested_scopes:
            s = req_scope.strip()
            if not s:
                continue
            if not _SCOPE_RE.fullmatch(s):
                raise SessionProfileError(400, "invalid_scope", f"invalid scope {s!r}")
            if s not in effective_scopes:
                raise SessionProfileError(
                    403,
                    "external_scope_denied",
                    f"external scope {s!r} is not permitted for {principal} under profile {profile.name!r}",
                )

        # Union protected_paths from workclass and profile (always fail-closed).
        protected = tuple(dict.fromkeys([*wc.protected_paths, *profile.protected_paths]))
        now = int(self._clock())
        expires_at = now + profile.token_ttl_seconds
        grant_id = f"cap-{secrets.token_hex(8)}"
        backend = "smolvm" if effective_nested else "gvisor"

        claims = {
            "grant_id": grant_id,
            "session_id": session_id,
            "principal": principal,
            "groups": sorted(user_groups),
            "profile": profile.name,
            "workclass": wc.id,
            "nested": effective_nested,
            "backend": backend,
            "auto_allow_workspace_tools": profile.auto_allow_workspace_tools,
            "auto_allow_paths": list(profile.auto_allow_paths),
            "protected_paths": list(protected),
            "external_scopes": sorted(effective_scopes),
            "bindings": validated_bindings,
            "iat": now,
            "exp": expires_at,
        }
        token = self._serializer.dumps(claims)
        return profile, MintedSessionCapability(
            grant_id=grant_id,
            session_id=session_id,
            principal=principal,
            groups=tuple(sorted(user_groups)),
            profile=profile.name,
            workclass=wc.id,
            nested=effective_nested,
            backend=backend,
            bindings=tuple(validated_bindings),
            auto_allow_workspace_tools=profile.auto_allow_workspace_tools,
            auto_allow_paths=profile.auto_allow_paths,
            protected_paths=protected,
            external_scopes=tuple(sorted(effective_scopes)),
            issued_at=now,
            expires_at=expires_at,
            token=token,
        )

    def verify_token(self, token: str) -> dict[str, Any]:
        """Verify a minted session capability token's signature and expiry fail-closed."""
        try:
            payload = self._serializer.loads(token, max_age=MAX_TOKEN_TTL_SECONDS)
        except (BadSignature, SignatureExpired) as exc:
            raise SessionProfileError(401, "invalid_capability_token", "session capability token is invalid or expired") from exc
        if not isinstance(payload, dict):
            raise SessionProfileError(401, "invalid_capability_token", "malformed capability token")
        if int(payload.get("exp", 0)) < int(self._clock()):
            raise SessionProfileError(401, "capability_token_expired", "session capability token has expired")
        return payload
