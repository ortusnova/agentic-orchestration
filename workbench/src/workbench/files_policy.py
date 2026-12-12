"""Fail-closed ``files://`` workspace binding validation and capability grant minting.

Enforces Authentik user/group OpenCloud Space ACLs, strict canonical subpath
confinement, ``max_workspace_mb`` ceilings, and ``session_profiles`` ``ro``/``rw``
rules before minting any short-lived interactive session capability grant.
"""

from __future__ import annotations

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

from .auth import Identity

FILES_SCHEME = "files"
VALID_MODES: frozenset[str] = frozenset({"ro", "rw"})
DEFAULT_MAX_WORKSPACE_MB = 256
HARD_MAX_WORKSPACE_MB = 4096
MIN_TOKEN_TTL_SECONDS = 60
MAX_TOKEN_TTL_SECONDS = 3600
DEFAULT_TOKEN_TTL_SECONDS = 900

_SPACE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
_PRINCIPAL_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,127}$")
_GROUP_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")
_PROFILE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
_MOUNT_PATH_RE = re.compile(r"^/[a-zA-Z0-9._/-]{1,128}$")


class FilesBindingError(Exception):
    """Fail-closed validation or authorization refusal for a ``files://`` binding."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = int(status)
        self.code = code
        self.message = message

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message}


class FilesPolicyConfigError(ValueError):
    """Raised when ``session_profiles`` or Space ACL policy configuration is invalid."""


def normalize_principal(raw: str) -> str:
    """Normalize a user principal into canonical ``user:<name>`` form."""
    cleaned = raw.strip()
    if not cleaned:
        return ""
    if not cleaned.startswith("user:"):
        cleaned = f"user:{cleaned}"
    if ".." in cleaned or not _PRINCIPAL_RE.fullmatch(cleaned):
        raise FilesPolicyConfigError(f"invalid principal {raw!r}")
    return cleaned


def _validate_group(raw: str) -> str:
    cleaned = raw.strip()
    if not cleaned or ".." in cleaned or not _GROUP_RE.fullmatch(cleaned):
        raise FilesPolicyConfigError(f"invalid group name {raw!r}")
    return cleaned


def _has_control_or_backslash(value: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or ch == "\\" for ch in value)


def _has_encoded_traversal(value: str) -> bool:
    lower = value.lower()
    return any(seq in lower for seq in ("%2e", "%2f", "%5c", "%00", "%25"))


def _validate_subpath_segments(subpath: str) -> str:
    """Validate and canonicalize a POSIX relative subpath without leading/trailing slashes."""
    if not subpath:
        return ""
    if _has_control_or_backslash(subpath) or _has_encoded_traversal(subpath):
        raise FilesBindingError(400, "path_traversal", f"unsafe subpath {subpath!r}")
    trimmed = subpath.strip("/")
    if not trimmed:
        return ""
    if "//" in trimmed:
        raise FilesBindingError(400, "path_traversal", f"empty segment in subpath {subpath!r}")
    parts = trimmed.split("/")
    for seg in parts:
        if seg in ("", ".", "..") or "/" in seg or "\\" in seg:
            raise FilesBindingError(400, "path_traversal", f"forbidden path segment {seg!r}")
    canonical = "/".join(parts)
    if posixpath.normpath("/" + canonical) != "/" + canonical:
        raise FilesBindingError(400, "path_traversal", f"non-canonical subpath {subpath!r}")
    return canonical


@dataclass(frozen=True)
class ParsedFilesURI:
    """Canonical representation of ``files://<space>[/<subpath>]``."""

    space: str
    subpath: str = ""

    @property
    def canonical_uri(self) -> str:
        if self.subpath:
            return f"{FILES_SCHEME}://{self.space}/{self.subpath}"
        return f"{FILES_SCHEME}://{self.space}"


def parse_files_uri(raw: str) -> ParsedFilesURI:
    """Parse and strictly validate a ``files://<space>[/<subpath>]`` URI fail-closed."""
    if not isinstance(raw, str):
        raise FilesBindingError(400, "invalid_uri", "files:// URI must be a string")
    trimmed = raw.strip()
    if not trimmed:
        raise FilesBindingError(400, "invalid_uri", "files:// URI must not be empty")
    if _has_control_or_backslash(trimmed) or _has_encoded_traversal(trimmed):
        raise FilesBindingError(400, "path_traversal", "unsafe characters or encoded traversal in files:// URI")

    parts = urlsplit(trimmed)
    if parts.scheme.lower() != FILES_SCHEME:
        raise FilesBindingError(400, "invalid_uri", f"expected files:// scheme, got {parts.scheme!r}")
    if parts.username is not None or parts.password is not None:
        raise FilesBindingError(400, "invalid_uri", "embedded credentials are forbidden in files:// URI")
    if parts.query or parts.fragment or "?" in trimmed or "#" in trimmed:
        raise FilesBindingError(400, "invalid_uri", "query strings and fragments are forbidden in files:// URI")
    if ":" in parts.netloc:
        raise FilesBindingError(400, "invalid_uri", "ports are forbidden in files:// space identifier")

    space = parts.netloc
    if not space or space in (".", "..") or ".." in space or not _SPACE_RE.fullmatch(space):
        raise FilesBindingError(400, "invalid_uri", f"invalid space identifier {space!r}")

    raw_path = parts.path
    if raw_path in ("", "/"):
        return ParsedFilesURI(space=space, subpath="")
    if not raw_path.startswith("/"):
        raise FilesBindingError(400, "invalid_uri", f"malformed files:// path {raw_path!r}")

    # Allow a single trailing slash (files://brian/ortus-nova/), reject "//".
    body = raw_path[1:]
    if body.endswith("/"):
        body = body[:-1]
    if not body:
        return ParsedFilesURI(space=space, subpath="")
    if body.endswith("/") or "//" in body:
        raise FilesBindingError(400, "path_traversal", f"empty path segment in {raw!r}")

    clean_segments: list[str] = []
    for raw_seg in body.split("/"):
        if _has_encoded_traversal(raw_seg):
            raise FilesBindingError(400, "path_traversal", f"encoded traversal in segment {raw_seg!r}")
        decoded = unquote(raw_seg)
        if decoded in ("", ".", "..") or "/" in decoded or "\\" in decoded or _has_control_or_backslash(decoded):
            raise FilesBindingError(400, "path_traversal", f"forbidden path segment {decoded!r}")
        clean_segments.append(decoded)

    canonical = "/".join(clean_segments)
    if posixpath.normpath("/" + canonical) != "/" + canonical:
        raise FilesBindingError(400, "path_traversal", f"non-canonical subpath {canonical!r}")
    return ParsedFilesURI(space=space, subpath=canonical)


def _subpath_within_prefixes(subpath: str, prefixes: Sequence[str]) -> bool:
    """Return True if ``subpath`` equals or descends from any canonical prefix."""
    if not prefixes:
        return True
    for raw_prefix in prefixes:
        prefix = _validate_subpath_segments(raw_prefix)
        if not prefix:
            return True
        if subpath == prefix or subpath.startswith(prefix + "/"):
            return True
    return False


def _validate_mount_path(mount_path: str) -> str:
    cleaned = mount_path.strip()
    if not cleaned:
        return "/workspace"
    if _has_control_or_backslash(cleaned) or ".." in cleaned or "//" in cleaned:
        raise FilesBindingError(400, "invalid_mount_path", f"unsafe mount_path {mount_path!r}")
    if not _MOUNT_PATH_RE.fullmatch(cleaned) or posixpath.normpath(cleaned) != cleaned:
        raise FilesBindingError(400, "invalid_mount_path", f"non-canonical mount_path {mount_path!r}")
    return cleaned


@dataclass(frozen=True)
class SpaceACLRule:
    """Authentik user/group ACL governing one OpenCloud Space."""

    space: str
    owner_principal: str = ""
    allowed_principals: tuple[str, ...] = ()
    write_principals: tuple[str, ...] = ()
    allowed_groups: tuple[str, ...] = ()
    write_groups: tuple[str, ...] | None = None
    group_access: str = "rw"  # "ro" or "rw" when write_groups is not explicitly set
    allowed_subpaths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        space = self.space.strip()
        if not space or space in (".", "..") or ".." in space or not _SPACE_RE.fullmatch(space):
            raise FilesPolicyConfigError(f"invalid space identifier {self.space!r}")
        object.__setattr__(self, "space", space)

        owner = normalize_principal(self.owner_principal) if self.owner_principal else ""
        object.__setattr__(self, "owner_principal", owner)

        allowed_p = tuple(dict.fromkeys(normalize_principal(p) for p in self.allowed_principals if p.strip()))
        write_p = tuple(dict.fromkeys(normalize_principal(p) for p in self.write_principals if p.strip()))
        allowed_g = tuple(dict.fromkeys(_validate_group(g) for g in self.allowed_groups if g.strip()))
        object.__setattr__(self, "allowed_principals", allowed_p)
        object.__setattr__(self, "write_principals", write_p)
        object.__setattr__(self, "allowed_groups", allowed_g)

        group_access = self.group_access.strip().lower()
        if group_access not in VALID_MODES:
            raise FilesPolicyConfigError(f"Space {space!r}: group_access must be 'ro' or 'rw'")
        object.__setattr__(self, "group_access", group_access)

        if self.write_groups is not None:
            wg = tuple(dict.fromkeys(_validate_group(g) for g in self.write_groups if g.strip()))
            object.__setattr__(self, "write_groups", wg)

        norm_subpaths: list[str] = []
        for sp in self.allowed_subpaths:
            try:
                norm_subpaths.append(_validate_subpath_segments(sp))
            except FilesBindingError as exc:
                raise FilesPolicyConfigError(f"Space {space!r}: invalid allowed_subpath {sp!r}") from exc
        object.__setattr__(self, "allowed_subpaths", tuple(norm_subpaths))

        if not owner and not allowed_p and not allowed_g:
            raise FilesPolicyConfigError(
                f"Space {space!r} must declare owner_principal, allowed_principals, or allowed_groups"
            )

    def effective_write_groups(self) -> frozenset[str]:
        if self.write_groups is not None:
            return frozenset(self.write_groups)
        if self.group_access == "rw":
            return frozenset(self.allowed_groups)
        return frozenset()

    def permits(self, *, principal: str, groups: frozenset[str], mode: str, subpath: str) -> bool:
        """Evaluate whether ``(principal, groups)`` is entitled to ``mode`` on ``subpath``."""
        if not principal and not groups:
            return False
        if mode not in VALID_MODES:
            return False
        if not _subpath_within_prefixes(subpath, self.allowed_subpaths):
            return False

        is_owner = bool(self.owner_principal and principal and principal == self.owner_principal)
        if is_owner:
            return True

        if mode == "ro":
            if principal and (principal in self.allowed_principals or principal in self.write_principals):
                return True
            if groups and (groups & (frozenset(self.allowed_groups) | self.effective_write_groups())):
                return True
            return False

        # mode == "rw"
        if principal and principal in self.write_principals:
            return True
        if groups and (groups & self.effective_write_groups()):
            return True
        return False


@dataclass(frozen=True)
class SessionProfile:
    """Interactive session profile policy controlling ``files://`` ``ro``/``rw`` rules."""

    name: str
    allowed_modes: frozenset[str] = frozenset({"ro"})
    allow_files_bindings: bool = True
    allowed_spaces: tuple[str, ...] = ()
    allowed_subpaths: tuple[str, ...] = ()
    max_workspace_mb: int = DEFAULT_MAX_WORKSPACE_MB
    max_bindings: int = 4
    token_ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS
    required_groups: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        name = self.name.strip()
        if not name or not _PROFILE_RE.fullmatch(name):
            raise FilesPolicyConfigError(f"invalid session profile name {self.name!r}")
        object.__setattr__(self, "name", name)

        modes = frozenset(str(m).strip().lower() for m in self.allowed_modes if str(m).strip())
        if not modes.issubset(VALID_MODES):
            raise FilesPolicyConfigError(
                f"SessionProfile {name!r}: invalid modes {sorted(modes - VALID_MODES)!r}"
            )
        object.__setattr__(self, "allowed_modes", modes)

        if isinstance(self.max_workspace_mb, bool) or self.max_workspace_mb <= 0 or self.max_workspace_mb > HARD_MAX_WORKSPACE_MB:
            raise FilesPolicyConfigError(
                f"SessionProfile {name!r}: max_workspace_mb must be between 1 and {HARD_MAX_WORKSPACE_MB}"
            )
        if isinstance(self.max_bindings, bool) or self.max_bindings < 0:
            raise FilesPolicyConfigError(f"SessionProfile {name!r}: max_bindings must be >= 0")
        if (
            isinstance(self.token_ttl_seconds, bool)
            or self.token_ttl_seconds < MIN_TOKEN_TTL_SECONDS
            or self.token_ttl_seconds > MAX_TOKEN_TTL_SECONDS
        ):
            raise FilesPolicyConfigError(
                f"SessionProfile {name!r}: token_ttl_seconds must be between "
                f"{MIN_TOKEN_TTL_SECONDS} and {MAX_TOKEN_TTL_SECONDS}"
            )
        req_groups = tuple(dict.fromkeys(_validate_group(g) for g in self.required_groups if g.strip()))
        object.__setattr__(self, "required_groups", req_groups)

        norm_spaces: list[str] = []
        for sp in self.allowed_spaces:
            cleaned = sp.strip()
            if cleaned == "$self":
                norm_spaces.append(cleaned)
            elif cleaned and _SPACE_RE.fullmatch(cleaned):
                norm_spaces.append(cleaned)
            else:
                raise FilesPolicyConfigError(f"SessionProfile {name!r}: invalid allowed_space {sp!r}")
        object.__setattr__(self, "allowed_spaces", tuple(dict.fromkeys(norm_spaces)))

        norm_subpaths: list[str] = []
        for sp in self.allowed_subpaths:
            try:
                norm_subpaths.append(_validate_subpath_segments(sp))
            except FilesBindingError as exc:
                raise FilesPolicyConfigError(f"SessionProfile {name!r}: invalid allowed_subpath {sp!r}") from exc
        object.__setattr__(self, "allowed_subpaths", tuple(norm_subpaths))


@dataclass(frozen=True)
class FilesPolicyConfig:
    """Combined ``session_profiles`` and OpenCloud Space ACL configuration."""

    session_profiles: dict[str, SessionProfile] = field(default_factory=dict)
    spaces: dict[str, SpaceACLRule] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> FilesPolicyConfig:
        if not isinstance(raw, Mapping):
            raise FilesPolicyConfigError("files policy config must be a mapping")

        profiles: dict[str, SessionProfile] = {}
        raw_profiles = raw.get("session_profiles") or {}
        if isinstance(raw_profiles, list):
            for entry in raw_profiles:
                if not isinstance(entry, Mapping):
                    raise FilesPolicyConfigError("session_profiles entries must be objects")
                prof = _parse_profile(str(entry.get("name", "")), entry)
                profiles[prof.name] = prof
        elif isinstance(raw_profiles, Mapping):
            for name, entry in raw_profiles.items():
                if not isinstance(entry, Mapping):
                    raise FilesPolicyConfigError(f"session_profiles[{name!r}] must be an object")
                prof = _parse_profile(str(name), entry)
                profiles[prof.name] = prof
        else:
            raise FilesPolicyConfigError("session_profiles must be a mapping or list")

        spaces: dict[str, SpaceACLRule] = {}
        raw_spaces = raw.get("spaces") or {}
        if isinstance(raw_spaces, list):
            for entry in raw_spaces:
                if not isinstance(entry, Mapping):
                    raise FilesPolicyConfigError("spaces entries must be objects")
                rule = _parse_space_acl(str(entry.get("space") or entry.get("space_id") or ""), entry)
                spaces[rule.space] = rule
        elif isinstance(raw_spaces, Mapping):
            for space_id, entry in raw_spaces.items():
                if not isinstance(entry, Mapping):
                    raise FilesPolicyConfigError(f"spaces[{space_id!r}] must be an object")
                rule = _parse_space_acl(str(space_id), entry)
                spaces[rule.space] = rule
        else:
            raise FilesPolicyConfigError("spaces must be a mapping or list")

        return cls(session_profiles=profiles, spaces=spaces)

    @classmethod
    def from_file(cls, path: str | Path) -> FilesPolicyConfig:
        cfg_path = Path(path)
        try:
            text = cfg_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise FilesPolicyConfigError(f"failed to read files policy {cfg_path}: {exc}") from exc
        if cfg_path.suffix.lower() == ".json":
            parsed = json.loads(text)
        else:
            parsed = yaml.safe_load(text)
        if parsed is None:
            return cls()
        if not isinstance(parsed, Mapping):
            raise FilesPolicyConfigError(f"files policy {cfg_path} must contain a mapping")
        return cls.from_dict(parsed)


def _parse_profile(name: str, entry: Mapping[str, Any]) -> SessionProfile:
    raw_modes = entry.get("allowed_modes")
    if raw_modes is None:
        raw_modes = ["ro"]
    if isinstance(raw_modes, str):
        raw_modes = [raw_modes]
    if not isinstance(raw_modes, (list, tuple, set, frozenset)):
        raise FilesPolicyConfigError(f"session_profile {name!r}: allowed_modes must be a list")
    return SessionProfile(
        name=name,
        allowed_modes=frozenset(str(m) for m in raw_modes),
        allow_files_bindings=bool(entry.get("allow_files_bindings", True)),
        allowed_spaces=tuple(str(s) for s in (entry.get("allowed_spaces") or ())),
        allowed_subpaths=tuple(str(s) for s in (entry.get("allowed_subpaths") or ())),
        max_workspace_mb=int(entry.get("max_workspace_mb", DEFAULT_MAX_WORKSPACE_MB)),
        max_bindings=int(entry.get("max_bindings", 4)),
        token_ttl_seconds=int(entry.get("token_ttl_seconds", DEFAULT_TOKEN_TTL_SECONDS)),
        required_groups=tuple(str(g) for g in (entry.get("required_groups") or ())),
    )


def _parse_space_acl(space_id: str, entry: Mapping[str, Any]) -> SpaceACLRule:
    write_groups_raw = entry.get("write_groups")
    return SpaceACLRule(
        space=space_id,
        owner_principal=str(entry.get("owner_principal") or ""),
        allowed_principals=tuple(str(p) for p in (entry.get("allowed_principals") or ())),
        write_principals=tuple(str(p) for p in (entry.get("write_principals") or ())),
        allowed_groups=tuple(str(g) for g in (entry.get("allowed_groups") or ())),
        write_groups=(
            tuple(str(g) for g in write_groups_raw)
            if write_groups_raw is not None
            else None
        ),
        group_access=str(entry.get("group_access") or "rw"),
        allowed_subpaths=tuple(str(s) for s in (entry.get("allowed_subpaths") or ())),
    )


@dataclass(frozen=True)
class FilesBindingRequest:
    """Requested ``files://`` workspace binding prior to fail-closed validation."""

    uri: str
    mode: str = "ro"
    mount_path: str = "/workspace"
    max_workspace_mb: int | None = None


@dataclass(frozen=True)
class ValidatedFilesBinding:
    """Canonicalized and authorized ``files://`` workspace binding."""

    uri: str
    space: str
    subpath: str
    mode: str
    mount_path: str
    max_workspace_mb: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "uri": self.uri,
            "space": self.space,
            "subpath": self.subpath,
            "mode": self.mode,
            "mount_path": self.mount_path,
            "max_workspace_mb": self.max_workspace_mb,
        }


@dataclass(frozen=True)
class SessionCapabilityGrant:
    """Signed, short-lived interactive session capability grant (never embeds storage secrets)."""

    grant_id: str
    session_id: str
    profile: str
    principal: str
    groups: tuple[str, ...]
    bindings: tuple[ValidatedFilesBinding, ...]
    issued_at: int
    expires_at: int
    token: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "grant_id": self.grant_id,
            "session_id": self.session_id,
            "profile": self.profile,
            "principal": self.principal,
            "groups": list(self.groups),
            "bindings": [b.as_dict() for b in self.bindings],
            "issued_at": self.issued_at,
            "expires_at": self.expires_at,
            "grant_token": self.token,
        }


class FilesPolicyEngine:
    """Enforces Authentik user/group Space ACLs and ``session_profiles`` rules fail-closed."""

    def __init__(
        self,
        policy: FilesPolicyConfig,
        secret_key: str,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not secret_key or not secret_key.strip():
            raise ValueError("secret_key is required to sign session capability grants")
        self._policy = policy
        self._clock = clock
        self._serializer = URLSafeTimedSerializer(secret_key, salt="workbench-session-capability-grant")

    @property
    def policy(self) -> FilesPolicyConfig:
        return self._policy

    def validate_bindings(
        self,
        identity: Identity | None,
        profile_name: str,
        bindings: Sequence[FilesBindingRequest],
    ) -> tuple[SessionProfile, list[ValidatedFilesBinding]]:
        """Validate ``files://`` bindings fail-closed against profile and Space ACLs."""
        if identity is None:
            raise FilesBindingError(401, "unauthenticated", "authenticated Authentik identity is required")
        principal = identity.principal
        if not principal:
            raise FilesBindingError(403, "missing_principal", "caller identity lacks a verified principal")
        caller_groups = frozenset(g.strip() for g in identity.groups if g.strip())
        caller_username = identity.username.strip() or principal.removeprefix("user:")

        clean_profile_name = (profile_name or "").strip()
        profile = self._policy.session_profiles.get(clean_profile_name)
        if profile is None:
            raise FilesBindingError(
                403,
                "unknown_session_profile",
                f"session profile {clean_profile_name!r} is not configured",
            )

        if profile.required_groups and not (caller_groups & frozenset(profile.required_groups)):
            raise FilesBindingError(
                403,
                "profile_group_denied",
                f"caller lacks required Authentik group for session profile {profile.name!r}",
            )

        if not bindings:
            return profile, []

        if not profile.allow_files_bindings:
            raise FilesBindingError(
                403,
                "files_binding_disallowed",
                f"session profile {profile.name!r} does not permit files:// bindings",
            )
        if not profile.allowed_modes:
            raise FilesBindingError(
                403,
                "mode_not_permitted",
                f"session profile {profile.name!r} permits no files:// access modes",
            )
        if len(bindings) > profile.max_bindings:
            raise FilesBindingError(
                403,
                "too_many_bindings",
                f"requested {len(bindings)} bindings exceeds profile limit {profile.max_bindings}",
            )

        validated: list[ValidatedFilesBinding] = []
        seen_mounts: set[str] = set()

        for req in bindings:
            parsed = parse_files_uri(req.uri)

            mode = (req.mode or "").strip().lower()
            if mode not in VALID_MODES:
                raise FilesBindingError(400, "invalid_mode", f"binding mode {req.mode!r} must be 'ro' or 'rw'")
            if mode not in profile.allowed_modes:
                raise FilesBindingError(
                    403,
                    "mode_not_permitted",
                    f"session profile {profile.name!r} forbids mode {mode!r} on {parsed.canonical_uri}",
                )

            mount_path = _validate_mount_path(req.mount_path)
            if mount_path in seen_mounts:
                raise FilesBindingError(400, "duplicate_mount_path", f"duplicate mount_path {mount_path!r}")
            seen_mounts.add(mount_path)

            if req.max_workspace_mb is None:
                eff_max_mb = profile.max_workspace_mb
            else:
                if isinstance(req.max_workspace_mb, bool) or not isinstance(req.max_workspace_mb, int) or req.max_workspace_mb <= 0:
                    raise FilesBindingError(400, "invalid_workspace_limit", "max_workspace_mb must be a positive integer")
                if req.max_workspace_mb > profile.max_workspace_mb:
                    raise FilesBindingError(
                        403,
                        "workspace_limit_exceeded",
                        f"requested max_workspace_mb={req.max_workspace_mb} exceeds profile cap {profile.max_workspace_mb}",
                    )
                eff_max_mb = req.max_workspace_mb

            # Profile space/subpath restrictions.
            if profile.allowed_spaces:
                allowed_space_names = {
                    caller_username if sp == "$self" else sp
                    for sp in profile.allowed_spaces
                }
                if parsed.space not in allowed_space_names:
                    raise FilesBindingError(
                        403,
                        "profile_space_denied",
                        f"space {parsed.space!r} is not permitted by session profile {profile.name!r}",
                    )
            if not _subpath_within_prefixes(parsed.subpath, profile.allowed_subpaths):
                raise FilesBindingError(
                    403,
                    "profile_subpath_denied",
                    f"subpath {parsed.subpath!r} is outside profile {profile.name!r} allowed_subpaths",
                )

            # Fail-closed OpenCloud Space ACL enforcement by Authentik user & groups.
            space_rule = self._policy.spaces.get(parsed.space)
            if space_rule is None:
                raise FilesBindingError(
                    403,
                    "space_acl_denied",
                    f"space {parsed.space!r} has no configured ACL entitlement",
                )
            if not space_rule.permits(
                principal=principal,
                groups=caller_groups,
                mode=mode,
                subpath=parsed.subpath,
            ):
                raise FilesBindingError(
                    403,
                    "space_acl_denied",
                    f"principal {principal!r} is not authorized for {mode!r} access to {parsed.canonical_uri}",
                )

            validated.append(
                ValidatedFilesBinding(
                    uri=parsed.canonical_uri,
                    space=parsed.space,
                    subpath=parsed.subpath,
                    mode=mode,
                    mount_path=mount_path,
                    max_workspace_mb=eff_max_mb,
                )
            )

        return profile, validated

    def mint_capability_grant(
        self,
        identity: Identity | None,
        profile_name: str,
        bindings: Sequence[FilesBindingRequest],
        *,
        session_id: str = "",
    ) -> SessionCapabilityGrant:
        """Validate all ``files://`` bindings fail-closed and mint a signed capability grant."""
        profile, validated = self.validate_bindings(identity, profile_name, bindings)
        assert identity is not None  # guaranteed by validate_bindings

        now = int(self._clock())
        expires_at = now + profile.token_ttl_seconds
        grant_id = f"grant-{secrets.token_hex(12)}"
        eff_session_id = session_id.strip() or f"sess-{secrets.token_hex(8)}"
        groups = tuple(sorted(g.strip() for g in identity.groups if g.strip()))

        payload = {
            "grant_id": grant_id,
            "session_id": eff_session_id,
            "profile": profile.name,
            "principal": identity.principal,
            "groups": list(groups),
            "bindings": [b.as_dict() for b in validated],
            "iat": now,
            "exp": expires_at,
        }
        token = self._serializer.dumps(payload)
        return SessionCapabilityGrant(
            grant_id=grant_id,
            session_id=eff_session_id,
            profile=profile.name,
            principal=identity.principal,
            groups=groups,
            bindings=tuple(validated),
            issued_at=now,
            expires_at=expires_at,
            token=token,
        )

    def verify_capability_grant(self, token: str) -> dict[str, Any] | None:
        """Verify signature and expiration of a minted capability grant token."""
        if not token or not isinstance(token, str):
            return None
        try:
            data = self._serializer.loads(token, max_age=MAX_TOKEN_TTL_SECONDS)
        except (BadSignature, SignatureExpired):
            return None
        if not isinstance(data, dict):
            return None
        exp = data.get("exp")
        if isinstance(exp, bool) or not isinstance(exp, int) or int(self._clock()) > exp:
            return None
        return data
