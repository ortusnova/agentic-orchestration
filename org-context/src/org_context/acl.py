"""Fail-closed ACL scope, namespace, and OpenCloud Space principal/group validation."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

SCOPE_PUBLIC = "public"
SCOPE_OPERATOR_PRIVATE = "operator-private"
WORKSTREAM_PREFIX = "workstream:"
SPACE_PREFIX = "space:"
DEFAULT_NAMESPACE = "default"

_WORKSTREAM_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")
_SPACE_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
_NAMESPACE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")
_PRINCIPAL_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,127}$")
_GROUP_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")


class ACLError(PermissionError):
    """Raised when an operation fails closed due to missing or invalid caller ACL."""


class ACLValidationError(ValueError):
    """Raised when an ACL scope, namespace, space_id, principal, or group is malformed."""


def validate_space_id(space_id: str) -> str:
    """Validate an OpenCloud/WebDAV space identifier fail-closed."""
    if not isinstance(space_id, str):
        raise ACLValidationError(f"space_id must be a string, got {type(space_id).__name__}")
    cleaned = space_id.strip()
    if not cleaned or ".." in cleaned or not _SPACE_ID_RE.fullmatch(cleaned):
        raise ACLValidationError(
            f"Invalid space_id {space_id!r}: must match {_SPACE_ID_RE.pattern!r} without '..'"
        )
    return cleaned


def space_scope(space_id: str) -> str:
    """Construct and validate a ``space:<id>`` ACL scope."""
    return f"{SPACE_PREFIX}{validate_space_id(space_id)}"


def normalize_principal(principal: str) -> str:
    """Normalize and validate a user principal (e.g. ``'alice'`` -> ``'user:alice'``)."""
    if not isinstance(principal, str):
        raise ACLValidationError(f"principal must be a string, got {type(principal).__name__}")
    cleaned = principal.strip()
    if not cleaned:
        return ""
    if not cleaned.startswith("user:"):
        cleaned = f"user:{cleaned}"
    if ".." in cleaned or not _PRINCIPAL_RE.fullmatch(cleaned):
        raise ACLValidationError(
            f"Invalid principal {principal!r}: must match {_PRINCIPAL_RE.pattern!r} without '..'"
        )
    return cleaned


def validate_group(group: str) -> str:
    """Validate a single Authentik group identifier fail-closed."""
    if not isinstance(group, str):
        raise ACLValidationError(f"group must be a string, got {type(group).__name__}")
    cleaned = group.strip()
    if not cleaned or ".." in cleaned or not _GROUP_RE.fullmatch(cleaned):
        raise ACLValidationError(
            f"Invalid group {group!r}: must match {_GROUP_RE.pattern!r} without '..'"
        )
    return cleaned


def validate_allowed_groups(groups: Iterable[str]) -> tuple[str, ...]:
    """Validate and deduplicate an iterable of group names in deterministic sorted order."""
    if isinstance(groups, (str, bytes)):
        raise ACLValidationError(
            "allowed_groups must be an iterable of group strings, not str/bytes"
        )
    return tuple(sorted({validate_group(g) for g in groups if isinstance(g, str) and g.strip()}))


def validate_acl_scope(scope: str) -> str:
    """Validate an ACL scope string fail-closed.

    Accepted scopes:
      - ``"public"``
      - ``"operator-private"``
      - ``"workstream:<id>"``
      - ``"space:<space_id>"``
    """
    if not isinstance(scope, str):
        raise ACLValidationError(f"ACL scope must be a string, got {type(scope).__name__}")
    if scope in (SCOPE_PUBLIC, SCOPE_OPERATOR_PRIVATE):
        return scope
    if scope.startswith(WORKSTREAM_PREFIX):
        ws_id = scope[len(WORKSTREAM_PREFIX) :]
        if not ws_id or ".." in ws_id or not _WORKSTREAM_ID_RE.fullmatch(ws_id):
            raise ACLValidationError(
                f"Invalid workstream ACL scope {scope!r}: workstream ID must match "
                f"{_WORKSTREAM_ID_RE.pattern!r} without '..'"
            )
        return scope
    if scope.startswith(SPACE_PREFIX):
        sp_id = scope[len(SPACE_PREFIX) :]
        validate_space_id(sp_id)
        return f"{SPACE_PREFIX}{sp_id}"
    raise ACLValidationError(
        f"Invalid ACL scope {scope!r}: expected 'public', 'operator-private', "
        "'workstream:<id>', or 'space:<id>'"
    )


def workstream_scope(workstream_id: str) -> str:
    """Construct and validate a ``workstream:<id>`` ACL scope."""
    if not isinstance(workstream_id, str):
        raise ACLValidationError(
            f"Workstream ID must be a string, got {type(workstream_id).__name__}"
        )
    return validate_acl_scope(f"{WORKSTREAM_PREFIX}{workstream_id}")


def validate_namespace(namespace: str) -> str:
    """Validate a namespace identifier fail-closed."""
    if not isinstance(namespace, str):
        raise ACLValidationError(f"Namespace must be a string, got {type(namespace).__name__}")
    if not namespace or ".." in namespace or not _NAMESPACE_RE.fullmatch(namespace):
        raise ACLValidationError(
            f"Invalid namespace {namespace!r}: must match {_NAMESPACE_RE.pattern!r} without '..'"
        )
    return namespace


def validate_space_metadata(
    *,
    acl_scope: str,
    space_id: str,
    owner_principal: str,
    allowed_groups: Iterable[str],
) -> tuple[str, str, tuple[str, ...]]:
    """Validate ``(space_id, owner_principal, allowed_groups)`` invariants fail-closed."""
    norm_space = validate_space_id(space_id) if space_id and space_id.strip() else ""
    norm_owner = (
        normalize_principal(owner_principal)
        if owner_principal and owner_principal.strip()
        else ""
    )
    norm_groups = validate_allowed_groups(allowed_groups)

    if acl_scope.startswith(SPACE_PREFIX):
        expected = acl_scope[len(SPACE_PREFIX) :]
        if not norm_space:
            norm_space = expected
        elif norm_space != expected:
            raise ACLValidationError(
                f"Conflicting acl_scope {acl_scope!r} and space_id {norm_space!r}"
            )
    if norm_space:
        expected_scope = space_scope(norm_space)
        if acl_scope != expected_scope:
            raise ACLValidationError(
                f"Space record with space_id {norm_space!r} must use acl_scope "
                f"{expected_scope!r}, got {acl_scope!r}"
            )
        if not norm_owner and not norm_groups:
            raise ACLValidationError(
                f"Space {norm_space!r} must specify owner_principal and/or allowed_groups"
            )
    elif norm_owner or norm_groups:
        raise ACLValidationError(
            "owner_principal and allowed_groups require a non-empty space_id"
        )
    return norm_space, norm_owner, norm_groups


@dataclass(frozen=True)
class CallerACL:
    """Explicit, fail-closed caller authorization context.

    Callers MUST specify the exact ACL scopes and/or verified ``(principal, groups)``
    they are authorized to read. Wildcards are rejected. Space records are filtered
    strictly by ``owner_principal == principal`` OR ``allowed_groups ∩ groups != ∅``.
    """

    scopes: frozenset[str]
    namespaces: frozenset[str] | None = None
    principal: str = ""
    groups: frozenset[str] = frozenset()
    space_ids: frozenset[str] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.scopes, frozenset):
            object.__setattr__(self, "scopes", frozenset(self.scopes))
        validated_scopes = frozenset(validate_acl_scope(s) for s in self.scopes)
        object.__setattr__(self, "scopes", validated_scopes)

        if self.namespaces is not None:
            if not isinstance(self.namespaces, frozenset):
                object.__setattr__(self, "namespaces", frozenset(self.namespaces))
            validated_ns = frozenset(validate_namespace(ns) for ns in self.namespaces)
            object.__setattr__(self, "namespaces", validated_ns)

        norm_principal = normalize_principal(self.principal) if self.principal else ""
        object.__setattr__(self, "principal", norm_principal)

        if not isinstance(self.groups, frozenset):
            object.__setattr__(self, "groups", frozenset(self.groups))
        validated_groups = frozenset(validate_group(g) for g in self.groups)
        object.__setattr__(self, "groups", validated_groups)

        if self.space_ids is not None:
            if not isinstance(self.space_ids, frozenset):
                object.__setattr__(self, "space_ids", frozenset(self.space_ids))
            validated_spaces = frozenset(validate_space_id(sp) for sp in self.space_ids)
            object.__setattr__(self, "space_ids", validated_spaces)

    @property
    def has_space_identity(self) -> bool:
        """Return True when this caller carries a verified principal or group set."""
        return bool(self.principal or self.groups)

    @property
    def is_empty(self) -> bool:
        """Return True if this ACL cannot match any record."""
        if self.namespaces is not None and not self.namespaces:
            return True
        if self.space_ids is not None:
            return not self.space_ids or not self.has_space_identity
        return not self.sorted_scopes() and not self.has_space_identity

    def sorted_scopes(self) -> tuple[str, ...]:
        """Return validated non-space scopes in deterministic sorted order."""
        return tuple(sorted(s for s in self.scopes if not s.startswith(SPACE_PREFIX)))

    def sorted_all_scopes(self) -> tuple[str, ...]:
        """Return all validated scopes in deterministic sorted order."""
        return tuple(sorted(self.scopes))

    def sorted_namespaces(self) -> tuple[str, ...] | None:
        """Return validated namespaces in deterministic sorted order, or None if unrestricted."""
        if self.namespaces is None:
            return None
        return tuple(sorted(self.namespaces))

    def sorted_groups(self) -> tuple[str, ...]:
        """Return validated caller groups in deterministic sorted order."""
        return tuple(sorted(self.groups))

    def sorted_space_ids(self) -> tuple[str, ...] | None:
        """Return optional space_id filter in deterministic sorted order, or None."""
        if self.space_ids is None:
            return None
        return tuple(sorted(self.space_ids))

    def can_access_space(
        self,
        space_id: str,
        owner_principal: str = "",
        allowed_groups: Iterable[str] = (),
    ) -> bool:
        """Return True iff verified ``(principal, groups)`` is entitled to this Space."""
        if not space_id or not self.has_space_identity:
            return False
        if self.space_ids is not None and space_id not in self.space_ids:
            return False
        if self.principal and owner_principal and self.principal == owner_principal:
            return True
        return bool(self.groups and allowed_groups and (self.groups & frozenset(allowed_groups)))

    def allows(self, acl_scope: str, namespace: str | None = None) -> bool:
        """Return True iff caller is authorized for non-space ``(acl_scope, namespace)``."""
        if self.space_ids is not None:
            return False
        try:
            normalized_scope = validate_acl_scope(acl_scope)
        except ACLValidationError:
            return False
        if normalized_scope.startswith(SPACE_PREFIX):
            return False
        if normalized_scope not in self.scopes:
            return False
        if self.namespaces is not None:
            if namespace is None:
                return False
            try:
                normalized_ns = validate_namespace(namespace)
            except ACLValidationError:
                return False
            if normalized_ns not in self.namespaces:
                return False
        return True

    def allows_record(
        self,
        acl_scope: str,
        namespace: str | None = None,
        *,
        space_id: str = "",
        owner_principal: str = "",
        allowed_groups: Iterable[str] = (),
    ) -> bool:
        """Return True iff caller is authorized for a git/org or OpenCloud Space record."""
        if self.namespaces is not None:
            if namespace is None:
                return False
            try:
                normalized_ns = validate_namespace(namespace)
            except ACLValidationError:
                return False
            if normalized_ns not in self.namespaces:
                return False

        if space_id or acl_scope.startswith(SPACE_PREFIX):
            if not space_id or acl_scope != space_scope(space_id):
                return False
            return self.can_access_space(space_id, owner_principal, allowed_groups)

        return self.allows(acl_scope, namespace)

    @classmethod
    def from_scopes(
        cls,
        scopes: Iterable[str],
        *,
        namespaces: Iterable[str] | None = None,
        principal: str = "",
        groups: Iterable[str] = (),
        space_ids: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a ``CallerACL`` from arbitrary iterables of scope/namespace/group strings."""
        ns_set = frozenset(namespaces) if namespaces is not None else None
        sp_set = frozenset(space_ids) if space_ids is not None else None
        return cls(
            scopes=frozenset(scopes),
            namespaces=ns_set,
            principal=principal,
            groups=frozenset(groups),
            space_ids=sp_set,
        )

    @classmethod
    def for_public(
        cls,
        *,
        namespaces: Iterable[str] | None = None,
        principal: str = "",
        groups: Iterable[str] = (),
        space_ids: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a caller ACL for ``public`` records (and optional user spaces)."""
        return cls.from_scopes(
            (SCOPE_PUBLIC,),
            namespaces=namespaces,
            principal=principal,
            groups=groups,
            space_ids=space_ids,
        )

    @classmethod
    def for_user(
        cls,
        principal: str,
        groups: Iterable[str] = (),
        *,
        include_public: bool = True,
        workstream_ids: Iterable[str] = (),
        namespaces: Iterable[str] | None = None,
        space_ids: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a fail-closed caller ACL for an authenticated Authentik user & groups."""
        norm_principal = normalize_principal(principal)
        if not norm_principal:
            raise ACLValidationError("principal must not be empty")
        scopes: list[str] = [workstream_scope(ws_id) for ws_id in workstream_ids]
        if include_public:
            scopes.append(SCOPE_PUBLIC)
        return cls.from_scopes(
            scopes,
            namespaces=namespaces,
            principal=norm_principal,
            groups=groups,
            space_ids=space_ids,
        )

    @classmethod
    def for_workstream(
        cls,
        workstream_id: str,
        *,
        include_public: bool = True,
        namespaces: Iterable[str] | None = None,
        principal: str = "",
        groups: Iterable[str] = (),
        space_ids: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a caller ACL for one workstream (plus optional ``public``/user spaces)."""
        scopes = [workstream_scope(workstream_id)]
        if include_public:
            scopes.append(SCOPE_PUBLIC)
        return cls.from_scopes(
            scopes,
            namespaces=namespaces,
            principal=principal,
            groups=groups,
            space_ids=space_ids,
        )

    @classmethod
    def for_operator(
        cls,
        *,
        workstream_ids: Iterable[str] = (),
        include_public: bool = True,
        namespaces: Iterable[str] | None = None,
        principal: str = "",
        groups: Iterable[str] = (),
        space_ids: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct an operator caller ACL with explicit ``operator-private`` scope."""
        scopes = [SCOPE_OPERATOR_PRIVATE]
        if include_public:
            scopes.append(SCOPE_PUBLIC)
        scopes.extend(workstream_scope(ws_id) for ws_id in workstream_ids)
        return cls.from_scopes(
            scopes,
            namespaces=namespaces,
            principal=principal,
            groups=groups,
            space_ids=space_ids,
        )


def require_caller_acl(acl: CallerACL | None) -> CallerACL:
    """Enforce that a non-None ``CallerACL`` was provided, failing closed otherwise."""
    if acl is None or not isinstance(acl, CallerACL):
        raise ACLError("CallerACL is required; refusing unscoped query fail-closed")
    return acl
