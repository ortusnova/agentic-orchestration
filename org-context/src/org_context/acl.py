"""Fail-closed ACL scope and namespace validation for org-context."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

SCOPE_PUBLIC = "public"
SCOPE_OPERATOR_PRIVATE = "operator-private"
WORKSTREAM_PREFIX = "workstream:"
DEFAULT_NAMESPACE = "default"

_WORKSTREAM_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$")
_NAMESPACE_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$")


class ACLError(PermissionError):
    """Raised when an operation fails closed due to missing or invalid caller ACL."""


class ACLValidationError(ValueError):
    """Raised when an ACL scope or namespace value is malformed or disallowed."""


def validate_acl_scope(scope: str) -> str:
    """Validate an ACL scope string fail-closed.

    Accepted scopes:
      - ``"public"``
      - ``"operator-private"``
      - ``"workstream:<id>"`` where ``<id>`` matches ``[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}``
        and contains no ``..`` segment.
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
    raise ACLValidationError(
        f"Invalid ACL scope {scope!r}: expected 'public', 'operator-private', or 'workstream:<id>'"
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


@dataclass(frozen=True)
class CallerACL:
    """Explicit, fail-closed caller authorization context.

    Callers MUST specify the exact ACL scopes they are authorized to read.
    Wildcards are rejected. An empty ``scopes`` set (or an explicit empty
    ``namespaces`` set) permits zero records.
    """

    scopes: frozenset[str]
    namespaces: frozenset[str] | None = None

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

    @property
    def is_empty(self) -> bool:
        """Return True if this ACL cannot match any record."""
        if not self.scopes:
            return True
        return self.namespaces is not None and not self.namespaces

    def sorted_scopes(self) -> tuple[str, ...]:
        """Return validated scopes in deterministic sorted order."""
        return tuple(sorted(self.scopes))

    def sorted_namespaces(self) -> tuple[str, ...] | None:
        """Return validated namespaces in deterministic sorted order, or None if unrestricted."""
        if self.namespaces is None:
            return None
        return tuple(sorted(self.namespaces))

    def allows(self, acl_scope: str, namespace: str | None = None) -> bool:
        """Return True iff this caller is authorized to read ``(acl_scope, namespace)``."""
        try:
            normalized_scope = validate_acl_scope(acl_scope)
        except ACLValidationError:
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

    @classmethod
    def from_scopes(
        cls,
        scopes: Iterable[str],
        *,
        namespaces: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a ``CallerACL`` from arbitrary iterables of scope/namespace strings."""
        ns_set = frozenset(namespaces) if namespaces is not None else None
        return cls(scopes=frozenset(scopes), namespaces=ns_set)

    @classmethod
    def for_public(cls, *, namespaces: Iterable[str] | None = None) -> CallerACL:
        """Construct a caller ACL limited strictly to ``public`` records."""
        return cls.from_scopes((SCOPE_PUBLIC,), namespaces=namespaces)

    @classmethod
    def for_workstream(
        cls,
        workstream_id: str,
        *,
        include_public: bool = True,
        namespaces: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct a caller ACL for a single workstream (and optionally ``public``)."""
        scopes = [workstream_scope(workstream_id)]
        if include_public:
            scopes.append(SCOPE_PUBLIC)
        return cls.from_scopes(scopes, namespaces=namespaces)

    @classmethod
    def for_operator(
        cls,
        *,
        workstream_ids: Iterable[str] = (),
        include_public: bool = True,
        namespaces: Iterable[str] | None = None,
    ) -> CallerACL:
        """Construct an operator caller ACL with explicit ``operator-private`` scope."""
        scopes = [SCOPE_OPERATOR_PRIVATE]
        if include_public:
            scopes.append(SCOPE_PUBLIC)
        scopes.extend(workstream_scope(ws_id) for ws_id in workstream_ids)
        return cls.from_scopes(scopes, namespaces=namespaces)


def require_caller_acl(acl: CallerACL | None) -> CallerACL:
    """Enforce that a non-None ``CallerACL`` was provided, failing closed otherwise."""
    if acl is None or not isinstance(acl, CallerACL):
        raise ACLError("CallerACL is required; refusing unscoped query fail-closed")
    return acl
