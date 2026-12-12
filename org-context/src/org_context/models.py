"""Domain models for org-context sources, documents, chunks, and search results."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from .acl import DEFAULT_NAMESPACE, SCOPE_PUBLIC


@dataclass(frozen=True)
class ContextSource:
    """A logical corpus or ingestion source (Git repo, ADR store, runbook, or OpenCloud Space)."""

    id: str
    name: str
    source_type: str
    uri: str = ""
    acl_scope: str = SCOPE_PUBLIC
    namespace: str = DEFAULT_NAMESPACE
    space_id: str = ""
    owner_principal: str = ""
    allowed_groups: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class ContextDocument:
    """A document belonging to a ``ContextSource``."""

    id: str
    source_id: str
    external_id: str
    title: str = ""
    uri: str = ""
    content_hash: str = ""
    acl_scope: str = SCOPE_PUBLIC
    namespace: str = DEFAULT_NAMESPACE
    space_id: str = ""
    owner_principal: str = ""
    allowed_groups: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class ChunkInput:
    """Input payload for upserting a chunk under a ``ContextDocument``."""

    chunk_index: int
    content: str
    id: str | None = None
    embedding: Sequence[float] | None = None
    token_count: int = 0
    acl_scope: str | None = None
    namespace: str | None = None
    space_id: str | None = None
    owner_principal: str | None = None
    allowed_groups: Sequence[str] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ContextChunk:
    """A persisted, ACL-scoped text chunk with optional dense vector embedding."""

    id: str
    document_id: str
    source_id: str
    chunk_index: int
    content: str
    token_count: int
    acl_scope: str
    namespace: str
    embedding: tuple[float, ...] | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    title: str = ""
    uri: str = ""
    space_id: str = ""
    owner_principal: str = ""
    allowed_groups: tuple[str, ...] = ()
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass(frozen=True)
class RankedChunk:
    """A single candidate chunk returned by either dense vector or sparse FTS retrieval."""

    chunk: ContextChunk
    score: float
    rank: int


@dataclass(frozen=True)
class SearchHit:
    """A fused Reciprocal Rank Fusion (RRF) search result."""

    chunk: ContextChunk
    rrf_score: float
    vector_score: float | None = None
    vector_rank: int | None = None
    fts_score: float | None = None
    fts_rank: int | None = None
