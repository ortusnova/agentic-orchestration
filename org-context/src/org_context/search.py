"""Reciprocal Rank Fusion (RRF) hybrid search engine with fail-closed ACL enforcement."""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence

from .acl import ACLError, CallerACL, require_caller_acl
from .embeddings import Embedder, EmbeddingError
from .models import ChunkInput, ContextChunk, RankedChunk, SearchHit
from .store import ContextStore

logger = logging.getLogger(__name__)

DEFAULT_RRF_K = 60
DEFAULT_CANDIDATE_MULTIPLIER = 4
DEFAULT_MIN_CANDIDATES = 40


def _validate_rrf_params(
    *,
    k: int,
    vector_weight: float,
    fts_weight: float,
) -> None:
    if isinstance(k, bool) or not isinstance(k, int) or k <= 0:
        raise ValueError(f"RRF k must be a positive integer, got {k!r}")
    for name, val in (("vector_weight", vector_weight), ("fts_weight", fts_weight)):
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise ValueError(f"{name} must be a non-negative finite number, got {val!r}")
        if not math.isfinite(float(val)) or float(val) < 0.0:
            raise ValueError(f"{name} must be a non-negative finite number, got {val!r}")
    if float(vector_weight) + float(fts_weight) <= 0.0:
        raise ValueError("At least one of vector_weight or fts_weight must be > 0")


def fuse_rrf(
    vector_results: Sequence[RankedChunk],
    fts_results: Sequence[RankedChunk],
    *,
    k: int = DEFAULT_RRF_K,
    vector_weight: float = 1.0,
    fts_weight: float = 1.0,
    limit: int | None = None,
) -> list[SearchHit]:
    """Fuse dense vector and sparse FTS candidate rankings via Reciprocal Rank Fusion.

    ``RRF(d) = vector_weight / (k + rank_vector(d)) + fts_weight / (k + rank_fts(d))``
    using 1-based ranks. Ties break deterministically by vector score, FTS score,
    and chunk ID.
    """
    _validate_rrf_params(k=k, vector_weight=vector_weight, fts_weight=fts_weight)
    if limit is not None and limit <= 0:
        return []

    chunks: dict[str, ContextChunk] = {}
    scores: dict[str, float] = {}
    vec_meta: dict[str, tuple[float, int]] = {}
    fts_meta: dict[str, tuple[float, int]] = {}

    if vector_weight > 0.0:
        for pos, item in enumerate(vector_results, start=1):
            rank = item.rank if item.rank >= 1 else pos
            cid = item.chunk.id
            if cid in vec_meta and vec_meta[cid][1] <= rank:
                continue
            if cid in vec_meta:
                old_rank = vec_meta[cid][1]
                scores[cid] -= float(vector_weight) / (k + old_rank)
            chunks[cid] = item.chunk
            vec_meta[cid] = (float(item.score), rank)
            scores[cid] = scores.get(cid, 0.0) + float(vector_weight) / (k + rank)

    if fts_weight > 0.0:
        for pos, item in enumerate(fts_results, start=1):
            rank = item.rank if item.rank >= 1 else pos
            cid = item.chunk.id
            if cid in fts_meta and fts_meta[cid][1] <= rank:
                continue
            if cid in fts_meta:
                old_rank = fts_meta[cid][1]
                scores[cid] -= float(fts_weight) / (k + old_rank)
            chunks[cid] = item.chunk
            fts_meta[cid] = (float(item.score), rank)
            scores[cid] = scores.get(cid, 0.0) + float(fts_weight) / (k + rank)

    hits = [
        SearchHit(
            chunk=chunks[cid],
            rrf_score=rrf_score,
            vector_score=vec_meta[cid][0] if cid in vec_meta else None,
            vector_rank=vec_meta[cid][1] if cid in vec_meta else None,
            fts_score=fts_meta[cid][0] if cid in fts_meta else None,
            fts_rank=fts_meta[cid][1] if cid in fts_meta else None,
        )
        for cid, rrf_score in scores.items()
    ]

    hits.sort(
        key=lambda h: (
            -h.rrf_score,
            -(h.vector_score if h.vector_score is not None else float("-inf")),
            -(h.fts_score if h.fts_score is not None else float("-inf")),
            h.chunk.id,
        )
    )
    return hits[:limit] if limit is not None else hits


class HybridSearcher:
    """ACL-scoped hybrid dense-vector + sparse-FTS search engine backed by RRF."""

    def __init__(
        self,
        store: ContextStore,
        embedder: Embedder | None = None,
        *,
        rrf_k: int = DEFAULT_RRF_K,
        vector_weight: float = 1.0,
        fts_weight: float = 1.0,
        candidate_multiplier: int = DEFAULT_CANDIDATE_MULTIPLIER,
        min_candidates: int = DEFAULT_MIN_CANDIDATES,
    ) -> None:
        _validate_rrf_params(k=rrf_k, vector_weight=vector_weight, fts_weight=fts_weight)
        if candidate_multiplier < 1:
            raise ValueError(f"candidate_multiplier must be >= 1, got {candidate_multiplier}")
        if min_candidates < 1:
            raise ValueError(f"min_candidates must be >= 1, got {min_candidates}")
        self._store = store
        self._embedder = embedder
        self._rrf_k = rrf_k
        self._vector_weight = float(vector_weight)
        self._fts_weight = float(fts_weight)
        self._candidate_multiplier = candidate_multiplier
        self._min_candidates = min_candidates

    @property
    def store(self) -> ContextStore:
        return self._store

    @property
    def embedder(self) -> Embedder | None:
        return self._embedder

    def index_document_chunks(
        self,
        document_id: str,
        chunks: Sequence[ChunkInput],
        *,
        replace_existing: bool = False,
    ) -> list[ContextChunk]:
        """Embed any chunks lacking precomputed vectors (when an embedder is configured)
        and upsert all chunks into the backing store.
        """
        missing_indices = [i for i, c in enumerate(chunks) if c.embedding is None]
        prepared = list(chunks)
        if missing_indices and self._embedder is not None:
            texts_to_embed = [prepared[i].content for i in missing_indices]
            vectors = self._embedder.embed_texts(texts_to_embed)
            for idx, vec in zip(missing_indices, vectors, strict=True):
                orig = prepared[idx]
                prepared[idx] = ChunkInput(
                    chunk_index=orig.chunk_index,
                    content=orig.content,
                    id=orig.id,
                    embedding=vec,
                    token_count=orig.token_count,
                    acl_scope=orig.acl_scope,
                    namespace=orig.namespace,
                    space_id=orig.space_id,
                    owner_principal=orig.owner_principal,
                    allowed_groups=orig.allowed_groups,
                    metadata=orig.metadata,
                )
        return self._store.upsert_chunks(
            document_id,
            prepared,
            replace_existing=replace_existing,
        )

    def search(
        self,
        query: str,
        *,
        acl: CallerACL,
        limit: int = 10,
        query_embedding: Sequence[float] | None = None,
        source_ids: Sequence[str] | None = None,
        rrf_k: int | None = None,
        vector_weight: float | None = None,
        fts_weight: float | None = None,
    ) -> list[SearchHit]:
        """Execute an ACL-scoped RRF hybrid search across dense vectors and full-text.

        Fails closed if ``acl`` is missing or invalid; returns an empty list without
        calling the embedder or store when ``acl`` has zero authorized scopes/namespaces.
        """
        caller_acl = require_caller_acl(acl)
        eff_k = self._rrf_k if rrf_k is None else rrf_k
        eff_vec_w = self._vector_weight if vector_weight is None else float(vector_weight)
        eff_fts_w = self._fts_weight if fts_weight is None else float(fts_weight)
        _validate_rrf_params(k=eff_k, vector_weight=eff_vec_w, fts_weight=eff_fts_w)

        if caller_acl.is_empty or limit <= 0:
            return []
        if source_ids is not None and len(source_ids) == 0:
            return []

        candidate_limit = max(limit * self._candidate_multiplier, self._min_candidates, limit)
        has_text = isinstance(query, str) and bool(query.strip())

        effective_embedding: Sequence[float] | None = query_embedding
        if (
            effective_embedding is None
            and eff_vec_w > 0.0
            and self._embedder is not None
            and has_text
        ):
            try:
                effective_embedding = self._embedder.embed_query(query)
            except EmbeddingError as exc:
                logger.warning(
                    "query embedding unavailable; falling back to lexical FTS search: %s",
                    exc,
                )

        vector_hits: list[RankedChunk] = []
        if effective_embedding is not None and eff_vec_w > 0.0:
            vector_hits = self._store.vector_search(
                effective_embedding,
                acl=caller_acl,
                limit=candidate_limit,
                source_ids=source_ids,
            )

        fts_hits: list[RankedChunk] = []
        if has_text and eff_fts_w > 0.0:
            fts_hits = self._store.fts_search(
                query,
                acl=caller_acl,
                limit=candidate_limit,
                source_ids=source_ids,
            )

        # Defense-in-depth ACL verification on all retrieved candidates before fusion
        # so out-of-scope rows can neither leak nor perturb RRF rankings.
        for candidate in (*vector_hits, *fts_hits):
            ch = candidate.chunk
            if not caller_acl.allows_record(
                ch.acl_scope,
                ch.namespace,
                space_id=ch.space_id,
                owner_principal=ch.owner_principal,
                allowed_groups=ch.allowed_groups,
            ):
                raise ACLError(
                    f"Defense-in-depth ACL violation on candidate chunk {ch.id!r}"
                )

        fused = fuse_rrf(
            vector_hits,
            fts_hits,
            k=eff_k,
            vector_weight=eff_vec_w,
            fts_weight=eff_fts_w,
            limit=limit,
        )
        return fused
