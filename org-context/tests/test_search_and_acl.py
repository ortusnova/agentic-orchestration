"""Tests for RRF hybrid search fusion and fail-closed caller ACL isolation."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import httpx
import pytest

from org_context import (
    DEFAULT_RRF_K,
    ACLError,
    ACLValidationError,
    CallerACL,
    ChunkInput,
    ContextChunk,
    ContextDocument,
    ContextSource,
    CpEgressEmbedder,
    EmbeddingConfig,
    HybridSearcher,
    RankedChunk,
    SQLiteContextStore,
    fuse_rrf,
    validate_acl_scope,
    validate_namespace,
)


def _chunk(cid: str, *, acl_scope: str = "public", namespace: str = "default") -> ContextChunk:
    return ContextChunk(
        id=cid,
        document_id=f"doc-{cid}",
        source_id="src-1",
        chunk_index=0,
        content=f"content for {cid}",
        token_count=3,
        acl_scope=acl_scope,
        namespace=namespace,
    )


def _seed_multi_acl_corpus(store: SQLiteContextStore) -> None:
    """Seed chunks across public, workstream:ws-1, workstream:ws-2, and operator-private."""
    records = [
        # (source_id, doc_id, chunk_id, acl_scope, namespace, content, vector)
        (
            "src-pub",
            "doc-pub-both",
            "pub-both",
            "public",
            "default",
            "CNPG pgvector failover runbook and automated backup recovery guide",
            [0.90, 0.43, 0.0, 0.0],
        ),
        (
            "src-pub",
            "doc-pub-fts-only",
            "pub-fts-only",
            "public",
            "default",
            "CNPG failover failover failover checklist for operators",
            [0.0, 0.0, 1.0, 0.0],
        ),
        (
            "src-ws1",
            "doc-ws1-both",
            "ws1-both",
            "workstream:ws-1",
            "default",
            "Workstream ws-1 CNPG pgvector failover architecture and recovery steps",
            [0.96, 0.28, 0.0, 0.0],
        ),
        (
            "src-ws1",
            "doc-ws1-vec-only",
            "ws1-vec-only",
            "workstream:ws-1",
            "default",
            "Semantic database resilience patterns for high availability clusters",
            [0.99, 0.14, 0.0, 0.0],
        ),
        (
            "src-ws1-alt",
            "doc-ws1-ns",
            "ws1-finance-ns",
            "workstream:ws-1",
            "finance",
            "Workstream ws-1 CNPG failover budget allocation",
            [0.98, 0.20, 0.0, 0.0],
        ),
        (
            "src-ws2",
            "doc-ws2-secret",
            "ws2-exact",
            "workstream:ws-2",
            "default",
            "CNPG pgvector failover recovery exact secret plan for workstream ws-2",
            [1.0, 0.0, 0.0, 0.0],
        ),
        (
            "src-op",
            "doc-op-private",
            "op-private-exact",
            "operator-private",
            "default",
            "CNPG pgvector failover break-glass root recovery credentials",
            [1.0, 0.0, 0.0, 0.0],
        ),
    ]

    created_sources: set[str] = set()
    for src_id, doc_id, chunk_id, acl_scope, namespace, content, vector in records:
        if src_id not in created_sources:
            store.upsert_source(
                ContextSource(
                    id=src_id,
                    name=src_id,
                    source_type="docs",
                    acl_scope=acl_scope,
                    namespace=namespace,
                )
            )
            created_sources.add(src_id)
        store.upsert_document(
            ContextDocument(
                id=doc_id,
                source_id=src_id,
                external_id=f"{doc_id}.md",
                title=doc_id,
                acl_scope=acl_scope,
                namespace=namespace,
            )
        )
        store.upsert_chunks(
            doc_id,
            [
                ChunkInput(
                    id=chunk_id,
                    chunk_index=0,
                    content=content,
                    embedding=vector,
                    acl_scope=acl_scope,
                    namespace=namespace,
                )
            ],
        )


def test_scenario_hybrid_rrf_ranks_dense_and_fts_within_caller_acl_scope() -> None:
    """Scenario: Hybrid RRF query ranks dense vector and FTS matches within caller ACL scope.

    Caller scoped to ``public`` and ``workstream:ws-1`` queries across indexed chunks
    containing ``public``, ``workstream:ws-1``, ``workstream:ws-2``, and
    ``operator-private`` records. Must fuse dense + sparse scores and exclude
    ``workstream:ws-2`` and ``operator-private`` fail-closed.
    """
    with SQLiteContextStore(":memory:", embedding_dimension=4) as store:
        _seed_multi_acl_corpus(store)
        searcher = HybridSearcher(store)

        caller_acl = CallerACL.for_workstream("ws-1", include_public=True)
        hits = searcher.search(
            "CNPG pgvector failover recovery",
            acl=caller_acl,
            query_embedding=[1.0, 0.0, 0.0, 0.0],
            limit=10,
        )

        hit_ids = [h.chunk.id for h in hits]
        hit_scopes = {h.chunk.acl_scope for h in hits}

        # Fail-closed exclusion of ws-2 and operator-private even though they have 1.0 vector sim.
        assert "ws2-exact" not in hit_ids
        assert "op-private-exact" not in hit_ids
        assert hit_scopes <= {"public", "workstream:ws-1"}

        # Hybrid matches (present in BOTH dense vector and FTS rankings) must outrank
        # single-modality matches, even when ws1-vec-only has the #1 cosine similarity (0.99).
        assert set(hit_ids[:2]) == {"pub-both", "ws1-both"}
        vec_only_hit = next(h for h in hits if h.chunk.id == "ws1-vec-only")
        assert vec_only_hit.vector_rank == 1
        assert vec_only_hit.fts_rank is None
        assert hit_ids.index("ws1-both") < hit_ids.index("ws1-vec-only")
        assert hit_ids.index("pub-both") < hit_ids.index("ws1-vec-only")
        assert hit_ids.index("pub-both") < hit_ids.index("pub-fts-only")

        # Verify exact RRF score math on every fused hit.
        for hit in hits:
            expected_rrf = 0.0
            if hit.vector_rank is not None:
                expected_rrf += 1.0 / (DEFAULT_RRF_K + hit.vector_rank)
            if hit.fts_rank is not None:
                expected_rrf += 1.0 / (DEFAULT_RRF_K + hit.fts_rank)
            assert hit.rrf_score == pytest.approx(expected_rrf)

        top = hits[0]
        assert top.vector_rank is not None
        assert top.fts_rank is not None
        assert top.vector_score is not None and top.vector_score > 0.85
        assert top.fts_score is not None and top.fts_score > 0.0


def test_acl_isolation_across_public_workstream_operator_and_namespaces() -> None:
    with SQLiteContextStore(":memory:", embedding_dimension=4) as store:
        _seed_multi_acl_corpus(store)
        searcher = HybridSearcher(store)
        qvec = [1.0, 0.0, 0.0, 0.0]

        # Public-only caller sees strictly public chunks.
        pub_hits = searcher.search(
            "CNPG failover",
            acl=CallerACL.for_public(),
            query_embedding=qvec,
        )
        assert {h.chunk.acl_scope for h in pub_hits} == {"public"}

        # ws-2 caller without public sees strictly ws-2.
        ws2_only = searcher.search(
            "CNPG failover",
            acl=CallerACL.for_workstream("ws-2", include_public=False),
            query_embedding=qvec,
        )
        assert [h.chunk.id for h in ws2_only] == ["ws2-exact"]

        # Operator caller sees operator-private and public, NOT arbitrary workstreams.
        op_hits = searcher.search(
            "CNPG failover",
            acl=CallerACL.for_operator(),
            query_embedding=qvec,
        )
        assert "op-private-exact" in [h.chunk.id for h in op_hits]
        assert {h.chunk.acl_scope for h in op_hits} == {"operator-private", "public"}

        # Namespace filter narrows ws-1 hits to strictly 'default' (excluding 'finance').
        ns_hits = searcher.search(
            "CNPG failover",
            acl=CallerACL.for_workstream("ws-1", namespaces=("default",)),
            query_embedding=qvec,
        )
        assert "ws1-finance-ns" not in [h.chunk.id for h in ns_hits]
        assert all(h.chunk.namespace == "default" for h in ns_hits)


def test_fail_closed_acl_validation_and_empty_scopes() -> None:
    for bad_scope in [
        "",
        "*",
        "all",
        "admin",
        "private",
        "workstream:",
        "workstream:*",
        "workstream:ws 1",
        "workstream:../ws-2",
        "public ",
    ]:
        with pytest.raises(ACLValidationError):
            validate_acl_scope(bad_scope)

    for bad_ns in ["", "*", "ns/*", "../escape", "has space"]:
        with pytest.raises(ACLValidationError):
            validate_namespace(bad_ns)

    class _BoomEmbedder:
        dimension = 4

        def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
            raise AssertionError("embedder must not be called when ACL fails closed")

        def embed_query(self, text: str) -> tuple[float, ...]:
            raise AssertionError("embedder must not be called when ACL fails closed")

    with SQLiteContextStore(":memory:", embedding_dimension=4) as store:
        _seed_multi_acl_corpus(store)
        searcher = HybridSearcher(store, embedder=_BoomEmbedder())

        # Missing ACL raises ACLError before calling embedder or store.
        with pytest.raises(ACLError):
            searcher.search("CNPG failover", acl=None)  # type: ignore[arg-type]

        # Empty scopes set returns [] fail-closed without calling embedder.
        assert searcher.search("CNPG failover", acl=CallerACL(scopes=frozenset())) == []

        # Explicit empty namespace filter returns [] fail-closed without calling embedder.
        assert (
            searcher.search(
                "CNPG failover",
                acl=CallerACL(scopes=frozenset({"public"}), namespaces=frozenset()),
            )
            == []
        )


def test_fuse_rrf_exact_math_weights_and_tie_breaking() -> None:
    c_both = _chunk("c-both")
    c_vec = _chunk("c-vec")
    c_fts = _chunk("c-fts")

    vec_results = [
        RankedChunk(chunk=c_vec, score=0.95, rank=1),
        RankedChunk(chunk=c_both, score=0.90, rank=2),
    ]
    fts_results = [
        RankedChunk(chunk=c_fts, score=5.0, rank=1),
        RankedChunk(chunk=c_both, score=4.0, rank=2),
    ]

    hits = fuse_rrf(vec_results, fts_results, k=60)
    assert [h.chunk.id for h in hits] == ["c-both", "c-vec", "c-fts"]
    assert hits[0].rrf_score == pytest.approx(2.0 / 62.0)
    assert hits[1].rrf_score == pytest.approx(1.0 / 61.0)
    assert hits[2].rrf_score == pytest.approx(1.0 / 61.0)

    # Custom weights favor dense vector over FTS.
    vec_heavy = fuse_rrf(vec_results, fts_results, k=60, vector_weight=3.0, fts_weight=0.5)
    assert vec_heavy[0].chunk.id == "c-both"
    assert vec_heavy[1].chunk.id == "c-vec"

    # Zero FTS weight yields vector-only ordering.
    vec_only = fuse_rrf(vec_results, fts_results, k=60, vector_weight=1.0, fts_weight=0.0)
    assert [h.chunk.id for h in vec_only] == ["c-vec", "c-both"]
    assert all(h.fts_rank is None for h in vec_only)

    with pytest.raises(ValueError):
        fuse_rrf(vec_results, fts_results, k=0)
    with pytest.raises(ValueError):
        fuse_rrf(vec_results, fts_results, vector_weight=0.0, fts_weight=0.0)


def test_hybrid_searcher_defense_in_depth_blocks_leaky_store() -> None:
    class _LeakyStore:
        backend_name = "leaky"
        embedding_dimension = 2

        def vector_search(self, *args: Any, **kwargs: Any) -> list[RankedChunk]:
            allowed = _chunk("ok", acl_scope="public")
            leaked = _chunk("leak", acl_scope="operator-private")
            return [
                RankedChunk(chunk=allowed, score=1.0, rank=1),
                RankedChunk(chunk=leaked, score=0.5, rank=2),
            ]

        def fts_search(self, *args: Any, **kwargs: Any) -> list[RankedChunk]:
            return []

    searcher = HybridSearcher(_LeakyStore())  # type: ignore[arg-type]
    # Even with limit=1 (where the leaked candidate would be truncated after fusion),
    # defense-in-depth fails closed before RRF fusion.
    with pytest.raises(ACLError, match="Defense-in-depth ACL violation"):
        searcher.search("secret", acl=CallerACL.for_public(), query_embedding=[1.0, 0.0], limit=1)


def test_end_to_end_index_and_search_with_cp_egress_embedder() -> None:
    """End-to-end integration: HybridSearcher + SQLiteContextStore + CpEgressEmbedder."""
    calls: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        payload = json.loads(request.content.decode("utf-8"))
        calls.append(payload)
        data = []
        for idx, text in enumerate(payload["input"]):
            lower = text.lower()
            vec = [
                1.0 if "pgvector" in lower else 0.1,
                1.0 if "billing" in lower else 0.1,
                0.2,
            ]
            data.append({"object": "embedding", "index": idx, "embedding": vec})
        return httpx.Response(200, json={"object": "list", "model": payload["model"], "data": data})

    cfg = EmbeddingConfig(
        base_url="http://cp-egress:8080",
        model="local",
        dimension=3,
        batch_size=2,
    )
    with (
        SQLiteContextStore(":memory:", embedding_dimension=3) as store,
        CpEgressEmbedder(cfg, transport=httpx.MockTransport(handler)) as embedder,
    ):
        store.upsert_source(
            ContextSource(id="s1", name="Specs", source_type="docs", acl_scope="public")
        )
        store.upsert_document(
            ContextDocument(id="d1", source_id="s1", external_id="search.md", acl_scope="public")
        )
        store.upsert_document(
            ContextDocument(
                id="d2",
                source_id="s1",
                external_id="private.md",
                acl_scope="operator-private",
            )
        )

        searcher = HybridSearcher(store, embedder=embedder)
        searcher.index_document_chunks(
            "d1",
            [
                ChunkInput(chunk_index=0, content="pgvector index tuning guide"),
                ChunkInput(chunk_index=1, content="billing quota reporting"),
            ],
        )
        searcher.index_document_chunks(
            "d2",
            [ChunkInput(chunk_index=0, content="pgvector private operator key rotation")],
        )

        hits = searcher.search("pgvector tuning", acl=CallerACL.for_public(), limit=5)
        assert [h.chunk.id for h in hits] == ["d1::chunk-0", "d1::chunk-1"]
        assert all(call["model"] == "local" for call in calls)


def test_hybrid_search_falls_back_to_fts_on_embedding_error_and_enforces_acl() -> None:
    def failing_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, json={"error": "embeddings gateway down"})

    cfg = EmbeddingConfig(base_url="http://cp-egress:8080", model="local", dimension=4)
    with (
        SQLiteContextStore(":memory:", embedding_dimension=4) as store,
        CpEgressEmbedder(cfg, transport=httpx.MockTransport(failing_handler)) as embedder,
    ):
        _seed_multi_acl_corpus(store)
        searcher = HybridSearcher(store, embedder=embedder)

        hits = searcher.search(
            "CNPG failover",
            acl=CallerACL.for_workstream("ws-1", include_public=True),
            limit=10,
        )
        hit_ids = [h.chunk.id for h in hits]
        assert hit_ids
        assert "ws2-exact" not in hit_ids
        assert "op-private-exact" not in hit_ids
        assert all(h.vector_score is None and h.fts_score is not None for h in hits)
