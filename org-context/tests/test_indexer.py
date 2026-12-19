"""Tests for chunking, Git synchronization, SHA-256 deduplication, and deletion pruning."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Sequence
from pathlib import Path

import pytest

from org_context import CallerACL, EmbeddingError, HashEmbedder, HybridSearcher, SQLiteContextStore
from org_context.indexer import (
    GitIndexer,
    GitSourceConfig,
    IndexerConfigError,
    IndexerError,
    PathACLRule,
    chunk_document,
    load_sources_config,
    should_index_path,
)


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
    )
    return res.stdout.strip()


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


class _CountingEmbedder:
    """Embedder wrapper that records every embedded text batch for deduplication tests."""

    def __init__(self, dimension: int = 16) -> None:
        self._inner = HashEmbedder(dimension=dimension)
        self.embedded_texts: list[str] = []

    @property
    def dimension(self) -> int:
        return self._inner.dimension

    def embed_query(self, text: str) -> tuple[float, ...]:
        return self._inner.embed_query(text)

    def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        self.embedded_texts.extend(texts)
        return self._inner.embed_texts(texts)


def test_markdown_heading_hierarchy_and_code_fence_preservation() -> None:
    md = (
        "---\n"
        "title: CNPG Operations Guide\n"
        "---\n\n"
        "# Root Heading\n\n"
        "## Failover Procedure\n\n"
        "Check cluster status first.\n\n"
        "```bash\n"
        "# not a markdown heading inside code fence\n"
        "kubectl cnpg status postgres\n"
        "```\n\n"
        "### Verification\n\n"
        "Verify pgvector HNSW index health.\n"
    )
    doc = chunk_document("docs/runbooks/cnpg.md", md, max_chunk_chars=600)
    assert doc.title == "CNPG Operations Guide"
    assert doc.doc_type == "runbook"
    assert len(doc.chunks) == 2

    c0, c1 = doc.chunks
    assert c0.metadata["heading"] == "Failover Procedure"
    assert c0.metadata["heading_path"] == "Root Heading > Failover Procedure"
    assert "# not a markdown heading inside code fence" in c0.content
    assert c1.metadata["heading"] == "Verification"
    assert c1.metadata["heading_path"] == "Root Heading > Failover Procedure > Verification"
    assert c0.content_sha256 != c1.content_sha256


def test_source_file_window_chunking_with_overlap() -> None:
    lines = [f"line_{i:03d} = {i}" for i in range(1, 26)]
    doc = chunk_document(
        "control-plane/config.py",
        "\n".join(lines),
        max_chunk_lines=10,
        chunk_overlap_lines=3,
        max_chunk_chars=1000,
        chunk_overlap_chars=200,
    )
    assert doc.doc_type == "code"
    assert len(doc.chunks) >= 3
    assert doc.chunks[0].metadata["start_line"] == 1
    assert doc.chunks[0].metadata["end_line"] == 10
    assert doc.chunks[1].metadata["start_line"] <= 10
    assert "line_008 = 8" in doc.chunks[1].content


def test_glob_filtering_excludes_lockfiles_and_binaries() -> None:
    assert should_index_path("openspec/changes/x/proposal.md") is True
    assert should_index_path("docs/adrs/0001-pgvector.md") is True
    assert should_index_path("control-plane/Makefile") is True
    assert should_index_path("org-context/uv.lock") is False
    assert should_index_path(".git/HEAD") is False
    assert should_index_path("workbench/frontend/node_modules/pkg/index.js") is False
    assert should_index_path("assets/logo.png") is False
    assert should_index_path("control-plane/internal/egress/gateway_proxy_test.go") is False
    assert should_index_path("org-context/tests/test_store.py") is False
    assert should_index_path("worker-daemon/v1/workflows.pb.go") is False
    assert should_index_path("apps/base/agent-sandbox/crds.yaml") is False
    assert should_index_path("clusters/metal/flux-system/gotk-components.yaml") is False
    assert should_index_path("openspec/changes/archive/2026-10-16-old/proposal.md") is False
    assert should_index_path("go.sum") is False


def test_source_config_rejects_embedded_credentials_and_loads_json(tmp_path: Path) -> None:
    with pytest.raises(IndexerConfigError, match="must not embed credentials"):
        GitSourceConfig(
            id="bad-src",
            repo_url="https://oauth2:secret@forgejo.internal/org/repo.git",
        )

    cfg_file = tmp_path / "sources.json"
    cfg_file.write_text(
        json.dumps(
            {
                "sources": [
                    {
                        "id": "ortus-nova-specs",
                        "name": "Ortus Nova Specs",
                        "repo_url": "https://forgejo.internal/org/ortus-nova-specs.git",
                        "branch": "main",
                        "source_type": "specs",
                        "acl_scope": "public",
                        "path_acl_rules": [
                            {
                                "pattern": "private/**",
                                "acl_scope": "operator-private",
                            }
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    loaded = load_sources_config(cfg_file)
    assert len(loaded) == 1
    assert loaded[0].id == "ortus-nova-specs"
    assert loaded[0].resolve_path_acl("openspec/plan.yaml") == ("public", "default")
    assert loaded[0].resolve_path_acl("private/keys.md") == ("operator-private", "default")


def test_incremental_git_indexing_sha_dedup_and_deletion_pruning(tmp_path: Path) -> None:
    remote_repo = tmp_path / "remote-specs"
    remote_repo.mkdir()
    _git(remote_repo, "init", "-b", "main")
    _write(
        remote_repo / "docs" / "adrs" / "0001-old-adr.md",
        "# ADR 0001: Old Search Spike\n\nLegacy notes about early search experiments.\n",
    )
    _write(
        remote_repo / "docs" / "runbooks" / "cnpg.md",
        "# CNPG Runbook\n\n## Backup\n\nRun pgbackrest daily.\n\n"
        "## Restore\n\nVerify WAL replay.\n",
    )
    _write(
        remote_repo / "openspec" / "specs" / "unchanged.md",
        "# Stable Specification\n\nThis spec never changes across commits.\n",
    )
    _write(
        remote_repo / "private" / "breakglass.md",
        "# Breakglass Procedure\n\nOperator only emergency procedure.\n",
    )
    _write(remote_repo / "binary.png", "\x89PNG\r\n\x1a\n\x00\x00\x00")
    _git(remote_repo, "add", "-A")
    _git(remote_repo, "commit", "-m", "initial commit")
    c1_sha = _git(remote_repo, "rev-parse", "HEAD")

    workdir = tmp_path / "workdir"
    source = GitSourceConfig(
        id="specs-repo",
        name="Specs & Runbooks",
        repo_url=str(remote_repo),
        branch="main",
        source_type="specs",
        acl_scope="public",
        path_acl_rules=(PathACLRule("private/**", "operator-private"),),
    )

    embedder = _CountingEmbedder(dimension=16)
    with SQLiteContextStore(":memory:", embedding_dimension=16) as store:
        indexer = GitIndexer(store, embedder=embedder, workdir=workdir)

        # First scan indexes all 4 text files (binary.png excluded).
        s1 = indexer.index_source(source)
        assert s1.commit_sha == c1_sha
        assert s1.documents_scanned == 4
        assert s1.documents_indexed == 4
        assert s1.documents_skipped == 0
        assert s1.documents_deleted == 0
        assert s1.chunks_embedded == s1.chunks_written
        assert len(embedder.embedded_texts) == s1.chunks_written

        # Re-scan without changes: every document is skipped, 0 embed calls.
        embedder.embedded_texts.clear()
        s2 = indexer.index_source(source)
        assert s2.documents_scanned == 4
        assert s2.documents_indexed == 0
        assert s2.documents_skipped == 4
        assert s2.documents_deleted == 0
        assert s2.chunks_embedded == 0
        assert embedder.embedded_texts == []

        # Commit 2: edit ONLY one section of cnpg.md, delete 0001-old-adr.md,
        # keep unchanged.md and breakglass.md untouched.
        _write(
            remote_repo / "docs" / "runbooks" / "cnpg.md",
            "# CNPG Runbook\n\n"
            "## Backup\n\nRun pgbackrest daily.\n\n"
            "## Restore\n\nVerify WAL replay and check pgvector HNSW consistency.\n",
        )
        (remote_repo / "docs" / "adrs" / "0001-old-adr.md").unlink()
        _git(remote_repo, "add", "-A")
        _git(remote_repo, "commit", "-m", "update restore section and delete old ADR")
        c2_sha = _git(remote_repo, "rev-parse", "HEAD")

        embedder.embedded_texts.clear()
        s3 = indexer.index_source(source)
        assert s3.commit_sha == c2_sha
        assert s3.documents_scanned == 3
        assert s3.documents_indexed == 1  # only cnpg.md modified
        assert s3.documents_skipped == 2  # unchanged.md + breakglass.md skipped
        assert s3.documents_deleted == 1  # 0001-old-adr.md pruned
        # Within cnpg.md, Backup section is unchanged (reused), only Restore is re-embedded!
        assert s3.chunks_reused == 1
        assert s3.chunks_embedded == 1
        assert len(embedder.embedded_texts) == 1
        assert "pgvector HNSW consistency" in embedder.embedded_texts[0]

        pub_acl = CallerACL.for_public()
        op_acl = CallerACL.for_operator()

        assert store.get_document("specs-repo:docs/adrs/0001-old-adr.md", acl=op_acl) is None
        assert store.get_chunk("specs-repo:docs/adrs/0001-old-adr.md::chunk-0", acl=op_acl) is None
        assert store.fts_search("Old Search Spike", acl=op_acl) == []
        searcher = HybridSearcher(store, embedder=embedder)
        assert all(
            h.chunk.document_id != "specs-repo:docs/adrs/0001-old-adr.md"
            for h in searcher.search("Old Search Spike", acl=op_acl)
        )

        # Public search finds updated Restore section but never private breakglass doc.
        hits = searcher.search("pgvector HNSW consistency", acl=pub_acl, limit=5)
        assert any("Restore" in h.chunk.content for h in hits)
        assert all(h.chunk.acl_scope == "public" for h in hits)

        op_hits = searcher.search("Breakglass emergency", acl=op_acl, limit=5)
        assert any(h.chunk.acl_scope == "operator-private" for h in op_hits)

        # Commit 3: git mv reuses chunk embeddings instead of re-embedding.
        _git(remote_repo, "mv", "openspec/specs/unchanged.md", "openspec/specs/renamed.md")
        _git(remote_repo, "commit", "-m", "rename spec")
        embedder.embedded_texts.clear()
        s4 = indexer.index_source(source)
        assert s4.documents_indexed == 1
        assert s4.documents_deleted == 1
        assert s4.chunks_reused == 1
        assert s4.chunks_embedded == 0
        assert embedder.embedded_texts == []
        assert store.get_document("specs-repo:openspec/specs/unchanged.md", acl=pub_acl) is None
        assert store.get_document("specs-repo:openspec/specs/renamed.md", acl=pub_acl) is not None


def test_sync_git_repo_scrubs_token_on_git_error(tmp_path: Path) -> None:
    src = GitSourceConfig(
        id="private-fj",
        repo_url="http://127.0.0.1:9/org/nonexistent.git",
        token_env="ORG_CONTEXT_FORGEJO_TOKEN",
    )
    with SQLiteContextStore(":memory:", embedding_dimension=4) as store:
        indexer = GitIndexer(
            store,
            workdir=tmp_path / "wd",
            env={"ORG_CONTEXT_FORGEJO_TOKEN": "fj-secret-token-value"},
        )
        with pytest.raises(IndexerError) as exc_info:
            indexer.index_source(src)
        assert "fj-secret-token-value" not in str(exc_info.value)


def test_indexer_falls_back_to_fts_on_embedding_error_and_backfills_on_recovery(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    remote_repo = tmp_path / "remote-fallback"
    remote_repo.mkdir()
    _git(remote_repo, "init", "-b", "main")
    _write(
        remote_repo / "docs" / "one.md",
        "# One\n\nCNPG pgvector recovery runbook guide.\n",
    )
    _write(
        remote_repo / "docs" / "two.md",
        "# Two\n\nSecondary document using PostgreSQL tsvector lexical search.\n",
    )
    _git(remote_repo, "add", "-A")
    _git(remote_repo, "commit", "-m", "initial commit")

    source = GitSourceConfig(
        id="fallback-repo",
        name="Fallback Docs",
        repo_url=str(remote_repo),
        branch="main",
        source_type="docs",
        acl_scope="public",
    )

    class _FlakyEmbedder:
        def __init__(self) -> None:
            self._inner = HashEmbedder(dimension=8)
            self.fail = True
            self.embed_calls = 0

        @property
        def dimension(self) -> int:
            return self._inner.dimension

        def embed_query(self, text: str) -> tuple[float, ...]:
            if self.fail:
                raise EmbeddingError("upstream unavailable tok-secret-123")
            return self._inner.embed_query(text)

        def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
            self.embed_calls += 1
            if self.fail:
                raise EmbeddingError("upstream unavailable tok-secret-123")
            return self._inner.embed_texts(texts)

    embedder = _FlakyEmbedder()
    workdir = tmp_path / "wd-fallback"
    with SQLiteContextStore(":memory:", embedding_dimension=8) as store:
        indexer = GitIndexer(
            store,
            embedder=embedder,
            workdir=workdir,
            env={"ORG_CONTEXT_EGRESS_TOKEN": "tok-secret-123"},
        )
        with caplog.at_level("WARNING", logger="org_context.indexer"):
            s1 = indexer.index_source(source)
        # Fails fast after first embedding error while still indexing all docs.
        assert embedder.embed_calls == 1
        assert s1.documents_scanned == 2
        assert s1.documents_indexed == 2
        assert s1.chunks_embedded == 0
        assert "tok-secret-123" not in caplog.text

        # Second pass probes once; if still failing, skips redundant DB rewrites.
        embedder.embed_calls = 0
        s2 = indexer.index_source(source)
        assert embedder.embed_calls == 1
        assert s2.documents_skipped == 2
        assert s2.documents_indexed == 0

        # Lexical FTS still finds indexed content while embed_query fails.
        searcher = HybridSearcher(store, embedder=embedder)
        hits = searcher.search("tsvector lexical", acl=CallerACL.for_public(), limit=5)
        assert [h.chunk.document_id for h in hits] == ["fallback-repo:docs/two.md"]
        assert hits[0].vector_score is None
        assert hits[0].fts_score is not None

        # Once embedder recovers, next pass backfills dense vectors for previously FTS-only docs.
        embedder.fail = False
        s3 = indexer.index_source(source)
        assert s3.documents_indexed == 2
        assert s3.documents_skipped == 0
        assert s3.chunks_embedded == 2

        recovered_hits = searcher.search("tsvector lexical", acl=CallerACL.for_public(), limit=5)
        assert recovered_hits[0].chunk.document_id == "fallback-repo:docs/two.md"
        assert recovered_hits[0].vector_score is not None
