"""Tests for the cp-egress OpenAI-compatible embedding client."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from org_context import (
    ENV_DATABASE_URL,
    FORBIDDEN_PROVIDER_ENV_VARS,
    CpEgressEmbedder,
    EmbeddingConfig,
    EmbeddingConfigError,
    EmbeddingError,
    HashEmbedder,
    ProviderKeyForbiddenError,
    assert_no_upstream_provider_keys,
    find_forbidden_provider_keys,
    resolve_embeddings_url,
)


@pytest.mark.parametrize("alias", ["local", "embed"])
def test_scenario_cp_egress_embedder_submits_v1_embeddings_without_provider_keys(
    alias: str,
) -> None:
    """Scenario: Embedding client calls cp-egress logical alias without provider keys."""
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        payload = json.loads(request.content.decode("utf-8"))
        assert payload["model"] == alias
        assert payload["dimensions"] == 4
        assert payload["encoding_format"] == "float"
        data = [
            {"object": "embedding", "index": i, "embedding": [float(i + 1), 0.5, 0.25, 0.0]}
            for i in range(len(payload["input"]))
        ]
        return httpx.Response(
            200,
            json={"object": "list", "model": alias, "data": data},
        )

    config = EmbeddingConfig.from_env(
        env={
            "ORG_CONTEXT_EGRESS_URL": "http://cp-egress.internal:8080",
            "ORG_CONTEXT_EMBED_MODEL": alias,
            "ORG_CONTEXT_EMBED_DIM": "4",
            "ORG_CONTEXT_EMBED_BATCH_SIZE": "8",
        }
    )

    with CpEgressEmbedder(config, transport=httpx.MockTransport(handler)) as embedder:
        q_vec = embedder.embed_query("cnpg pgvector hybrid search")
        doc_vecs = embedder.embed_texts(["chunk one", "chunk two"])

    assert q_vec == (1.0, 0.5, 0.25, 0.0)
    assert doc_vecs == [(1.0, 0.5, 0.25, 0.0), (2.0, 0.5, 0.25, 0.0)]
    assert len(captured) == 2

    for req in captured:
        assert req.method == "POST"
        assert str(req.url) == "http://cp-egress.internal:8080/v1/embeddings"
        lower_headers = {k.lower(): v for k, v in req.headers.items()}
        assert "authorization" not in lower_headers
        assert "x-api-key" not in lower_headers
        assert "api-key" not in lower_headers


def test_embeddings_url_resolution_variants() -> None:
    assert EmbeddingConfig().base_url == "http://ao-control:7691"
    assert resolve_embeddings_url("http://ao-control:7691") == "http://ao-control:7691/v1/embeddings"
    assert resolve_embeddings_url("http://cp-egress:8080") == "http://cp-egress:8080/v1/embeddings"
    assert (
        resolve_embeddings_url("http://cp-egress:8080/")
        == "http://cp-egress:8080/v1/embeddings"
    )
    assert (
        resolve_embeddings_url("https://egress.example/v1")
        == "https://egress.example/v1/embeddings"
    )
    assert (
        resolve_embeddings_url("https://egress.example/v1/llm")
        == "https://egress.example/v1/llm/embeddings"
    )
    assert (
        resolve_embeddings_url("http://cp-egress:8080/v1/embeddings")
        == "http://cp-egress:8080/v1/embeddings"
    )

    with pytest.raises(EmbeddingConfigError):
        resolve_embeddings_url("ftp://cp-egress:8080")
    with pytest.raises(ProviderKeyForbiddenError):
        resolve_embeddings_url("https://user:secret@cp-egress:8080")


def test_zero_upstream_provider_keys_enforced_in_env_and_config() -> None:
    clean_env = {
        ENV_DATABASE_URL: "",
        "ORG_CONTEXT_EGRESS_URL": "http://cp-egress:8080",
        "ORG_CONTEXT_EMBED_MODEL": "embed",
    }
    assert find_forbidden_provider_keys(clean_env) == []
    assert_no_upstream_provider_keys(clean_env)

    for env_var in sorted(FORBIDDEN_PROVIDER_ENV_VARS):
        polluted = {**clean_env, env_var: "some-upstream-secret"}
        assert find_forbidden_provider_keys(polluted) == [env_var]
        with pytest.raises(ProviderKeyForbiddenError, match=env_var):
            EmbeddingConfig.from_env(env=polluted)

    # Upstream provider key prefixes are rejected even if passed as egress_token.
    for fake_key in ["sk-live-123", "sk-ant-api03-xyz", "AIzaSyDummyKey", "hf_abc123"]:
        with pytest.raises(ProviderKeyForbiddenError):
            EmbeddingConfig(egress_token=fake_key)

    # An internal cp-egress service token is permitted and sent as Bearer token.
    seen_auth: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_auth.append(request.headers.get("authorization"))
        return httpx.Response(
            200,
            json={"data": [{"index": 0, "embedding": [0.1, 0.2]}]},
        )

    cfg = EmbeddingConfig(
        base_url="http://cp-egress:8080",
        model="embed",
        dimension=2,
        egress_token="cp-egress-service-token-42",
    )
    with CpEgressEmbedder(cfg, transport=httpx.MockTransport(handler)) as embedder:
        embedder.embed_query("hello")
    assert seen_auth == ["Bearer cp-egress-service-token-42"]


def test_embedding_config_from_env_reads_egress_file_and_sortie_fallback(tmp_path) -> None:
    egress_file = tmp_path / "egress-tok"
    egress_file.write_text("egress-file-tok\n", encoding="utf-8")
    sortie_file = tmp_path / "sortie-tok"
    sortie_file.write_text("sortie-control-tok\n", encoding="utf-8")

    # 1. Explicit ORG_CONTEXT_EGRESS_TOKEN_FILE is used when ORG_CONTEXT_EGRESS_TOKEN is unset.
    cfg_file = EmbeddingConfig.from_env(
        env={
            "ORG_CONTEXT_EGRESS_URL": "http://agent-factory-egress.homelab.svc:7691/v1/llm",
            "ORG_CONTEXT_EMBED_MODEL": "local",
            "ORG_CONTEXT_EGRESS_TOKEN_FILE": str(egress_file),
            "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE": str(sortie_file),
        }
    )
    assert cfg_file.egress_token == "egress-file-tok"
    assert cfg_file.embeddings_url == "http://agent-factory-egress.homelab.svc:7691/v1/llm/embeddings"

    # 2. Falls back to ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE when egress token is unset
    #    (matching catalog/org-context/base/deployment.yaml).
    cfg_fallback = EmbeddingConfig.from_env(
        env={
            "ORG_CONTEXT_EGRESS_URL": "http://agent-factory-egress.homelab.svc:7691/v1/llm",
            "ORG_CONTEXT_EMBED_MODEL": "local",
            "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE": str(sortie_file),
        }
    )
    assert cfg_fallback.egress_token == "sortie-control-tok"

    # 3. Direct ORG_CONTEXT_EGRESS_TOKEN overrides fallback.
    cfg_direct = EmbeddingConfig.from_env(
        env={
            "ORG_CONTEXT_EGRESS_URL": "http://agent-factory-egress.homelab.svc:7691/v1/llm",
            "ORG_CONTEXT_EMBED_MODEL": "local",
            "ORG_CONTEXT_EGRESS_TOKEN": "explicit-egress-tok",
            "ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE": str(sortie_file),
        }
    )
    assert cfg_direct.egress_token == "explicit-egress-tok"


@pytest.mark.parametrize(
    "bad_model",
    [
        "",
        "text-embedding-3-small",
        "openai/text-embedding-3-large",
        "claude-sonnet-4",
        "https://api.openai.com/v1",
        "EMBED",
    ],
)
def test_config_rejects_non_alias_or_upstream_vendor_models(bad_model: str) -> None:
    with pytest.raises(EmbeddingConfigError):
        EmbeddingConfig(model=bad_model)


def test_batching_and_out_of_order_index_reassembly() -> None:
    batch_sizes_seen: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content.decode("utf-8"))
        inputs = payload["input"]
        batch_sizes_seen.append(len(inputs))
        # Intentionally return items in reverse order to verify index-based reassembly.
        data = [
            {
                "object": "embedding",
                "index": idx,
                "embedding": [float(int(text.split("-")[1])), 1.0],
            }
            for idx, text in reversed(list(enumerate(inputs)))
        ]
        return httpx.Response(200, json={"object": "list", "model": "embed", "data": data})

    cfg = EmbeddingConfig(
        base_url="http://cp-egress:8080",
        model="embed",
        dimension=2,
        batch_size=3,
    )
    texts = [f"item-{i}" for i in range(7)]
    with CpEgressEmbedder(cfg, transport=httpx.MockTransport(handler)) as embedder:
        assert embedder.embed_texts([]) == []
        assert batch_sizes_seen == []

        vectors = embedder.embed_texts(texts)

    assert batch_sizes_seen == [3, 3, 1]
    assert vectors == [(float(i), 1.0) for i in range(7)]


@pytest.mark.parametrize(
    ("status_code", "body", "match"),
    [
        (503, {"error": "backend unavailable"}, "HTTP 503"),
        (200, {"not_data": []}, "missing 'data'"),
        (200, {"data": []}, "returned 0 embeddings"),
        (200, {"data": [{"index": 0, "embedding": [1.0]}]}, "dimension mismatch"),
        (200, {"data": [{"index": 5, "embedding": [1.0, 2.0]}]}, "out of bounds"),
        (
            200,
            {"data": [{"index": 0, "embedding": [1.0, "bad"]}]},
            "Invalid embedding vector",
        ),
    ],
)
def test_embedder_error_handling(status_code: int, body: dict[str, Any], match: str) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json=body)

    cfg = EmbeddingConfig(base_url="http://cp-egress:8080", model="local", dimension=2)
    with (
        CpEgressEmbedder(cfg, transport=httpx.MockTransport(handler)) as embedder,
        pytest.raises(EmbeddingError, match=match),
    ):
        embedder.embed_query("test")


def test_embedder_handles_transport_failure_and_non_json() -> None:
    def fail_transport(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    cfg = EmbeddingConfig(base_url="http://cp-egress:8080", model="local", dimension=2)
    with (
        CpEgressEmbedder(cfg, transport=httpx.MockTransport(fail_transport)) as embedder,
        pytest.raises(EmbeddingError, match="request failed"),
    ):
        embedder.embed_query("test")

    def bad_json(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>502</html>")

    with (
        CpEgressEmbedder(cfg, transport=httpx.MockTransport(bad_json)) as embedder,
        pytest.raises(EmbeddingError, match="non-JSON"),
    ):
        embedder.embed_query("test")


def test_hash_embedder_determinism_and_unit_norm() -> None:
    embedder = HashEmbedder(dimension=16)
    v1 = embedder.embed_query("CNPG pgvector hybrid search")
    v2 = embedder.embed_query("CNPG pgvector hybrid search")
    assert v1 == v2
    assert len(v1) == 16
    norm_sq = sum(x * x for x in v1)
    assert norm_sq == pytest.approx(1.0)
    assert embedder.embed_query("!!!") == (0.0,) * 16
