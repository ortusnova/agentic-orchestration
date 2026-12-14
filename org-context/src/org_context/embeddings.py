"""OpenAI-compatible embedding client targeting cp-egress logical aliases.

The org-context service holds zero upstream provider API keys: all embedding
requests are submitted to ``cp-egress`` using configured logical model aliases
(``local`` or ``embed``), and any upstream credential injection happens behind
``cp-egress`` / unmodified ``nono``.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import urlparse

import httpx

from .migrations import DEFAULT_EMBEDDING_DIMENSION, MAX_EMBEDDING_DIMENSION
from .store import validate_embedding

ENV_EGRESS_URL = "ORG_CONTEXT_EGRESS_URL"
ENV_EMBED_MODEL = "ORG_CONTEXT_EMBED_MODEL"
ENV_EMBED_DIM = "ORG_CONTEXT_EMBED_DIM"
ENV_EMBED_BATCH_SIZE = "ORG_CONTEXT_EMBED_BATCH_SIZE"
ENV_EMBED_TIMEOUT = "ORG_CONTEXT_EMBED_TIMEOUT"
ENV_EGRESS_TOKEN = "ORG_CONTEXT_EGRESS_TOKEN"
ENV_EGRESS_TOKEN_FILE = "ORG_CONTEXT_EGRESS_TOKEN_FILE"

DEFAULT_EGRESS_URL = "http://ao-control:7691"
DEFAULT_EMBED_MODEL = "embed"
DEFAULT_BATCH_SIZE = 32
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_ALLOWED_ALIASES: frozenset[str] = frozenset({"local", "embed"})

# Matches cp-egress's gatewayName pattern (control-plane/internal/egress/gateway_config.go).
_ALIAS_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_TOKEN_WORD_RE = re.compile(r"[A-Za-z0-9_]+")

# Environment variables that would indicate an upstream LLM/embedding provider
# secret leaked into the org-context service environment.
FORBIDDEN_PROVIDER_ENV_VARS: frozenset[str] = frozenset(
    {
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "COHERE_API_KEY",
        "VOYAGE_API_KEY",
        "MISTRAL_API_KEY",
        "AZURE_OPENAI_API_KEY",
        "OPENROUTER_API_KEY",
        "TOGETHER_API_KEY",
        "GROQ_API_KEY",
        "HF_TOKEN",
        "HUGGINGFACE_API_KEY",
        "HUGGING_FACE_HUB_TOKEN",
    }
)

_FORBIDDEN_PROVIDER_KEY_PREFIXES: tuple[str, ...] = (
    "sk-",
    "sk-ant-",
    "sk-proj-",
    "AIza",
    "hf_",
    "pa-",
    "gsk_",
)


class EmbeddingError(RuntimeError):
    """Raised when an embedding request to cp-egress fails or returns invalid data."""


class EmbeddingConfigError(ValueError):
    """Raised when embedding client configuration is invalid."""


class ProviderKeyForbiddenError(EmbeddingConfigError):
    """Raised when an upstream provider API key is detected in config or environment."""


def find_forbidden_provider_keys(env: Mapping[str, str] | None = None) -> list[str]:
    """Return sorted names of any upstream provider API key env vars set in ``env``."""
    env_map = os.environ if env is None else env
    return sorted(
        key
        for key in FORBIDDEN_PROVIDER_ENV_VARS
        if env_map.get(key, "").strip()
    )


def assert_no_upstream_provider_keys(env: Mapping[str, str] | None = None) -> None:
    """Fail closed if any upstream provider API key is present in ``env``."""
    found = find_forbidden_provider_keys(env)
    if found:
        raise ProviderKeyForbiddenError(
            "org-context must hold zero upstream provider API keys; "
            f"forbidden environment variables present: {', '.join(found)}"
        )


def resolve_embeddings_url(base_url: str) -> str:
    """Resolve a cp-egress base URL to its OpenAI-compatible embeddings endpoint."""
    if not isinstance(base_url, str) or not base_url.strip():
        raise EmbeddingConfigError("cp-egress base_url must be a non-empty URL")
    cleaned = base_url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise EmbeddingConfigError(
            f"cp-egress base_url must be an http:// or https:// URL, got {base_url!r}"
        )
    if parsed.username is not None or parsed.password is not None:
        raise ProviderKeyForbiddenError(
            "cp-egress base_url must not contain embedded credentials"
        )
    path = parsed.path.rstrip("/")
    if path.endswith("/embeddings"):
        return cleaned
    if path.endswith("/v1") or path.endswith("/v1/llm"):
        return f"{cleaned}/embeddings"
    return f"{cleaned}/v1/embeddings"


def _validate_alias(model: str, allowed_aliases: frozenset[str]) -> str:
    if not isinstance(model, str) or not model.strip():
        raise EmbeddingConfigError("Embedding model alias must be a non-empty string")
    if not _ALIAS_NAME_RE.fullmatch(model):
        raise EmbeddingConfigError(
            f"Invalid cp-egress logical model alias {model!r}: "
            f"must match {_ALIAS_NAME_RE.pattern!r}"
        )
    if model not in allowed_aliases:
        allowed = ", ".join(sorted(allowed_aliases))
        raise EmbeddingConfigError(
            f"Disallowed embedding model {model!r}: "
            f"only configured cp-egress logical aliases ({allowed}) are permitted"
        )
    return model


def _validate_egress_token(token: str | None) -> str | None:
    if token is None:
        return None
    stripped = token.strip()
    if not stripped:
        return None
    for prefix in _FORBIDDEN_PROVIDER_KEY_PREFIXES:
        if stripped.startswith(prefix):
            raise ProviderKeyForbiddenError(
                "Refusing upstream provider API key in egress_token; "
                "cp-egress/nono owns all upstream credentials"
            )
    return stripped


def _read_token_value(direct: str | None, file_path: str | None) -> str | None:
    if direct:
        cleaned = direct.strip()
        if cleaned:
            return cleaned
    if file_path:
        cleaned_path = file_path.strip()
        if cleaned_path:
            val = Path(cleaned_path).read_text(encoding="utf-8").strip()
            return val or None
    return None


@dataclass(frozen=True)
class EmbeddingConfig:
    """Configuration for ``CpEgressEmbedder`` (zero upstream provider keys)."""

    base_url: str = DEFAULT_EGRESS_URL
    model: str = DEFAULT_EMBED_MODEL
    dimension: int | None = DEFAULT_EMBEDDING_DIMENSION
    batch_size: int = DEFAULT_BATCH_SIZE
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS
    egress_token: str | None = None
    send_dimensions: bool = True
    allowed_aliases: frozenset[str] = DEFAULT_ALLOWED_ALIASES

    def __post_init__(self) -> None:
        if not isinstance(self.allowed_aliases, frozenset):
            object.__setattr__(self, "allowed_aliases", frozenset(self.allowed_aliases))
        if not self.allowed_aliases:
            raise EmbeddingConfigError("allowed_aliases must not be empty")
        resolve_embeddings_url(self.base_url)
        _validate_alias(self.model, self.allowed_aliases)

        if self.dimension is not None:
            if isinstance(self.dimension, bool) or not isinstance(self.dimension, int):
                raise EmbeddingConfigError("dimension must be an integer or None")
            if self.dimension < 1 or self.dimension > MAX_EMBEDDING_DIMENSION:
                raise EmbeddingConfigError(
                    f"dimension must be between 1 and {MAX_EMBEDDING_DIMENSION}, "
                    f"got {self.dimension}"
                )

        if isinstance(self.batch_size, bool) or not isinstance(self.batch_size, int):
            raise EmbeddingConfigError("batch_size must be a positive integer")
        if self.batch_size < 1:
            raise EmbeddingConfigError(f"batch_size must be >= 1, got {self.batch_size}")

        if isinstance(self.timeout_seconds, bool) or not isinstance(
            self.timeout_seconds, (int, float)
        ):
            raise EmbeddingConfigError("timeout_seconds must be a positive number")
        if not math.isfinite(float(self.timeout_seconds)) or float(self.timeout_seconds) <= 0:
            raise EmbeddingConfigError(
                f"timeout_seconds must be > 0, got {self.timeout_seconds}"
            )

        cleaned_token = _validate_egress_token(self.egress_token)
        object.__setattr__(self, "egress_token", cleaned_token)

    @property
    def embeddings_url(self) -> str:
        return resolve_embeddings_url(self.base_url)

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        reject_provider_keys: bool = True,
        allowed_aliases: frozenset[str] = DEFAULT_ALLOWED_ALIASES,
    ) -> EmbeddingConfig:
        """Build ``EmbeddingConfig`` from ``ORG_CONTEXT_*`` environment variables."""
        env_map = os.environ if env is None else env
        if reject_provider_keys:
            assert_no_upstream_provider_keys(env_map)

        base_url = env_map.get(ENV_EGRESS_URL, DEFAULT_EGRESS_URL).strip() or DEFAULT_EGRESS_URL
        model = env_map.get(ENV_EMBED_MODEL, DEFAULT_EMBED_MODEL).strip() or DEFAULT_EMBED_MODEL

        raw_dim = env_map.get(ENV_EMBED_DIM, "").strip()
        dimension: int | None
        if not raw_dim:
            dimension = DEFAULT_EMBEDDING_DIMENSION
        elif raw_dim.lower() == "none":
            dimension = None
        else:
            try:
                dimension = int(raw_dim)
            except ValueError as exc:
                raise EmbeddingConfigError(
                    f"{ENV_EMBED_DIM} must be an integer, got {raw_dim!r}"
                ) from exc

        raw_batch = env_map.get(ENV_EMBED_BATCH_SIZE, "").strip()
        if not raw_batch:
            batch_size = DEFAULT_BATCH_SIZE
        else:
            try:
                batch_size = int(raw_batch)
            except ValueError as exc:
                raise EmbeddingConfigError(
                    f"{ENV_EMBED_BATCH_SIZE} must be an integer, got {raw_batch!r}"
                ) from exc

        raw_timeout = env_map.get(ENV_EMBED_TIMEOUT, "").strip()
        if not raw_timeout:
            timeout_seconds = DEFAULT_TIMEOUT_SECONDS
        else:
            try:
                timeout_seconds = float(raw_timeout)
            except ValueError as exc:
                raise EmbeddingConfigError(
                    f"{ENV_EMBED_TIMEOUT} must be a number, got {raw_timeout!r}"
                ) from exc

        egress_token = _read_token_value(
            env_map.get(ENV_EGRESS_TOKEN),
            env_map.get(ENV_EGRESS_TOKEN_FILE),
        )
        if egress_token is None:
            egress_token = _read_token_value(
                env_map.get("ORG_CONTEXT_SORTIE_CONTROL_TOKEN"),
                env_map.get("ORG_CONTEXT_SORTIE_CONTROL_TOKEN_FILE"),
            )
        return cls(
            base_url=base_url,
            model=model,
            dimension=dimension,
            batch_size=batch_size,
            timeout_seconds=timeout_seconds,
            egress_token=egress_token,
            allowed_aliases=allowed_aliases,
        )


@runtime_checkable
class Embedder(Protocol):
    """Protocol implemented by ``CpEgressEmbedder`` and deterministic test embedders."""

    @property
    def dimension(self) -> int | None: ...

    def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]: ...

    def embed_query(self, text: str) -> tuple[float, ...]: ...


class CpEgressEmbedder:
    """OpenAI-compatible ``/v1/embeddings`` client targeting ``cp-egress``."""

    def __init__(
        self,
        config: EmbeddingConfig | None = None,
        *,
        transport: httpx.BaseTransport | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self._config = config or EmbeddingConfig()
        self._owns_client = client is None
        if client is not None:
            self._client = client
        else:
            self._client = httpx.Client(
                timeout=self._config.timeout_seconds,
                transport=transport,
            )

    @property
    def config(self) -> EmbeddingConfig:
        return self._config

    @property
    def dimension(self) -> int | None:
        return self._config.dimension

    def __enter__(self) -> CpEgressEmbedder:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def embed_query(self, text: str) -> tuple[float, ...]:
        """Embed a single query string via ``cp-egress``."""
        if not isinstance(text, str):
            raise EmbeddingError(f"Query text must be a string, got {type(text).__name__}")
        vectors = self.embed_texts([text])
        return vectors[0]

    def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        """Embed a sequence of texts using configured batching against ``cp-egress``."""
        if isinstance(texts, (str, bytes)):
            raise EmbeddingError("embed_texts expects a sequence of strings, not a single str")
        items = list(texts)
        if not items:
            return []
        for idx, item in enumerate(items):
            if not isinstance(item, str):
                raise EmbeddingError(
                    f"Input at index {idx} must be a string, got {type(item).__name__}"
                )

        all_vectors: list[tuple[float, ...]] = []
        step = self._config.batch_size
        for start in range(0, len(items), step):
            batch = items[start : start + step]
            all_vectors.extend(self._embed_batch(batch))
        return all_vectors

    def _request_headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if self._config.egress_token:
            headers["Authorization"] = f"Bearer {self._config.egress_token}"
        return headers

    def _embed_batch(self, batch: list[str]) -> list[tuple[float, ...]]:
        payload: dict[str, Any] = {
            "model": self._config.model,
            "input": batch,
            "encoding_format": "float",
        }
        if self._config.dimension is not None and self._config.send_dimensions:
            payload["dimensions"] = self._config.dimension

        try:
            response = self._client.post(
                self._config.embeddings_url,
                json=payload,
                headers=self._request_headers(),
            )
        except httpx.HTTPError as exc:
            raise EmbeddingError(
                f"cp-egress embeddings request failed: {exc}"
            ) from exc

        if response.status_code < 200 or response.status_code >= 300:
            body_preview = response.text[:300]
            raise EmbeddingError(
                f"cp-egress returned HTTP {response.status_code} for "
                f"{self._config.embeddings_url}: {body_preview}"
            )

        try:
            body = response.json()
        except ValueError as exc:
            raise EmbeddingError("cp-egress returned non-JSON embeddings response") from exc

        if not isinstance(body, dict) or not isinstance(body.get("data"), list):
            raise EmbeddingError("cp-egress embeddings response missing 'data' list")

        raw_items = body["data"]
        if len(raw_items) != len(batch):
            raise EmbeddingError(
                f"cp-egress returned {len(raw_items)} embeddings for batch of {len(batch)} inputs"
            )

        ordered: dict[int, tuple[float, ...]] = {}
        for pos, entry in enumerate(raw_items):
            if not isinstance(entry, dict):
                raise EmbeddingError(f"Embedding entry at position {pos} is not an object")
            idx = entry.get("index", pos)
            if isinstance(idx, bool) or not isinstance(idx, int):
                raise EmbeddingError(f"Invalid embedding index {idx!r}")
            if idx < 0 or idx >= len(batch):
                raise EmbeddingError(
                    f"Embedding index {idx} out of bounds for batch size {len(batch)}"
                )
            if idx in ordered:
                raise EmbeddingError(f"Duplicate embedding index {idx} in cp-egress response")
            raw_vector = entry.get("embedding")
            try:
                vector = validate_embedding(
                    raw_vector,
                    expected_dimension=self._config.dimension,
                )
            except ValueError as exc:
                raise EmbeddingError(
                    f"Invalid embedding vector at index {idx}: {exc}"
                ) from exc
            ordered[idx] = vector

        return [ordered[i] for i in range(len(batch))]


class HashEmbedder:
    """Deterministic local feature-hashing embedder for offline tests and fallbacks."""

    def __init__(self, dimension: int = 32) -> None:
        if isinstance(dimension, bool) or not isinstance(dimension, int) or dimension < 1:
            raise ValueError(f"dimension must be a positive integer, got {dimension!r}")
        self._dimension = dimension

    @property
    def dimension(self) -> int:
        return self._dimension

    def embed_query(self, text: str) -> tuple[float, ...]:
        return self.embed_texts([text])[0]

    def embed_texts(self, texts: Sequence[str]) -> list[tuple[float, ...]]:
        return [self._embed_one(text) for text in texts]

    def _embed_one(self, text: str) -> tuple[float, ...]:
        buckets = [0.0] * self._dimension
        tokens = _TOKEN_WORD_RE.findall(text.lower())
        if not tokens:
            return tuple(buckets)
        for token in tokens:
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            idx = int.from_bytes(digest[:4], "big") % self._dimension
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            buckets[idx] += sign
        norm = math.sqrt(sum(v * v for v in buckets))
        if norm == 0.0:
            return tuple(buckets)
        return tuple(v / norm for v in buckets)
