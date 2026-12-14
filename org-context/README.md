# org-context

Optional, pluggable MCP knowledge retrieval service backed by CNPG PostgreSQL
(`pgvector` + `tsvector`) hybrid search, fail-closed ACL scoping, Reciprocal
Rank Fusion (RRF), an `ao-control --role=egress` OpenAI-compatible embedding
client, an incremental SHA-deduplicated Git indexer, and a permission-scoped MCP
Streamable HTTP server (zero core coupling).

## Features

- **Versioned PostgreSQL migrations** (`src/org_context/migrations/001_init.sql`): enables `pgvector`, provisions `context_sources`, `context_documents`, and `context_chunks` with HNSW cosine vector index, stored `tsvector` GIN index, and fail-closed ACL scope constraints.
- **Dual storage backend** (`src/org_context/store.py`): connects to CNPG PostgreSQL via `psycopg` when `ORG_CONTEXT_DATABASE_URL` is configured, and transparently falls back to an in-process SQLite FTS5 + cosine-vector store when unset for fast local and CI testing.
- **Reciprocal Rank Fusion (RRF) hybrid search** (`src/org_context/search.py`): combines dense vector similarity and sparse full-text ranks while enforcing fail-closed caller ACL (`public`, `operator-private`, `workstream:<id>`) and optional namespace filtering inside every query.
- **`ao-control` egress embedding client** (`src/org_context/embeddings.py`): submits standard OpenAI `/v1/embeddings` requests to `ao-control --role=egress` logical model aliases (`local`, `embed`) with configurable dimensionality and batching, holding zero upstream provider API keys.
- **Incremental Git chunker & indexer** (`src/org_context/indexer.py`, `org-context index`): clones/fetches configured Forgejo repositories, `ortus-nova-specs`, docs, runbooks, and ADRs with heading-aware Markdown chunking, bounded line/char windowing for source/config files, SHA-256 document and chunk deduplication, and deleted-file tombstone pruning.
- **Permission-scoped MCP Streamable HTTP server** (`src/org_context/mcp_server.py`, `org-context serve`): exposes read-only `search_org_context`, `get_context_doc`, and `list_context_sources` over MCP JSON-RPC 2.0 (`2025-06-18`) behind Pomerium identity (`X-Sortie-Worker-Identity`) + `ao-control` job-token introspection (`/api/v1/tokens/introspect`) or explicit operator authorization, enforcing fail-closed caller scope, byte-bounded payloads, and credential redaction.

## Configuration

| Environment Variable | Default | Description |
| --- | --- | --- |
| `ORG_CONTEXT_DATABASE_URL` | *(unset: SQLite fallback)* | CNPG PostgreSQL connection URI (`postgresql://...`). |
| `ORG_CONTEXT_SQLITE_PATH` | `:memory:` | SQLite file path used when `ORG_CONTEXT_DATABASE_URL` is unset. |
| `ORG_CONTEXT_EGRESS_URL` | `http://cp-egress:8080` | Base URL for `ao-control --role=egress` embeddings (e.g., `http://ao-egress:7691`). |
| `ORG_CONTEXT_EMBED_MODEL` | `embed` | Logical egress gateway embedding alias (`local` or `embed`). |
| `ORG_CONTEXT_EMBED_DIM` | `1536` | Embedding vector dimensionality. |
| `ORG_CONTEXT_EMBED_BATCH_SIZE` | `32` | Maximum texts per `/v1/embeddings` batch request. |
| `ORG_CONTEXT_EMBED_TIMEOUT` | `30.0` | HTTP request timeout in seconds. |
| `ORG_CONTEXT_EGRESS_TOKEN` | *(unset)* | Optional egress gateway service/job token (never an upstream provider API key). |
| `ORG_CONTEXT_SOURCES_CONFIG` | *(unset)* | Path to JSON Git sources configuration file for `org-context index`. |
| `ORG_CONTEXT_WORKDIR` | `/var/lib/org-context/repos` | Local Git clone/fetch cache directory used by the indexer pod. |
| `ORG_CONTEXT_FORGEJO_TOKEN` / `_FILE` | *(unset)* | Read-only Forgejo token held strictly by the indexer (never exposed to sandboxes). |
| `ORG_CONTEXT_SORTIE_URL` | *(unset)* | `ao-control` (`--role=control`, `:8793`) internal base URL for `POST /api/v1/tokens/introspect` (legacy env var name preserved for compatibility). |
| `ORG_CONTEXT_SORTIE_CONTROL_TOKEN` / `_FILE` | *(unset)* | `ao-control` internal control bearer token for job-token introspection (legacy env var name preserved for compatibility). |
| `ORG_CONTEXT_OPERATOR_TOKEN` / `_FILE` | *(unset)* | Optional explicit operator Bearer token for `operator-private` queries. |
| `ORG_CONTEXT_MCP_ROUTE` | `/mcp/org-context` | Streamable HTTP JSON-RPC 2.0 endpoint path. |

## Develop

```sh
make -C org-context test
make -C org-context lint
```

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
