# org-context

CNPG PostgreSQL (`pgvector` + `tsvector`) hybrid search store, fail-closed ACL scoping, Reciprocal Rank Fusion (RRF), and `cp-egress` OpenAI-compatible embedding client.

## Features

- **Versioned PostgreSQL migrations** (`src/org_context/migrations/001_init.sql`): enables `pgvector`, provisions `context_sources`, `context_documents`, and `context_chunks` with HNSW cosine vector index, stored `tsvector` GIN index, and fail-closed ACL scope constraints.
- **Dual storage backend** (`src/org_context/store.py`): connects to CNPG PostgreSQL via `psycopg` when `ORG_CONTEXT_DATABASE_URL` is configured, and transparently falls back to an in-process SQLite FTS5 + cosine-vector store when unset for fast local and CI testing.
- **Reciprocal Rank Fusion (RRF) hybrid search** (`src/org_context/search.py`): combines dense vector similarity and sparse full-text ranks while enforcing fail-closed caller ACL (`public`, `operator-private`, `workstream:<id>`) and optional namespace filtering inside every query.
- **`cp-egress` embedding client** (`src/org_context/embeddings.py`): submits standard OpenAI `/v1/embeddings` requests to `cp-egress` logical model aliases (`local`, `embed`) with configurable dimensionality and batching, holding zero upstream provider API keys.

## Configuration

| Environment Variable | Default | Description |
| --- | --- | --- |
| `ORG_CONTEXT_DATABASE_URL` | *(unset: SQLite fallback)* | CNPG PostgreSQL connection URI (`postgresql://...`). |
| `ORG_CONTEXT_SQLITE_PATH` | `:memory:` | SQLite file path used when `ORG_CONTEXT_DATABASE_URL` is unset. |
| `ORG_CONTEXT_EGRESS_URL` | `http://cp-egress:8080` | Base URL for `cp-egress` (requests are sent to `/v1/embeddings` or `<base>/embeddings` when `<base>` ends in `/v1` or `/v1/llm`). |
| `ORG_CONTEXT_EMBED_MODEL` | `embed` | Logical `cp-egress` embedding alias (`local` or `embed`). |
| `ORG_CONTEXT_EMBED_DIM` | `1536` | Embedding vector dimensionality. |
| `ORG_CONTEXT_EMBED_BATCH_SIZE` | `32` | Maximum texts per `/v1/embeddings` batch request. |
| `ORG_CONTEXT_EMBED_TIMEOUT` | `30.0` | HTTP request timeout in seconds. |
| `ORG_CONTEXT_EGRESS_TOKEN` | *(unset)* | Optional `cp-egress` gateway service/job token (never an upstream provider API key). |

## Develop

```sh
make -C org-context test
make -C org-context lint
```

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
