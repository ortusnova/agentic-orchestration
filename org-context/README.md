# org-context

Optional, pluggable MCP knowledge retrieval service backed by PostgreSQL
(`pgvector` + `tsvector` + `FORCE ROW LEVEL SECURITY`) hybrid search,
fail-closed multi-tenant and ACL scoping, Reciprocal Rank Fusion (RRF), an
`ao-control --role=egress` OpenAI-compatible embedding client, an incremental
SHA-deduplicated Git & WebDAV indexer, correlated OpenTelemetry/OTLP tracing,
and a permission-scoped MCP Streamable HTTP server (zero core coupling).

## Features

- **Versioned PostgreSQL migrations & FORCE RLS** (`internal/orgctx/migrations/001_init.sql`, `002_space_acl.sql`, `003_multi_tenant.sql`): enables `pgvector`, provisions `context_sources`, `context_documents`, and `context_chunks` with tenant-scoped composite keys `(tenant_id, id)`, HNSW cosine vector index, stored `tsvector` GIN index, space ACL columns, automatic pgvector dimension reconciliation, and PostgreSQL `FORCE ROW LEVEL SECURITY` (`app.tenant_id` GUC) across all tables.
- **Dual storage backend** (`internal/orgctx/store.go`, `store_sqlite.go`): connects to PostgreSQL via `pgx/v5` when `ORG_CONTEXT_DATABASE_URL` is configured (wrapping every query/mutation in a tenant-bound transaction), and transparently falls back to an in-process pure-Go `modernc.org/sqlite` FTS5 + cosine-vector store with `tenant_id` enforcement when unset for fast local and CI testing.
- **Reciprocal Rank Fusion (RRF) hybrid search** (`internal/orgctx/search.go`): combines dense vector similarity and sparse full-text ranks while enforcing fail-closed `tenant_id` and caller ACL (`public`, `operator-private`, `workstream:<id>`, `space:<id>`) on both chunk and document rows plus optional namespace filtering.
- **`ao-control` egress embedding client** (`internal/orgctx/embeddings.go`): submits standard OpenAI `/v1/embeddings` requests to `ao-control --role=egress` using any valid logical model alias (`^[a-z0-9][a-z0-9._-]{0,63}$`) with configurable dimensionality and batching, holding zero upstream provider API keys.
- **Incremental Git & WebDAV chunker & indexer** (`internal/orgctx/indexer.go`, `webdav.go`, `org-context index`): clones/fetches configured Git repositories and walks WebDAV spaces with heading-aware Markdown chunking, bounded line/char windowing for source/config files, case-insensitive O(P*N) glob matching, SHA-256 document and chunk deduplication, and deleted-file tombstone pruning.
- **Permission-scoped MCP Streamable HTTP server** (`internal/orgctx/mcp_server.go`, `auth.go`, `telemetry.go`, `org-context serve`): exposes read-only `search_org_context`, `get_context_doc`, and `list_context_sources` over MCP JSON-RPC 2.0 (`2025-06-18`) behind worker identity (`X-AO-Worker-Identity`) + `ao-control` job-token introspection (`/api/v1/tokens/introspect`), operator Bearer tokens, or secret-verified forward-auth proxy headers (`X-Forwarded-User`, `X-Forwarded-Groups`, `X-Tenant-ID`, `X-Org-Context-Proxy-Secret`), enforcing fail-closed tenant and caller scope, byte-bounded payloads, credential redaction, W3C `traceparent` propagation, and OTLP/HTTP span export.

## Configuration

| Environment Variable | Default | Description |
| --- | --- | --- |
| `ORG_CONTEXT_DATABASE_URL` | *(unset: SQLite fallback)* | PostgreSQL connection URI (`postgresql://...`). |
| `ORG_CONTEXT_SQLITE_PATH` | `:memory:` | SQLite file path used when `ORG_CONTEXT_DATABASE_URL` is unset. |
| `ORG_CONTEXT_EGRESS_URL` | `http://ao-control:7691` | Base URL for `ao-control --role=egress` embeddings. |
| `ORG_CONTEXT_EMBED_MODEL` | `embed` | Logical egress gateway embedding alias (e.g., `embed`, `local`, `bge-m3`). |
| `ORG_CONTEXT_EMBED_DIM` | `1536` | Embedding vector dimensionality. |
| `ORG_CONTEXT_EMBED_BATCH_SIZE` | `32` | Maximum texts per `/v1/embeddings` batch request. |
| `ORG_CONTEXT_EMBED_TIMEOUT` | `30.0` | HTTP request timeout in seconds. |
| `ORG_CONTEXT_EGRESS_TOKEN` / `_FILE` | *(unset)* | Optional egress gateway service/job token (never an upstream provider API key). |
| `ORG_CONTEXT_SOURCES_CONFIG` | *(unset)* | Path to JSON Git sources configuration file for `org-context index`. |
| `ORG_CONTEXT_WORKDIR` | `/var/lib/org-context/repos` | Local Git clone/fetch cache directory used by the indexer. |
| `ORG_CONTEXT_GIT_TOKEN` / `_FILE` | *(unset)* | Read-only Git forge token held strictly by the indexer (never exposed to sandboxes). |
| `ORG_CONTEXT_CONTROL_PLANE_URL` | *(unset)* | `ao-control` (`--role=control`, `:8793`) internal base URL for `POST /api/v1/tokens/introspect`. |
| `ORG_CONTEXT_CONTROL_PLANE_TOKEN` / `_FILE` | *(unset)* | `ao-control` internal control bearer token for job-token introspection. |
| `ORG_CONTEXT_OPERATOR_TOKEN` / `_FILE` | *(unset)* | Optional explicit operator Bearer token for `operator-private` queries. |
| `ORG_CONTEXT_OPERATOR_PROXY_SECRET` / `_FILE` | *(unset)* | Required shared secret whenever `ORG_CONTEXT_TRUST_OPERATOR_PROXY` or `ORG_CONTEXT_TRUST_USER_PROXY` is enabled. |
| `ORG_CONTEXT_MULTI_TENANT` | `false` | Fail closed (401/403) when `tenant_id` is absent on any request. |
| `ORG_CONTEXT_DEFAULT_TENANT_ID` | `default` | Default tenant ID used in single-tenant deployments. |
| `ORG_CONTEXT_TENANT_HEADER` | `X-Tenant-ID` | Verified tenant header name for operator/proxy requests. |
| `ORG_CONTEXT_OTLP_ENDPOINT` | *(unset)* | Optional OTLP/HTTP trace endpoint (direct collector or forwarded through `ao-control`). |
| `ORG_CONTEXT_OTLP_TOKEN` / `_FILE` | *(unset)* | Optional bearer token for authenticated OTLP forwarding through `ao-control`. |
| `ORG_CONTEXT_DEPLOY_ENV` | `unknown` | Deployment environment resource attribute (`deploy.env`) attached to OTLP spans. |
| `ORG_CONTEXT_MCP_ROUTE` | `/mcp/org-context` | Streamable HTTP JSON-RPC 2.0 endpoint path. |

## Develop

```sh
make -C org-context test
make -C org-context lint
```

## License

AGPL-3.0-or-later. See [LICENSE](LICENSE).
