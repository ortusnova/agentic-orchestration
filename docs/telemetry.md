# Telemetry Contract (`agentic-orchestration`)

`agentic-orchestration` emits OpenTelemetry traces, metrics, and logs to the cluster's OTel Collector (`otel-collector.observability.svc.cluster.local:4317` gRPC / `:4318` HTTP), which forwards them into OpenObserve (and any optional downstream trace fan-out).

## Required Correlation & GenAI Attributes

All factory components (`ao-control` control, egress, and ACP roles; `worker-daemon`; `acp-broker`; and Hatchet Deliverable Adapters) attach the following attributes so infrastructure metrics, wire-level quota enforcement, and agent session traces correlate end-to-end:

| Attribute | Scope | Required | Semantics |
| --- | --- | --- | --- |
| `workstream.id` | Resource & Span | Yes | Canonical workstream/story identifier correlating infra, quota, and agent telemetry (falls back to `job.id` when unset) |
| `job.id` | Span / Metric | Yes (per-job) | Active job, story, or workflow run identifier |
| `attempt` | Span / Metric | Yes (per-attempt) | Attempt counter for the active job |
| `deploy.env` | Resource & Span | Yes | Deployment environment tag (e.g., `dev`, `vm`, `prod`) |
| `ao.principal` | Resource & Span | Yes (relay) | Authoritative authenticated human or service principal stamped by `ao-control` |
| `ao.execution_mode` | Resource | Recommended | Execution mode (`direct` for native localhost harness, `delegated` for local + AO MCP/gateway, `sandbox` for remote AO sandbox) |
| `agent.harness` | Resource | Recommended | Harness emitting the span (`acp-broker`, `acp-gateway`, `claude-code`, `opencode`, `codex`, `pi`, `antigravity`) |
| `gen_ai.system` | Span (LLM/tool) | Yes (LLM spans) | Provider name per OpenTelemetry GenAI semantic conventions (`anthropic`, `openai`, etc.) |
| `gen_ai.request.model` | Span (LLM/tool) | Yes (LLM spans) | Requested model identifier or logical alias |
| `gen_ai.usage.input_tokens` | Span (LLM/tool) | Yes (LLM spans) | Input token count |
| `gen_ai.usage.output_tokens` | Span (LLM/tool) | Yes (LLM spans) | Output token count |

## Egress & LLM Gateway Metrics (`ao-control --role=egress`)

`ao-control` (in `--role=egress` or `--role=all`, configured with `-otlp-endpoint` / `OTLP_ENDPOINT`) exports wire-level LLM accounting metrics over OTLP/HTTP (`/v1/metrics`):

- `egress.llm.tokens.input`
- `egress.llm.tokens.output`
- `egress.llm.cost.usd`
- `egress.quota.breaches`
- `egress.llm.usage.estimated` (emitted when a backend declares `supports_usage_reporting: false`)
- `llm.gateway.fallback_count` (ordered targets tried before a backend served the request)

### Gateway Attributes

Requests served by the OpenAI-compatible gateway (`/v1/llm/chat/completions`, `/v1/llm/responses`) carry, on their metrics and `gen_ai.*` spans:

| Attribute | Semantics |
| --- | --- |
| `gen_ai.request.model` | Logical alias the caller requested (e.g., `build`, `local`, `system`) |
| `gen_ai.response.model` | Upstream model ID of the serving target (never an untrusted name echoed by an upstream) |
| `llm.gateway.backend` | Serving backend's configured identifier |
| `llm.gateway.provider_protocol` | Serving backend's protocol driver (`openai-chat`, `openai-responses`, `anthropic-messages`, `gemini-generate`, `bedrock-converse`, `acp-bridge`) |
| `llm.gateway.auth_mode` | Serving backend's auth/transport mode (`nono`, `direct`, `aws-sigv4`, `oauth-refresh`, `nono-oauth`, `acp-endpoint`) |
| `llm.gateway.billing_mode` | Serving backend's billing mode (`metered`, `local`, `subscription`) |
| `llm.gateway.failure_class` | Normalized failure class (`retryable_failover`, `auth_config_error`, `client_error`, `quota_or_runaway_stop`) |
| `llm.gateway.usage_estimated` | `true` when the backend reports no usage (`supports_usage_reporting: false`) and tokens are conservatively estimated |
| `llm.gateway.fallback_count` | Number of ordered targets that failed before the serving target (absent when zero) |

`gen_ai.usage.*`, `egress.llm.cost.usd`, and correlation attributes (`workstream.id`, `job.id`, `attempt`, `deploy.env`) apply uniformly. Cost is priced at the serving backend's configured model, so a fallback is billed at its own rate. A `local` or `subscription` backend's marginal USD cost is `$0.00` while its tokens still count against quota and runaway limits. No attribute carries a backend URL or a credential.

## Remote Worker & Localhost Workstation Forwarding Path

Remote worker hosts and developer workstations never connect directly to the cluster's OTel Collector (ports `4317`/`4318` remain strictly cluster-internal). `ao-control` exposes authenticated OTLP/HTTP JSON relay endpoints (supporting optional `Content-Encoding: gzip`):

- `POST /api/v1/telemetry/otlp/v1/traces`
- `POST /api/v1/telemetry/otlp/v1/metrics`
- `POST /api/v1/telemetry/otlp/v1/logs`

`ao-control` verifies the caller (scoped attempt token, worker/control token, or human OIDC/operator principal via `Authenticator`), recursively scrubs secrets, overwrites spoofable identity attributes (`tenant.id`, `ao.tenant_id`, `ao.principal`, `deploy.env`, `workstream.id`, `job.id`, `attempt`) across all resource, scope, span, event, link, metric data point, exemplar, and log record containers, and forwards upstream to `otel-collector`:

```text
worker-daemon (remote worker host)
  ──▶ Pomerium mTLS
  ──▶ ao-control (/api/v1/telemetry/otlp/v1/{traces,metrics,logs})
  ──▶ otel-collector.observability.svc.cluster.local:4318
  ──▶ openobserve.observability.svc.cluster.local:5080

Localhost harness (claude, codex, opencode, pi, agy — direct OR delegated)
  ──▶ ao telemetry-proxy (loopback 127.0.0.1:4318; refreshes OIDC login, buffers offline)
  ──▶ ao-control (/api/v1/telemetry/otlp/v1/{traces,metrics,logs})
  ──▶ otel-collector.observability.svc.cluster.local:4318
  ──▶ openobserve.observability.svc.cluster.local:5080
```
