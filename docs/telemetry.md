# Telemetry Contract (`agentic-orchestration`)

`agentic-orchestration` emits OpenTelemetry traces, metrics, and logs to the cluster's generic OTel Collector (`otel-collector.observability.svc.cluster.local:4317` gRPC / `:4318` HTTP), which forwards them into OpenObserve (and optional Phase 5 Langfuse fan-out).

## Required Correlation & GenAI Attributes

All factory components (`cp-egress`, `acp-broker`, `sortie`, `worker-daemon`, and Phase 3+ Hatchet adapters) attach the following attributes so infrastructure metrics, wire-level quota enforcement, and agent session traces correlate end-to-end:

| Attribute | Scope | Required | Semantics |
| --- | --- | --- | --- |
| `workstream.id` | Resource & Span | Yes | Canonical workstream/story identifier correlating infra, quota, and agent telemetry (falls back to `job.id` when unset) |
| `job.id` | Span / Metric | Yes (per-job) | Active job/story identifier resolved authoritatively by Sortie |
| `attempt` | Span / Metric | Yes (per-attempt) | Attempt counter for the active job |
| `deploy.env` | Resource & Span | Yes | `dev` or `prod` |
| `agent.harness` | Resource | Recommended | Harness emitting the span (`acp-broker`, `claude-code`, `opencode`, `codex`, `sortie`) |
| `gen_ai.system` | Span (LLM/tool) | Yes (LLM spans) | Provider name per OpenTelemetry GenAI semantic conventions (`anthropic`, `openai`, etc.) |
| `gen_ai.request.model` | Span (LLM/tool) | Yes (LLM spans) | Requested model identifier |
| `gen_ai.usage.input_tokens` | Span (LLM/tool) | Yes (LLM spans) | Input token count |
| `gen_ai.usage.output_tokens` | Span (LLM/tool) | Yes (LLM spans) | Output token count |

## `cp-egress` Metrics

`cp-egress` exports wire-level LLM accounting metrics over OTLP/HTTP (`/v1/metrics`):
- `egress.llm.tokens.input`
- `egress.llm.tokens.output`
- `egress.llm.cost.usd`
- `egress.quota.breaches`
- `llm.gateway.fallback_count` (the OpenAI-compatible gateway: ordered targets a request passed before one served)

### Gateway attributes

Requests served by the OpenAI-compatible gateway (`/v1/llm/chat/completions`, `/v1/llm/responses`) carry, on their metrics and `gen_ai.*` spans:

| Attribute | Semantics |
| --- | --- |
| `gen_ai.request.model` | the logical alias the worker asked for (`build`, `local`) |
| `gen_ai.response.model` | the upstream model ID of the serving target (never a name an upstream echoes back) |
| `llm.gateway.backend` | the serving backend's configured identifier |
| `llm.gateway.provider_protocol` | the serving backend's protocol driver: `openai-chat`, `openai-responses`, and the outward kinds a follow-up story implements (`anthropic-messages`, `gemini-generate`, `acp-bridge`) |
| `llm.gateway.auth_mode` | the serving backend's auth/transport kind: `nono`, `direct`, `nono-oauth`, `acp-endpoint` |
| `llm.gateway.billing_mode` | the serving backend's billing mode: `metered`, `local`, `subscription` |
| `llm.gateway.failure_class` | a failed request's normalized class: `retryable_failover`, `auth_config_error`, `client_error`, `quota_or_runaway_stop` |
| `llm.gateway.usage_estimated` | `true` when the backend reports no usage (`supports_usage_reporting: false`) and its tokens are the gate's conservative estimate |
| `llm.gateway.fallback_count` | how many ordered targets failed before the serving one (absent when none did) |

`gen_ai.usage.*`, `egress.llm.cost.usd` and the correlation attributes (`workstream.id`, `job.id`, `attempt`, `deploy.env`) apply unchanged; cost is priced at the serving backend's model, so a fallback is billed at its own price. A `local` or `subscription` backend's marginal cost is `$0.00`, and its tokens are still counted. A backend that reports no usage adds the `egress.llm.usage.estimated` metric to every request it serves. No attribute carries a backend URL or a credential.

## Remote Worker Forwarding Path

Remote workers (`taichi`, `p1`, or cloud workers) never connect directly to the cluster's OTel Collector (ports `4317`/`4318` remain strictly cluster-internal):

```text
worker-daemon (taichi / p1)
  ──▶ Pomerium mTLS
  ──▶ control plane (`sortie` telemetry flow)
  ──▶ otel-collector.observability.svc.cluster.local:4317 / :4318
  ──▶ openobserve.observability.svc.cluster.local:5080
```
