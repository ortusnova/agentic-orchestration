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

## Remote Worker Forwarding Path

Remote workers (`taichi`, `p1`, or cloud workers) never connect directly to the cluster's OTel Collector (ports `4317`/`4318` remain strictly cluster-internal):

```text
worker-daemon (taichi / p1)
  ──▶ Pomerium mTLS
  ──▶ control plane (`sortie` telemetry flow)
  ──▶ otel-collector.observability.svc.cluster.local:4317 / :4318
  ──▶ openobserve.observability.svc.cluster.local:5080
```
