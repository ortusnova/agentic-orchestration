# Documentation

See [PRODUCT.md](../PRODUCT.md) for the product overview, component and domain
glossary, the **12 Design Invariants**, and the **Agent & Architect Review
Checklist**.

How the consolidated Go core fits together:

```text
  people (browser SPA / `ao` CLI / editors)
        │
        ▼
  ao-control ──────────────────────────────────┐
   ├─ --role=control (:8793): RBAC API,        │
   │    embedded Svelte UI, Postgres ledger,   ├──► Hatchet (v1 gRPC / REST)
   │    romcp, intake, dispatcher, bundles,    │         │
   │    ci-rehearsal, interactive WS ACP       │         ▼
   ├─ --role=egress  (:7691): allowlist, LLM   │   worker-daemon (per worker host / pool)
   │    metering & gateway ──► nono (vault)    │    ├─ smolvm / k8s-sandbox
   └─ --role=acp     (:7692): ACP provider     │    │   └─ acp-broker ──► agent (ACP)
        gateway + OpenBao custody + tunnels ◄──┘    └─ stewards & ci-rehearsal
```

Human operators interact through the embedded Svelte UI or the `ao` CLI against
`ao-control`. `ao-control` evaluates WorkClass policies (`pkg/workclass`),
validates optional OpenSpec plans (`pkg/openspec`), records RBAC-authenticated
approvals in CNPG PostgreSQL (or SQLite in local dev), and dispatches durable
workflows to Hatchet. Unified `worker-daemon` processes advertise host
capabilities, packs (`pack_*`), warm baselines (`baseline_*`), and PSI headroom
to Hatchet, boot isolated `smolvm` or `k8s-sandbox` environments, run
`acp-broker` / Deliverable Adapters / stewards, and route all credentialed
egress through `ao-control --role=egress` into unmodified upstream `nono`.

## Guides

| Guide | What it covers |
|---|---|
| [Product overview & design invariants](../PRODUCT.md) | Executive summary, component/domain glossary, 12 Design Invariants, and Agent & Architect Review Checklist. |
| [Go architecture conventions & enforcement](go-architecture-conventions.md) | Canonical Go patterns (shared stdlib `domain` + `Validate()`, UoW `Store`, parameter DI — why no `sqlc`/`wire`/3× DTOs), `tools/archlint` (`go/analysis` + `-fix`), and `make review-metrics`. |
| [Adversarial review baseline](REVIEW_BASELINE.md) | `CODEOWNERS`-protected adversarial review rubric for reviewing agents (anti-bypass, error/secret hygiene, tenant/SSRF isolation, Write-to-Effect reality check, and exact verification commands). |
| [Architecture review & cleanup plan](architecture-review-and-cleanup-plan.md) | Zero-grandfathering wart inventory, guardrail loophole audit, agent guardrail architecture, and live cleanup checklist. |
| [Customer & user onboarding](onboarding.md) | API-first tenant and user onboarding (declarative YAML/JSON bootstrap, `ao tenant`, `ao onboard`, `ao doctor`, and agent runbook). |
| [Local harness integration & 3-mode workflow](local-harnesses.md) | Always-on localhost OTLP telemetry (`ao telemetry-proxy`) and running `claude`, `codex`, `opencode`, `pi`, and `agy` in `direct`, `delegated`, or `sandbox` mode. |
| [Control plane operator guide](../control-plane/docs/operator-guide.md) | Run `ao-control` (`--role=all\|control\|egress\|acp`), configure auth/RBAC, OpenAI-compatible LLM gateway, per-attempt forge tokens, `romcp`, event intake, `ao` CLI, and the 5 lean OCI images. |
| [Worker daemon operator guide](../worker-daemon/docs/operator-guide.md) | Configure and run `worker-daemon` (`-config` execution and `-workflows` steward modes), reserves/floors/PSI cgroup protection, `smolvm` egress rules, and centralized ACP gateway tunneling. |
| [Hatchet worker mode](../worker-daemon/docs/hatchet.md) | Hatchet v1 gRPC registration, scalar capability/pack/baseline/PSI labels, two-phase placement, `engineering`, `ci-rehearsal`, `release-steward`, and steward workflows. |
| [Workbench SPA operator guide](../workbench/docs/operator-guide.md) | Build, test, and develop the frontend-only Svelte 5 UI embedded in `ao-control`. |
| [Telemetry contract](telemetry.md) | Required OpenTelemetry correlation and `gen_ai.*` attributes, egress/gateway metrics, and remote worker forwarding paths. |
| [ACP broker guide](../acp-broker/docs/guide.md) | In-sandbox `acp-broker` flags, viewers, steering, and telemetry. |
| [ACP broker notes](../acp-broker/docs/notes.md) | Upstream ACP protocol notes and per-agent behavior. |
| [smol-builder](../smol-builder/README.md) | Build reproducible `smolvm` `.smolmachine` packs from `smol-builder.toml`. |
| [org-context](../org-context/README.md) | Optional pluggable MCP knowledge retrieval service (`pgvector` + FTS). |
| [Deploy kit](../deploy/README.md) | Environment schema validation (`envfile/`), egress/nono checks (`workflow/`), pack builders, and `ENV=vm` rehearsal scripts. |
| [Specs](../specs/openspec/specs) | Component OpenSpec specifications in this repository. |
