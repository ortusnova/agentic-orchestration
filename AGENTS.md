# AGENTS.md

Instructions for coding agents working in `agentic-orchestration`.

## Repository Boundaries

Follow the canonical four-repository boundary contract in `ortus-nova-specs/BOUNDARIES.md` (openspec `factory-repo-boundaries`):

- **This repository owns:** The execution & security plane (`worker-daemon`, `smol-builder`, `acp-broker`, `cp-egress` egress gate & LLM metering/quota proxy chained in front of unmodified upstream `nono`), Deliverable Adapters, the `workbench` UI, container build files, Postgres-backed runtime state, and the disposable `dev` kit (`deploy/environments/dev.yml`).
- **Out of scope here:** Cluster IaC / Talos / OpenWrt (`homelab`), private prod manifests / ESO / CNPG CRDs / `environments/{vm,metal}.yml` (`homelab-estate`), and cross-repo OpenSpec plans (`ortus-nova-specs`).
- **Do not fork `nolabs-ai/nono`:** Keep `ghcr.io/nolabs-ai/nono` unmodified behind `cp-egress` as the isolated secret-injection vault; implement LLM TLS-MITM metering, quotas, circuit-breakers, and OTLP telemetry in `control-plane/internal/egress/`.
- **`sortie/` (`plan-bench`) is feature-frozen:** Bugfixes, security patches, and minimal Phase 2 hooks only (see `sortie/docs/fork.md`).
- **Huly is retired from production:** Do not add new production Huly dependencies; keep Huly/tracker-mirror dev-only/deprecated. Authoritative story approvals live as signed Git commits in `ortus-nova-specs` (`plan-decisions-in-git`), while runtime workstream state and ephemeral HITL gates use CNPG PostgreSQL.
- **Cross-repo specs live in `ortus-nova-specs`:** Do not create competing cross-repo specs in `specs/openspec/changes/`.

## Verification

```bash
make test
make lint
make -C control-plane test
```
