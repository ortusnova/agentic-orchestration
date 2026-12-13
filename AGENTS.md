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

## Architecture Guardrails (AEL)

This repository enforces internal component/module boundaries, locked public signatures, locked security/safety verifiers, and rejected architectural alternatives using **AEL** (`.ael/`):

- **Before editing any file**, inspect its architectural contract: `ael --no-daemon contract <path>` (or `ael --no-daemon map` for the full subsystem map).
- **Before committing**, run `ael --no-daemon check --strict --depth` and `python3 .github/scripts/check-no-personal-hostnames.py`.
- **`.ael/` and `.ael/ael.lock` are architect-owned (read-only for routine PRs):** Never modify `.ael/`, weaken `forbids`, edit locked verifiers, or pass `--yes` to bypass `model/readonly-spec` unless the story explicitly requires an architect-reviewed `.ael/` update.
- **Locked target direction (see `.ael/system.k` `Decision`s):**
  - **One orchestrator:** Hatchet (Sortie is frozen and retiring once Hatchet Gate 3 cutover completes).
  - **One worker binary:** `worker-daemon` across any deployment worker inventory (fold `cmd/steward-worker` back in; never add new self-hosted GitHub Actions runners or hardcode hostnames).
  - **One lean Go control plane (`ao-control`):** Consolidate control API, `romcp`, `acp-gateway`, and pure `egress` (optional `--role=egress|control` isolation), backed by shared Go `workclass_policy` and `planlib` libraries; freeze Python `workbench` from absorbing new control-plane/policy logic.
  - **Deployment-agnostic public repo:** Never introduce personal hostnames, private domains, or fixed machine inventories into production code or default configs.
