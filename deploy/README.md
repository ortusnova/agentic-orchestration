# Deploy Kit

Deployment tooling, schema validation, local `kind` split-role dev stack,
single-box self-hosted reference kit, `smolvm` pack definitions, live `nono`
credential-proxy verification, and the disposable `ENV=vm` rehearsal helper for
`agentic-orchestration`.

Per `ortus-nova-specs/BOUNDARIES.md`, private production manifests, Flux/CNPG/ESO
CRDs, and private environment files live in the operator's estate repository;
this directory holds only deployment-agnostic tooling, reference kits, pack
definitions, and the disposable `dev` environment template
(`environments/dev.yml`).

## Contents

| Path | What it is |
|---|---|
| `kind/` | Self-contained local Kubernetes (`kind`) multi-tenant split-role dev stack (`dev.sh`, Kustomize manifests, `PodSecurity: restricted`, Postgres `NOBYPASSRLS`, sandbox `NetworkPolicy`, offline `fake-llm` & `fake-git` fixtures). See [`kind/README.md`](kind/README.md). |
| `self-hosted/` | Runnable single-box reference kit for `ao-control --role=all` + SQLite + unmodified `nono` (`v0.84.0`) + Pomerium OIDC/forward-auth & remote-worker mTLS example. See [`self-hosted/README.md`](self-hosted/README.md). |
| `environments/` | Schema v2 (`environment.schema.json`) and disposable `dev.yml` template modeling `ao-control` roles (`all`, `control`, `egress`, `acp`), Hatchet, OIDC IdP, and Postgres/SQLite with zero personal hostnames. |
| `envfile/` | Go schema validator (`go run . check ../environments`) checking every `environments/<env>.yml` against `environment.schema.json` and enforcing non-overlapping ports and local names. |
| `workflow/` | Go tests validating `control-plane/nono/egress-profile.json` and egress allowlist invariants. |
| `nono-version.sh` & `test-egress-live.sh` | Pinned `nono` `v0.84.0` SHA-256 checksums + OCI digest and live credential-proxy proof harness against real `nono` + `ao-control --role=egress`. |
| `pack/` | Multi-arch (`amd64` + `arm64`, SHA-256 verified) standard agent `smolvm` pack (`smol-builder.toml`, `agent.Dockerfile`, `agent-acp`, `agent-usage`, `opencode.json`, `claude-settings.json`, `git-credential-sortie-github`, `check-tools.sh`). |
| `homelab-pack/` | Nested-VM CI `smolvm` pack template (`smol-builder.toml`, `Dockerfile`). |
| `live-proof-pack/` & `live-proof-pack.sh` | Multi-arch (`amd64` + `arm64`) live-proof nested-VM pack definition and verification script. |
| `ci/warm-vm-rehearsal.sh` | Strictly `ENV=vm` PR rehearsal wrapper invoking an operator-provided rehearsal helper via `--infra-dir` / `--helper`, `--estate-dir`, and `--app` (refuses non-`vm` environments and production SOPS keys). |
| `staged-pack.sh`, `smolvm-version.sh` | Pack staging helper and pinned `smolvm` minimum version check. |
| `test-*.sh` & `usage-test/` | Automated shell and ESM harness tests run by `make -C deploy test`. |

## Commands

From the repository root or inside `deploy/`:

```sh
make -C deploy test                # validate environments/, run envfile + workflow + kind fixture Go tests, and run offline test-*.sh scripts
make -C deploy test-egress-live    # run real nono v0.84.0 + ao-control --role=egress live credential-injection & quota proof
make -C deploy check-environments  # validate environments/*.yml against environment.schema.json
make -C deploy lint                # golangci-lint on envfile/, workflow/, kind/fixtures/* + shellcheck on *.sh, ci/*.sh, kind/*.sh, pack/*.sh, live-proof-pack/*.sh
make -C deploy check-latest        # check envfile Go dependencies and pinned nono-version.sh against latest releases (network)
```

## Disposable `ENV=vm` Rehearsal

Before promoting control-plane or worker changes to production, rehearse the PR
revision in a disposable `ENV=vm` CoW cluster:

```sh
deploy/ci/warm-vm-rehearsal.sh --env vm --infra-dir /path/to/infra --estate-dir /path/to/estate --app <app-name> [--dry-run]
```

The script fails closed if `--env` is anything other than `vm`, if required
paths (`--infra-dir` / `--helper`, `--estate-dir`, `--app`) are unset, or if
production/metal SOPS environment variables are set.

## Building Agent Packs

Use `smol-builder` ([`../smol-builder/README.md`](../smol-builder/README.md)) to
build `.smolmachine` packs from `deploy/pack/`, `deploy/homelab-pack/`, or
`deploy/live-proof-pack/`:

```sh
smol-builder build --repo deploy/pack --output out/agent.smolmachine
```

The agent pack ships no credentials: `gitconfig-github` and
`git-credential-sortie-github` (legacy helper name preserved for pack
compatibility) supply non-secret placeholders that
`ao-control --role=egress` and unmodified upstream `nono` (`v0.84.0`) replace
outside the sandbox with scoped per-attempt tokens.
