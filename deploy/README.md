# Deploy Kit

Deployment tooling, schema validation, `smolvm` pack definitions, egress/nono
policy verification, and the disposable `ENV=vm` rehearsal helper for
`agentic-orchestration`.

Per `ortus-nova-specs/BOUNDARIES.md`, private production manifests, Flux/CNPG/ESO
CRDs, and `environments/{vm,metal}.yml` live in the private estate repository;
this directory holds only deployment-agnostic tooling, pack definitions, and the
disposable `dev` environment template (`environments/dev.yml`).

## Contents

| Path | What it is |
|---|---|
| `environments/` | `environment.schema.json` and the disposable `dev.yml` template (generic `control` and `worker` host roles, zero personal hostnames). |
| `envfile/` | Go schema validator (`go run . check ../environments`) checking every `environments/<env>.yml` against `environment.schema.json` and enforcing non-overlapping ports and local names. |
| `workflow/` | Go tests validating `control-plane/nono/egress-profile.json` and egress allowlist invariants. |
| `pack/` | Standard agent `smolvm` pack (`smol-builder.toml`, `agent.Dockerfile`, `agent-acp`, `agent-usage`, `opencode.json`, `claude-settings.json`, `git-credential-sortie-github`, `check-tools.sh`). |
| `homelab-pack/` | Nested-VM `smolvm` pack definition (`smol-builder.toml`, `Dockerfile`). |
| `live-proof-pack/` & `live-proof-pack.sh` | Live-proof nested-VM pack definition and verification script. |
| `ci/warm-vm-rehearsal.sh` | Strictly `ENV=vm` PR rehearsal wrapper invoking `homelab`'s `scripts/vmhost/warm-vm-app-rehearsal.sh` (refuses non-`vm` environments and production SOPS keys). |
| `check-forge-rules.py` | Read-only GitHub API checker reporting branch rulesets bounding forge-ceiling repositories (`make check-forge-rules`). |
| `staged-pack.sh`, `store-sync.sh`, `names.sh`, `nono-version.sh`, `smolvm-version.sh`, `refresh-token.sh`, `anthropic-token.py` | Pack staging, spec-store fast-forward sync, environment naming, pinned `nono` / `smolvm` version checks, and token helpers. |
| `test-*.sh` & `usage-test/` | Automated shell and ESM harness tests run by `make -C deploy test`. |

## Commands

From the repository root or inside `deploy/`:

```sh
make -C deploy test                # validate environments/, run envfile + workflow Go tests, and run all test-*.sh scripts
make -C deploy check-environments  # validate environments/*.yml against environment.schema.json
make -C deploy lint                # golangci-lint on envfile/ and workflow/, plus shellcheck on *.sh and ci/*.sh
make -C deploy check-forge-rules   # report GitHub branch rulesets for forge_ceiling repositories (read-only API)
make -C deploy check-latest        # check envfile Go dependencies and pinned nono-version.sh against latest releases (network)
```

## Disposable `ENV=vm` Rehearsal

Before promoting control-plane or worker changes to production, rehearse the PR
revision in a disposable `ENV=vm` CoW Talos/Flux cluster:

```sh
deploy/ci/warm-vm-rehearsal.sh --env vm [--homelab-dir PATH] [--estate-dir PATH] [--app agent-factory] [--dry-run]
```

The script fails closed if `--env` is anything other than `vm`, or if metal SOPS
environment variables (`SOPS_AGE_KEY_FILE` pointing to `metal-sops`,
`HOMELAB_YUBIKEY_STAND_IN`) are set.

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
`ao-control --role=egress` and unmodified upstream `nono` replace outside the
sandbox with scoped per-attempt tokens.
