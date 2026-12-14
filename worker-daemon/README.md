# worker-daemon

`worker-daemon` is the single unified capability-advertising worker binary for
`agentic-orchestration` across any worker inventory (bare-metal/VM `smolvm`
hosts and in-cluster `k8s-sandbox` gVisor pools).

It connects outbound to Hatchet (v1 gRPC) and `ao-control`, advertises host
capabilities, installed packs (`pack_*`), warm baselines (`baseline_*`), and
live PSI headroom, runs sandboxed Deliverable Adapters (`engineering`,
`ci-rehearsal`, `ops`, `support`, `content`), and hosts folded steward
workflows (`ops-triage`, `ops-repair`, `release-steward`, `spec-steward`,
`planner-steward`) via `-workflows` mode (folding the former `cmd/steward-worker`
binary back into `cmd/worker-daemon`).

A sandbox with a network is denied all private/link-local/loopback ranges by
default (`--deny-cidr` before `--allow-host-pattern`). A policy's `private[]`
entry maps to smolvm's `--allow-cidr <cidr>` (never `--allow-private`) and is
carved out of the deny set; `udp[]` and `private[]` entries alone grant no
network.

One static binary per platform: `linux/amd64`, `linux/arm64`, `darwin/arm64`
(`CGO_ENABLED=0`).

```sh
make build          # bin/worker-daemon
make cross          # one binary per platform in bin/
make test           # unit & integration tests with -race
make lint           # golangci-lint for linux and darwin
make dist           # cross-platform release archives + SHA256SUMS
worker-daemon version
worker-daemon check -config /etc/worker-daemon/config.json
worker-daemon run -config /etc/worker-daemon/config.json
worker-daemon run -workflows /etc/steward-worker/steward-workflows.yaml
```

See the [operator guide](docs/operator-guide.md) for host configuration,
reserves/floors/PSI cgroup protection, `smolvm` egress rules, and ACP gateway
tunneling, and [Hatchet worker mode](docs/hatchet.md) for scalar capability
labels, placement, Deliverable Adapters, `ci-rehearsal`, and steward workflows.

## Packages

| Package | What it is |
|---|---|
| `cmd/worker-daemon` | Unified CLI entrypoint (`version`, `check`, `run` for `-config` execution and `-workflows` steward modes). |
| `internal/config` | Strict JSON configuration loader, in-cluster env overrides, and `hatchet` / `smolvm` / `k8s_sandbox` settings. |
| `internal/daemon` | Worker lifecycle, reserve/floor/PSI gating, `smolvm` & `k8s-sandbox` backends, Hatchet runner wiring, and steward bootstrap. |
| `internal/hatchet` | Hatchet v1 gRPC client, scalar label builder (`pack_*`, `baseline_*`, scaled GPU/PSI), two-phase placement, and step execution. |
| `internal/deliverable` | Deliverable Adapters (`engineering`, `ci-rehearsal`, `ops`, `support`, `content`). |
| `internal/steward` | Folded steward workflow runner (`ops-triage`, `ops-repair`, `spec-steward`, `planner-steward`) enforcing `pkg/workclass` policy fail-closed. |
| `internal/releasesteward` | Generic `release-steward` Hatchet workflow (`collect_and_verify`, `stage_promotion`, `human_approval_gate`, `soak_watch`). |
| `internal/interactive` | Interactive sandbox session lifecycle and WebDAV/workspace bindings. |
| `internal/egress` | Strict `.sandbox/egress.yaml` policy validation and `smolvm` network/CIDR flag translation. |
| `internal/flows` | Guest-facing Unix-socket egress, LLM gateway, and MCP forwarders. |
| `internal/machine` | Sandbox backends (`smolvm` CLI with cgroup v2 controls, `k8s-sandbox`, and `fakemachine` for tests). |
| `internal/sandboxmcp` | Per-job `/workspace`-confined MCP server for centralized ACP gateway sessions. |
| `internal/hostinfo` | Host memory, disk, KVM, nested virtualization, cgroup v2, and Linux PSI sampler. |
| `internal/cp` | Control-plane HTTP client and mTLS configuration. |
| `internal/workspace` | Workspace seeding, Git bundle transport, and snapshot handoff helpers. |
| `internal/secret` | Non-printing secret/token wrapper type. |

## License

AGPL-3.0-or-later, as the rest of this repository. See [../LICENSE](../LICENSE).
