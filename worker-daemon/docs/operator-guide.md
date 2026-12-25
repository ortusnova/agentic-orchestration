# Worker Daemon Operator Guide

`worker-daemon` is the single worker binary deployed on every worker host
(bare-metal/VM `smolvm` hosts on Linux or macOS, and in-cluster `k8s-sandbox`
gVisor pools). It follows a **single-worker-per-host** model so one daemon owns
each host's reserve, floor, PSI hysteresis gate, packs, and warm baselines.

- **Outbound only:** Opens all connections to Hatchet and `ao-control` (directly
  in-cluster or via Pomerium mTLS for remote hosts). Listens only on per-job
  guest-facing Unix sockets inside each job's directory.
- **Credential-free compute:** Holds no LLM API keys, no database credentials,
  no approver tokens, and no local SSH-signed spec-store keys. Per-attempt
  tokens stay in memory, are injected host-side by the forwarders, and are never
  written to disk, logged, or passed into the guest.
- **Host protection:** Enforces proportional-plus-floor CPU, memory, and disk
  reserves, Linux PSI pressure hysteresis, and cgroup v2 sandbox weights so
  workstations and shared nodes stay responsive.
- **Unified execution + stewards:** Runs both sandboxed Deliverable Adapters
  (`-config FILE`) and folded steward workflows (`-workflows FILE`), either
  together in one process or in standalone steward mode.

## Install

Release archives ship one static binary per platform (`linux/amd64`,
`linux/arm64`, `darwin/arm64`). From a checkout:

```sh
make -C worker-daemon build     # bin/worker-daemon for this host
make -C worker-daemon cross     # bin/worker-daemon_<os>_<arch> for all platforms
worker-daemon version
```

Containerized in-cluster deployments use `control-plane/images/worker-daemon.Dockerfile`
(`make -C control-plane images`).

Host prerequisites for the `smolvm` backend:

- `smolvm` 1.32.4 or newer on `PATH` (or `smolvm.binary`), with KVM on Linux
  (`/dev/kvm` readable/writable by the daemon user) or Hypervisor.framework on
  Apple Silicon macOS.
- Built `.smolmachine` packs (`smol-builder`) containing `sh`, `git`, and
  `socat` (included in `smol-builder`'s `base` layer), referenced via
  `smolvm.packs` or `smolvm.pack_dir`.

## CLI Usage

```sh
worker-daemon version
worker-daemon check -config /etc/worker-daemon/config.json
worker-daemon run   -config /etc/worker-daemon/config.json

# Combined execution + steward workflows:
worker-daemon run -config /etc/worker-daemon/config.json \
  -workflows /etc/worker-daemon/steward-workflows.yaml \
  [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] [-register-workflows]

# Standalone steward mode:
worker-daemon check -workflows /etc/worker-daemon/steward-workflows.yaml [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run]
worker-daemon run   -workflows /etc/worker-daemon/steward-workflows.yaml [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] [-register-workflows]
```

Environment fallbacks for steward flags: `STEWARD_WORKFLOWS_FILE` (or
`STEWARD_WORKFLOWS`), `STEWARD_RELEASE_CONFIG_FILE` (or
`STEWARD_RELEASE_CONFIG`), `STEWARD_WORKCLASSES_FILE` (or
`STEWARD_WORKCLASSES`), `STEWARD_ROLES`, `STEWARD_DRY_RUN`, and
`STEWARD_REGISTER_WORKFLOWS`.

## Configure (`config.json`)

`worker-daemon run -config FILE` reads a JSON file (default
`/etc/worker-daemon/config.json`); `worker-daemon check -config FILE` validates
it and exits. Unknown keys (including deprecated `agy_acp`) fail closed.

```json
{
  "worker_id": "worker-01",
  "deploy_env": "prod",
  "backend": "smolvm",
  "control_plane": {
    "url": "https://cp.example.org:8443",
    "identity_header": "X-Sortie-Worker-Identity",
    "tls": {
      "cert_file": "/etc/worker-daemon/worker.crt",
      "key_file": "/etc/worker-daemon/worker.key",
      "ca_file": "/etc/worker-daemon/ca.crt",
      "server_name": "cp.example.org"
    }
  },
  "hatchet": {
    "url": "https://hatchet.example.org:8443",
    "token_file": "/run/worker/hatchet-token",
    "tenant_id": "00000000-0000-0000-0000-000000000000",
    "sticky": true,
    "bundles_url": "https://cp.example.org:8443/api/v1/bundles",
    "egress_url": "https://cp.example.org:8443",
    "control_token_file": "/run/worker/control-token"
  },
  "run_slots": 0,
  "reserve": { "mem_gib": 16, "cpu": 2, "mem_pct": 10, "cpu_pct": 10 },
  "floor": { "disk_gib": 50, "disk_pct": 5 },
  "pressure": { "high_pct": 20, "recovery_pct": 10, "swap_in_pages_per_sec": 100, "yield_after": "30s" },
  "cgroup": { "slice": "ortus-sandboxes.slice", "cpu_weight": 15, "io_weight": 15, "nice": 10, "oom_score_adjust": 500, "memory_high_pct": 90 },
  "smallest_job": { "cpu": 2, "mem_gib": 8, "disk_gib": 20 },
  "state_dir": "/var/lib/worker-daemon",
  "disk_path": "/var/lib/smolvm",
  "smolvm": {
    "binary": "smolvm",
    "packs": { "agent.smolmachine": "/var/lib/worker-daemon/packs/agent.smolmachine" },
    "pack_dir": "/var/lib/worker-daemon/packs",
    "user": "builder"
  },
  "usage_commands": { "opencode": ["agent-usage", "opencode"], "*": ["agent-usage"] },
  "log_level": "info"
}
```

| Key | Required | Default | Meaning |
|---|---|---|---|
| `worker_id` | yes | | Worker identity (letters, digits, `.`, `_`, `-`), advertised to Hatchet and sent in `identity_header`. |
| `deploy_env` | recommended | | Environment tag (`dev`, `vm`, `prod`); Hatchet steps targeting another environment are refused fail-closed. |
| `backend` | no | `smolvm` | Execution backend: `smolvm` (host microVMs) or `k8s-sandbox` (in-cluster gVisor pods configured via `k8s_sandbox`). |
| `control_plane.url` | yes | | `ao-control` (or Pomerium mTLS) base URL (`http` or `https`). The daemon never reads `HTTP_PROXY`/`HTTPS_PROXY` from its own environment. |
| `control_plane.identity_header` | no | `X-Sortie-Worker-Identity` | Worker identity header overwritten by Pomerium from the mTLS client certificate CN/SAN (legacy default header name preserved for control-plane/proxy compatibility). |
| `control_plane.tls.*` | no | system roots | Client cert/key (PEM), server CA file, and optional `server_name` for mTLS to Pomerium / `ao-control` / Hatchet. |
| `hatchet` | yes (Hatchet mode) | auto if `/run/worker/hatchet-token` exists | Hatchet v1 gRPC worker settings, GPU/extra labels, ACP gateway, bundles/egress URLs, and optional steward config. See [docs/hatchet.md](hatchet.md). |
| `run_slots` | no | computed from host | Concurrent step slots. When `0`, computed from `(CPUs - reserve)` and `(MemTotal - reserve)` divided by `smallest_job`, at least `1`. |
| `reserve.*` | one of `mem_gib`/`mem_pct` | | Host CPU/memory reserve: `max(fixed, pct * total)` on each axis. |
| `floor.*` | one of `disk_gib`/`disk_pct` | | Free disk floor on `disk_path`: `max(disk_gib, disk_pct * total)`. |
| `pressure.*` | no | `high_pct: 20`, `recovery_pct: 10`, `swap_in_pages_per_sec: 100`, `yield_after: 30s` | Linux PSI hysteresis gate and swap-thrash thresholds. Closes `pressure_gate_open` above `high_pct` and reopens below `recovery_pct`. |
| `cgroup.*` | no | `ortus-sandboxes.slice`, weights `15`, `nice: 10`, `oom_score_adjust: 500`, `memory_high_pct: 90` | Linux cgroup v2 slice bounds keeping sandboxes polite to host workloads. |
| `smallest_job.*` | no | `0` | Minimum free resources needed to accept work. |
| `state_dir` | yes | | Absolute path for per-job state, Unix sockets, and egress refusal logs (`state_dir/refusals/<job>/<attempt>.json`). Keep short to stay under OS Unix socket path limits (108 bytes Linux / 104 bytes macOS). |
| `disk_path` | no | `state_dir` | Filesystem where free disk space is measured. |
| `smolvm.*` | with `smolvm` | | `binary`, `packs` map, `pack_dir` directory, `user`, optional `nested` override, and per-image `images` host inputs. |
| `k8s_sandbox` | with `k8s-sandbox` | | In-cluster gVisor sandbox pod controller configuration (`api_server`, `kubeconfig`, namespace, `sandbox_register_url`, etc.). |
| `usage_commands` | no | | Per-agent token usage probe commands run inside `/workspace` after execution. |
| `machine_prefix` | no | `wd-` | Prefix for created `smolvm` machine names (`<prefix><job>-<attempt>`, truncated with hash if >63 bytes). |
| `machine_label` | no | `worker-daemon.worker=<worker_id>` | Label scoping machine adoption and cleanup so multiple environments on one host do not interfere. |
| `enable_sortie_polling` | no | `false` | Deprecated legacy flag; leave unset (`false`) since Hatchet is the single orchestrator. |
| `log_level` | no | `info` | `debug`, `info`, `warn`, or `error` (structured logs to stderr, never logging tokens). |

### Host Inputs of an Image (`smolvm.images`)

Workloads that need host-local caches, custom guest kernels, or non-secret setup
hooks configure per-image overrides on the worker host without putting host paths
in the control plane:

```json
"images": {
  "sandbox.smolmachine": {
    "user": "builder",
    "lib_dir": "/var/cache/ao-sandbox/libkrunfw",
    "mounts": [
      { "host": "/var/cache/ao-sources", "guest": "/home/builder/.cache/ao-sources", "read_only": true },
      { "host": "/var/lib/worker-daemon/recorder", "guest": "/var/log/ao-recorder", "per_job": true }
    ],
    "env": { "NODE_EXTRA_CA_CERTS": "/usr/local/share/ca-certificates/ortus-egress.crt" },
    "setup": ["sudo /opt/ao-sandbox/guest-start.sh \"$(id -u)\""]
  }
}
```

- `mounts` may not overlap `/workspace` or `/run/worker`; `per_job: true` mounts
  `host/<job>`.
- Raw host secret injection via `env_files` is forbidden fail-closed by default
  across both `k8s-sandbox` and `smolvm` (use Control Plane Egress + Credential
  Proxy instead). Setting `smolvm.allow_unsafe_env_files: true` enables
  `env_files` strictly for unsafe local development on `smolvm` only.
- A job requiring `nested` receives `smolvm machine create --nested` and is
  scheduled strictly onto workers advertising `nested=true`.

## Sandbox Execution & Forwarders

For each `smolvm` job:

1. `worker-daemon` starts per-job Unix-socket forwarders for **egress**
   (`127.0.0.1:47801` in guest), **mcp** (`127.0.0.1:47802`), and (when enabled)
   the **llm** OpenAI-compatible gateway (`127.0.0.1:47803`), injecting flow
   tokens host-side and stripping guest placeholder auth headers.
2. Seeds `/workspace` from the workspace bundle fetched from `ao-control`
   (`/api/v1/bundles/...`) or restores a checkpoint snapshot.
3. Configures `HTTP_PROXY`/`HTTPS_PROXY` to the egress forwarder, `NO_PROXY` to
   `127.0.0.1,localhost` plus directly allowed hosts, `WORKER_MCP_URL`, and
   `WORKER_LLM_URL`.
4. Runs `setup` scripts and the agent/adapter command inside `/workspace`.
5. Collects token usage, exports the resulting Git bundle/artifacts, saves any
   `smolvm machine egress-events` refusals to
   `state_dir/refusals/<job>/<attempt>.json`, deletes the ephemeral machine, and
   reports the outcome.

### Centralized ACP Gateway Sandbox Mode

Worker hosts remain 100% stateless and credential-free: `worker-daemon` holds no
ACP provider credentials or model routing policies. When a Hatchet step uses
`hatchet.acp_gateway`, `worker-daemon` provisions and seeds the ephemeral
sandbox (`smolvm` or `k8s-sandbox`), exposes `/workspace`-confined `sandboxmcp`
authenticated by a single-use 256-bit `sandbox_token` that never enters the
guest, and either:

- opens an outbound Pomerium mTLS reverse tunnel
  (`Upgrade: ortus-sandbox-tunnel/1` to `/v1/sandbox/tunnel` with zero inbound
  worker ports), or
- registers an in-cluster gVisor endpoint (`POST /v1/sandbox/register` via
  `k8s_sandbox.sandbox_register_url`).

On completion or cancellation, the tunnel is torn down and `sandbox_token` is
purged immediately.

## The Machine's Network

A job's egress policy combines harness defaults and the target repository's
`.sandbox/egress.yaml` (`hosts`, `udp`, `private`) alongside `credential_hosts`
that must remain on the `egress` flow into `ao-control --role=egress`.

`worker-daemon` validates the policy strictly (rejecting unknown fields,
wildcards narrower than `*.domain.tld`, empty reasons, non-canonical CIDRs,
invalid ports, or `private` CIDRs outside RFC 1918 / ULA or overlapping
loopback/link-local) and translates it to `smolvm` flags:

| Policy element | `smolvm` flag |
|---|---|
| Direct policy present | `--net-backend virtio-net --block-private` |
| Private/special ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, `169.254.0.0/16`, `127.0.0.0/8`, `fc00::/7`, `fe80::/10`, `::1/128`), split around declared `private` CIDRs | `--deny-cidr <cidr>` (evaluated by `smolvm` before allows, preventing DNS rebinding to LAN/loopback) |
| Each allowed host in `harness.hosts` and `repository.hosts` | `--allow-host-pattern <host>` (exact name or `*.domain`) |
| Each `udp` entry | `--allow-udp <cidr>:<port>` |
| Each `private` entry | `--allow-cidr <cidr>` (never `--allow-private`), carved out of the deny set |
| Any host matching `credential_hosts` or `run.credentials` | Withheld from direct flags; stays on the `egress` forwarder to `ao-control --role=egress` -> `nono` |
| Absent or zero direct hosts | No `--net*` flags: machine has no network interface; Unix-socket forwarders are its only path out |

Refusals from machines with a network are captured via
`smolvm machine egress-events --name <machine> --json` before deletion and saved
to `state_dir/refusals/<job>/<attempt>.json`.

## Run as a Service

Under `systemd` (as an unprivileged user with `/dev/kvm` and `smolvm` access):

```ini
[Unit]
Description=worker-daemon
After=network-online.target

[Service]
ExecStart=/usr/local/bin/worker-daemon run -config /etc/worker-daemon/config.json
Restart=on-failure
TimeoutStopSec=150
# Keep running sandboxes alive across clean daemon restarts when adopted.
KillMode=process

[Install]
WantedBy=default.target
```

On macOS, configure a `launchd` agent with `ProgramArguments`
`["/usr/local/bin/worker-daemon", "run", "-config", "..."]` and `KeepAlive`.

## Test

```sh
make -C worker-daemon test    # unit, Hatchet mTLS mock engine, placement, and steward tests with -race
make -C worker-daemon lint    # golangci-lint for GOOS=linux and GOOS=darwin
```

Optional host-level `smolvm` end-to-end tests (require `/dev/kvm`, `smolvm` on
`PATH`, and a built pack):

```sh
WORKER_DAEMON_E2E_PACK=/path/base.smolmachine \
  make -C worker-daemon test RUN=TestSmolvmEndToEnd

WORKER_DAEMON_E2E_PACK=/path/base.smolmachine \
  make -C worker-daemon test RUN=TestSmolvmEgressEndToEnd
```

For DNS-rebinding and private-CIDR verification inside an isolated network
namespace (requires `pasta`, `unshare`, and `dnsmasq`):

```sh
WORKER_DAEMON_E2E_PACK=/path/base.smolmachine WORKER_DAEMON_E2E_PRIVATE_PORT=22 \
  worker-daemon/internal/daemon/testdata/private-name-netns.sh private.test 192.168.1.10
```
