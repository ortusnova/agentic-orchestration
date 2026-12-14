# control-plane

The lean Go control plane (`ao-control`), standalone operator CLI (`ao`),
unmodified `nono` egress profile, and the 4 production OCI image Dockerfiles.

- [Operator guide](docs/operator-guide.md): role isolation (`--role=all|control|egress|acp`),
  RBAC auth modes, `ao-control probe`, `ao` CLI, OpenAI-compatible LLM gateway,
  per-attempt GitHub tokens, and container image pinning.
- `cmd/ao-control`: unified modular-monolith control plane (`:8793` control API
  + embedded Svelte SPA + RBAC/Postgres ledger + `romcp` + `/v1/events/intake`
  + `ci-rehearsal` + Hatchet dispatcher + interactive sessions/WS ACP +
  `/api/v1/tokens/*` + `/api/v1/bundles/*`; `:7691` pure `egress` + LLM
  metering/gateway chained in front of unmodified `nono`; `:7692` isolated
  `acp` gateway with OpenBao custody; built-in `ao-control probe`).
- `cmd/ao`: pure-Go operator CLI (`login`, `goal`, `inbox`, `spec-prs`,
  `usage`/`quotas`, `approve`, `reject`, `attach`, `session`, `auth`,
  `acp-proxy`, `mcp-serve`).
- `images/`: the 4 lean production Dockerfiles (`ao-control.Dockerfile`,
  `ao-acp.Dockerfile`, `worker-daemon.Dockerfile`, `org-context.Dockerfile`),
  all built from the repository root context and pinned by digest.
- `egress/`: default LLM gateway (`llm-gateway.json`) and pricing
  (`pricing.json`) configurations.
- `nono/`: unmodified upstream `nono` egress profile (`egress-profile.json`).

## Develop

```sh
make build       # build bin/ao-control and bin/ao for this host
make test        # run all unit and integration tests with -race
make lint        # golangci-lint and shellcheck (pin-images.sh)
make images      # podman build of the 4 lean images (alias: make lean-images)
make live-test   # run ao-control end-to-end role isolation integration tests
make pins        # verify every Dockerfile base image is pinned by digest
make dist        # build cross-platform release archives for ao and ao-control
make check-latest # verify pinned nono in images/ao-control.Dockerfile is current (network)
```

## License

AGPL-3.0-or-later, as the rest of this repository. See [../LICENSE](../LICENSE).
