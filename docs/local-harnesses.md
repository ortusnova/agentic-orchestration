# Local Harness Integration & 3-Mode Workflow

Developers on a workstation can run any coding harness (`claude`, `codex`, `opencode`, `pi`, `agy`) across **three explicit execution modes** while **always** sending OpenTelemetry traces, metrics, and logs to the control plane's observability backend:

| Mode | `ao.execution_mode` | Where the Harness Runs | Where LLM Calls Go | Sandboxing / Delegation |
|---|---|---|---|---|
| **Mode 1: Direct** *(default)* | `direct` | Localhost | Harness's own configured provider(s) directly | None — zero AO execution overhead; **only OTLP telemetry** is forwarded to `ao-control` |
| **Mode 2: Delegated** | `delegated` | Localhost | Local provider(s) and/or AO egress gateway | Local harness delegates heavy builds, tests, PRs, and subagents to AO workers via `ao mcp-serve` (`/mcp/remote`) |
| **Mode 3: Sandbox** | `sandbox` | Remote AO Worker (`gVisor` warm pool or `smolvm` KVM) | Exclusively via `ao-control --role=egress` → Credential Proxy (`nono`) | Full zero-credential isolated sandbox (`ao session` / `ao launch --mode sandbox` / `ao acp-proxy`) |

---

## 1. Always-On Loopback Telemetry Proxy (`ao telemetry-proxy`)

Workstations never connect directly to cluster-internal `otel-collector` or hold OpenObserve root credentials. Instead, run `ao telemetry-proxy` on loopback (`127.0.0.1:4318`):

```text
Any local harness (claude, codex, opencode, pi, agy)
  ──▶ http://127.0.0.1:4318/v1/{traces,metrics,logs}   (OTLP/HTTP JSON, optional gzip)
  ──▶ ao telemetry-proxy                               (auto-refreshes OIDC token, stamps host.name & default ao.execution_mode, buffers offline)
  ──▶ https://<ao-control>/api/v1/telemetry/otlp/v1/*  (verifies OIDC principal, stamps authoritative tenant.id & ao.principal, scrubs secrets)
  ──▶ otel-collector:4318 ──▶ OpenObserve
```

### Run as a `systemd --user` Service

First declare your control-plane URL and loopback listen address once in `$XDG_CONFIG_HOME/ao/config.yml` (`~/.config/ao/config.yml`):

```yaml
control_plane_url: https://ao.example.com
tenant: default
telemetry:
  listen: 127.0.0.1:4318
  execution_mode: direct
```

Then create `~/.config/systemd/user/ao-telemetry-proxy.service` (zero duplicated URLs or flags — `ao telemetry-proxy` reads `~/.config/ao/config.yml` directly):

```ini
[Unit]
Description=AO Local Loopback OTLP Telemetry Proxy
After=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/ao telemetry-proxy
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
```

Enable and verify:

```bash
systemctl --user daemon-reload
systemctl --user enable --now ao-telemetry-proxy.service
curl -fsS http://127.0.0.1:4318/healthz
```

> `ao telemetry-proxy` refuses non-loopback bind addresses by default, buffers up to 256 batches in memory across transient network drops, and dynamically refreshes `~/.config/ao/credentials.json` on every request so long-running sessions never fail with expired tokens.

---

## 2. Shell Environment Defaults (Always-On Telemetry)

Export standard OpenTelemetry variables in your shell profile so every OTel-capable harness automatically reports to the local proxy in Mode 1 (`direct`) out of the box (no need to duplicate `AO_URL` — `ao` reads `control_plane_url` from `~/.config/ao/config.yml`):

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:4318"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/json"
export OTEL_TRACES_EXPORTER="otlp"
export OTEL_METRICS_EXPORTER="otlp"
export OTEL_LOGS_EXPORTER="otlp"
export CLAUDE_CODE_ENABLE_TELEMETRY="1"
```

---

## 3. Starting Sessions in Any Mode (`ao launch`)

Use `ao launch` to switch cleanly between Mode 1, Mode 2, and Mode 3 from any repository directory:

```bash
# Mode 1: Direct localhost execution (native providers + always-on OTLP telemetry)
ao launch --mode direct -- claude
ao launch --mode direct -- opencode

# Mode 2: Localhost execution with AO MCP delegation & AO_EXECUTION_MODE=delegated
ao launch --mode delegated -- claude
ao launch --mode delegated -- pi

# Mode 3: Full remote AO sandbox session (auto-detects git://owner/repo from cwd)
ao launch --mode sandbox --model build
ao launch --mode sandbox --nested --model build       # request KVM smolvm worker
ao launch --mode sandbox --acp                        # bridge stdio to WS /api/v1/acp
```

---

## 4. Per-Harness Setup Reference

### Claude Code (`claude`)
- **Telemetry (native OTLP):** Automatically active when `CLAUDE_CODE_ENABLE_TELEMETRY=1`, `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318`, `OTEL_EXPORTER_OTLP_PROTOCOL=http/json`, `OTEL_METRICS_EXPORTER=otlp`, and `OTEL_LOGS_EXPORTER=otlp` are exported.
- **Mode 2 MCP (`ao mcp-serve`):** Register in `~/.claude.json` or `~/.claude/settings.json`:
  ```json
  {
    "mcpServers": {
      "ao": {
        "command": "ao",
        "args": ["mcp-serve"]
      }
    }
  }
  ```

### OpenAI Codex (`codex`)
- **Telemetry (native OTLP):** Configure `~/.codex/config.toml`:
  ```toml
  [otel]
  environment = "local"
  log_user_prompt = false
  exporter = { otlp-http = { endpoint = "http://127.0.0.1:4318/v1/logs", protocol = "json" } }
  trace_exporter = { otlp-http = { endpoint = "http://127.0.0.1:4318/v1/traces", protocol = "json" } }
  ```
- **Mode 2 MCP (`ao mcp-serve`):** Add to `~/.codex/config.toml`:
  ```toml
  [mcp_servers.ao]
  command = "ao"
  args = ["mcp-serve"]
  ```

### OpenCode (`opencode`)
- **Telemetry:** Install a lightweight local OpenCode plugin posting OTLP/HTTP JSON spans/metrics (`agent.harness=opencode`) to `${OTEL_EXPORTER_OTLP_ENDPOINT}/v1/{traces,metrics}` on session/turn/tool hooks.
- **Mode 2 MCP (`ao mcp-serve`):** Add to `~/.config/opencode/opencode.json`:
  ```json
  {
    "mcp": {
      "ao": {
        "type": "local",
        "command": ["ao", "mcp-serve"],
        "enabled": true
      }
    }
  }
  ```

### Pi (`pi`)
- **Telemetry:** Install a lightweight Pi extension under `~/.pi/agent/extensions/` hooking turn/tool/session lifecycle events and posting OTLP/HTTP JSON spans/metrics (`agent.harness=pi`) to `${OTEL_EXPORTER_OTLP_ENDPOINT}/v1/{traces,metrics}`.
- **Mode 3 Sandbox:** See `acp-broker/examples/pi/pi-ao` for running Pi inside AO sandboxes behind `pi-acp`.

### Antigravity (`agy`)
- **Telemetry:** `agy` CLI sessions can export normalized turn/token/tool spans via local transcript sync / wrapper posting OTLP/HTTP JSON (`agent.harness=antigravity`) to `http://127.0.0.1:4318/v1/{traces,metrics}`.
- **Mode 2 MCP (`ao mcp-serve`):** Register `ao mcp-serve` in `~/.gemini/config/mcp_config.json`:
  ```json
  {
    "mcpServers": {
      "ao": {
        "command": "ao",
        "args": ["mcp-serve"]
      }
    }
  }
  ```

---

## 5. Troubleshooting

Run `ao doctor --require-proxy` to diagnose auth, OTLP relay, local proxy health, `/mcp/remote`, and interactive sessions in one pass.
