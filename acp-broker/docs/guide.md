# ACP broker guide

`acp-broker` sits inside a Sandbox between an autonomous driver (or headless interactive session) and an Agent Client Protocol (ACP) agent. The driver runs the session as usual, while operators can watch it, steer it, interrupt it, and hand it back in the same session. When the agent asks for permission or asks a question that nobody watching answers, the broker escalates an AttentionItem to the Control Plane (`ao-control`).

This guide is for operators. For the upstream work the broker depends on and what each agent does over ACP, see [ACP broker notes](notes.md).

## Build

The broker is one static Go binary, built from this directory with the Go toolchain alone. `make build` builds `bin/acp-broker`, or:

```sh
go build -o acp-broker ./cmd/acp-broker
```

## Quick start

Run the broker in front of an agent standalone (without a Control Plane). The broker reads the client's requests on standard input and writes the agent's answers on standard output, so this prints the agent's `initialize` result:

```sh
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}' \
  | ./acp-broker -key demo -- opencode acp
```

The broker exits when the agent exits, with the agent's exit code. While it runs, `./acp-broker ls` lists it, and `./acp-broker attach -key demo` shows the session.

## Use it with the AO Control Plane and Worker

Prefix the sandbox agent command with `acp-broker` and its flags, then `--`, then the agent command:

```sh
acp-broker -http 127.0.0.1:7700 -viewer-token-file /run/ao/viewer-token -- \
  env XDG_CONFIG_HOME=/var/lib/ao/opencode-config opencode acp
```

In a supervised session, `worker-daemon` passes neutral `AO_*` environment variables (with `SESSION_*` aliases also accepted):

| Variable | What the broker does with it |
| --- | --- |
| `AO_SESSION_ID` | Registry key, the session identifier in callbacks to `ao-control`, and a label on every telemetry span. |
| `AO_WORKSTREAM_ID` | Optional workstream identifier attached to Control Plane broker registrations and escalations. |
| `AO_SESSION_PURPOSE` | `work` or `interactive` enables Control Plane callbacks. `credential-check` puts the broker in pass-through mode: it registers nothing, opens no socket or HTTP listener, exports no telemetry, and forwards permission requests directly to the driver. |
| `AO_CONTROL_URL` | Base URL of `ao-control` for session broker registration and escalation endpoints. |
| `AO_SESSION_TOKEN` | Scoped bearer token authorizing session callbacks (`POST /api/v1/sessions/{id}/broker` and `/escalate`). The broker strips `AO_SESSION_TOKEN`, `AO_CONTROL_TOKEN`, and `SESSION_TOKEN` from the child agent's environment and passes every other variable through. |
| `AO_RULE`, `AO_CHAIN_ID`, `AO_ATTEMPT` | Shown in the registry record and attached as labels on every telemetry span. |
| `AO_DISPATCH_ID` | Attached as a label on every telemetry span and used as the Langfuse session ID. |

When `AO_CONTROL_URL`, `AO_SESSION_ID`, or `AO_SESSION_TOKEN` is missing, or `AO_SESSION_PURPOSE` is neither `work` nor `interactive`, the broker makes no Control Plane calls and works as a local relay with viewers.

What the broker reports to `ao-control`:

- **Live viewer registration (`POST /api/v1/sessions/{id}/broker`)** once the `-http` listener is bound, reporting `http_url` and `viewer_token` so operators can attach through the Control Plane without accessing the sandbox host filesystem.
- **Escalations (`POST /api/v1/sessions/{id}/escalate`)** when a permission request or question goes unanswered by viewers, creating a runtime `AttentionItem` in the Control Plane inbox. Calls that fail with transport or `5xx` errors retry with capped backoff and never block the session. Durable step liveness is owned by the Orchestrator.

In production, `worker-daemon` launches `acp-broker` inside an ephemeral Sandbox (such as a `smolvm` microVM or `k8s-sandbox` gVisor pod) with zero raw forge or LLM credentials; outbound API traffic routes through Control Plane Egress and the Credential Proxy.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-key KEY` | `AO_SESSION_ID`, else the working directory's base name | Registry key. Sanitized to letters, digits, `-`, and `_`. |
| `-registry-dir DIR` | `$XDG_RUNTIME_DIR/acp-broker` | Where records, sockets, and logs live. Created with mode `0700`. |
| `-socket PATH` | `KEY.PID.sock` in the registry directory | Viewer socket, created with mode `0600`. |
| `-log PATH` | `KEY.log` in the registry directory | Broker log. The agent's standard error goes to the broker's. |
| `-http ADDR` | off | HTTP listener for web and phone viewers. Requires `-viewer-token-file`. |
| `-viewer-token-file PATH` | none | File holding the viewer token. Keep it at mode `0600`. |
| `-public-url URL` | none | Address people use to reach the HTTP listener. Escalations link to it; an `https` URL makes the session cookie `Secure`. |
| `-cookie-ttl D` | `12h` | Lifetime of a browser session cookie. |
| `-source-url URL` | this repository | Where people can get the broker's source, served on `GET /source`. The broker is AGPL-3.0-or-later: if you run a modified broker for others, set this to your source. |
| `-escalate-after D` | `30s` | How long a permission request or question waits for a viewer before `ao-control` is asked to notify an operator. With no viewer attached, the broker escalates at once. |
| `-permission-timeout D` | `10m` | How long a request waits for any answer before the driver decides. `0` waits without a bound. Autonomous drivers typically refuse unanswered requests. |
| `-handback-grace D` | `60s` | How long people keep the session after the last viewer leaves. |
| `-replay-events N`, `-replay-bytes N` | `5000`, `16777216` | Bounds of the history a viewer receives when it attaches. |
| `-session-mode MODE` | `ACP_SESSION_MODE` (empty = autonomous) | Session mode: `interactive` (human-first) or `autonomous`. |
| `-interactive` | off | Run in human-first interactive mode (shorthand for `-session-mode=interactive`). |
| `-headless` | off | In interactive mode, bootstrap the ACP session without an autonomous stdio driver. |
| `-otlp-endpoint URL` | off | OTLP/HTTP endpoint, such as `http://127.0.0.1:4318`. Each turn is exported there as a trace. See [Telemetry](#telemetry). |
| `-otlp-headers-file PATH` | none | File of `Name: value` lines sent as headers with every export, for example the Collector's credentials. Blank lines and lines starting with `#` are skipped. Keep it at mode `0600`. |
| `-telemetry-content` | off | Also export prompt text, agent messages, and tool input and output, masked and cut. |
| `-telemetry-content-max N` | `4096` | Bytes of each transcript value exported with `-telemetry-content`. |
| `-transcript-store DIR\|URL` | off | Central canonical transcript store: a directory, or an `http(s)` URL of the Control Plane transcript API. Off, the broker keeps no transcript and relays as it always has. See [Resumption](#resumption). |
| `-snapshot-store DIR\|URL` | off | Workspace snapshot store: a directory, or an `http(s)` URL of the shared snapshot API. Each checkpoint uploads the workspace's Git bundle and its uncommitted diff. |
| `-resume-workstream ID` | none | `workstream.id` the transcript and snapshots are keyed by. Required with either store. |
| `-resume-session ID` | `session` | `session.id` the transcript and snapshots are keyed by. Required with `-snapshot-store`. |
| `-resume-worker ID` | the host name | This host's ID in checkpoints and session metadata. |
| `-resume-harness MODE` | `canonical_handoff_replay` | How another host rehydrates the session: `acp_session_load` when the agent loads it under the same ID, else `canonical_handoff_replay`. |
| `-resume-snapshot REF` | none | `WORKSTREAM/SESSION/SNAPSHOT` to restore into the workspace before relaying, on a cross-host start. |
| `-resume-token-file PATH` | none | Bearer token the central stores require. Required for an `http(s)` store. Keep it at mode `0600`. |
| `-resume-client-cert PATH`, `-resume-client-key PATH` | none | Client certificate for mTLS to the central stores. |
| `-resume-ca PATH` | none | PEM file of extra authorities the central stores' certificates chain to. |

## Tokens

- **Viewer token.** One shared token per broker, read from `-viewer-token-file`. HTTP clients send it as `Authorization: Bearer <token>`. The broker never reads a token from a URL. Browsers trade it once for a cookie (see below). Do not put it in the environment of the agent command: the broker passes that environment to the agent.
- **Session token.** `AO_SESSION_TOKEN` (or `AO_CONTROL_TOKEN`), minted per session/attempt by the Control Plane. Stripped from the child agent's environment. See [Use it with the AO Control Plane and Worker](#use-it-with-the-ao-control-plane-and-worker).
- **Socket access.** The Unix socket needs no token. Its mode `0600` in a `0700` directory limits it to the user the broker runs as.

## Viewers

Every broker serves the same protocol on its socket and, with `-http`, over HTTP.

**Through the Control Plane.** A supervised broker with `-http` registers its listener URL and viewer token at `POST /api/v1/sessions/{id}/broker` once its listener is up. Operator surfaces (such as the embedded web UI or `ao` CLI) attach to running sessions through `ao-control` without direct access to the worker host's filesystem. With several sandboxes on one host, give `-http` port `0` (`127.0.0.1:0`) so each broker binds an ephemeral port of its own. A broker that cannot reach `ao-control` keeps relaying and retries registration in the background.

**From a terminal:**

```sh
acp-broker ls                         # live sessions: key, issue, rule, agent, session, HTTP URL, socket
acp-broker attach -key LIVE-1         # history so far, then live events; type a line to prompt
acp-broker attach -key LIVE-1 -follow # move to the key's next session when this one ends
acp-broker send -key LIVE-1 interrupt # one command
```

In `attach`, a line starting with `/` is a command: `/interrupt`, `/handback`, `/state`, `/steer TEXT`, `/permit ID OPTION`. Any other line is a prompt, which needs the session interrupted first.

**Commands.** Each is one JSON object, such as `{"op":"steer","text":"focus on the parser"}`:

| Op | Effect |
| --- | --- |
| `steer` | Add a message to the session without stopping anything. It is always accepted and always lands before the autonomous driver gets control back. A steer never cancels a turn. Steers queue in order, and every steer queued at delivery goes to the agent as one message, one text block each. The broker delivers them in one of three ways. While any turn runs on an agent that advertises steering, it injects them into that turn. While a turn runs on an agent without native steering, they wait for that turn to end. When no turn runs, they run at once as a turn of their own in the same session. If the driver's turn ends while steers are pending, the broker withholds the agent's answer from the driver, queues the driver's next prompt, runs the steers, and then passes the answer on unchanged. A native steer the agent answers `promptRequired`, because the turn ended first, runs as a turn of its own instead. Under an interrupt, steers land the same way and the floor stays with people. |
| `interrupt` | Take the floor, like Esc in a terminal agent. A running turn is cancelled. For the driver's turn, its request is held open and its prompts are queued. Queued steers then go out. People keep the floor until `handback`, even when nothing runs. Also accepted as `takeover` and `cancel`. |
| `prompt` | Send a prompt in the same session, after an interrupt. |
| `handback` | Return the floor. The held driver turn ends with `end_turn`, or the answer withheld from it is passed on, and a queued driver prompt goes to the agent. |
| `permit` | Answer a waiting permission request: `id` as the `permission` event showed it, and `option` as an option ID or kind (`allow_once`, `reject_once`), or `cancel`. |
| `state` | Return the current state. |

A refused command returns an `error` event naming the reason and changes nothing.

**Events.** Each carries `seq`, which rises by one per event, and `time`. Types are `state` (floor, session ID, driver turn, steering support, and `steersQueued`, the steers not yet landed), `update` (a raw `session/update`), `permission`, `permission_resolved`, `result`, and `error`. A viewer that attaches receives the current state, then the history the broker kept, then live events. The initial state, command replies, and the note that history was cut short carry `seq` 0, because they are not part of the session's history.

**Over HTTP:**

| Endpoint | Meaning |
| --- | --- |
| `GET /events` | Server-Sent Events. Each event's ID is its `seq`; a client that reconnects with `Last-Event-ID` receives only what it missed, preceded by an `error` event when part of it is no longer kept. A comment line every 15 seconds keeps the connection open. |
| `POST /commands` | One command. Answers `200` with the new state, `409` with the reason when it was refused, `400` for a malformed command. |
| `GET /state` | The current state. |
| `POST /login` | With the bearer token: answers `204` and sets an `HttpOnly`, `SameSite=Strict` session cookie, so a browser's `EventSource` needs no header. Cookies live in memory and end when the broker exits. |
| `POST /logout` | Ends the cookie's session. |
| `GET /source` | Without a token: the broker's license and where to get its source, from `-source-url`. |

```sh
curl -N -H "Authorization: Bearer $(cat viewer-token)" http://127.0.0.1:7700/events
curl -H "Authorization: Bearer $(cat viewer-token)" -d '{"op":"interrupt"}' http://127.0.0.1:7700/commands
```

A viewer that stops reading is disconnected; it never slows the session. Browsers open about six HTTP/1.1 connections per host, which limits how many sessions one tab can watch; a TLS front end with HTTP/2 removes that limit and lets the cookie be `Secure`.

**Permission requests and questions.** While viewers are attached, a request goes to them first, and the first valid answer reaches the agent. A request is a question when none of its options allows anything; it is escalated with kind `question` and its option names. A request that waits `-escalate-after`, or arrives with nobody watching, is escalated once through `ao-control`. After `-permission-timeout` the driver decides. Cancelling the turn that asked answers the request as `cancelled`.

**Leaving.** When the last viewer leaves while people hold the session and no human prompt runs, the broker hands back after `-handback-grace`. Attaching again within the grace keeps the floor.

## Telemetry

With `-otlp-endpoint`, the broker exports every turn of its session as a trace: driver turns, human prompts, and steer turns. Use it to see what each turn did and cost, per session and per stage, in OpenObserve, Langfuse, or any OTLP backend.

**What a trace holds.** Each turn is its own trace. Its root span is the turn, and its child spans are the turn's tool calls.
- **The turn span:**
  - its origin: `driver`, `human`, or `steer`;
  - the stop reason, with `cancelled_for: interrupt` when a viewer interrupted it;
  - the model, from the agent's session configuration;
  - the token usage the agent reported for the turn;
  - an event for each steer the agent took into the running turn natively.
- **Each tool call span:** its kind, title, and final status. A failed tool call is marked as an error.
- **Every span:** the session labels (`ao.session.identifier`, `ao.rule`, `ao.chain.id`, `ao.dispatch.id`, `ao.attempt`, populated from `AO_SESSION_ID`, `AO_RULE`, `AO_CHAIN_ID`, `AO_DISPATCH_ID`, `AO_ATTEMPT`), the ACP session ID, and the agent's name and version.

A credential-check broker exports nothing.

**The pipeline.** Run an OpenTelemetry Collector next to the broker (or route through Control Plane telemetry forwarding), and point the broker at its loopback OTLP/HTTP receiver. `examples/telemetry/collector.yaml` is a working configuration for Langfuse. Give it `LANGFUSE_OTLP_ENDPOINT` (`<langfuse>/api/public/otel`) and `LANGFUSE_AUTH`, the base64 of `<public key>:<secret key>`. Self-hosted Langfuse needs v3.22.0 or later for its OTLP endpoint.

```sh
export LANGFUSE_OTLP_ENDPOINT=http://127.0.0.1:3000/api/public/otel
export LANGFUSE_AUTH=$(printf '%s' "pk-lf-...:sk-lf-..." | base64 -w0)
otelcol-contrib --config examples/telemetry/collector.yaml
```

```sh
acp-broker -otlp-endpoint http://127.0.0.1:4318 -- opencode acp
```

Export runs apart from the session. A slow or unreachable endpoint never delays the driver, the agent, or viewers.
- Ended spans wait in a buffer of 2048. When it is full, the oldest are dropped, and the count is logged at most once a minute.
- Failed exports are retried with backoff up to 30 seconds, honoring `Retry-After`. Any `4xx` other than `429` drops the batch.
- When the session ends, the broker tries once more for up to 3 seconds, then exits with the agent's exit code.

The broker reads its telemetry configuration only from its flags. It does not use `OTEL_*` variables, because it passes its environment to the agent, and agents such as Claude Code read those variables themselves.

**In Langfuse.**
- Each turn is a generation, priced from its model and usage. Each tool call is a tool observation.
- Each dispatch is one Langfuse session, keyed by `AO_DISPATCH_ID`, or by the ACP session ID when unset.
- The labels are top-level metadata keys: `issue`, `rule`, `chain_id`, `dispatch_id`, `attempt`, `origin`, and `agent`.
- **Cost per stage** is a filter on `rule`, or on `chain_id` for one workstream's chain. In a dashboard, or through the v2 metrics API:

```sh
curl -u "$PK:$SK" -G "$LANGFUSE/api/public/v2/metrics" --data-urlencode 'query={
  "view": "observations",
  "metrics": [{"measure": "totalCost", "aggregation": "sum"}],
  "dimensions": [],
  "filters": [{"column": "metadata", "operator": "contains", "key": "rule", "value": "implement", "type": "stringObject"}],
  "fromTimestamp": "2026-10-01T00:00:00Z", "toTimestamp": "2026-11-01T00:00:00Z"}'
```

**Model names Langfuse cannot price.** Langfuse prices a generation when a model definition's pattern matches its model name. OpenCode reports the full name, such as `anthropic/claude-haiku-5-5`, which Langfuse's own definitions match. Claude reports the alias it was configured with, such as `haiku`. Add a definition for the alias, with the prices of the model it currently stands for: in Project Settings > Models, or through the API.

```sh
curl -u "$PK:$SK" -H 'Content-Type: application/json' -X POST "$LANGFUSE/api/public/models" -d '{
  "modelName": "claude-code-haiku-alias", "matchPattern": "(?i)^haiku$", "unit": "TOKENS",
  "pricingTiers": [{"name": "Standard", "isDefault": true, "priority": 0, "conditions": [],
    "prices": {"input": 1e-07, "output": 5e-07, "cache_read_input_tokens": 1e-08, "cache_creation_input_tokens": 1.25e-07}}]}'
```

The usage keys are `input`, `output`, `cache_read_input_tokens`, `cache_creation_input_tokens`, and `total`, with `reasoning` when the agent reports it. Langfuse requires these counts not to overlap. OpenCode and Claude report them that way: input excludes cached tokens, and the total is their sum. The broker exports them unchanged.

**Masking.** Before a span leaves, the broker replaces known secrets in every exported string with `[redacted]`. Known secrets are:
- `AO_SESSION_TOKEN` (or `AO_CONTROL_TOKEN`);
- the values of variables in its environment whose names mark them as secrets (ending in `TOKEN`, `KEY`, `SECRET`, `PASSWORD`, and similar);
- the values in `-otlp-headers-file`.

Tool titles are exported, masked and cut to 200 characters. Some agents put the command in the title. Transcript content is not exported unless you add `-telemetry-content`; it then goes out masked and cut to `-telemetry-content-max` bytes. Masking matches known values only, not secret-looking patterns: a credential the agent reads from a file is not known to the broker. Keep content off unless the agent runs where it cannot reach secrets, such as a sandbox. Viewers always see the session unmasked.

## Resumption

With `-transcript-store` and `-snapshot-store`, the broker records each session so it can continue on another host. Without them it relays exactly as it always has and writes nothing.

**What is recorded.** The broker appends every prompt, agent message, tool call and its result, and every turn's stop to the central canonical transcript, with session metadata: the workstream, the session, the agent, whether it can load a session under the same ID, and the host holding it now. At each turn boundary, and on a `SIGTERM` or `SIGINT` when the session is interrupted, it also uploads the workspace's Git bundle and its uncommitted diff to the snapshot store, and points the metadata at them. A checkpoint runs beside the relay on a goroutine of its own: it never stalls the session, and a store that is slow or down costs a retried write, not the run.

**What a worker restores.** On the other host, start the broker in the directory the workspace belongs in with `-resume-snapshot` naming the last checkpoint, and the same `-resume-workstream` and `-resume-session`. It restores the Git bundle and uncommitted diff, reads the transcript, and either sends the driver the agent's own `session/load` (`-resume-harness acp_session_load`) or, with `canonical_handoff_replay`, prepends the canonical handoff — the prior decisions, the transcript timeline, and the restored diff — as the first prompt block of the driver's first turn. A store that refuses a ref that could escape its namespace, or a snapshot without a bundle, fails the start before the agent runs.

When the transcript and snapshot stores are `http(s)` URLs, one `-resume-token-file` authenticates both, and the store must refuse any other request. The clients follow no redirect to another host and answer no authentication challenge, so the token stays with the store named.

## Isolate the agent's own configuration

The broker runs whatever command follows `--`. Agents load user-level configuration, hooks, plugins, and MCP servers by default, and those then run inside every session. Give each agent a configuration home of its own in the command, as below. The broker's job is the session, not the agent's setup.

**OpenCode (`opencode acp`).** Point `XDG_CONFIG_HOME` at a directory that holds only the `opencode/opencode.json` the session should use, with the model set there. OpenCode has no native steering, so a steer waits for the running turn to end and then runs as a same-session turn. It reports usage on each prompt result. It asks for permission over ACP only for tools its configuration sets to `ask`.

```sh
acp-broker -- env XDG_CONFIG_HOME=/var/lib/ao/opencode-config opencode acp
```

**Claude (`claude-agent-acp`).** Native steering. Add `"disableAllHooks": true` to the workspace's `.claude/settings.json` during sandbox setup; otherwise user-level hooks run inside the session. The adapter loads user-level MCP servers too, so run it under a sandbox or `HOME` that has none you do not want.

```sh
mkdir -p .claude
printf '%s\n' '{"disableAllHooks": true}' > .claude/settings.json
acp-broker -- claude-agent-acp
```

**Pi (`pi-acp`).** Pi runs tools without asking, which is why it belongs in a sandbox. `examples/pi` holds a wrapper and an extension: `PI_ACP_PI_COMMAND` names the wrapper, and `PI_AO_AGENT_DIR` is a Pi agent directory just for AO sessions, with the provider and model set there. Steering and per-turn usage wait on upstream work; see the notes.

```sh
acp-broker -- env PI_ACP_PI_COMMAND=/opt/acp-broker/examples/pi/pi-ao \
  PI_AO_AGENT_DIR=/var/lib/ao/pi-agent pi-acp
```
