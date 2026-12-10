# Control plane operator guide

The control plane is one compose project that runs under rootless podman,
as an unprivileged user, on one host. Worker hosts reach it only through
Pomerium, with a client certificate from the control plane's CA. This
guide sets it up, issues and revokes worker certificates, and says where
each secret file goes.

It replaces the stage-1 edge of the deploy kit and its SSH tunnels
(spec store `agent-platform-workers`, design D18). The worker daemon and
the runs are unchanged: a worker host gets an `https` control-plane URL and
its certificate instead of a tunnel (see
[Worker hosts](#worker-hosts-move-from-the-edge)).

## What runs

| Service | Image | What it does |
|---|---|---|
| `sortie` | `localhost/ortus-nova/sortie:<commit>`, built here from `sortie/` | The orchestrator. It listens only on its address on the internal network, `10.89.71.10:7680`, in plain HTTP. TLS ends at Pomerium (design D14.4): every flow URL in its workflow is Pomerium's `https` URL. |
| `acp-broker` | `localhost/ortus-nova/acp-broker:<commit>`, built here | Sortie starts one in front of each session (`environment.host_prefix`), in Sortie's container, and the workbench one per planning session, in its own. Both images carry the same broker; the health check runs it in Sortie's container. |
| `workbench` | `localhost/ortus-nova/workbench:<commit>`, built here | The plan workbench, at `http://127.0.0.1:8793` (`CP_WORKBENCH_PORT`). It shares Sortie's network namespace, so it reaches each session's broker on loopback. |
| `pomerium` | `docker.io/pomerium/pomerium`, pinned by digest | The only door for worker hosts, on `CP_PUBLIC_PORT` (8443). See [Pomerium](#pomerium). |
| `egress-gate` | `localhost/ortus-nova/control-plane:<commit>`, built here | Behind Pomerium's egress route: admits each `CONNECT` only with a live egress job token (Sortie's token introspection), logs it with the worker, job and attempt, and tunnels it through nono. |
| `acp-gateway` | `localhost/ortus-nova/acp-gateway:<commit>`, built here | Centralized ACP gateway (`7692`): runs `agy acp` under declarative control-plane routing (`acp-gateway.json`), bridges `/v1/acp/session` from Sortie's `acp-gateway-relay` or Hatchet, terminates worker `sandboxmcp` tunnels (`/v1/sandbox/tunnel` via Pomerium `/acp-tunnel/` and `/v1/sandbox/register`), enforces fail-closed MCP permissions and L7 egress allowlisting, and trips the fleet-wide quota/auth fallback breaker (`opencode`). |
| `nono` | `ghcr.io/nolabs-ai/nono`, pinned by digest | Holds the platform's model credential, and no GitHub credential. It allows only the hosts of `nono/egress-profile.json`, which are exactly the hosts of the credentials it holds (`api.anthropic.com`); every other host a job reaches is in its offer's policy, which the worker allows directly (see [Which host goes where](#which-host-goes-where)). It replaces a job's placeholder with the credential only on requests to that credential's hosts, and logs every request (`podman logs cp-nono`). A guest sees only placeholders. |
| `huly` and `huly-*` | `hardcoreeng/*`, CockroachDB, Redpanda, Elasticsearch, Silo (the MinIO fork huly-selfhost runs, as MinIO left Docker Hub) and nginx, each pinned by digest | **Deprecated / dev-only** (retired from production architecture per openspec `factory-repo-boundaries` in favor of `plan-decisions-in-git` + CNPG PostgreSQL). Local dev tracker mirror at `http://huly.cp.internal:8087` (`CP_HULY_HOST`, `CP_HULY_PORT`), published on `127.0.0.1`. |

Two networks: `ortus-cp-internal` has no route out, and every service is on
it; `ortus-cp-outside` carries the published ports and the egress of Sortie
(the forge) and nono (the model API, the one credential host). Huly's stores are on the
internal network only.

The images built here are tagged with the commit they were built from
(`make -C control-plane images`, tag `git rev-parse HEAD`, label
`org.opencontainers.image.revision`). Every other image, and every base the
images built here start from, is pinned by digest; `make -C control-plane
test` fails while one is not (see [Pin the upstream images](#pin-the-upstream-images)).

## Before you start

On the control-plane host, as the user that will run it (never root):

- podman 4.7 or later, rootless (`podman info` says `rootless: true`), and
  podman-compose 1.5 or later (`uv tool install podman-compose`), which runs
  each health check as the command it names rather than through `/bin/sh`:
  the images built here have no shell.
- This repository, with the `sortie/` submodule, to build the images
  (`git submodule update --init sortie`), and Go to build `cpctl` if you do
  not run it from the image.
- A DNS name for the control plane that worker hosts resolve, such as
  `cp.example.org`, and one for Huly that the host and people's browsers
  resolve, such as `huly.cp.example.org` (`CP_HULY_HOST`).
- Rootless podman cannot publish a port below 1024 unless
  `net.ipv4.ip_unprivileged_port_start` allows it; the default public port is
  8443.
- `loginctl enable-linger $USER`, so the containers keep running after you
  log out; `systemctl --user enable podman-restart.service` brings them back
  after a reboot.

## Set it up

```sh
make -C control-plane images                                   # tagged with this commit
control-plane/cp.sh cpctl init -public-url https://cp.example.org:8443
```

`cpctl init` makes, in `CP_HOME` (default
`~/.local/share/ortus-nova/control-plane`): the control plane's CA, Pomerium's
server certificate for the public URL's host (add more names with `-name`),
the egress CA, and every secret it can generate. It replaces nothing that
exists, except Pomerium's certificate when the names change. It lists the
secret files you still have to write.

Then write Sortie's workflow: copy `control-plane/sortie/WORKFLOW.example.md`
to `$CP_HOME/sortie/WORKFLOW.md` (`CP_SORTIE_CONFIG_DIR`) and set the public
URL in each flow, the Huly project and the repository. Its secrets stay
`$VAR` references.

Start it:

```sh
control-plane/cp.sh up        # secrets, then the project, then waits until each service is up
control-plane/cp.sh health    # each service, up or down
control-plane/cp.sh down      # stop; volumes and secrets stay
```

`cp.sh health` prints one line per service and fails when one is down:

```text
sortie       up
acp-broker   up
workbench    up
pomerium     up
egress-gate  up
nono         up
huly         up
```

Each line is that container's own health check (`podman healthcheck run`):
Sortie's `/readyz`, the workbench's `/api/auth/mode`, `pomerium health`, the
egress gate's and nono's ports, and Huly's `config.json` through its entry;
acp-broker's is `acp-broker ls` in Sortie's container.

### Huly's first start

Huly needs an account and a workspace before Sortie can log in, and
`cp.sh up` stops while `cp-huly-token` is missing. Start Huly alone with
`control-plane/cp.sh huly`, create the account and the project with
`dev/huly_project.py http://huly.cp.example.org:8087 sortie <email>
<password> ONS`, write the token it prints to
`$CP_HOME/secrets/cp-huly-token`, and run `cp.sh up`.

## Secrets

Every secret is one file in `$CP_HOME/secrets`, mode 0600. At each `cp.sh
up` they become podman secrets (`podman secret create --replace`), which the
compose project hands each container that needs one: as an environment
variable, or as a file under `/run/secrets`. No secret is a value in
`compose.yaml` or a layer of an image; `cpctl secrets` lists them and which
are missing. To change one, replace its file and run `cp.sh up` again. A
file may end in a newline; `cp.sh` drops trailing newlines from each secret.

| File (`$CP_HOME/secrets/...`) | Made by | Goes to |
|---|---|---|
| `cp-sortie-control-token` | `cpctl init` | Sortie (`SORTIE_CONTROL_TOKEN`), the workbench (`WORKBENCH_SORTIE_TOKEN`), the egress gate (file, for token introspection) |
| `cp-nono-pass` | `cpctl init` | nono (`NONO_PROXY_PASS`), the egress gate (file) |
| `cp-workbench-secret` | `cpctl init` | the workbench (`WORKBENCH_SECRET_KEY`) |
| `cp-viewer-token` | `cpctl init` | Sortie (file, the token of each session broker's viewer listener) |
| `cp-huly-secret` | `cpctl init` | every Huly service (`SERVER_SECRET`, the collaborator's `SECRET`) |
| `cp-pomerium-cert`, `cp-pomerium-key` | `cpctl init`, from the CA | Pomerium (files) |
| `cp-egress-ca-cert`, `cp-egress-ca-key` | `cpctl init` | nono (files): it intercepts TLS for the credentials' hosts with this CA. Worker hosts' machines trust its certificate; its key never leaves this host |
| `cp-github-token` | you: a token scoped to the repositories Sortie pushes to | Sortie (`SORTIE_GITHUB_TOKEN`, git and the forge API), the workbench (`WORKBENCH_GITHUB_TOKEN`). Never a job: nono holds no GitHub credential |
| `cp-anthropic-token` | you: `claude setup-token` | nono (`CP_EGRESS_ANTHROPIC`) |
| `cp-huly-token` | you: `dev/huly_project.py` prints it | Sortie (`SORTIE_HULY_TOKEN`) |
| `cp-workbench-password-hash` | you: `podman run --rm -i localhost/ortus-nova/workbench:<commit> workbench hash-password` | the workbench (`WORKBENCH_PASSWORD_HASH`) |

The CA's key, `$CP_HOME/ca/ca.key`, is not a podman secret: only `cpctl`
reads it, to issue certificates. Keep `CP_HOME` mode 0700 and back it up.

## Pomerium

`cpctl render` writes Pomerium's configuration, `$CP_HOME/pomerium/config.yaml`,
from the worker list, `$CP_HOME/workers.json`; `cp.sh apply` renders it and
restarts Pomerium onto it.

- **Only the CA's certificates.** `downstream_mtls` with the control plane's
  CA and `enforcement: reject_connection`: a connection without a client
  certificate, or with one another CA issued, is rejected in the TLS
  handshake and reaches no route.
- **One route per flow.** `control` (`/api/v1/workers/`), `stdio`,
  `bundles`, `usage` and `mcp` go to Sortie's worker API and data plane;
  `egress`, every `CONNECT`, goes to the egress gate. Each route allows only
  the fingerprints of the certificates the worker list names for that flow,
  so a worker removed from the list reaches no route.
- **The worker's identity.** On every route Pomerium sets
  `X-Sortie-Worker-Identity`, Sortie's `worker.identity_header`, to the DNS
  name in the client certificate, which is the worker's name, replacing any
  value the worker sent. A worker that sends `X-Sortie-Worker-Identity:
  taichi` with `p1`'s certificate reaches Sortie as `p1`.
- **The MCP route.** A tool call for `/mcp/jobs/{job}/attempts/{attempt}/...`
  goes to Sortie's data plane, `/api/v1/flows/mcp/jobs/{job}/attempts/{attempt}`,
  which looks the request's job token up (`agent-platform/job-tokens`) and
  forwards it only with that attempt's live `mcp` token, to the tool server
  of that attempt's own session, with the session's inner bearer in place
  of the job token. Any other token is refused before it reaches a session.

## Worker certificates

### Issue one

```sh
control-plane/cp.sh worker issue taichi
control-plane/cp.sh apply
```

The name is the worker's identity: a DNS label (lower-case letters, digits,
`-`), the certificate's only DNS name, and the `worker_id` of its daemon.
`issue` writes `$CP_HOME/workers/taichi/worker.crt`, `worker.key` and
`ca.crt`, adds the certificate's fingerprint to the worker list for every
flow (`-flows control,stdio,...` for fewer), renders Pomerium's
configuration, and prints the daemon's settings. `apply` puts it into
effect. Then:

1. Copy the three files to the worker host, for example into
   `~/.config/ortus-nova/` there, mode 0600 for the key, and delete
   `worker.key` here: the key is the one secret a worker host keeps.
2. Copy `$CP_HOME/secrets/cp-egress-ca-cert` to the worker host as the
   egress CA its machines trust (`~/.config/ortus-nova/egress-ca.crt`).
3. Set the daemon's control-plane connection (worker-daemon operator guide)
   and restart it:

   ```json
   "worker_id": "taichi",
   "control_plane": {
     "url": "https://cp.example.org:8443",
     "tls": {"cert_file": "/home/brian/.config/ortus-nova/worker.crt",
             "key_file": "/home/brian/.config/ortus-nova/worker.key",
             "ca_file": "/home/brian/.config/ortus-nova/ca.crt"}
   }
   ```

Issuing a name again gives it a new certificate and drops the old one from
every route at the next `apply`. A certificate is valid for two years;
`cp.sh worker list` shows each one's expiry.

### Revoke one

```sh
control-plane/cp.sh worker revoke taichi
```

`revoke` takes `taichi` off the worker list, deletes what `issue` left for
it in `$CP_HOME/workers`, renders Pomerium's configuration and applies it at
once. From then on Pomerium answers each of `taichi`'s requests 403 on every
route: its next check-in is rejected, and a job it holds can no longer reach
its flows, so its lease expires and Sortie retries the job elsewhere. The
certificate itself stays valid for the CA, so do not put its fingerprint
back; issue a new one if the host returns.

## Pin the upstream images

`compose.yaml` names each upstream image by tag and digest
(`name:tag@sha256:...`). After changing a tag, run on a host that reaches
the registries, with `skopeo`:

```sh
control-plane/pin-images.sh           # the digest each tag has now
make -C control-plane pins            # which images are pinned
```

and commit the result. `make -C control-plane test` fails while an
upstream image, or a base image of `images/*.Dockerfile`, has no digest, and
Dependabot proposes new digests weekly. `make -C control-plane
check-latest` fails when Pomerium or nono has a newer release.

## Worker hosts: move from the edge

The stage-1 edge (the edge and the SSH tunnels on p1) is gone. On p1 the
stage-0 kit runs this front in front of its own Sortie, as user units rather
than the whole compose project (`deploy/README.md`, "Worker hosts"):
Pomerium, the image `compose.yaml` pins, on the host's network; the egress
gate, `cp-egress`; and nono, with `nono/egress-profile.json`. Its CA, worker
list and Pomerium's configuration are `cpctl`'s, in
`$ORTUS_NOVA_HOME/control-plane` (`cpctl init -address -sortie -egress` routes
Pomerium to Sortie and the gate on loopback). The next
`deploy/deploy.sh dev` there stops and removes the edge's units
(`ortus-stage0-edge` and each `ortus-stage0-worker-tunnel@<worker>`) and
issues p1's own worker its certificate; `deploy/worker-host.sh dev add HOST` (a worker host of `deploy/environments/dev.yml`)
issues a worker host's and copies it there, and `remove NAME` revokes it.

For a worker host of a control plane run from this compose project: issue
its certificate as above, point its daemon's `control_plane.url` at
Pomerium with the three TLS files, replace its egress CA certificate with
the control plane's, and restart the daemon. Nothing else on the worker
host changes, and a remote-kind workflow names the flows by Pomerium's URL
instead of the tunnel's loopback end.

## Which host goes where

Spec store `credential-egress`, design D19. A job's hosts go three ways,
and none is the kit's to list for one repository:

| Hosts | Where they are declared | How a job reaches them |
|---|---|---|
| Direct hosts | the offer's policy (`run.egress`): the agent harness's hosts, declared once in the workflow under `environment.remote.egress` (on p1, `deploy/WORKFLOW.md`: opencode's models, npm, GitHub's downloads, Firecrawl's search), and the repository's own, in its `.sortie/egress.yaml` on its base branch, which Sortie reads | directly from the job's machine, under the worker's filter; never through the egress flow or nono |
| Credential hosts | the hosts of the credentials the workflow binds and nono holds: `nono/egress-profile.json` allows exactly these, `api.anthropic.com` today | through the egress flow, the egress gate and the shared nono, which puts the credential in place of the machine's placeholder. The worker keeps them on the egress flow even when a policy names them |
| GitHub (`github.com`, `api.github.com`) | the repository's `.sortie/forge.yaml`, within the workflow's `forge_ceiling` | through the egress flow to the nono the egress gate runs for the attempt (`environment.remote.forge_gate`, [GitHub tokens per attempt](#github-tokens-per-attempt-what-nono-can-do)). The shared nono allows neither host, and the worker keeps both off the direct path |

Refusals are recorded where they happen. A host that the offer's policy
does not allow is refused by the worker's filter, and the worker daemon
keeps the machine's refusals in `state_dir/refusals/<job>/<attempt>.json`
(the [worker daemon's operator guide](../../worker-daemon/docs/operator-guide.md),
"The machine's network"). A request through the egress flow to a host the
shared nono does not allow (a harness or repository host, or GitHub for an
attempt the gate holds no tokens for) is refused by nono, and the egress
gate's journal records the worker, the job, the attempt and the host:
`msg="egress refused" worker=taichi job=ONS-7 attempt=1 host=api.github.com:443 status=403 reason="nono refused"`.

On p1 the deploy kit runs nono on the profile in force,
`$ORTUS_NOVA_HOME/nono/egress-profile.json`, not on this file itself. A
change that drops hosts from this profile, as the move of the harness's
hosts to the offers did, narrows nono only once Sortie's state shows that
every offer carries them: its workflow check passes with `last_success_at`
at or after the workflow's install, it has polled since that install and
since it started, and no running or queued attempt was dispatched before
the install. Until then the deploy succeeds, nono keeps the union of the
profile it ran and the new one, the host's deploy state names the pending
narrowing and its reason, `deploy/deploy.sh dev --check` reports it and
exits non-zero, and a later `deploy/deploy.sh dev` of the same commit
narrows nono once the condition holds; a profile that only adds hosts is
in force at once (design D20; `deploy/README.md`, "A deploy never drains";
`deploy/nono-rollout.sh`). This compose project has no such rollout: it
runs this file as it is.

## The OpenAI-compatible LLM gateway

Spec store `control-plane-llm-gateway`. Besides its TLS-MITM path
(`-llm-hosts`, unchanged), the egress gate can serve an OpenAI-compatible
API of its own at a fixed internal endpoint:

| Path | Serves |
|---|---|
| `POST /v1/llm/chat/completions` | the OpenAI chat completions API, streamed or not |
| `POST /v1/llm/responses` | the OpenAI responses API, streamed or not |
| `GET /v1/llm/models` | the catalog of the configured logical aliases only |

A worker is pointed at `http://<egress gate>/v1/llm` (its OpenAI client
then asks for `/v1/llm/chat/completions`). Each request is admitted by
Pomerium's worker identity header and its job token, introspected by Sortie
for the `llm` or `egress` flow; without either it is refused and nothing is dialed.
The gate is configured by `-llm-gateway-config`, a JSON file of named
backends and the logical aliases that map onto them, tried in order:

```json
{
  "backends": {
    "cloud": {"base_url": "https://api.anthropic.com/v1", "transport": "nono",
              "headers": {"x-api-key": "cp-egress-placeholder"}, "timeout": "30s"},
    "taichi": {"base_url": "http://taichi:8000/v1", "transport": "direct", "allow_http": true},
    "system": {"base_url": "https://api.openai.com/v1", "transport": "nono",
               "headers": {"Authorization": "Bearer cp-egress-placeholder"}}
  },
  "aliases": {
    "build": [{"backend": "cloud", "model": "claude-sonnet-4"},
              {"backend": "taichi", "model": "qwen3-coder"}],
    "local": [{"backend": "taichi", "model": "qwen3-coder"}]
  },
  "system": {"model": "gpt-4.1"}
}
```

- A backend named `system`, with a top-level `"system": {"model": ...}`, is
  the vendor-neutral default: every alias gets it as its last ordered
  target, and it is also the alias `system`, so a harness's system model
  reaches the configured default without a worker naming an upstream model
  ID and without the gate hardcoding a provider. Without it, aliases have
  exactly the targets they declare; a harness then names one of them
  everywhere.

- A worker names an alias, never an upstream model ID: an unconfigured
  alias or a raw upstream model ID is refused `400` (`model_not_found`)
  before any backend or nono is dialed. The gate rewrites `model` to the
  serving target's upstream model ID.
- `transport: nono` (the default) dials the backend through the shared
  nono, which injects the real provider key; `cp-egress` sends only the
  `headers` the config declares, or the non-secret `Authorization: Bearer
  cp-egress-placeholder` when it declares none. `cp-egress` never holds,
  stores or logs a real external key. A `nono` backend must be `https`.
- `transport: direct` dials the backend at its own `base_url` from the gate
  itself, for a declared internal endpoint; a plain-`http` one needs
  `allow_http: true`.
- `timeout` bounds the dial until the upstream's response headers, over the
  worker's request; it defaults to 60s.
- Ordered failover: on a transport or dial error, that timeout, HTTP `5xx`
  or an upstream HTTP `429` **before any response headers reach the worker**,
  the gate tries the alias's next target; the metric
  `llm.gateway.fallback_count` counts the targets it passed. A client `4xx`
  and the gate's own quota or runaway `429` are returned as they are, never
  failed over. A target that fails three times in a row opens its circuit
  for 30 seconds, skipped until one probe succeeds; a target whose credential
  or configuration is wrong (an `auth_config_error`) opens it at once, since
  no retry fixes that.

### Outward providers: protocol, auth, capabilities and billing

A backend also declares which *outward provider* it is. The four axes are
independent, so a new provider plugs into failover, metering, runaway
protection and telemetry without a change to the router:

| Field | Declares | Values |
|---|---|---|
| `protocol` | the wire protocol its driver speaks (the default: `openai-chat`) | `openai-chat`, `openai-responses`, and the first-class, extensible kinds `anthropic-messages`, `gemini-generate` and `acp-bridge` |
| `transport` (or its synonym `auth`) | how the request reaches it, and who holds its credential (the default: `nono`) | `nono`, `direct`, and the extensible kinds `nono-oauth` and `acp-endpoint` |
| `billing_mode` | how its usage is priced (the default: `metered`) | `metered`, `local`, `subscription` |
| `capabilities` | what it can do (each field optional; omitted fields keep the driver's default) | `supports_streaming`, `supports_stream_options`, `supports_responses_api`, `supports_client_tools`, `supports_usage_reporting` |

A backend naming a `protocol` or `transport` kind no driver or transport is
registered for fails closed **at startup**, with an error naming the backend
and the kind: this release ships the `openai-chat` and `openai-responses`
drivers and the `nono` and `direct` transports, and the concrete
`anthropic-messages`, `gemini-generate`, `acp-bridge`, `nono-oauth` and
`acp-endpoint` implementations are follow-up stories that register theirs.
`cp-egress` never holds a raw API key, an OAuth refresh or subscription
token, or spawns an external CLI: a transport that needs a credential sends
the request through unmodified nono, which injects it, or to an endpoint on
the gate's own network.

```json
{
  "backends": {
    "agent": {"base_url": "https://agy-bridge.internal:8443", "protocol": "acp-bridge",
              "auth": "acp-endpoint", "billing_mode": "subscription",
              "capabilities": {"supports_client_tools": false, "supports_usage_reporting": false}}
  },
  "aliases": {"build": [{"backend": "agent", "model": "agent-model"}]}
}
```

- **Capabilities filter targets before dialing.** A request declaring
  OpenAI `tools` never reaches a target advertising
  `supports_client_tools: false` (an ACP bridge whose agent brings its own):
  the gate skips it for the alias's next compatible target, and when none is
  compatible it fails closed `400` (`unsupported_capability`) rather than
  silently dropping what the worker declared. The same holds for streaming,
  `stream_options` and the responses API.
- **Billing modes.** A `local` or `subscription` backend is billed `$0.00`
  marginal USD, but its tokens still count against the hard token/quota
  ceilings and the runaway breaker. A backend declaring
  `supports_usage_reporting: false` is metered by a conservative estimate (at
  most four bytes per token on the answer the gate saw, so never an
  under-count) and warns on every request; `egress.llm.usage.estimated`
  counts them.
- **Failure classes.** Every pre-stream failure is normalized to
  `retryable_failover` (fail over; open the circuit at the threshold),
  `auth_config_error` (fail over; open the circuit at once), `client_error`
  (the worker's own: served as it is) or `quota_or_runaway_stop` (the gate's
  `429`), and exported as `llm.gateway.failure_class`.
- Every request is attributed from the introspected grant (`job.id`,
  `attempt`, `workstream.id`), checked against the hard USD/token quotas and
  the runaway breaker **before dialing** (`429` with
  `X-Egress-Stop-Reason: quota_exceeded` or `runaway_loop` until an
  authenticated `POST /v1/budget-override`), and metered for input, output
  and cached tokens and USD cost priced at the **serving** backend's
  declared model (the target's `model`, never a name an upstream echoes
  back), streaming or not.
- Each call exports OTLP metrics and a `gen_ai.*` span tagged with
  `workstream.id`, `job.id`, `attempt`, `deploy.env`,
  `gen_ai.request.model` (the alias), `gen_ai.response.model` (the upstream
  model that served), `llm.gateway.backend`,
  `llm.gateway.provider_protocol`, `llm.gateway.auth_mode`,
  `llm.gateway.billing_mode`, `llm.gateway.failure_class` and
  `llm.gateway.fallback_count` ([telemetry](../../docs/telemetry.md)); it
  never names a backend URL or a credential.

## GitHub tokens per attempt: what nono can do

Spec store `job-scoped-github-tokens`, story `egress-replaces-forge-tokens`,
measured first, on p1, 2026-11-20, with the pinned nono 0.81.0,
and again on 2026-11-28 with 0.82.0 (`deploy/nono-version.sh`), with the
same results. The upstreams were two local HTTPS echo
servers that record each request's path and `Authorization` header:
`localhost:9443` in place of `api.github.com` (header mode, `Bearer {}`) and
`localhost:9444` in place of `github.com` (`basic_auth` mode). A test CA
signed their certificate (nono read it from `SSL_CERT_FILE`), and nono
intercepted TLS with a second test CA. curl and git went through nono with
its proxy credential, as the egress gate sends them. The tokens were the
values `TOKEN-A` (owner `ortusnova`) and `TOKEN-B` (owner `briancappello`).

| Question | Result |
|---|---|
| Can one nono hold two credentials on one host and replace each by the placeholder the request carries? | **No**, in both modes. nono loads both routes, then refuses every request on that host with 403: `ambiguous route: GET /repos/briancappello/x matched 2 credential routes: ["gh_a", "gh_b"]. Narrow endpoint rules so each request matches exactly one route.` (git: the same for `/briancappello/site.git/info/refs`). A credential route never reads the placeholder: it strips the credential header and injects its own value. |
| Is a `file://` credential read again for new connections after the file changes? | **No**. After the file was replaced (by rename, and in place), new connections still got the value read at start. |
| Does a `cmd://` credential select the owner from the request path, and see a new token at once? | **Yes**. With `credential_capture` `cache_ttl_secs: 0`, nono runs the command for every request, with `NONO_CACHE_SCOPE` set by `cache_path_regex`: `^/(?:repos/\|orgs/)?([^/]+)` gives the owner of an API path, `^/([^/]+)/` the owner of a git path. A command that prints the token of the owner the scope names gave `/repos/ortusnova/x` `Bearer TOKEN-A` and `/repos/briancappello/x` `Bearer TOKEN-B`; `git ls-remote` of `ortusnova/fleet-vm` and `briancappello/site` sent `x-access-token:TOKEN-A` and `x-access-token:TOKEN-B`, before git had sent any credential. After the token file changed, the next request got the new token. When the command fails (no owner, as for `/graphql`), nono answers 503 `credential_capture_failed` and forwards nothing. |
| Does nono honour `XDG_STATE_HOME`? | **Yes**. Its session directory (the trust bundle only) goes there, and stays after nono stops, so the gate deletes it with the attempt's directory. |

So the gate runs one nono per registered attempt, for `github.com` and
`api.github.com` only, with two `cmd://` credentials (`github_api` in header
mode, `github_git` in `basic_auth` mode). Their capture command is
`cp-egress forge-credential <attempt directory> bearer|basic`: it prints
the token of the owner that `NONO_CACHE_SCOPE` names, or the only token
when the attempt has one owner, whatever the path (`/graphql`,
`/user`). The owner comes from the request path, not from the placeholder,
which only makes the client send a credential. A refresh rewrites the token
files, and the next request uses the new token. This is option (a) of the
design's fallback (spec store `job-scoped-github-tokens`, design D6).

The gate does this only with its `-forge-*` flags: `-forge-nono` (the nono
binary), `-forge-ca-cert` and `-forge-ca-key` (the CA the shared nono
intercepts with, which every machine trusts) and `-forge-dir` (the token
files, best on a tmpfs). The deploy kit on p1 sets them
(`deploy/run-egress-gate.sh`). This compose project does not: its gate
image holds no nono, so a Sortie here must not set
`environment.remote.forge_gate`. Its jobs get no GitHub credential at all:
nono holds none and allows neither of GitHub's hosts
(`nono/egress-profile.json`), so it refuses a job's GitHub request. A registration to a
gate without the flags answers 404, and Sortie mints nothing it could
deliver.

`endpoint_rules` would also select per owner: with one route per owner whose
rules match `/repos/<owner>/**`, `/orgs/<owner>/**` and `/<owner>/**`, each
path got its owner's token, other paths passed with the placeholder, and a
route without rules took every path no other route matched. It needs the
same `cmd://` capture to see a refresh, and more routes, so it is not used.

## Check it

`make -C control-plane test` runs the unit tests: Pomerium's configuration,
the worker list and certificates, the egress gate, and the compose file's
pins and secrets. `make -C control-plane live-test` (CI runs it) starts the
whole project under rootless podman with test certificates and fake
credentials (`livetest/run.sh`), runs every scenario of
`agent-platform/control-plane` against it through Pomerium as worker hosts
`p1` and `taichi` (`livetest/*_test.go`), and stops it; `CP_LIVE_KEEP=1`
leaves it running.

## Logs

`podman logs cp-<service>`: `cp-sortie`, `cp-workbench`, `cp-pomerium`,
`cp-egress-gate` (each egress tunnel and refusal, with worker, job and
attempt), `cp-nono` (each request it allows or refuses), `cp-huly` and
`cp-huly-*`.
