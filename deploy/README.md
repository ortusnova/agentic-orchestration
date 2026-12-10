# Deploy kit

The kit that installs the agent platform per environment (spec store
`deploy-environments`): one kit and one code path, `deploy/deploy.sh dev <env>`,
with the environment's values in `deploy/environments/<env>.yml`
(`environment.schema.json` beside it, read only through the loader in
`envfile/`). An environment file says which host runs what: the control
plane (`control`) or a worker daemon (`worker`); a host is named by its
`hostname -s`, and `deploy.sh` refuses a host its file does not declare.
Everything installed is named by the environment, so two environments
coexist on one host: units `ortus-nova-<env>-<part>`, state
`~/.local/share/ortus-nova/<env>/` with the host's settings in `host.env`,
logs `~/.local/state/ortus-nova/<env>/logs/`, a worker host's files
`~/.config/ortus-nova/<env>/`, and the local-names file
`ortus-nova-<env>-workbench`. `names.sh` is the only place a name is
spelled.

`dev` is the one environment now (`environments/dev.yml`): p1 runs control
and a worker, taichi a worker. Both are still installed under the stage-0
names (`ortus-stage0-*` units, `~/.local/share/ortus-nova/stage0/` with
`stage0.env`, `~/.config/ortus-nova/`), and keep them until their
migration: `dev.yml` sets `stage0_names: true`, and the kit deploys such a
host under those names through the same code path, saying so on every run.
Read `ortus-nova-dev-<part>` below as `ortus-stage0-<part>` on them.
`deploy/deploy.sh dev --migrate-stage0` migrates them
([below](#migrating-from-the-stage-0-names)).

## Deploying (the push)

No host follows `main` by itself. A person deploys the environment from
the control host (design D3):

```sh
deploy/deploy.sh dev                   # deploy this checkout's commit to every host of dev
deploy/deploy.sh dev --commit SHA      # deploy SHA
deploy/deploy.sh dev --check           # each host's running commit and status beside the target, and a pending narrowing of nono; non-zero unless all match
deploy/deploy.sh dev --update-sortie   # also move the control host's Sortie checkout to origin/plan-bench first
deploy/deploy.sh dev --migrate-stage0  # migrate each host still under its stage-0 names first (below)
deploy/deploy.sh dev --no-start        # install every host's files and units, and start, enable and restart nothing
deploy/deploy.sh dev --start           # deploy and start every host, then check it runs (below)
```

`--no-start` (with or without `--migrate-stage0`) installs what each host
runs, units and files, and leaves every `ortus-nova-dev-*` unit disabled
and stopped: no Sortie, workbench, worker daemon, Pomerium, egress gate,
nono, logs unit or timer, and Huly as it is (not started, its project not
prepared). Each host's deploy state then says `"started": "no"`, and
`--check` reports `installed, nothing started` and fails; a narrowing of
nono that the commit brings stays pending, since no Sortie offers its
workflow yet ([A deploy never drains](#a-deploy-never-drains)), and
`--start` starts Sortie before nono. `--start` is the
push without it, which enables and starts what it installs, followed, host
by host, by the checks a start needs: Sortie answers `/readyz` and the
workbench answers on the control host, no row of an append-only table that
a migration record counted is gone, and each host's worker checks in at
the control host's Sortie. A failed check stops the push and rolls nothing
back.

`deploy.sh dev` runs on the control host only (`p1`; on another host it
refuses, naming it). It refuses a commit no branch of `origin` holds, and a
host whose SSH destination does not resolve. It deploys the control host
first, then each other host by machine id, one at a time: each host's step
is `bootstrap.sh`, run locally for the control host and over
`ssh -o BatchMode=yes <destination> bash -s` for another (the destination
is the host's `ssh` in `dev.yml`, else its name; the same SSH that
`worker-host.sh add` uses, and no other credential). The step fetches
exactly that commit from `origin` into the host's live kit and runs its
`deploy/deploy.sh dev --this-host --commit <sha>`, which installs what the
host's `runs` lists. The push stops at the first host that fails and prints
every host's outcome (succeeded, failed with its error, not deployed); the
failed host goes back to the commit it ran and runs that commit's deploy
again. The control host keeps each other host's deploy state in
`$ORTUS_NOVA_HOME/hosts/<host>/deploy-state.json`. A host that was off shows
in `--check`, and the next `deploy.sh dev` catches it up. A deploy never
drains (below).

On the control host it runs the one Sortie, under plan control,
which dispatches every repository under the `remote` kind, with the plan
workbench, acp-broker and the local Huly; the control plane's front, which
replaced the stage-1 edge and its SSH tunnels: Pomerium, the egress gate and
nono ([below](#worker-hosts-p1)); and its own worker daemon. On each worker
host it runs only a worker daemon
([below](#worker-hosts-taichi)). Where a job runs is the matcher's choice,
from what the job requires (spec store `agent-platform/one-sortie`). GitHub
is the forge. Everything is rootless: systemd user units and podman
containers.

```sh
deploy/deploy.sh dev                  # set up or update this host in dev, then (re)start the units
deploy/deploy.sh dev --rebuild-pack   # also rebuild the smolvm packs (they are rebuilt by themselves when their inputs change)
deploy/deploy.sh dev --update-sortie  # also move the Sortie checkout to origin/plan-bench (the timer does this by itself)
deploy/test-environments.sh       # check deploy.sh <env> against throwaway environments: names, coexistence, refusals, the stage-0 names
deploy/test-smolvm-version.sh     # check the smolvm version check against fake binaries
deploy/test-store-sync.sh         # check the store's fast-forward against throwaway repositories
deploy/test-push.sh               # check the push: its order, its stop at a failure, --check, the refusals, a host under its stage-0 names
deploy/test-migrate-stage0.sh     # check the migration from the stage-0 names, its refusals, its rollbacks and --finish, with and without --no-start, and --start, against Sortie's own database
deploy/test-dev-host-apply.sh     # check the dev-host apply, with no drain, and the deploy state it writes
deploy/test-logs.sh               # check the log files' install, follower and rotation, with stubs
deploy/test-unit-restart.sh       # check that nono, the egress gate, Pomerium and the worker daemon restart only when what they run changed
deploy/test-nono-rollout.sh       # check that a deploy narrows nono only once Sortie's offers carry the hosts it drops, and needs no homelab checkout, against a stubbed Sortie
deploy/test-sortie-reload.sh      # check that the pinned Sortie's state API shows a workflow reload, and not a failed one
deploy/test-worker-restart.sh     # check that a test-only change under worker-daemon/ leaves the daemon running and a code change restarts it
deploy/test-worker.sh             # check the workers' configuration and the retired Sortie
deploy/test-front.sh              # check Pomerium's and the egress gate's units on p1, with stubs
deploy/test-github-credential.sh  # check that git in a job's machine sends each owner's GitHub placeholder, through a fake proxy
deploy/test-forge-app.sh          # check that deploy.sh refuses the GitHub App's key at a mode wider than 600
deploy/test-check-forge-rules.sh  # check check-forge-rules.py against a fake GitHub API
make check-forge-rules                # report the rulesets that would bound every minted token (GitHub API, read only): recommended, not required
deploy/test-worker-host.sh        # check a worker host's certificate, its issue and its revocation
deploy/test-retire-edge.sh        # check that the stage-1 edge's units and tunnels are retired
deploy/test-merge-carry.sh        # check the carry of a worker host's Sortie's merge records into p1's
deploy/dev-host-apply.sh dev [CMD...] # apply a setup change at once (homelab: make dev-host), then run deploy.sh
deploy/test-review-gate.sh        # check the review gate, the fix runs and the operator's channel against Sortie (the sortie/ submodule, or SORTIE_SRC)
deploy/test-notify-channel.sh     # check the operator's channel, with stubs
deploy/test-preview.sh            # check the deploy, move and removal of a ui story's preview against a throwaway repository
deploy/test-supervisor.sh         # check the supervisor's token, prompt, pause and status, with stubs
deploy/supervisor.sh dev status       # the supervisor's status, budget, open questions and recent actions with their evidence
deploy/supervisor.sh dev pause [WHY]  # pause the supervisor, until resume, across restarts
deploy/supervisor.sh dev resume       # resume it; a session starts at once for what waited
deploy/worker-host.sh dev add HOST    # give a worker host its client certificate from the control plane's CA
deploy/worker-host.sh dev remove NAME # revoke it: Pomerium refuses the worker on every route
deploy/worker-host.sh dev carry HOST  # before a worker host's Sortie stops: its merge records into p1's Sortie
make -C deploy test               # live-proofs' and the workflow's tests and every test-*.sh but the live one
make -C deploy test-live          # on p1: the egress scenarios against the pinned nono
```

The kit needs smolvm 1.32.4 or later (`SMOLVM_MIN` in `smolvm-version.sh`); `deploy.sh` refuses an older one.

| Part | Where |
| --- | --- |
| Settings | `~/.local/share/ortus-nova/dev/host.env`, written on the first run |
| Sortie | unit `ortus-nova-dev-sortie`, `127.0.0.1:7680`, workflow rendered from `WORKFLOW.md`: the `remote` kind, every repository |
| Workbench | unit `ortus-nova-dev-workbench`, `http://127.0.0.1:8793`, local mode; the password is in `workbench-password`. deploy.sh declares it as `workbench.homelab.dev` (`ORTUS_NOVA_WORKBENCH_LOCAL_NAME`) in homelab's local-names directory, `~/.config/homelab/local-names.d/ortus-nova-dev-workbench` (`local-name.sh`); `sudo ./workstation-setup.sh` in homelab then serves `https://workbench.homelab.dev` |
| Huly | `http://localhost:8087`, workspace `sortie`, project `ONS`, the huly-selfhost compose project in `HULY_COMPOSE_DIR` (`~/dev/huly-selfhost`); `podman-restart.service` brings it back after a reboot. huly-selfhost gives redpanda, its queue, no restart policy, so the kit installs `huly-compose.override.yml` beside its `compose.yml` as `compose.override.yml` (excluded from that checkout's git status), which every `compose up` merges, by `deploy.sh` or by hand. The override also starts the services that read the queue after redpanda: one started while it was down never creates its topics and runs broken. `deploy.sh` starts the stack whenever any of its containers is down (with redpanda down the front end still answers while every workspace call fails), restarts a queue service that started before redpanda, and restarts nginx when it started before a service it serves, as it keeps a recreated service's old address (`huly-restart-policy.sh`) |
| Pack | `agent.smolmachine`, from `pack/`: Go, Node, Python (`python3`, `uv`), `golangci-lint`, `shellcheck`, opencode and Claude Code (`claude-agent-acp`); each worker builds its own |
| p1's worker | unit `ortus-nova-dev-worker`, `$ORTUS_NOVA_HOME/bin/worker-daemon` built from `worker-daemon/`, configured by `$ORTUS_NOVA_HOME/worker.json` (rendered by `worker-config.sh`); it dials Pomerium at `ORTUS_NOVA_CP_PUBLIC_URL` with its own client certificate (`$ORTUS_NOVA_HOME/control-plane/workers/p1`), as every worker host does, and Pomerium names it `p1` |
| Live kit | `$ORTUS_NOVA_HOME/kit`, a detached checkout at the commit the last push chose: each host's step runs from it, and the units run it. No change drains the host (see [A deploy never drains](#a-deploy-never-drains)); a failed deploy goes back to the running commit. One step runs at a time on a host (`$ORTUS_NOVA_HOME/deploy.lock`), and one push of an environment (`push.lock` on the control host). `ORTUS_NOVA_KIT_FROM_CHECKOUT=1 deploy/deploy.sh dev --this-host` runs your checkout on this host instead, to try a branch |
| Previews | unit `ortus-nova-dev-previews.timer` every minute, and one `ortus-nova-dev-preview@<identifier>` per ui story's pull request; see [Previews of ui stories](#previews-of-ui-stories) |
| Live proofs | unit `ortus-nova-dev-live-proofs.timer` every minute (`run-live-proofs.sh`, `$ORTUS_NOVA_HOME/bin/live-proofs` built from `live-proofs/`), and the live-proof nono, unit `ortus-nova-dev-nono-live-proof`; see [Live proofs](#live-proofs) |
| Spec store | `ORTUS_NOVA_STORE`; `ortus-nova-dev-store.timer` fast-forwards it to its upstream every minute (`store-sync.sh`), and leaves it alone, saying why in its journal, when that could lose work: tracked changes, local commits, a detached HEAD |
| Control plane's front | units `ortus-nova-dev-pomerium`, `ortus-nova-dev-egress-gate`, `ortus-nova-dev-nono` and `ortus-nova-dev-nono-live-proof`; see [Worker hosts](#worker-hosts-p1) |
| Supervisor | one agent session at a time beside the stories, run by Sortie on p1 with the host's opencode: prompt `supervisor.md`, installed as `$ORTUS_NOVA_HOME/sortie/supervisor.md`, token `supervisor-token`; see [The supervisor](#the-supervisor) |
| Logs | `~/.local/state/ortus-nova/dev/logs/<unit>.log` on each host, one file per `ortus-nova-dev-*` unit (`ortus-nova-dev-sortie.log`, `ortus-nova-dev-worker.log`, `ortus-nova-dev-preview@<identifier>.log`, ...), rotated daily into `<unit>.log.<UTC date>.gz` and kept 30 days; see [Logs](#logs). Evidence and agents read these files, Sortie's state and the deploy state, never `journalctl` |

## How a story runs

Sortie's tracker is the spec store itself (tracker kind `plan-store`; spec
store `plan-decisions-in-git`, design D7). At each poll it runs
`plan-graph.sh`, which fetches the store's default branch into a clone of
its own (`$ORTUS_NOVA_HOME/plan-store/store`, the upstream of
`ORTUS_NOVA_STORE`), and prints `planlib graph` with the environment's pinned
root key (`plan.root_key` in `environments/<env>.yml`). A story is a
candidate, in `Todo`, while the graph reads it approved: its approval is a
record signed with a person's hardware key, made with `planlib decide` on
their own machine. A tip that does not descend from the last one read is
refused, since a force-push could remove a withdrawal, and nothing runs until
the operator checks what changed and runs `plan-graph.sh accept <tip>`.
What Sortie writes while a story runs is kept in
`$ORTUS_NOVA_HOME/plan-store/live.json`. Huly is the mirror people read
(spec store `tracker-mirror`): Sortie writes every epic and story there,
each story's state, and each comment it posts, and takes nothing from it.
The workbench shows each story's state and the `planlib decide` command for
it. Sortie offers the story's job to the workers; the matcher
gives it to a worker whose declaration meets what the job requires (see
Repositories below), whichever host it is on. That worker creates a machine
from its pack, seeds it from the bundle Sortie serves, and runs the agent,
whose session Sortie drives over the stdio flow behind acp-broker on p1. The
worker returns the issue branch as a bundle; Sortie pushes it and opens the
pull request. When the pull request merges, Sortie moves the story to
`Done`. A homelab story released after a Sortie story merged is dispatched
by the same Sortie, like any other.

- **Review and merge.** Every story's pull request goes through the
  criteria gate, whatever its `review` value (`human`, `criteria` or
  `ui`; spec store `agent-platform/run-supervision`, design D5). The build rule
  (`build`, `claude-label` or `claude-title`) hops to the `review` rule
  (`gate: criteria`, stage label `sortie-stage:review`), a new run in a new
  agent session. The review checks each acceptance criterion with evidence,
  may add fix commits, which Sortie pushes, and never rewrites a pushed
  commit. It records its verdict on each criterion in
  `.sortie/criteria.json` (`met`, `not-met`, `live-proof` or `unsettled`,
  with evidence), which the worker returns to Sortie with the branch. Only
  when every criterion is `met` does Sortie's `auto_merge` squash the pull
  request, once CI passes, and merge completion move the story to `Done`:
  no person is involved. A criterion `not-met`, or no verdict, keeps the
  pull request open and parks the story with those criteria as the
  supervisor's question. A criterion it cannot settle, such as one that
  conflicts with a design rule, is `unsettled` and stops it `blocked`: the
  pull request stays open, and Sortie parks the story with the review's
  question, which the workbench shows. Branch protection that requires an approving review would keep
  every pull request from merging; the kit's repositories must not require
  one. Sortie merges a `review: human` story after a review only from the
  Sortie commit that lets its gate do so (`planReviewGate`); with an older
  Sortie a person still merges those. A `review: ui` story
  (`sortie-review:ui`) is merged by Sortie too, with no person involved,
  once its review and CI pass and the review on its preview
  ([below](#previews-of-ui-stories)) records its click-proofs for the head
  (sortie#42). A criterion that needs a live run its machine cannot do is
  not settled by the review but by a live-proof job, and the pull request
  merges only once that job proves it ([below](#live-proofs)).
  `test-review-gate.sh` checks all of this against
  Sortie's own loader, exit and merge code: it needs the `sortie/`
  submodule, or `SORTIE_SRC` naming a Sortie checkout. Without either it
  skips, and with `ORTUS_NOVA_TEST_NO_SKIP=1`, as in CI, it fails instead.

- **CI failures and merge conflicts.** The workflow turns on Sortie's
  `ci_failure` and `merge_conflicts` reactions (spec store
  `agent-platform/run-supervision`). A pull request whose CI fails, or that
  conflicts with its base after another merge, gets a fix run on the
  `review` rule with the workflow's fix prompt: it merges `origin/<base>`
  in, never rebases or rewrites a pushed commit, fixes the cause on the
  branch, including a CI or toolchain setting the change exposed (an old Go
  is raised to the latest stable release), and checks the criteria again.
  A later turn of the run gets only a short continuation: the earlier
  commits are in the workspace and `origin/<branch>` moves only after the
  run, so the agent does not redo the fix. Sortie pushes its commits, and `auto_merge` merges once CI passes. A pull
  request that still fails after `max_retries` fix runs (2 for CI, 1 for a
  conflict) is a stopped failure: Sortie escalates it, comments on the
  story, and runs no further fix until a new commit lands or a person
  answers it. Neither watch has a window. The CI reaction reads each pull
  request's checks from the pull request's own repository, so a `sortie` or
  `homelab` pull request on p1 gets CI fix runs as an `agentic-orchestration`
  one does; `github.project` only names the CI provider's configured
  repository.
  `test-review-gate.sh` checks the fix runs too.

- **Comments on a pull request.** On p1 `review_comments` is on: a comment
  on a ui story's pull request that no bot wrote, apart from a click-proofs
  record, or a review that requests changes on any story, starts a run on
  the review rule with the comments (at most 5 per story, a minute after the
  last comment). The kit's own comment with a preview's address
  (`<!-- workbench-preview -->`, which GitHub does not mark as a bot's
  because the kit posts it with the operator's token) starts the review on
  the preview, with its click-proofs prompt; any other comment starts a fix
  run with the fix prompt. The triage passes over a click-proofs record and
  a live-proof job's result ([below](#live-proofs)).
- **Harness.** Every story runs opencode (`anthropic/claude-opus-5-5`),
  unless its title holds `[claude]` or it has the Huly label `claude-code`;
  then its build runs Claude Code. The review always runs opencode.
  `pack/agent-acp` picks one from `SORTIE_RULE`. Both use the operator's
  Claude subscription. No other model provider is configured.
- **opencode 2.** The pack runs opencode 2.2.1 (smol-builder's base layer)
  with the Claude sign-in plugin 2.0.0-next.6. opencode 2 keeps credentials
  in its own store, so `pack/agent-acp` imports the placeholder login with
  `opencode auth import` before each start.
- **Token usage.** After each run the worker daemon runs `agent-usage` in
  the machine (`usage_commands` in `worker.json`, `worker-config.sh`). It
  prints the totals the opencode plugin `pack/sortie-usage.js` keeps for
  the run `agent-acp` started, over every session of that opencode
  (subagents' too), so Sortie records the run's tokens. A Claude Code run
  records none yet: `agent-usage` fails, and the daemon reports the run
  unmeasured, never as a zero spend.
- **No permission prompts.** The VM is the sandbox, so neither harness asks
  before acting: opencode's `permissions` allow everything except `webfetch`
  (`pack/opencode.json`), and Claude Code runs with `bypassPermissions`
  (`pack/claude-settings.json`). Sortie refuses consent on unattended runs,
  so a prompt would hold the run until acp-broker's 10-minute timeout.
- **Web search.** opencode's `websearch` uses Firecrawl's keyless MCP
  (`websearch.provider` in `pack/opencode.json`), so `WORKFLOW.md` declares
  `mcp.firecrawl.dev` among the harness's hosts (`environment.remote.egress`),
  which every job's machine reaches directly, and no credential is bound. With no provider set,
  opencode asks the user to pick one on the first search, and Sortie
  refuses that prompt.
- **What the agent reads.** The VM has no copy of the spec store and no
  network beyond the workflow's hosts, so the prompt carries everything:
  the story's Huly description holds its notes, its acceptance criteria,
  and the text and scenarios of each requirement it covers. When a person
  releases a parked story, the first turn of the next run also holds the
  agent's stop statement and every comment posted since the park.
- **Session start.** `agent.read_timeout_ms` is 60 s: a fresh VM's agent
  can take over 15 s to answer at session start, past Sortie's 5 s
  default. Turns are bounded by `stall_timeout_ms` and `turn_timeout_ms`.
- **Parallel agents.** A worker's run slots follow its host: as many of
  the smallest job (4 CPUs, 8 GiB) as its CPUs and memory hold above the
  reserve (2 CPUs, 8 GiB), at least one, which the worker daemon reads at
  each check-in (p1 5, taichi 7 in 2026-11). `ORTUS_NOVA_WORKER_SLOTS` in a
  host's `host.env` sets them instead. A slot only lets a job be offered:
  Sortie places a job only on a worker with a free slot and the CPU, memory
  and disk the job requires free now, and free memory is the host's
  `MemAvailable`, so what a model server or a sandbox on the host takes is
  not offered. Sortie's own cap, `agent.max_concurrent_agents`, is only a
  ceiling above every worker's slots together: 16 unless
  `ORTUS_NOVA_SORTIE_MAX_AGENTS` in p1's `host.env` says otherwise
  (`worker-config.sh`, `sortie_agent_cap`). All agents share one Claude
  subscription and its rate limits.
- **Repositories.** A story runs in the repository its plan node names
  (its label `sortie-repository:<name>`), else in
  `sortie`, the default. The workflow lists three, all dispatched by p1's
  Sortie; no other Sortie polls the project. Each names what its job
  requires, never a host:

  | Name | Settings | Default | Image | Requires |
  | --- | --- | --- | --- | --- |
  | `sortie` | `ORTUS_NOVA_REPO_*` | yes | `agent.smolmachine` | 4 CPUs, 8 GiB, 20 GiB of disk |
  | `agentic-orchestration` | `ORTUS_NOVA_AO_REPO_*` | no | `agent.smolmachine` | 4 CPUs, 8 GiB, 20 GiB of disk |
  | `homelab` | `ORTUS_NOVA_HOMELAB_REPO_*` | no | `homelab.smolmachine` | `nested`, 8 CPUs, 20 GiB, 60 GiB of disk |

  Only a worker host whose host offers nested virtualization declares
  `nested` (`worker-config.sh`, `host_nested`): taichi. p1's worker never
  does. So any worker may take a sortie or agentic-orchestration story,
  and only taichi a homelab one, or a live proof of the `nested` profile
  ("Live proofs"). A story naming a repository the workflow does not list
  is never dispatched; the mirror reports it. A `host.env` written before these settings
  existed keeps working: `deploy.sh` fills in each missing one with its
  default. To change one, set it in `host.env` and run `deploy.sh` again.

## Previews of ui stories

A `review: ui` story changes an interface: the operator approves it as a
design prototype before the story is written, its acceptance criteria name
that prototype, and after that no person approves or merges it (spec store
`agent-platform/run-supervision`, "A UI is approved as a prototype, and the
built story merges after its review"). Sortie merges its pull request once
its review and CI pass and the pull request records the click-proofs on its
preview for its head, a comment line `sortie:click-proofs passed <head sha>`
(sortie#42). Every minute `ortus-nova-dev-previews.timer` runs
`run-previews.sh`, one pass of `workbench preview-sync` against Sortie and
GitHub (`ORTUS_NOVA_AO_REPO_PROJECT`):

- A ui story whose run is over, that waits in `In Review` (its review
  passed), and whose pull request (`sortie/<identifier>`) passes CI on its
  head gets a preview: `preview.sh up` checks that head out in
  `$ORTUS_NOVA_HOME/previews/<identifier>/src`, builds its workbench, copies
  the live registry into its own home, and starts
  `ortus-nova-dev-preview@<identifier>`: `run-workbench.sh <identifier>`,
  the branch's workbench with `WORKBENCH_SYNC=0`, against the live store
  and Sortie, on `127.0.0.1:<port>` from `ORTUS_NOVA_PREVIEW_FIRST_PORT` (8800)
  up. Once the preview answers at its address through the control plane's
  front (below), the pull request gets a comment with the address and the
  commit, and the live workbench shows the address on the story, from
  `$ORTUS_NOVA_HOME/previews.json`. A preview that does not answer there gets
  no comment and is deployed again on every pass until it does: it is never
  left to a person.
- That comment starts the review on the preview (`review_comments`, with
  the workflow's click-proofs prompt): a run on the review rule that clicks
  every action the story's criteria name on the preview and, when they
  pass, comments the click-proofs record for the head on the pull request
  through GitHub's API. Sortie then merges it. Until then the workbench
  shows the story as waiting for click-proofs, and once the record names the
  head, as merging.
- The preview follows the branch: a fix run's new head is deployed once its
  run is over and CI passes on it, and gets its own comment and review; a
  record for an earlier commit does not count. Until then the last one stays
  up.
- When the pull request closes, merged or not, `preview.sh down` stops and
  removes it. A merge makes the story Done, and the change deploys as any
  workbench merge does.

The address the kit comments, and the review opens, is a name under
Pomerium's public URL, on plain http:
`http://<identifier>.preview.<host of ORTUS_NOVA_CP_PUBLIC_URL>/`
(`https://p1.example.org:8443` gives
`http://ons-93.preview.p1.example.org/`). It is never
`http://127.0.0.1:<port>/`, which is p1's loopback and nothing on a job's
machine, with or without `ORTUS_NOVA_WORKBENCH_URL`. No DNS name is needed:
the review runs in a job's machine on any worker (p1's or taichi's), and
its route is the one its egress already takes
([Worker hosts (p1)](#worker-hosts-p1), "Previews"):

1. The machine's browser, with the machine's proxy settings (`HTTP_PROXY`,
   the worker's egress forwarder), asks for the address.
2. The forwarder sends it as a `CONNECT <name>:80` on the egress flow, with
   the job's token and its identifier (`X-Sortie-Job`), through Pomerium
   with the worker's certificate.
3. The egress gate admits it by the job's live token, never sends it to
   nono, and serves it from the preview's port on p1's loopback, by the
   `NAME PORT` lines of `$ORTUS_NOVA_HOME/previews/front-routes`, which
   `preview.sh` writes. The preview sees its own name as the host, so its
   pages and API calls work under it.

The preview's port is never opened on p1's network. The gate gives a
review job's requests the previews' review key
(`$ORTUS_NOVA_HOME/preview-review-key`, which `deploy.sh` makes) and its job,
and the preview (`WORKBENCH_REVIEW_KEY_FILE`, taken only with
`WORKBENCH_SYNC=0`) signs it in as `Review of <job>` with both roles, so
it can click every action with no login. `preview-sync` checks a preview
on the same route before it comments: TLS to Pomerium with p1's own
worker's certificate (`$ORTUS_NOVA_HOME/control-plane/workers/p1`), a
`CONNECT` with Sortie's control token, which the gate admits for a
preview's name only and gives no review key, and `GET /` and
`GET /api/auth/mode` inside, which must answer 200. The review-on-preview
prompt says that an address which does not answer is a platform fault: the
review stops `blocked` with the address and the error, and never asks a
person to redeploy the preview.

People get a name too, beside the live workbench's TLS name,
`ORTUS_NOVA_WORKBENCH_URL` in `host.env`, when it is set:
`https://workbench.example.net` gives
`https://workbench-ons-93.example.net/`, so a wildcard certificate for the
live name's domain covers it; the comment names it after the address. The
kit does not serve TLS itself: each change rewrites
`$ORTUS_NOVA_HOME/previews/routes`, one `HOST PORT` line per preview with such
a name, for the proxy in front of the live workbench, and runs
`ORTUS_NOVA_PREVIEW_ROUTES_HOOK` (for example, that proxy's reload). Without
`ORTUS_NOVA_WORKBENCH_URL`, as on p1, a preview has no name for people, and
its address is still the one under Pomerium's.

A preview runs the branch's code on this host with the kit's Sortie and
GitHub tokens; `WORKBENCH_SYNC=0` keeps the workbench from writing to the
tracker, and the branch has passed its criteria review and CI first.

## The supervisor

Sortie runs one supervisor agent session at a time for what its rules
cannot settle (spec store `agent-platform/run-supervision`, design D9): a
parked story whose pull request already merged, a question whose premise
the forge contradicts, a pull request nobody moves, a failure in no fault
class. The workflow's `supervisor` section starts it on a park, on a
stopped failure in no class, on a pull request reaction with no progress
for an hour, on a free slot with nothing to dispatch while stories are
held, and on a sweep every 30 minutes. It runs on p1, in a slot of its own,
never one of a story's, with the host's opencode (the stories' model and
the Anthropic sign-in plugin, from `supervisor-opencode.json`) and `gh`, within 96
sessions and 3,000,000 tokens a UTC day. A look costs little: a sweep
starts no session while everything waits on a run, a check or a person; a
session that only checks status (a sweep, a free slot, a stalled reaction)
runs on `supervisor.status_model`, Haiku, and only a park or a failure
runs on the stories' model; the prompt tells it to read the digest
Sortie gives it, never the whole state API; and its opencode reads none of
the operator's own configuration (`OPENCODE_CONFIG_DIR`, `run-sortie.sh`)
and has one tool, the shell.

- **Its prompt** is `supervisor.md`. `deploy.sh` installs it beside the
  rendered workflow, and Sortie reads it at each session's start, so a
  merged change to it reaches the next session once the deploy has run
  `deploy.sh`. It states the rules: check the forge before believing a
  claim; merge only what passed its review and CI and whose live criteria
  are proven, and never a story with an after-deploy live criterion, whose
  pull request stays open (design D19); never rewrite a pushed commit or edit a started story; never
  merge a UI story before the operator approves it; ask a person for
  credentials, keys, approvals and decisions, one question per decision;
  record evidence with every action.
- **Its token** is `supervisor-token`, which `deploy.sh` mints once.
  Sortie accepts it only on the supervisor's routes (answer, release,
  grant sessions, record a merge, start a fix run, draft, merge,
  file an issue, request a live proof, hold, ask a person); every other control
  route answers it `403`, and a request without `evidence` is refused.
- **What it did.** `deploy/supervisor.sh dev status` prints its status,
  its budget, its running or last session, the questions it raised that
  are still open, and its 50 newest actions, each with its result, pull
  request, merge commit and evidence. They come from Sortie's state
  (`curl -s http://127.0.0.1:7680/api/v1/state`: `supervisor`,
  `supervisor_actions`, and `platform_faults` of class
  `supervisor_question`). Each session's start and end, with its trigger,
  outcome and tokens, is in `~/.local/state/ortus-nova/dev/logs/ortus-nova-dev-sortie.log`
  (`supervisor session started`, `supervisor session ended`).
- **Its questions.** For a credential, a key, an approval, a decision, or
  an action it cannot check, it raises a question naming the action, where
  to take it, the stories it holds and what it checked. The stories stay
  out of dispatch until you take the action and mark it done:
  `POST /api/v1/platform-faults/<id>/action-done` with the control token,
  after which Sortie checks it again and releases them.
- **Pause it.** `deploy/supervisor.sh dev pause [why]` stops its running
  session and starts no new one; the triggers wait. `deploy/supervisor.sh
  resume` starts a session at once for what waited. Sortie forgets a pause
  when it restarts, as on a deploy that changes what it runs, so the kit records yours in
  `$ORTUS_NOVA_HOME/supervisor.paused` and the Sortie unit pauses it again after
  each start, until you resume it. Pausing dispatch does not pause the
  supervisor, and pausing the supervisor does not pause dispatch.

## Live proofs

Some acceptance criteria need a live run that the story's own machine
cannot do: a host its egress refuses, a sandbox, another repository (spec
store `agent-platform/run-supervision`, "A live criterion a story's machine
cannot run becomes a live-proof job"). For example, homelab's full vm chain
needs Let's Encrypt staging, which a story's own job does not reach. The
review records such a criterion `live-proof` in `.sortie/criteria.json`
and names it after `live proof needed:`; Sortie then does not merge the
pull request and comments the criterion on the story. The supervisor
requests a live proof, and merges the pull request
(`POST /api/v1/<identifier>/merge`) once it is proven at its head:
`POST /api/v1/<identifier>/live-proof`, with the criterion and why the
machine could not run it as its `evidence`. Every minute
`ortus-nova-dev-live-proofs.timer` runs `run-live-proofs.sh`, one pass of
`live-proofs sync` (`live-proofs/`) against Sortie and GitHub:

- **The request.** Each new `live_proof` action in Sortie's
  `supervisor_actions` opens a live proof of its pull request. From then
  on, the head gets the commit status `live-proof`, pending until the
  criterion is proven. Sortie's `auto_merge` requires CI, and Sortie reads
  CI as every status and check run of the head, so the pull request is not
  merged.
- **The job.** The pass asks Sortie for a fix run of the story
  (`POST /api/v1/<identifier>/fix`, with the control token). The message
  opens with `<!-- live-proof -->` (after the header Sortie puts before a
  fix request, which the fix prompt passes over) and holds the pull request, the branch
  and the criterion. While the story's own run still goes, Sortie refuses
  the fix run, and the pass asks again a minute later. The fix run runs on
  the story's branch, in the story's repository, on a worker whose profile
  allows it: a homelab job only on a worker that declares `nested`, which is
  taichi. A request that names a job profile (below) runs with that
  profile's pack and requirements instead. The workflow's fix prompt runs it as a live proof. It follows the
  repository's `AGENTS.md`: for homelab, `sandbox create --wait`, the
  cheapest proof that runs the changed code, and an open issue for every
  failure whose cause is unknown. It pushes its fixes as new commits, never
  rewriting one.
- **A parked story.** Sortie refuses a fix run of a parked story, so it
  starts the job itself when the supervisor requests the live proof of a
  parked story: it finds the open pull request of the story's branch in
  the repository the story routes to, runs the job on its head with the
  same marker, and keeps the park. The pass then asks for no fix run; it
  takes the job as started at the request. A parked story with no open
  pull request on its branch gets `409 no_pull_request` and no job. The
  supervisor then decides on the result: merge (Sortie's merge finds a
  parked story's pull request the same way), answer, or ask a person.
- **The egress.** While the job runs, its identifier is in
  `$ORTUS_NOVA_HOME/live-proofs/active`, and the egress gate sends its CONNECTs to the
  live-proof nono (`ortus-nova-dev-nono-live-proof`, `run-nono.sh live-proof`,
  on `ORTUS_NOVA_NONO_LIVE_PROOF_PORT`, default 7691). That nono runs nono's
  profile in force, with its credentials, plus only the hosts in `egress-live-proof.json`
  (`live-proofs profile` renders it into
  `$ORTUS_NOVA_HOME/egress-profile-live-proof.json`). Add a host a live chain
  needs to that file, not to `control-plane/nono/egress-profile.json`. The
  egress gate's journal records each live-proof tunnel with `profile=live-proof`.
- **The result.** The job comments its result on the pull request through
  GitHub's API, with `SORTIE_GITHUB_TOKEN_<OWNER>`, the placeholder of
  the job's own token for its repository's owner, which needs `issues:
  write` or `pull_requests: write` on that repository in its
  `.sortie/forge.yaml`. The comment's first line is
  `<!-- live-proof-result -->`, followed by `Result: proven` or
  `Result: unproven`, `Commit: <sha>`, the criterion, with a proven result
  the line `sortie:live-proof proven <sha>`, and the step table. Sortie's
  supervisor merge reads that line: it refuses to merge a story whose
  review left a criterion to a live proof until the line names the head
  (`409 live_proof_unproven`).
  The pass reads only the kit's own account's comments written since the
  request, and the newest sets the status:
  - proven at the head: `success`, and the supervisor merges once CI passes
    (Sortie checks the `sortie:live-proof proven` line itself);
  - unproven: `failure`;
  - proven at an older commit: `pending` again, until the supervisor
    requests a new proof.

  A job with no result after 12 hours loses the live-proof egress.
  The review comment triage passes over the result comment.
- **The end.** When the pull request closes, the live proof ends. A new
  request replaces the old one and starts a new job.

The supervisor of record may also run a live proof by hand in a taichi
sandbox (design D9) and post the same comment with the kit's account. A
result posted before the job starts settles the proof, and the pass starts
no job. `live-proofs` keeps its record in
`$ORTUS_NOVA_HOME/live-proofs/record.json`.
`go test ./...` in `live-proofs/` checks the request, the job, the comment
and the status against a fake Sortie and a fake GitHub, and that a request
naming the `nested` profile starts its job with it and is never placed on
p1's worker. `test-review-gate.sh` checks the job's prompt, its placement on
taichi by Sortie's matcher, a nested proof's too and never on p1, and
Sortie's merge gate on the status, with Sortie's GitHub adapter against a
fake forge. `control-plane/internal/egress` checks the live-proof egress.

### The nested profile

A live criterion that needs nested KVM, smolvm or a machine started inside
the job's machine, such as one of a worker-daemon or smol-builder story,
cannot run on the story's own machine, nor in the stage-0 pack on p1 (spec
store `agent-platform/supervisor-autonomy`, "A live proof that needs nested
KVM, smolvm or the host runs in-band"; design D6). Its live proof names the
job profile `nested`:

- **The profile.** `WORKFLOW.md` declares it in
  `environment.remote.profiles`: the image `live-proof.smolmachine`, and
  `nested`, 4 CPUs, 12 GiB and 40 GiB of disk. The supervisor names it in
  its request (`POST /api/v1/<identifier>/live-proof` with
  `"profile": "nested"`); Sortie refuses a profile the workflow does not
  declare (`409 unknown_profile`) and serves the request's `profile` in
  `supervisor_actions`. The pass starts the job with it
  (`POST /api/v1/<identifier>/fix` with `profile`), and its message names it
  (`Profile: nested`); for a parked story Sortie starts the job with it
  itself. Sortie runs the job, and each retry of it, in the profile's image,
  offers it only to a worker that declares `nested`, and still seeds it from
  and pushes it to the story's own repository (Sortie's
  `environment.remote.profiles`, ortusnova/sortie). Only taichi's worker
  declares `nested`: `deploy.sh` sets it on a worker host whose host offers
  nested virtualization (`/dev/kvm`, and the `nested` parameter of
  `kvm_intel` or `kvm_amd`), never on p1. So a nested proof never runs on
  p1's worker; while taichi is gone it waits.
- **The pack.** `live-proof-pack/`, built by `live-proof-pack.sh` as the
  homelab pack is (`staged-pack.sh`): staged with the harness, named
  `$ORTUS_NOVA_HOME/packs/live-proof-<hash>.smolmachine` by a hash of its
  inputs, smol-builder and the host's smolvm, built again only when one
  changes, with smol-builder's report in
  `$ORTUS_NOVA_HOME/live-proof-pack-report.json`, and the pack it replaced
  deleted while no job runs. It holds Go 1.27.3 (smol-builder's go layer),
  Node and the agent harness, smolvm 1.33.0 (the release tarball, checked
  by its SHA-256, in `/opt/smolvm`), and pasta (`passt`
  0.0~git20250503.587980c-2+deb13u1) and dnsmasq (`dnsmasq-base`
  2.91-1+deb13u2) from Debian at those versions. Its build runs
  `check-tools.sh`, which fails unless every tool is at its pin; a job runs
  it again as `/opt/live-proof/check-tools.sh` to record the versions. The
  job runs as root, with the egress CA, as a stage-0 job does. To move a
  pin, change it in `live-proof-pack/Dockerfile`; `test-live-proof-pack.sh`
  checks that each tool is pinned, Go at the go layer's pin and smolvm at or
  above the kit's minimum.
- **The measurement.** Whether smolvm nests in a job machine the worker
  daemon made is measured on taichi with
  `/opt/live-proof/nested-probe.sh <allowed host> <denied host>` in a job of
  the profile: it prints smolvm's version, `/dev/kvm`, the CPU's
  virtualization flag, the command that starts a machine inside the job's
  machine (smolvm's bare VM, no image pull) whose egress policy declares the
  allowed host alone, its output, and `nested boot: booted|failed`,
  `nested allowed: reached|refused`, `nested denied: reached|refused`. It
  nests when the machine boots, reaches the allowed host and is refused the
  denied one. The allowed host must be one the job's own egress reaches,
  such as `api.github.com`. The result, with the version, the commands and
  their output, goes on the pull request that added the profile (ONS-134).
  When it does not nest, the profile stays, and the host proof runner
  takes these proofs (design D6).

## A deploy never drains

A deploy applies the kit's change at once (spec store
`agent-platform/run-supervision`, "A Sortie restart interrupts no run, and a
deploy never drains"): it pauses no dispatch and waits for no run. Sortie,
on start, re-adopts each run whose lease a worker still holds and
follows it to its end, its handoff, review and merge included; a run whose
worker stopped meanwhile loses its lease and is retried, as for any lost
lease. On a busy p1 running 2 stories with 9 waiting, a kit merge applies
within the minute, the 2 go on, and the 9 are dispatched as slots free.

`deploy.sh` restarts each unit only when what it runs changed, when it is
not running, or when it runs with no record of what it runs, as a unit an
earlier kit left running on its own configuration (ONS-123)
(`unit-restart.sh`; the digest each started with is in
`$ORTUS_NOVA_HOME/started/`, written once the unit runs after its restart),
so a second `deploy.sh dev` of the same commit restarts nothing. Sortie
restarts for the `sortie` binary the deploy built, `run-sortie.sh` and
what it sources or runs (`names.sh`, `notify-channel.sh`,
`anthropic-token.py`, `supervisor.sh`, `dev/huly_project.py`), the
rendered `WORKFLOW.md` and `supervisor.md` beside it,
`supervisor-opencode.json`, `host.env`, `environment.env`, the recorded
`PATH`, the tokens and keys it reads (`github-token`, `sortie-token`,
`supervisor-token`, `notify-tokens/`, `notify-credential`, the GitHub App's
key) or its unit. The Claude token is none of these: Sortie reads it again
at each launch. The workbench restarts for its backend (`workbench/src`,
`pyproject.toml`, `uv.lock`), its built frontend (`frontend/dist`) and
prompts, the planning sessions' agent configuration, `run-workbench.sh`,
`host.env`, `environment.env`, the recorded `PATH`, `plan-repositories`,
`sorties/`, its tokens and secrets or its unit.
nono, the egress gate, Pomerium and the worker daemon carry the runs (their
egress, their stream, their machines), so a kit change that leaves them as
they are cuts no run's egress, stream or machine: nono for its binary, scripts, profile, egress CA, pass,
`host.env` or unit (the live-proof nono also for `egress-live-proof.json`
and `live-proofs/`); the egress gate for its source and `control-plane/go.mod`,
its script, `host.env`, the control token, nono's pass, the previews'
review key or unit;
Pomerium for its image, its configuration (a new worker list), its
certificate, its script or unit; the worker daemon for its binary,
`worker.json` or unit (`worker-build.sh` builds it with `-trimpath
-buildvcs=false`, so the same code builds the same bytes and a test or
a document under `worker-daemon/` restarts nothing; a daemon an earlier
kit started from the source being built keeps running, and its record
moves to the binary). A change to nono's or the edge's ends the jobs
that unit carries, and Sortie retries them. A restart of the worker
daemon ends none: the unit stops the daemon only (`KillMode=process`),
which leaves its jobs' machines running, and its next start adopts them
and Sortie keeps their runs (worker-daemon's operator guide, "A restart
of the daemon ends no job either"). A credential `gh auth token` gives nono
changes none of these: `systemctl --user restart ortus-nova-dev-nono` picks
it up.

**A deploy narrows nono only after the offers carry the hosts it drops**
(spec store `credential-egress`, design D20; `nono-rollout.sh`). A job's
offer is made when it is dispatched, from the workflow Sortie had loaded
then, and the job keeps it to its end, across Sortie's restarts. A host
that leaves nono's profile for the offer's policy, as the harness's hosts
did, is reached directly only by a job whose offer has it: ONS-122,
dispatched 4 s before Sortie loaded the workflow that offered the harness's
hosts, reached them through nono only, which was already cut. So nono runs
the profile in force, `$ORTUS_NOVA_HOME/nono/egress-profile.json`, never
the kit's `control-plane/nono/egress-profile.json` itself:

1. `deploy.sh` installs Sortie's rendered workflow and records when its
   content last changed (`$ORTUS_NOVA_HOME/nono/workflow-installed`).
2. A kit profile that only adds hosts, or changes none, goes in force at
   once, as does an earlier commit's wider one.
3. One that removes hosts waits in `nono/egress-profile.next.json`: the
   profile in force is the union of the one nono runs (and of the profile
   of the commit the host ran before, which an earlier kit ran from its
   checkout) and the kit's, and the narrowing is pending.
4. After Sortie restarts, when what it runs changed (the workflow among
   it; `--start` starts it before nono), or else after it reloaded the
   workflow by itself, the step reads
   Sortie's state API, waiting at most 30 s for its next poll and never
   for a run, and narrows nono only when `health.workflow` passes with
   `last_success_at` at or after the workflow's install (a failed reload
   leaves it, `test-sortie-reload.sh`), Sortie has polled since that
   install and since its `started_at` (it re-adopts the runs it restored
   before its first poll), and no running or queued attempt was
   dispatched before the install. Then the kit's profile goes in force,
   and both nonos restart onto it.
5. Otherwise the deploy succeeds and nono keeps the union. The host's
   deploy state names the pending narrowing and its reason
   (`pending_narrowing`, from `$ORTUS_NOVA_HOME/nono/pending`), the push's
   outcome says it, and `deploy.sh dev --check` reports it and exits
   non-zero:

   ```
   p1: nono's narrowing to the kit's profile is pending, and nono keeps *.githubusercontent.com ... registry.npmjs.org: ONS-122, dispatched 2026-11-05T09:59:56Z, runs with an offer from before the workflow installed at 2026-11-05T10:00:00.1Z (deploy/deploy.sh dev again narrows nono once it holds)
   ```

   A later `deploy.sh dev` of the same commit narrows nono once the
   condition holds; a second one then restarts no nono. `--no-start`
   leaves the narrowing pending, and its reason says so.

`test-nono-rollout.sh` runs the control host's step against a stubbed
Sortie for each case: a job dispatched 4 s before the install, beside one
dispatched after it; a failed reload; a Sortie that has not polled; a
queued attempt; nothing running; `--no-start`, then `--start`; and an
earlier commit. It also checks that a second deploy of the same commit
restarts neither Sortie nor the workbench, that a changed workflow or
Sortie binary restarts Sortie, and that a changed workbench build restarts
the workbench.

- **Deploys.** `deploy.sh dev` on the control host deploys every host at
  once, whatever runs; its output shows each host's step and outcome.
- **Host setup changes**, such as a smolvm bump. Run
  `deploy/dev-host-apply.sh` on the host instead of applying the change
  by hand: it runs the apply, then `deploy.sh` so that the pack and Sortie
  follow the new smolvm. On a worker host with homelab (taichi) the apply is
  homelab's `make dev-host` in `ORTUS_NOVA_HOMELAB_SRC`; elsewhere, name it:
  `deploy/dev-host-apply.sh <command>`. It holds deploy.sh's lock
  throughout, so no deploy runs in between.

### Each host's deploy state

Each host's step and `dev-host-apply.sh` write the host's deploy state to
`$ORTUS_NOVA_HOME/deploy-state.json` (`deploy-state.sh`, design D7), the file
Sortie's `internal/deploystate` reads: `status`, `commit` (the kit's commit
that runs), `main` (the newest `origin/main` seen), `behind_since` (when
`commit` first fell behind `main`, `null` while it is `main`), `error`,
`repositories` and `updated_at`.

`repositories` lists every repository the host deploys (design D13), keyed
by `owner/repo`, each `{"branch", "commit"}`:

```json
"repositories": {
  "ortusnova/agentic-orchestration": {"branch": "main", "commit": "<the kit's commit that runs>"},
  "ortusnova/sortie": {"branch": "plan-bench", "commit": "<the commit of the Sortie that runs>"}
}
```

- `ortusnova/agentic-orchestration` is `commit`, on `main`, on every host.
- `ortusnova/sortie` is listed only on a host that builds and runs a Sortie
  (the control profile, p1): the commit of the Sortie checkout
  (`ORTUS_NOVA_SORTIE_SRC`) that `deploy.sh` built, recorded in
  `$ORTUS_NOVA_HOME/sortie.commit` once that Sortie restarted; never
  `origin/plan-bench`. A failed Sortie build or update leaves it at the
  commit still running. Before `deploy.sh` first records it, it is the
  checkout's commit. A worker host (taichi) runs no Sortie and lists only the
  kit, whatever Sortie checkout its `host.env` still names; its
  `deploy.sh` drops the record a retired Sortie left.

Sortie does not read `repositories`; p1's copy of each worker host's file
keeps it.

- `deploying` while a deploy or an apply runs.
- `succeeded`, Sortie's word for applied, only once the new commit runs and
  every unit whose configuration changed has restarted and runs: a restart
  that began and did not end with the unit running
  (`$ORTUS_NOVA_HOME/started/<unit>.sum` still says `restarting`) fails the
  deploy, the egress gate's included (ONS-123).
- `failed`, with its error: what failed, at which commit, and the last
  error line of `deploy.sh`. The host runs the previous commit, so the
  state is behind `main` until another merge applies.

Sortie's health check reads p1's file (`health.deploy_state` in
`WORKFLOW.md`) and holds dispatch, as a question for a person, while the
last deploy failed, while p1 has been behind `main` for 30 minutes, or once
the file is an hour old. The push keeps each other host's file in
`$ORTUS_NOVA_HOME/hosts/<name>/deploy-state.json` on the control host, read
over the host's SSH destination when its step ends (from its stage-0 home
while it has its stage-0 names). Nothing reads the copies since
merge-and-prove was removed (design D19): a story whose only unmet
criteria are after-deploy live criteria (the review records them
`live-proof` with the reason `after-deploy`) is not merged, and its pull
request stays open (`supervisor.md`, rule 2).

`test-push.sh` and `test-dev-host-apply.sh` check what each deploy writes
(applied, failed, behind, a unit whose configuration changed, the apply)
and the control host's copies; `test-review-gate.sh` checks the files with
Sortie's own `deploystate`, and `WORKFLOW.md`'s deploy state with Sortie's
loader.

## Migrating from the stage-0 names

A host installed under the stage-0 names (`ortus-stage0-*` units,
`~/.local/share/ortus-nova/stage0/`) moves to its environment's names in
one push (design D7), from the operator's checkout on the control host,
never from the live kit, which the migration moves:

```sh
deploy/migrate-stage0.sh dev --check   # on each host first: the checks alone, nothing changes
deploy/deploy.sh dev --migrate-stage0  # on the control host: migrate and install it, then each worker host
deploy/deploy.sh dev --migrate-stage0 --no-start  # the same, starting nothing; deploy.sh dev --start later
```

Each host still under its stage-0 names is migrated in its step of the
push, the control host first: its `bootstrap.sh` runs the target commit's
`migrate-stage0.sh` from a copy outside the home, and a host already under
its environment's names is deployed as usual. On each host it:

1. **Checks, and changes nothing if one fails**, naming every reason: the
   host is declared in `dev.yml` with the `runs` its `STAGE0_PROFILE` had;
   none of the environment's home, logs, worker host files, local-names
   file or units exists; on the control host, each setting that moved to
   the environment file (ports, tracker, local name) has the file's value
   in `stage0.env`; the worker daemon records no job
   (`$ORTUS_NOVA_HOME/worker/jobs/`, named); and no deploy of the host runs.
   Pause dispatch and let the jobs end first.
2. **Stops** every `ortus-stage0-*` unit and disables it, the deploy timer
   with them, under the stage-0 lock.
3. **Moves**, with `mv`, never a copy: the state directory to
   `~/.local/share/ortus-nova/dev/`, the logs to
   `~/.local/state/ortus-nova/dev/logs/`, the worker host's files to
   `~/.config/ortus-nova/dev/`, the local-names file to
   `ortus-nova-dev-workbench`, the pack to `agent.smolmachine`, and the
   stage-0 unit files into the record. `stage0.env` becomes `host.env`
   (`ORTUS_NOVA_*`, without `PROFILE`, `WORKER_NAME` and the settings the
   environment file holds). Every path under the old home is rewritten in
   each SQLite database (Sortie's), in one transaction after a backup beside
   it (`.sortie.db.pre-migration`); in each git link, then `git worktree
   repair`, so the operator's and homelab's checkouts name the moved
   worktrees; and in every other text file and symlink. Files git tracks in
   a work tree (the kit, homelab) are the commit's and stay as they are. A
   binary file that names the old home, a build output (`bin/`, Python
   caches), is moved aside into the record and built again by the install.
   The podman secrets get their `ortus-nova-dev-` names; the old ones stay.
4. **Records** it all in `~/.local/share/ortus-nova/dev/migration.json`, with
   the stage-0 commit the host ran and the row count of every table of each
   database before the move (`counts_before`); `migration/` beside it keeps
   the stage-0 unit files, `stage0.env` and what was moved aside.
5. **Checks the move**: the counts again (`counts_after`), which must be
   equal, and a byte search of the new home, each database's dump included,
   for the old home.
6. **Installs** the host with `deploy.sh dev --this-host` from the moved
   live kit at the push's commit, then checks that the worker daemon runs
   and, on the control host, Sortie answers `/readyz`, the workbench
   answers, and no row of an append-only table (`run_history`,
   `supervisor_actions`, `platform_faults`) went missing
   (`counts_installed`). The push then waits for the host's worker to check
   in at the control host's Sortie.

With `--no-start`, step 2 stops the stage-0 units as always and nothing is
started, enabled or restarted after it. Step 6 installs with `deploy.sh dev
--this-host --no-start` and checks files only: the environment's unit files
are there, none is enabled or runs, no stage-0 unit runs, and every count
of each database, opened read-only, equals `counts_before`. The record
says `"status": "installed"` and `"no_start": true`, and the push waits for
no check-in. `deploy.sh dev --start` later starts the environment and runs
the checks of a start (above). A rollback of such a migration, by itself or
by hand, starts and enables nothing either, and names the stage-0 units
that ran and were enabled before.

A failure in steps 3 to 6, or a worker that does not check in, rolls the
host back at once, and the push stops with that host failed; hosts already
migrated stay migrated. To go back by hand later, on the host:

```sh
~/.local/share/ortus-nova/dev/kit/deploy/migrate-stage0.sh dev --rollback
```

It stops and removes the new units and secrets, rewrites every path back
(in the databases too, so what Sortie wrote under the new names comes back
with it), moves everything back, restores the old unit files and starts the
units that ran, with the live kit at the recorded stage-0 commit and the
deploy timer still disabled. The record stays as
`migration-rolled-back/` in the stage-0 home. Once both hosts have run a day
on the new names:

```sh
~/.local/share/ortus-nova/dev/kit/deploy/migrate-stage0.sh dev --finish
```

deletes the record, the database backup and the old podman secrets; after
it, `--rollback` refuses. `test-migrate-stage0.sh` checks every step and
refusal against throwaway stage-0 homes and a database made by Sortie's
own migrations.

## Credentials

`run-sortie.sh` reads each credential at start and keeps it in memory. A
job's machine sees only Sortie's placeholders, which nono on p1 replaces
([below](#where-the-credentials-live)).

| Credential | Source |
| --- | --- |
| GitHub, for Sortie on p1 | `github-token` in the environment's state directory, else `gh auth token`: Sortie's own token, which pushes branches and opens pull requests from p1, unchanged. `run-workbench.sh` reads the same one, so the workbench looks up the pull requests a story names in `delivered_by` with no credential of its own; restart the workbench unit after changing it. No job gets it: nono holds no GitHub credential |
| GitHub, for jobs | the App `ortus-nova-build-jobs` (ID 5857256), installed on `ortusnova` and `briancappello`, whose private key is `github-app.pem` in the environment's state directory (mode 0600; `deploy.sh` refuses a wider one; Sortie alone reads it, at start). Sortie mints each attempt one installation token per owner its repository's `.sortie/forge.yaml` names, within that repository's `forge_ceiling` in `WORKFLOW.md`, at most one hour, refreshed while the attempt lives and revoked when it ends; the egress gate gives it to the attempt's GitHub requests ([GitHub, per attempt](#worker-hosts-p1)). The machine holds only `SORTIE_GITHUB_TOKEN_<OWNER>`, a placeholder. A repository with no file gets read access to itself only. Both installations reach all of their account's repositories for now (operator, 2026-11-28); the ceiling is what caps a token. A ruleset on each written repository's default branch (pull request required, no force push, no deletion) is recommended, not required: GitHub Free refuses one on a private repository, so `make check-forge-rules` reports it and passes |
| Claude subscription, for both harnesses | `claude-oauth-token` (from `claude setup-token`); else the freshest live OAuth login: opencode's (`~/.local/share/opencode/opencode.db`) or Claude Code's (`~/.claude/.credentials.json`). `anthropic-token.py` picks it. Sortie hands it to no job: nono holds it and puts it in each job's egress to `api.anthropic.com` (see Egress below); `refresh-token.sh` restarts nono onto a fresher login |
| Huly | a login with the dev account in `host.env` |
| The workbench's notifications | `notify-tokens/<host>.token` in the environment's state directory, mode 0600, minted by `deploy.sh`: Sortie posts its notifications to the workbench with it, and the workbench refuses any other; no operator credential. See [below](#the-operators-channel) |
| The operator's channel | `notify-credential` in the environment's state directory, mode 0600, written by the operator only; optional, see [below](#the-operators-channel) |
| The supervisor's token | `supervisor-token` in the environment's state directory, mode 0600, minted by `deploy.sh` (`supervisor.sh`); Sortie accepts it only on the supervisor's routes and hands it to the supervisor session only |

Git reaches GitHub over HTTPS through a credential helper in the kit's own
`gitconfig` (`GIT_CONFIG_GLOBAL`). It includes `~/.gitconfig` and holds no
secret.

## Worker hosts (p1)

Every worker, p1's own and each worker host's, reaches Sortie only
through the control plane's front on p1: Pomerium, with a client
certificate from the control plane's CA (spec store
`agent-platform/control-plane`, design D18). It replaced the stage-1 edge
and its SSH tunnels; the worker daemon and the runs are unchanged, and only
its configuration names Pomerium's URL and its certificate. Only the control
profile runs it. The CA, the worker list and Pomerium's configuration are
`control-plane/`'s (`cpctl`, the [control plane operator
guide](../../control-plane/docs/operator-guide.md)), in
`$ORTUS_NOVA_HOME/control-plane`; p1 runs Pomerium, the egress gate and nono as
user units in front of its own Sortie rather than the whole compose project.

| Part | Where |
| --- | --- |
| Pomerium | unit `ortus-nova-dev-pomerium` (`run-pomerium.sh`): the image `control-plane/compose.yaml` pins by digest, under rootless podman on the host's network, on the port of `ORTUS_NOVA_CP_PUBLIC_URL` (default `https://<p1's FQDN>:8443`, written to `host.env` on the first run; its host must resolve to p1 on every worker host, and p1's firewall must admit the port from each of them). Its configuration, `$ORTUS_NOVA_HOME/control-plane/pomerium/config.yaml`, is rendered by `cpctl` from the worker list; its certificate and key enter its container as podman secrets |
| Egress gate | unit `ortus-nova-dev-egress-gate` (`run-egress-gate.sh`), `$ORTUS_NOVA_HOME/bin/cp-egress` built from `control-plane/cmd/cp-egress`, on `127.0.0.1:7692` (`ORTUS_NOVA_EGRESS_GATE_PORT`), behind Pomerium's egress route |
| nono | unit `ortus-nova-dev-nono`, `nono proxy` on `127.0.0.1:7690` (`ORTUS_NOVA_NONO_PORT`), on the profile in force, `$ORTUS_NOVA_HOME/nono/egress-profile.json`: the control plane's `control-plane/nono/egress-profile.json` (the compose project's too), the credential hosts alone, once no narrowing is pending ([A deploy never drains](#a-deploy-never-drains)). nono is pinned by the SHA-256 of its release archive in `nono-version.sh`; `deploy.sh` installs it into `$ORTUS_NOVA_HOME/bin` and refuses any other archive. `make check-latest` fails once a newer stable release is out |
| Live-proof nono | unit `ortus-nova-dev-nono-live-proof` on `127.0.0.1:7691` (`ORTUS_NOVA_NONO_LIVE_PROOF_PORT`); see [Live proofs](#live-proofs) |
| Workers | `$ORTUS_NOVA_HOME/control-plane/workers.json`, each worker's certificate fingerprint and routes; `deploy/worker-host.sh dev list` |

What a worker's request meets:

- **Only the CA's certificates.** Pomerium requires a client certificate
  from the control plane's CA on every connection and rejects any other
  in the TLS handshake (`downstream_mtls`, `enforcement:
  reject_connection`). Each flow (control, stdio, egress, MCP, bundles,
  usage) is its own route, which allows only the certificates the worker
  list names.
- **Identity.** On every route Pomerium sets `X-Sortie-Worker-Identity`
  (Sortie's `worker.identity_header`) to the certificate's DNS name, the
  worker's name, and drops any value the request brings, so taichi's
  daemon that says `p1` reaches Sortie as `taichi`.
- **Sortie** listens on p1's loopback only (`127.0.0.1:7680`), in plain
  HTTP: TLS ends at Pomerium (design D14.4). Sortie checks each flow's job
  token itself. While it restarts, Pomerium answers a worker `502` or
  `503`, which the worker daemon retries, keeping its machine; a `401`
  would tell it the job is gone.
- **Egress.** A `CONNECT` is the egress flow; its job token is the
  `Proxy-Authorization` (Bearer, or Basic as in
  `HTTPS_PROXY=https://job:<token>@<Pomerium>`). The egress gate asks
  Sortie's `POST /api/v1/tokens/introspect` (with the control token) about
  it and admits it only when it is live and granted for egress; anything
  else gets `407` and never reaches nono. While Sortie cannot answer, as
  while it restarts, the gate answers `503`, which the worker retries.
- **Which host goes where** (spec store `credential-egress`, design D19).
  A job's hosts go three ways:
  - *Direct hosts*, from the offer's policy (`run.egress`): the harness's
    hosts, declared once in `WORKFLOW.md` under
    `environment.remote.egress`, each with its reason (opencode's models,
    npm, GitHub's downloads, Firecrawl's search), and the repository's
    own, from its `.sortie/egress.yaml` on its base branch, which Sortie
    reads and the kit never does (this repository's is
    [`.sortie/egress.yaml`](../.sortie/egress.yaml); homelab's is
    homelab's). The job's machine reaches each directly, under the
    worker's filter, never through nono. Add a host one repository's jobs
    need to that repository's file, and one the agent harness needs in
    every job to `environment.remote.egress`; the kit holds no host only
    one repository's jobs need (`workflow/kit_hosts_test.go`).
  - *Credential hosts*, through the egress flow to the shared nono:
    `control-plane/nono/egress-profile.json` allows exactly the hosts of
    the credentials `WORKFLOW.md` binds and nono holds, `api.anthropic.com`
    (`anthropic`) today, and no other (`workflow/profile_test.go`). For
    them nono intercepts TLS with the kit's egress CA and replaces the
    placeholder Sortie gives the machine (`sortie-credential-<name>`) with
    the credential. The worker keeps them on the egress flow even when a
    policy names them.
  - *GitHub*, through the egress flow to the attempt's own nono (below):
    the shared nono allows neither `github.com` nor `api.github.com`, and
    the worker keeps both off the direct path.
  - *Refusals.* A host the offer's policy does not allow directly is
    refused by the worker's filter, and the worker daemon keeps the
    machine's refusals in `state_dir/refusals/<job>/<attempt>.json` (the
    [worker daemon's operator guide](../worker-daemon/docs/operator-guide.md),
    "The machine's network"). A request through the egress flow to a host
    nono does not allow, a harness or repository host among them, or
    GitHub for an attempt the gate holds no tokens for, is refused by nono
    and recorded in the egress gate's journal with the worker, job,
    attempt and host:
    `msg="egress refused" worker=taichi job=ONS-7 attempt=1 host=registry.npmjs.org:443 status=403`.

  The remote kind takes no `allow_hosts`, so the workflow has none. A
  change that moves hosts out of nono's profile narrows nono only once the
  offers carry them ([A deploy never drains](#a-deploy-never-drains)).
- **GitHub, per attempt.** Sortie mints each attempt's GitHub tokens, one
  per owner its repository's `.sortie/forge.yaml` names within the
  workflow's `forge_ceiling`, from the App `ortus-nova-build-jobs`
  (`WORKFLOW.md` `forge_app`), and registers them with the egress gate
  before the job is queued. While the attempt is registered, the gate sends
  its `CONNECT`s for `github.com` and `api.github.com` to a nono it starts
  for that attempt, which gives each request the token of the owner its
  path names (`/repos/<owner>/...`, `/<owner>/<repository>.git/...`; one
  owner's token on every path when the attempt has one), and every other
  host to the shared nono. The machine holds only placeholders:
  `SORTIE_GITHUB_TOKEN_<OWNER>`, and git's helper
  (`pack/git-credential-sortie-github`). The gate's journal records these
  tunnels with `profile=forge-tokens`, and `GitHub tokens registered`,
  `refreshed` and `unregistered` with the job and attempt, never a token.
  What nono can and cannot do here is measured in
  `control-plane/docs/operator-guide.md`, "GitHub tokens per attempt".
  A live-proof job that runs goes through the live-proof nono instead.
- **Previews.** A `CONNECT` for a name under `preview.<Pomerium's host>`
  (`front-config.sh` `preview_domain`) on port 80 is a ui story's preview
  ([Previews of ui stories](#previews-of-ui-stories)): the same egress
  route, the same certificate check and the same job token, from a machine
  on any worker. The gate serves it from the preview's loopback port
  (`$ORTUS_NOVA_HOME/previews/front-routes`) and never sends it to nono, so
  `egress-profile.json` lists no preview. A plain `http://` request a
  machine's browser sends to its proxy goes as a `CONNECT` too, since
  Pomerium's egress route takes only `CONNECT`. A worker whose certificate
  is revoked (`worker-host.sh remove`) reaches no route: Pomerium answers
  it `403`, and its requests never reach the gate, so a revoked worker's
  refusals are in Pomerium's log (`~/.local/state/ortus-nova/dev/logs/ortus-nova-dev-pomerium.log`),
  not the gate's. `cpctl` renders Pomerium's
  `authorize_log_fields` and `access_log_fields` so that each refusal is
  two lines with the same `request-id`: the `authorize check` names the
  host and the job the forwarder names,
  `"host":"ons-7.preview.p1.example.org:80","headers":{"X-Sortie-Job":"ONS-7"},"allow":false,"allow-why-false":["client-certificate-unauthorized"]`,
  and the `http-request` line the worker, from its certificate,
  `"authority":"ons-7.preview.p1.example.org:80","response-code":403,"response-code-details":"ext_authz_denied","client-certificate":{"issuer":"CN=Ortus Nova control plane CA","subject":"CN=taichi,OU=worker"},"headers":{"x-sortie-job":"ONS-7"}`.
  A certificate from another CA is refused in the TLS handshake. A
  `CONNECT` with no token or an ended one gets
  `407`, and the gate's journal records it with the worker, the job the
  forwarder names, and the host:
  `msg="preview refused" worker=taichi job=ONS-7 host=ons-7.preview.p1.example.org:80 status=407 reason="no live egress token"`;
  an admitted one,
  `msg="preview request" worker=taichi job=ONS-7 attempt=1 host=ons-7.preview.p1.example.org:80 port=8800 method=GET path=/ status=200`.

The workflow names the flows by Pomerium's URL:
`${ORTUS_NOVA_CP_PUBLIC_URL}/<flow>` for stdio, mcp, bundles and usage, and
`${ORTUS_NOVA_CP_PUBLIC_URL}` for egress.

`deploy.sh` stops and removes the stage-1 edge's units on a host that still
has them (`retire-edge.sh`): `ortus-nova-dev-edge` and each
`ortus-nova-dev-worker-tunnel@<worker>`. Before that, it gives each worker
host the edge served (`$ORTUS_NOVA_HOME/workers/<worker>.env` with its SSH
destination) its certificate with `worker-host.sh add`, unless the worker
list names it already; a host it cannot reach stops the run with the edge
still up. On the worker host, its step waits for the files `add` copies,
up to `ORTUS_NOVA_WORKER_CERT_WAIT` seconds, then dials Pomerium. The edge's state (`edge.json`, `workers/`) stays, unread, so a
revert to the edge finds its worker hosts again.

### Add a worker host

On p1, once `deploy.sh` has run:

```sh
deploy/worker-host.sh dev add taichi    # a worker host of dev.yml, by its machine id
deploy/worker-host.sh dev list
```

`add` runs on the control host, and takes only a host that `dev.yml`
declares with `worker` in its `runs` (another is refused, with no SSH
connection). It reaches the host by the destination the file gives it (its
`ssh`, else its name), which must work without a prompt
(`ssh -o BatchMode=yes DEST true`). It issues the worker a client
certificate from the environment's control-plane CA for its machine id,
lists it on every route, and copies to `~/.config/ortus-nova/dev/` on the
host the certificate (`cp-worker.crt`), its key (`cp-worker.key`, mode
0600, which p1 then deletes: it is the one secret a worker host keeps), the
CA (`cp-ca.crt`), the egress CA's certificate (`egress-ca.crt`; its
machines trust nono's interception with it, and its key stays on p1) and
the environment's control URL (`control-plane-url`, `https://<control
host>:<front_port>`). A worker's deploy refuses to start its daemon when
that file is missing or names another URL than its environment file's,
naming both, so files copied from another environment are caught before the
daemon dials anything; the control host's deploy warns of each declared
worker with no certificate yet. It restarts Pomerium onto the new
list; Sortie is not restarted. Then the next `deploy/deploy.sh dev` on p1
points the host's daemon at Pomerium with the certificate. Adding the same
name again gives it a new certificate and drops the old one; `remove` also
drops p1's copy of the host's deploy state.
p1's own worker gets its certificate from `deploy.sh`, in
`$ORTUS_NOVA_HOME/control-plane/workers/p1`.

### Revoke a worker host

```sh
deploy/worker-host.sh dev remove taichi
```

`remove` takes `taichi` off the worker list and restarts Pomerium onto it at
once: from then on Pomerium answers each of `taichi`'s requests `403` on
every route, so its next check-in is rejected, and a job it holds can no
longer reach its flows, so its lease expires and Sortie retries the job
elsewhere. Each of those refusals is in `ortus-nova-dev-pomerium`'s journal,
with the worker (the certificate's subject), the job its forwarder names
and the host ([Worker hosts](#worker-hosts) above); the egress gate never
sees them. Add it again to give it a new certificate.

### Where the secrets live

All on p1 but a worker's own key; no credential is stored on a worker host.

| What | Where |
| --- | --- |
| Model (`anthropic`, `api.anthropic.com`) | the Claude subscription token Sortie uses (see Credentials above), read by `run-nono.sh` at start into nono's environment (`egress-credentials.sh`); nono reads it only at start, so `ortus-nova-dev-token.timer` restarts both nonos alone onto a fresher one while no agent runs, or at once when its token has expired |
| An attempt's GitHub tokens | minted by Sortie from the GitHub App, whose private key is `github-app.pem` in the environment's state directory (mode 0600, read by Sortie only, at start; `deploy.sh` refuses a wider mode); Sortie's database keeps them sealed until revoked; the egress gate's copy is in `$XDG_RUNTIME_DIR/ortus-forge-tokens/` (a tmpfs), one directory per attempt, deleted when the attempt ends |
| Sortie's control token, for introspection | `sortie-token` in the environment's state directory |
| The egress gate's credential to nono | `nono-pass` in the environment's state directory |
| Egress CA | `egress-ca/ca.key` (mode 0600) and `egress-ca/ca.crt` in the environment's state directory |
| The control plane's CA | `control-plane/ca/ca.key` (mode 0600) and `ca.crt` in the environment's state directory; only `cpctl` reads the key |
| Pomerium's certificate and key | `control-plane/secrets/cp-pomerium-cert` and `cp-pomerium-key` in the environment's state directory, which `run-pomerium.sh` makes podman secrets. `cpctl init` also writes the compose project's other generated secrets there; p1 uses none of them |
| A worker's certificate and key | on the worker host, `~/.config/ortus-nova/dev/cp-worker.crt` and `cp-worker.key` (mode 0600); p1's own in `control-plane/workers/p1` in the environment's state directory |

`make -C deploy test` checks Pomerium's and the egress gate's units
(`test-front.sh`) and the certificates of the workers
(`test-worker-host.sh`); `make -C control-plane test` runs the egress
gate's scenarios against a fake Sortie, with a stand-in for nono, and
`make -C control-plane live-test` every scenario of
`agent-platform/control-plane` against the real Pomerium. `make -C
deploy test-live` runs the nono scenarios on p1 through the egress
gate against the pinned nono and the credentials on p1, on ports of its
own: `api.anthropic.com` is served through its placeholder, and nono
refuses `mcp.firecrawl.dev` and every other host, each refusal in the
gate's journal with the job, the attempt and the host.

## The operator's channel

Alerts go through Sortie's notifications (spec store
`agent-platform/run-supervision`, "A person is alerted, wherever the
question is held"), and their default destination is the workbench, by
Sortie's `webhook` backend. It needs no operator credential: `deploy.sh`
mints this host's token into `$ORTUS_NOVA_HOME/notify-tokens/<host>.token`
(mode 0600; `<host>` is `ORTUS_NOVA_SORTIE_NAME`, else the host's short name in
lower case, the name the workbench gives its Sortie), `run-sortie.sh` reads
it into Sortie's environment only, as `SORTIE_WORKBENCH_NOTIFY_URL`
(`http://127.0.0.1:<workbench port>/api/notifications/<host>/<token>`), and
`run-workbench.sh` points the workbench at the directory
(`WORKBENCH_NOTIFY_TOKENS`). The workflow's `notifications` list it as:

```yaml
  - kind: webhook
    url: $SORTIE_WORKBENCH_NOTIFY_URL
    events: [session.stopped, session.failed, session.escalated, escalation.ci_failure, escalation.review_comments, escalation.bot_review, escalation.merge_conflicts, escalation.auto_merge, escalation.merge_completion, budget.held]
```

The workbench keeps each notification, links it to the story and the open
question it names, and shows it under **Needs a person** (**From Sortie**),
unread until a person marks it seen, and unread again every 4 hours while
its question stays open (`workbench/docs/operator-guide.md`, "Sortie's
notifications"). It refuses a post with a wrong or missing token.

Every host has its own token. p1's Sortie posts to the workbench on p1's
loopback. Since `agent-platform/one-sortie` the kit runs no Sortie on a
worker host: a story that runs on taichi's worker parks on p1's Sortie, and
its notification takes that way. So a worker host gets no token: the stage-1
edge's tunnel that forwarded p1's workbench to it is gone with the edge, and
`worker-host.sh remove` deletes a token an earlier `add` minted for it.

Any other destination is the operator's choice and one more entry in the
same list, after the workbench's: any kind Sortie's notifications have
(discord, slack, telegram, or a webhook such as a mobile push service). It
is optional: with no `ORTUS_NOVA_NOTIFY_KIND`, the default, Sortie's
notifications go to the workbench only and `deploy.sh`, `run-sortie.sh` and
the workbench start without an operator credential.

| Where | What it sends |
| --- | --- |
| The workflow, to the workbench, through Sortie's notifications (always) | a run that stops for a person or fails (`session.stopped`, `session.failed`), a question, permission request or failed criteria check (`session.escalated`), every escalation (`escalation.*`), and a budget hold (`budget.held`) |
| The workflow, to the operator's channel, through Sortie's notifications (`notify-channel.sh` renders the entry) | the moment a run stops for a person (`session.stopped`: an agent's park, or a review that cannot settle a criterion, with its question), a question or permission request the broker escalates and a failed criteria check (`session.escalated`), a budget hold (`budget.held`), a merge that needs a person (`escalation.auto_merge`), and a pull request that still fails CI or conflicts with its base after its fix runs (`escalation.ci_failure`, `escalation.merge_conflicts`) |
| The workbench on p1, which reads the questions of p1's Sortie and of each other Sortie in `WORKBENCH_SORTIES` | each open question within one poll, with the story, the Sortie that holds it, and a link to the project's home on `ORTUS_NOVA_WORKBENCH_PUBLIC_URL`, where it is answered; then again every 4 hours while it stays open, and never once it is answered or released |

To set the channel, on p1 (a worker host runs no Sortie and needs none):

1. Choose the kind in `$ORTUS_NOVA_HOME/host.env`:

   ```sh
   ORTUS_NOVA_NOTIFY_KIND=slack        # slack, discord, telegram or webhook
   ORTUS_NOVA_NOTIFY_CHAT_ID=          # telegram only: the chat id, or @channel
   ORTUS_NOVA_WORKBENCH_PUBLIC_URL=https://workbench.homelab.dev   # the links in each question
   ```

2. Write the credential, and nothing else, into `$ORTUS_NOVA_HOME/notify-credential`
   yourself; no script writes it:

   ```sh
   (umask 077; printf '%s\n' 'https://hooks.slack.com/services/…' > ~/.local/share/ortus-nova/dev/notify-credential)
   ```

   | Kind | The file holds |
   | --- | --- |
   | `slack` | the incoming webhook URL |
   | `discord` | the channel webhook URL |
   | `telegram` | the bot's token (and `ORTUS_NOVA_NOTIFY_CHAT_ID` names the chat) |
   | `webhook` | the URL that receives Sortie's and the workbench's JSON |

3. Run `deploy/deploy.sh dev` again. It renders the entry into the
   workflow and refuses a credential file that is missing, not yours, or
   not mode 0600; `run-sortie.sh` and the workbench refuse it too. Sortie
   reads it into its own environment only (`SORTIE_NOTIFY_SECRET`); the
   workbench reads the file itself. With no `ORTUS_NOVA_NOTIFY_KIND`, the
   questions show on the workbench only, and `deploy.sh` says so.

Each question names the Sortie that holds it, and an answer goes to that
Sortie. To check it, park a story that runs on taichi: within one minute
Sortie's notification of it is under **Needs a person** (**From Sortie**,
unread) on the workbench, and its question under **Answer**; the channel,
when one is set, has it with the link.
`~/.local/state/ortus-nova/dev/logs/ortus-nova-dev-workbench.log` has `notification from p1: session.stopped
<identifier>`.

## Worker hosts (taichi)

A worker host runs only a worker daemon (`worker-daemon/`, its
[operator guide](../../worker-daemon/docs/operator-guide.md)). It runs no
Sortie, polls no tracker and holds no credential: its jobs' model and forge
requests get theirs from nono on p1. taichi's homelab Sortie, the second
Sortie of stage 0, is retired: p1's Sortie dispatches homelab too.

```sh
# On p1, once: the host's client certificate, and the egress CA's certificate.
deploy/worker-host.sh dev add taichi
# On the host: the first run writes host.env with the profile.
deploy/deploy.sh dev
deploy/deploy.sh dev            # later runs read it from host.env
```

| Part | Where |
| --- | --- |
| Worker | unit `ortus-nova-dev-worker`, `$ORTUS_NOVA_HOME/bin/worker-daemon` built from `worker-daemon/`, configured by `$ORTUS_NOVA_HOME/worker.json` (`worker-config.sh`), state in `$ORTUS_NOVA_HOME/worker`. It dials p1's Pomerium at `control-plane-url` with its client certificate (`cp-worker.crt`, `cp-worker.key`, `cp-ca.crt` in `~/.config/ortus-nova`, from `worker-host.sh add`), and Pomerium names it by that certificate |
| Live kit | as on p1, `$ORTUS_NOVA_HOME/kit`, at the commit of the last push; its step restarts the worker daemon only when what it runs changed. A worker host builds no Sortie, follows no `plan-bench` merge and asks no Sortie to pause or resume, whatever Sortie or Huly settings its `host.env` kept from the retired homelab profile; nothing on it reads them |
| Packs | `agent.smolmachine` from `pack/`, as on p1, for sortie and agentic-orchestration jobs; on a host that offers nested virtualization, `$ORTUS_NOVA_HOME/packs/live-proof-<hash>.smolmachine`, the pack of the `nested` live-proof profile ("Live proofs"); and, with homelab's dev host, `$ORTUS_NOVA_HOME/packs/homelab-<hash>.smolmachine` (below) |
| Egress CA | `~/.config/ortus-nova/egress-ca.crt`, from `worker-host.sh add`. Each machine's setup puts it in the guest's trust store and `NODE_EXTRA_CA_CERTS`, so nono's interception of the credential hosts is trusted |
| Previews | nothing of its own: a review job on taichi opens a ui story's preview at the commented `http://<identifier>.preview.<Pomerium's host>/` through its machine's proxy, on the egress route to p1's Pomerium with taichi's certificate and the job's token, as a job on p1's worker does ([Previews of ui stories](#previews-of-ui-stories)); no preview port on p1 is open to taichi |

p1's workbench shows taichi's workers beside p1's, as workers of p1's
Sortie, the only one (`agent-platform/run-supervision`); the brokers of
their agents run on p1. The forwards to taichi's own Sortie and its brokers
that `huly-tunnel.sh` opened while taichi ran one are retired with it:
`deploy.sh` on p1 closes the tunnels and deletes the files they left for the
workbench (`$ORTUS_NOVA_HOME/tunnels/` and `sorties/`). p1's Sortie is named
after p1's host name; set `ORTUS_NOVA_SORTIE_NAME` in `host.env` to name it
otherwise.

### homelab's inputs

With homelab's dev host (`make dev-host` in homelab) and its checkout at
`ORTUS_NOVA_HOMELAB_SRC` (default `~/dev/homelab`), `deploy.sh` gives a worker
host's worker the homelab image (`homelab-inputs.sh`); the worker declares
`nested` when the host offers it, as taichi does. Without them the matcher
gives it no homelab job: its image would be missing. p1 builds no homelab
image: its worker declares no `nested`. What a homelab job gets is what the homelab Sortie gave its
machines (spec store `run-homelab-through-sortie`, design D5-D12):

| Part | Where |
| --- | --- |
| homelab | the kit's own detached worktree of `origin/master` in `$ORTUS_NOVA_HOME/homelab`, added from `ORTUS_NOVA_HOMELAB_SRC`; every `deploy.sh` run moves it to the latest `origin/master` |
| Pack | `$ORTUS_NOVA_HOME/packs/homelab-<hash>.smolmachine`, from `homelab-pack/`: homelab's sandbox image scripts plus the harness (`pack/install-harness.sh`), for homelab's guest user `builder`, created with the host user's uid and gid so it can write the shared folders. The daemon runs its commands as `builder` (`smolvm.images`); a pack does not carry its image's `USER`. The hash covers the staged inputs, smol-builder and the smolvm version, so a change to any of them builds a new pack. While no job runs, the packs it replaced are deleted |
| Machine | what the job requires (WORKFLOW.md): 8 vCPU, 20 GiB, a 60 GiB disk, nested KVM; and homelab's guest kernel (`lib_dir`, `SMOLVM_LIB_DIR`) |
| Shared folders | read-only, `~/.cache/homelab-sources`; read-write, `~/.cache/homelab-vmhost`, homelab's uv cache and its Go cache (one folder); per job, `~/.local/state/homelab/sortie-recorder/<job>`, the flight recorder's folder, which stays after the machine is gone; read-only, `~/.local/state/homelab/open-issues` at the same path in the guest (`/home/builder/.local/state/homelab/open-issues`), the open-issue evidence `python3 -m homelab.open_issues capture` keeps on the host, so a job reads the evidence a row of homelab's `docs/open-issues.md` names. A job's own captures go to its recorder folder (`HOMELAB_STATE_HOME=/var/log/homelab-recorder`); the setup gives `~/.local/state` back to `builder`, since the read-only mount leaves its parents to root. Six, beside the daemon's share: on taichi a machine with 8 started (smolvm 1.32.4, nested, 2026-11-04), so one stays spare |
| vm key | copied alone into `$ORTUS_NOVA_HOME/inputs/vm-age`; reaches every command in the machine as `HOMELAB_VM_AGE_KEY` (`env_files`), never logged |
| Egress | not the kit's: a homelab job reaches the harness's hosts and the hosts homelab declares in its own `.sortie/egress.yaml`, which Sortie reads from homelab's base branch and puts in the job's offer. The kit reads no egress list from the checkout or `ORTUS_NOVA_HOMELAB_SRC`, and holds none of homelab's hosts ([Worker hosts (p1)](#worker-hosts-p1)); the control host's step needs no homelab checkout (`test-nono-rollout.sh`) |
| Setup | what the homelab workflow's hooks did, before the agent starts: the vm key where sops looks, `guest-start.sh` (the flight recorder, and swap at `/storage/swapfile`), and `scripts/vmhost/prepare.sh` |

The recorder folders stay until you delete them:
`rm -rf ~/.local/state/homelab/sortie-recorder/<job>` once a job's
evidence is no longer needed.

### From the homelab profile

A host on the retired homelab profile keeps its Sortie until a person moves
it: `deploy.sh` refuses the homelab profile and
says how. Once p1 runs this kit's `main` (its Sortie lists homelab open to
dispatch, and p1 has closed the Huly tunnel taichi's Sortie polled through,
`ortus-nova-dev-huly-tunnel@taichi`, so that Sortie dispatches nothing more)
and `worker-host.sh add` has run for the host:

```sh
deploy/worker-host.sh dev carry brian@taichi   # on p1: taichi's merge records into p1's Sortie
deploy/deploy.sh dev     # on taichi
```

Sortie lets a planned story start only from its own record that each
blocker merged (spec store `sortie/blocker-satisfaction`), the rows of its
`plan_satisfaction` table, and p1's Sortie has none for the stories that
merged under taichi's. `carry` reads every row of taichi's Sortie's
database (`$ORTUS_NOVA_HOME/sortie/.sortie.db` there) over SSH, adds each one
p1's Sortie lacks to its database (`merges.py`), keeping p1's own, and
leaves the list it carried on taichi (`merges-carried.json`). A second
carry changes nothing; `test-merge-carry.sh` checks all of this.

`deploy.sh` on taichi then rewrites `host.env` to the worker profile and,
only once p1's Sortie holds every record taichi's holds, stops taichi's
Sortie, removes its unit, and starts the worker daemon. While a record is
missing, it says how many, leaves the Sortie running and fails: carry and
run it again. The homelab Sortie's database and workspaces stay in
`$ORTUS_NOVA_HOME`; delete each `sortie-*` machine it left with
`smolvm machine delete --name <name>`. Its two credential files,
`github-token` and `claude-oauth-token`, are no longer read: delete them
and revoke the tokens.

To remove a worker host: on the host, `systemctl --user disable --now
ortus-nova-dev-worker ortus-nova-dev-logs
ortus-nova-dev-logs-rotate.timer`, then
`git -C ~/dev/homelab worktree remove ~/.local/share/ortus-nova/dev/homelab`
and `rm -rf ~/.local/share/ortus-nova/dev`. On p1:
`deploy/worker-host.sh dev remove <worker>`.

## Logs

Every unit of the kit logs to the systemd user journal, and a host keeps only
about 40 MB of it in all: on p1, a few hours. So `deploy.sh` sets up, on p1
and on each worker host, durable files that outlive it:

| Part | Where |
| --- | --- |
| Files | `~/.local/state/ortus-nova/dev/logs/<unit>.log`, one per `ortus-nova-dev-*` unit, the `.service` suffix dropped: `ortus-nova-dev-sortie.log`, `ortus-nova-dev-worker.log`, `ortus-nova-dev-deploy.log`, `ortus-nova-dev-preview@<identifier>.log`, ... Each line is `<short-iso-precise, UTC> <host> <unit> <identifier>[<pid>]: <message>`, systemd's own lines about the unit (started, stopped, exited) included |
| Archives | `<unit>.log.<UTC date>.gz`, the day its first line is from (a second archive of a day: `<unit>.log.<date>.1.gz`); kept 30 days |
| Follower | unit `ortus-nova-dev-logs` (`logs-follow.sh`): one `journalctl --user --follow --output=json` of the whole user journal, which keeps the lines of each `ortus-nova-dev-*` unit, a unit that first logs later included. It resumes from the cursor it saved when it stopped (`.cursor` in the same directory), so a restart loses no line and repeats none; `Restart=always` |
| Rotation | `ortus-nova-dev-logs-rotate.timer` (`logs-rotate.sh`, plain sh and gzip): just after midnight UTC it rotates each file from an earlier day, and every 10 minutes each file over 200 MiB. It renames the file, restarts the follower, which opens a new one from its cursor, then compresses it |

Evidence and agents read these files, Sortie's state
(`/api/v1/state`, its database) and the deploy state, never `journalctl`:
the journal's oldest line is hours old, and its rotation looks like a
reboot that never happened.

```sh
tail -f ~/.local/state/ortus-nova/dev/logs/ortus-nova-dev-sortie.log
zgrep 'level=ERROR' ~/.local/state/ortus-nova/dev/logs/ortus-nova-dev-worker.log.2026-11-0*.gz
# A rotation by hand, on a copy, as of a given UTC day, with no follower to restart:
cp -r ~/.local/state/ortus-nova/dev/logs /tmp/logs-copy
ORTUS_NOVA_LOGS_DIR=/tmp/logs-copy ORTUS_NOVA_LOGS_TODAY=2026-11-06 ORTUS_NOVA_LOGS_REOPEN= deploy/logs-rotate.sh
```

`ORTUS_NOVA_LOGS_KEEP_DAYS` and `ORTUS_NOVA_LOGS_MAX_BYTES` change the days kept
and the size cap (`logs-rotate.sh`). To remove only the log files: `systemctl --user disable --now
ortus-nova-dev-logs ortus-nova-dev-logs-rotate.timer`, `rm
~/.config/systemd/user/ortus-nova-dev-logs{.service,-rotate.service,-rotate.timer}`,
`systemctl --user daemon-reload`, and `rm -rf ~/.local/state/ortus-nova/dev/logs`;
the next push installs them again.
`test-logs.sh` checks the install, the follower against a stubbed
`journalctl` and the rotation.

## Remove it

```sh
systemctl --user disable --now ortus-nova-dev-sortie ortus-nova-dev-workbench ortus-nova-dev-pomerium ortus-nova-dev-egress-gate \
  ortus-nova-dev-nono ortus-nova-dev-nono-live-proof ortus-nova-dev-worker ortus-nova-dev-logs ortus-nova-dev-logs-rotate.timer
smolvm machine ls   # delete each wd-* machine: smolvm machine delete --name <name>
rm ~/.config/systemd/user/ortus-nova-dev-*.{service,timer} && systemctl --user daemon-reload
rm -rf ~/.local/share/ortus-nova/dev   # state, tokens, workspaces and the pack
rm -rf ~/.local/state/ortus-nova/dev/logs     # the log files
```
