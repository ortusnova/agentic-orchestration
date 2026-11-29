#!/usr/bin/env bash
# shellcheck disable=SC2015,SC2016,SC2030,SC2031 # ok and fail always succeed; the stubs' text; subshells on purpose
# Checks nono's rollout (spec store credential-egress, "A deploy narrows
# nono only after the offers carry the hosts it drops", design D20;
# nono-rollout.sh) and the control host's step with no homelab checkout
# ("The kit keeps no repository's hosts"), by running deploy.sh itself: a
# push of test-a from a throwaway origin, whose one host is the control
# host, with every tool that builds, starts or reaches anything stubbed
# (go, systemctl, curl, podman, uv, npm, smolvm, gh, ssh) and Sortie's state
# API stubbed from files. The kit before the narrowing allows the harness's
# hosts in nono's profile and offers none; the narrowing's commit offers
# them (environment.remote.egress) and drops them from nono.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$KIT/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null
unset ORTUS_NOVA_HOME ORTUS_NOVA_ENV ORTUS_NOVA_LOCKED ORTUS_NOVA_HOMELAB_SRC ORTUS_NOVA_KIT_FROM_CHECKOUT HULY_COMPOSE_DIR
failed=0
ok() { echo "ok: $1"; }
fail() { echo "FAIL: $1"; failed=1; }
g() { git -c user.name=t -c user.email=t@t -c init.defaultBranch=main "$@"; }
real_python=$(command -v python3)
real_git=$(command -v git)

# shellcheck source=testenv.sh
. "$KIT/testenv.sh"
testenv_init "$tmp/env"
testenv_file test-a 3 testhost=control+worker
# The real cpctl: the step sets up the control plane's CA and Pomerium with it.
(cd "$ROOT/control-plane" && CGO_ENABLED=0 go build -o "$tmp/cpctl" ./cmd/cpctl)

stub=$tmp/stub
mkdir -p "$stub/bin" "$stub/active" "$stub/enabled" "$stub/sortie"
export STUB=$stub
# systemctl: units are active once started, and each start is recorded; a
# restart of Sortie sets its started_at.
cat > "$stub/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
[[ $1 == --user ]] && shift
verb=$1; shift
now='' units=()
for a; do [[ $a == --now ]] && now=1; [[ $a == -* ]] || units+=("$a"); done
started() {
  echo "$1 ${2##*/}" >> "$STUB/calls"
  touch "$STUB/active/$2"
  [[ $2 != *-sortie.service ]] || date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$STUB/sortie/started_at"
}
case $verb in
  is-active) [[ -e $STUB/active/${units[0]} ]] ;;
  is-enabled) [[ -e $STUB/enabled/${units[0]} ]] ;;
  restart | start) for u in "${units[@]}"; do started "$verb" "$u"; done ;;
  enable) for u in "${units[@]}"; do touch "$STUB/enabled/$u"; [[ -z $now ]] || started start "$u"; done ;;
  disable | stop) for u in "${units[@]}"; do rm -f "$STUB/enabled/$u" "$STUB/active/$u"; done ;;
esac
exit 0
EOF
# curl: Sortie's state API from the stub's files (state.py); every other
# local URL answers; each URL is recorded.
cat > "$stub/bin/curl" <<'EOF'
#!/usr/bin/env bash
url=''
for a; do [[ $a == http* ]] && url=$a; done
echo "$url" >> "$STUB/curl.log"
case $url in
  */api/v1/state) [[ ! -e $STUB/sortie/down ]] || exit 7; exec python3 "$STUB/state.py" ;;
  http://127.0.0.1:* | http://localhost:*) exit 0 ;;
  *) exit 22 ;;
esac
EOF
# Sortie's state: it started at started_at; it reloads the workflow at each
# poll, so last_success_at is now, unless workflow-fails holds the error,
# when it is when it last loaded (before the install); it has polled now,
# unless unpolled; running holds "IDENTIFIER OFFSET" lines and queue
# "IDENTIFIER OFFSET" lines, OFFSET the seconds after the workflow's install
# (negative: before) when it was dispatched or queued.
cat > "$stub/state.py" <<'EOF'
import json, os
from datetime import datetime, timedelta, timezone
s = os.environ["STUB"]
def read(name, default=None):
    try:
        return open(os.path.join(s, "sortie", name)).read().strip()
    except OSError:
        return default
def iso(t):
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
now = datetime.now(timezone.utc)
try:
    line = open(os.path.join(os.environ["STUB_HOME"], "nono", "workflow-installed")).read().split("\n")[1]
    install = datetime.fromisoformat(line[:26] + "+00:00")
except (OSError, IndexError, ValueError):
    install = now
def at(offset):
    return iso(install + timedelta(seconds=float(offset)))
fails = read("workflow-fails")
workflow = {"file": "WORKFLOW.md", "status": "pass", "checked_at": iso(now), "last_success_at": iso(now), "consecutive_failures": 0}
if fails:
    workflow.update(status="fail", last_success_at=at(-60), consecutive_failures=3, error=fails)
running = [{"issue_identifier": i, "started_at": at(o), "dispatched_at": at(o)}
           for i, o in (l.split() for l in (read("running", "") or "").splitlines())]
queue = [{"job": {"id": i, "attempt": 1, "issue": {"identifier": i}}, "queued_at": at(o), "waiting": ["no worker"]}
         for i, o in (l.split() for l in (read("queue", "") or "").splitlines())]
print(json.dumps({
    "started_at": read("started_at"),
    "running": running,
    "health": {"workflow": workflow, "poll": {"status": "pass", "checked_at": None if read("unpolled") is not None else iso(now)}},
    "workers": {"workers": [{"id": "testhost", "last_check_in": iso(now)}], "queue": queue},
}))
EOF
# go build: the real cpctl; every other binary a stub that does what the
# step asks of it.
cat > "$stub/bin/go" <<EOF
#!/usr/bin/env bash
out='' pkgs=()
while (( \$# )); do case \$1 in -o) out=\$2; shift ;; build | -*) ;; *) pkgs+=("\$1") ;; esac; shift; done
for p in "\${pkgs[@]}"; do
  name=\${p##*/}; [[ \$p == . ]] && name=\${PWD##*/}
  target=\$out; [[ \$out == */ ]] && target=\$out\$name
  if [[ \$name == cpctl ]]; then cp "$tmp/cpctl" "\$target"; else printf '#!/bin/sh\nexec "$stub/fake" %s "\$@"\n' "\$name" > "\$target"; fi
  # Another build of NAME's source: $stub/build-NAME, when it is there.
  [[ ! -e "$stub/build-\$name" ]] || cat "$stub/build-\$name" >> "\$target"
  chmod +x "\$target"
done
EOF
cat > "$stub/fake" <<'EOF'
#!/usr/bin/env bash
name=$1; shift
case $name in
  smol-builder) while (( $# )); do [[ $1 == --output ]] && : > "$2"; shift; done; echo '{}' ;;
esac
exit 0
EOF
printf '#!/bin/sh\n[ "$1" = --version ] && echo "smolvm 1.32.4"\nexit 0\n' > "$stub/bin/smolvm"
printf '#!/bin/sh\necho gho_test\n' > "$stub/bin/gh"
printf '#!/bin/sh\nfor a; do [ "$a" = run ] && echo hash && exit 0; done\nexit 0\n' > "$stub/bin/uv"
# npx vite build: the workbench's frontend, from $stub/vite-build.
printf '#!/bin/sh\nmkdir -p dist && cat "%s/vite-build" > dist/index.html\n' "$stub" > "$stub/bin/npx"
echo frontend > "$stub/vite-build"
for t in podman npm openspec opencode ssh; do printf '#!/bin/sh\nexit 0\n' > "$stub/bin/$t"; done
# python3: Huly's project script answers with a token, as Huly would.
printf '#!/bin/sh\ncase "$1" in */huly_project.py) echo huly-token; exit 0 ;; esac\nexec %s "$@"\n' "$real_python" > "$stub/bin/python3"
# git: every call is recorded, to show nothing reaches homelab.
printf '#!/bin/sh\necho "git $*" >> "%s/git.log"\nexec %s "$@"\n' "$stub" "$real_git" > "$stub/bin/git"
chmod +x "$stub/bin/"* "$stub/fake"
export PATH=$stub/bin:$PATH

export HOME=$tmp/home
home=$HOME/.local/share/ortus-nova/test-a
export STUB_HOME=$home
export ORTUS_NOVA_PLAN_STORE_URL=https://example.invalid/specs.git ORTUS_NOVA_NONO_POLL_WAIT=2 ORTUS_NOVA_CHECKIN_WAIT=4 ORTUS_NOVA_START_WAIT=2
prefix=ortus-nova-test-a-
mkdir -p "$HOME/dev/sortie-worktrees/test-a"
g -C "$HOME/dev/sortie-worktrees/test-a" init -q
g -C "$HOME/dev/sortie-worktrees/test-a" commit -q --allow-empty -m sortie

# The origin: this kit as it is, at two commits. before: nono's profile
# also allows the harness's hosts, which the workflow does not offer.
# narrow: this kit, which offers them and drops them from nono.
harness=(models.opencode.ai registry.npmjs.org codeload.github.com '*.githubusercontent.com' mcp.firecrawl.dev)
origin=$tmp/origin.git up=$tmp/up
g init -q --bare "$origin"; g clone -q "$origin" "$up" 2> /dev/null
(cd "$ROOT" && git ls-files -co --exclude-standard -z | grep -zv '^sortie' | xargs -0 tar -cf - --no-recursion 2> /dev/null) | tar -xf - -C "$up"
"$real_python" - "$up" "${harness[@]}" <<'PY'
import json, re, sys
up, hosts = sys.argv[1], sys.argv[2:]
p = json.load(open(f"{up}/control-plane/nono/egress-profile.json"))
p["network"]["allow_domain"] = sorted(set(p["network"]["allow_domain"]) | set(hosts) | {"github.com", "api.github.com"})
json.dump(p, open(f"{up}/control-plane/nono/egress-profile.json", "w"), indent=2)
wf = open(f"{up}/deploy/WORKFLOW.md").read()
wf, n = re.subn(r"    # The hosts the agent harness reaches.*?\n    egress:\n      version: 1\n      hosts:\n(        - .*\n)+", "", wf, flags=re.S)
assert n == 1, "no environment.remote.egress to take out"
open(f"{up}/deploy/WORKFLOW.md", "w").write(wf)
PY
g -C "$up" add -A; g -C "$up" commit -qm before; before=$(g -C "$up" rev-parse HEAD)
(cd "$ROOT" && git ls-files -co --exclude-standard -z | grep -zv '^sortie' | xargs -0 tar -cf - --no-recursion 2> /dev/null) | tar -xf - -C "$up"
g -C "$up" add -A; g -C "$up" commit -qm narrow; narrow=$(g -C "$up" rev-parse HEAD)
g -C "$up" push -q origin HEAD:main 2> /dev/null
export ORTUS_NOVA_ORIGIN=$origin
checkout=$tmp/checkout
g clone -q "$origin" "$checkout" 2> /dev/null

# fresh: a control host that has run nothing yet, and a Sortie with nothing.
fresh() {
  rm -rf "$home" "$stub/active" "$stub/enabled" "$stub/sortie" "$stub/calls" "$stub/curl.log" "$stub/git.log"
  mkdir -p "$home" "$stub/active" "$stub/enabled" "$stub/sortie"
  echo setup-token > "$home/claude-oauth-token"
  (umask 077; echo key > "$home/github-app.pem")
  mkdir -p "$home/bin"
  # nono, pinned and installed: the step downloads nothing.
  printf '#!/bin/sh\nexit 0\n' > "$home/bin/nono"; chmod +x "$home/bin/nono"
  # run-sortie.sh puts the home's bin first on its PATH, before the host's
  # own gh, which on a CI runner has no login.
  cp "$stub/bin/python3" "$stub/bin/gh" "$tmp/env/bin/hostname" "$home/bin/"
  (. "$KIT/nono-version.sh"; echo "$NONO_VERSION $(nono_sha256 "$(uname -m)")" > "$home/bin/nono.pin")
}
# deploy ARG...: deploy/deploy.sh test-a ARG... on the control host.
deploy() {
  rm -f "$stub/calls"
  rc=0
  (cd "$checkout" && deploy/deploy.sh test-a "$@") > "$tmp/out" 2>&1 || rc=$?
}
check() {
  rc=0
  (cd "$checkout" && deploy/deploy.sh test-a --check --commit "$1") > "$tmp/check" 2>&1 || rc=$?
}
calls() { [[ -f $stub/calls ]] && tr '\n' ';' < "$stub/calls"; true; }
restarted() { grep -qx "restart $prefix$1.service" "$stub/calls" 2> /dev/null; }
force=$home/nono/egress-profile.json
# allows: the hosts of the profile in force, sorted, on one line.
allows() { "$real_python" -c 'import json,sys; print(" ".join(sorted(json.load(open(sys.argv[1]))["network"]["allow_domain"])))' "$force"; }
narrowed=api.anthropic.com
wide=$(printf '%s\n' "${harness[@]}" api.anthropic.com github.com api.github.com | LC_ALL=C sort | paste -sd' ')
pending() { "$real_python" -c 'import json,sys; print(json.load(open(sys.argv[1])).get("pending_narrowing", ""))' "$home/deploy-state.json"; }
succeeded() { [[ $rc == 0 && $(deploy_state_field "$home/deploy-state.json" status) == succeeded ]]; }
# shellcheck source=deploy-state.sh
. "$KIT/deploy-state.sh"
in_force() { # in_force NAME HOSTS
  local got
  got=$(allows)
  [[ $got == "$2" ]] && ok "$1" || fail "$1: nono's profile in force allows '$got', want '$2'"
}

# --- A job dispatched just before the install (ONS-122) -------------------
fresh
deploy --commit "$before"
succeeded && in_force "before the narrowing, nono runs the wide profile" "$wide" || fail "before: exit $rc: $(tail -5 "$tmp/out")"
restarted nono && ok "and nono started on it" || fail "nono did not start: $(calls)"
printf 'ONS-122 -4\nONS-140 2\n' > "$stub/sortie/running"
deploy --commit "$narrow"
succeeded && ok "the narrowing's deploy succeeds while ONS-122 runs, never waiting for it" || fail "narrow: exit $rc: $(tail -5 "$tmp/out")"
in_force "nono keeps the harness's hosts, the union, while ONS-122, dispatched 4 s before the install, runs beside ONS-140, dispatched after it" "$wide"
restarted nono && fail "nono restarted while its narrowing waits: $(calls)" || ok "and neither nono restarts"
restarted nono-live-proof && fail "the live-proof nono restarted: $(calls)" || true
[[ $(pending) == *"ONS-122, dispatched"* && $(pending) != *ONS-140* ]] && ok "the host's deploy state names the pending narrowing and ONS-122" || fail "pending: '$(pending)'"
cmp -s "$home/nono/egress-profile.next.json" "$up/control-plane/nono/egress-profile.json" && ok "the kit's profile waits in egress-profile.next.json" || fail "next"
check "$narrow"
(( rc != 0 )) && grep -q "pending" "$tmp/check" && grep -q "ONS-122" "$tmp/check" \
  && ok "deploy.sh test-a --check reports the pending narrowing, names the job, and exits non-zero" || fail "check: exit $rc: $(cat "$tmp/check")"
grep -q "nono's narrowing to the kit's profile is pending" "$tmp/out" && ok "and the push says so" || fail "push: $(tail -3 "$tmp/out")"
deploy --commit "$narrow"
succeeded && in_force "a later deploy of the same commit while ONS-122 runs keeps the union" "$wide" || fail "again: exit $rc"
restarted nono && fail "it restarted nono: $(calls)" || ok "and restarts no nono"
echo 'ONS-140 2' > "$stub/sortie/running"
deploy --commit "$narrow"
succeeded && in_force "the first deploy after ONS-122 ends puts the credential hosts alone in force" "$narrowed" || fail "after ONS-122: exit $rc: $(tail -5 "$tmp/out")"
restarted nono && restarted nono-live-proof && ok "and restarts both nonos onto it" || fail "restarts: $(calls)"
cmp -s "$force" "$up/control-plane/nono/egress-profile.json" && [[ ! -e $home/nono/egress-profile.next.json && -z $(pending) ]] \
  && ok "the kit's profile is in force, and nothing is pending" || fail "after: pending '$(pending)'"
check "$narrow"
(( rc == 0 )) && ok "--check then reports no pending narrowing" || fail "check after: exit $rc: $(cat "$tmp/check")"
rm -f "$stub/sortie/running"

# --- Sortie kept its old workflow ----------------------------------------
fresh
deploy --commit "$before"
echo "environment.remote.egress.hosts[0].reason: is empty" > "$stub/sortie/workflow-fails"
deploy --commit "$narrow"
succeeded && in_force "a failed reload of the workflow keeps the union" "$wide" || fail "failed reload: exit $rc: $(tail -5 "$tmp/out")"
[[ $(pending) == *"reload of the workflow"*failed* ]] && ok "and the pending narrowing names the workflow's failure" || fail "pending: '$(pending)'"
rm "$stub/sortie/workflow-fails"
deploy --commit "$narrow"
in_force "once Sortie has loaded it, the next deploy narrows nono" "$narrowed"

# --- A Sortie that has not polled since it started ------------------------
fresh
deploy --commit "$before"
touch "$stub/sortie/unpolled"
deploy --commit "$narrow"
succeeded && in_force "a Sortie that has not polled since it started keeps the union" "$wide" || fail "unpolled: exit $rc"
[[ $(pending) == *"has not polled since it started"* ]] && ok "and the pending narrowing says so" || fail "pending: '$(pending)'"
rm "$stub/sortie/unpolled"

# --- An attempt queued before the install ---------------------------------
fresh
deploy --commit "$before"
echo 'ONS-150 -1' > "$stub/sortie/queue"
deploy --commit "$narrow"
in_force "an attempt queued before the install, waiting for a worker, keeps the union" "$wide"
[[ $(pending) == *"ONS-150 attempt 1, queued"* ]] && ok "and the pending narrowing names it" || fail "pending: '$(pending)'"
rm "$stub/sortie/queue"

# --- Nothing runs ----------------------------------------------------------
fresh
deploy --commit "$before"
deploy --commit "$narrow"
succeeded && in_force "with nothing running, one deploy narrows nono" "$narrowed" || fail "nothing runs: exit $rc: $(tail -5 "$tmp/out")"
grep -n "restart ${prefix}sortie.service" "$stub/calls" | cut -d: -f1 > "$tmp/s"; grep -n "restart ${prefix}nono.service" "$stub/calls" | cut -d: -f1 > "$tmp/n"
[[ -s $tmp/s && -s $tmp/n ]] && (( $(cat "$tmp/s") < $(cat "$tmp/n") )) && ok "Sortie restarts first, then nono, onto the credential hosts" || fail "order: $(calls)"
restarted workbench && fail "the changed workflow restarted the workbench: $(calls)" || ok "the changed workflow restarts Sortie, not the workbench"
deploy --commit "$narrow"
carriers=$(grep -E "^restart $prefix(nono|nono-live-proof|egress-gate|pomerium|worker)\.service$" "$stub/calls" || true)
succeeded && [[ -z $carriers ]] && ok "a second deploy of the same commit restarts no nono, nor any unit that carries the runs" || fail "second: $carriers"
in_force "and nono still serves the credential hosts alone" "$narrowed"
if restarted sortie || restarted workbench; then fail "a second deploy of the same commit restarted Sortie or the workbench: $(calls)"
else ok "nor Sortie, nor the workbench"; fi
echo rebuilt > "$stub/build-sortie"
deploy --commit "$narrow"
succeeded && restarted sortie && ! restarted workbench && ok "a changed Sortie binary restarts Sortie, not the workbench" || fail "Sortie's build: exit $rc, $(calls)"
in_force "and nono stays on the credential hosts alone" "$narrowed"
echo rebuilt > "$stub/vite-build"
deploy --commit "$narrow"
succeeded && restarted workbench && ! restarted sortie && ok "a changed workbench build restarts the workbench, not Sortie" || fail "workbench's build: exit $rc, $(calls)"
deploy --commit "$narrow"
if restarted sortie || restarted workbench; then fail "a deploy after those restarted Sortie or the workbench again: $(calls)"
else ok "and the deploy after them restarts neither"; fi
rm -f "$stub/build-sortie"; echo frontend > "$stub/vite-build"

# --- The deploy of an earlier commit ---------------------------------------
deploy --commit "$before"
succeeded && in_force "the deploy of an earlier commit puts the wider profile in force at once" "$wide" || fail "earlier: exit $rc"
restarted nono && [[ -z $(pending) ]] && ok "and restarts nono onto it, with nothing pending" || fail "earlier: $(calls), pending '$(pending)'"

# --- --no-start, then --start ---------------------------------------------
fresh
deploy --commit "$before"
deploy --commit "$narrow" --no-start
succeeded && in_force "--no-start leaves the union in force" "$wide" || fail "no-start: exit $rc: $(tail -5 "$tmp/out")"
[[ -z $(calls) ]] && ok "and starts nothing" || fail "no-start started: $(calls)"
[[ $(pending) == *"--no-start"* ]] && ok "and leaves the narrowing pending" || fail "pending: '$(pending)'"
rm -f "$stub/active/"*
deploy --start --commit "$narrow"
grep -n "${prefix}sortie.service" "$stub/calls" | head -1 | cut -d: -f1 > "$tmp/s"; grep -n "${prefix}nono.service" "$stub/calls" | head -1 | cut -d: -f1 > "$tmp/n"
[[ $rc == 0 && -s $tmp/s && -s $tmp/n ]] && (( $(cat "$tmp/s") < $(cat "$tmp/n") )) && ok "--start starts Sortie before nono" || fail "start: exit $rc, $(calls): $(tail -5 "$tmp/out")"
in_force "and narrows nono, with nothing running" "$narrowed"

# --- Deploy without a homelab checkout -------------------------------------
fresh
deploy --commit "$narrow"
succeeded && ok "the control host's step runs with ORTUS_NOVA_HOMELAB_SRC unset" || fail "homelab: exit $rc: $(tail -5 "$tmp/out")"
grep -q HOMELAB_SRC "$home/host.env" && fail "the control host's settings name a homelab checkout" || true
[[ -s $home/sortie/WORKFLOW.md ]] && grep -q '^        - {host: mcp.firecrawl.dev, ' "$home/sortie/WORKFLOW.md" \
  && ! grep -qE '\$\{ORTUS_NOVA_[A-Z_]+\}' "$home/sortie/WORKFLOW.md" \
  && ok "it renders the workflow, which offers the harness's hosts" || fail "no rendered workflow"
[[ -s $force ]] && in_force "and nono's profile" "$narrowed"
if grep -i homelab "$stub/git.log" | grep -E 'clone|fetch|pull|ls-remote|worktree|archive|show'; then fail "a git call reaches homelab"
elif grep -i homelab "$stub/curl.log"; then fail "a request reaches homelab"
elif [[ -e $home/homelab ]]; then fail "the step made a homelab worktree"
else ok "and fetches nothing from homelab"; fi
exit $failed
