# shellcheck shell=bash
# How a change to nono's hosts reaches nono on the control host (spec store
# credential-egress, "A deploy narrows nono only after the offers carry the
# hosts it drops", design D20). Sourced by deploy.sh and
# test-nono-rollout.sh.
#
# A job's offer is made when it is dispatched, from the workflow Sortie had
# loaded then, and the job keeps it to its end, across Sortie's restarts. A
# host that leaves nono's profile for the offer's policy (as the harness's
# hosts did) is reached directly only by a job whose offer has it: a job
# dispatched before Sortie loaded the workflow that offers it reaches it
# through nono or not at all (ONS-122, dispatched 4 s before Sortie
# restarted on that workflow, while nono was already cut).
#
# So nono runs the profile in force, $ORTUS_NOVA_HOME/nono/egress-profile.json
# (run-nono.sh), not the kit's (control-plane/nono/egress-profile.json):
#
#   - A kit profile that only adds hosts, or changes none, goes in force at
#     once (nono_stage).
#   - One that removes hosts waits in egress-profile.next.json, and the
#     profile in force is the kit's with every host nono allowed before:
#     the union. The narrowing is pending, with its reason in
#     $ORTUS_NOVA_HOME/nono/pending, which the host's deploy state names
#     (deploy-state.sh, pending_narrowing) and deploy.sh ENV --check reports.
#   - nono_narrow puts the kit's profile in force only when Sortie's state
#     API shows that health.workflow passes, with last_success_at at or
#     after the workflow's install (nono_workflow_install); a poll after
#     that install and after Sortie's started_at (Sortie re-adopts the runs
#     it restored before its first poll); and no running or queued attempt
#     dispatched before the install, so none holds an earlier offer. Else
#     the narrowing stays pending, and a later deploy.sh of the same commit
#     narrows nono once the condition holds. It waits only for Sortie's
#     next poll (ORTUS_NOVA_NONO_POLL_WAIT seconds, 30), never for a run.
#
# Needs ORTUS_NOVA_HOME, ORTUS_NOVA_SORTIE_PORT, ROOT (the kit's checkout),
# python3, curl and systemctl.

nono_dir() { echo "$ORTUS_NOVA_HOME/nono"; }
nono_profile() { echo "$(nono_dir)/egress-profile.json"; }
nono_next() { echo "$(nono_dir)/egress-profile.next.json"; }
nono_pending_file() { echo "$(nono_dir)/pending"; }
nono_installed_file() { echo "$(nono_dir)/workflow-installed"; }

# nono_pending: why nono's narrowing waits, or nothing when none does.
nono_pending() { cat "$(nono_pending_file)" 2> /dev/null || true; }

# nono_now: the time, UTC, to the nanosecond, as Sortie writes its times.
nono_now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }

# nono_py MODE ARG...: the rollout's JSON work.
#   removed FORCE KIT  each host FORCE allows and KIT does not
#   union FORCE KIT    KIT, allowing every host FORCE allows too; nothing
#                      when FORCE allows KIT's hosts already, with KIT's
#                      credentials, so nono keeps running FORCE
#   ready INSTALL      from the state API on stdin: "ready", or why not
nono_py() {
  python3 -c "$(cat <<'EOF'
import json, re, sys
from datetime import datetime, timezone

def when(s):
    m = re.match(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)$", s if isinstance(s, str) else "")
    if not m:
        return None
    zone = "+00:00" if m.group(3) == "Z" else m.group(3)
    return datetime.fromisoformat(m.group(1) + ((m.group(2) or ".0") + "000000")[:7] + zone).astimezone(timezone.utc)

def hosts(p):
    return set((p.get("network") or {}).get("allow_domain") or [])

mode, args = sys.argv[1], sys.argv[2:]
if mode == "removed":
    force, kit = (json.load(open(f)) for f in args)
    print("\n".join(sorted(hosts(force) - hosts(kit))))
elif mode == "union":
    force, kit = (json.load(open(f)) for f in args)
    if hosts(kit) <= hosts(force) and dict(kit["network"], allow_domain=None) == dict(force.get("network") or {}, allow_domain=None):
        sys.exit(0)
    kit["network"]["allow_domain"] = sorted(hosts(kit) | hosts(force))
    meta = kit.setdefault("meta", {})
    note = "While its narrowing is pending (deploy/nono-rollout.sh), it also allows every host nono allowed before."
    if note not in meta.get("description", ""):
        meta["description"] = (meta.get("description", "") + " " + note).strip()
    print(json.dumps(kit, indent=2))
elif mode == "ready":
    install, state = when(args[0]), json.load(sys.stdin)
    health = state.get("health") or {}
    wf = health.get("workflow") or {}
    if wf.get("status") != "pass":
        print("Sortie's reload of the workflow installed at %s failed (health.workflow %s: %s), so it still offers the workflow before it"
              % (args[0], wf.get("status"), wf.get("error") or "no error given"))
        sys.exit(0)
    loaded = when(wf.get("last_success_at"))
    if install is None or loaded is None or loaded < install:
        print("Sortie has not loaded the workflow installed at %s (health.workflow.last_success_at %s)" % (args[0], wf.get("last_success_at")))
        sys.exit(0)
    started = when(state.get("started_at"))
    polled = when((health.get("poll") or {}).get("checked_at"))
    if started is None or polled is None or polled < started or polled < install:
        print("Sortie has not polled since it started (%s) and loaded the workflow installed at %s (last poll %s), so it may not show every run it holds yet"
              % (state.get("started_at"), args[0], (health.get("poll") or {}).get("checked_at")))
        sys.exit(0)
    earlier = []
    for r in state.get("running") or []:
        r = r if isinstance(r, dict) else {}
        at = r.get("dispatched_at") or r.get("started_at")
        t = when(at)
        if t is None or t < install:
            earlier.append("%s, dispatched %s, runs" % (r.get("issue_identifier") or "a job", at))
    for q in ((state.get("workers") or {}).get("queue")) or []:
        q = q if isinstance(q, dict) else {}
        job = q.get("job") or {}
        t = when(q.get("queued_at"))
        if t is None or t < install:
            earlier.append("%s attempt %s, queued %s, waits for a worker"
                           % ((job.get("issue") or {}).get("identifier") or job.get("id") or "a job", job.get("attempt"), q.get("queued_at")))
    if earlier:
        print("%s with an offer from before the workflow installed at %s" % ("; ".join(earlier), args[0]))
    else:
        print("ready")
EOF
)" "$@"
}

# nono_workflow_install RENDERED WORKFLOW: put RENDERED in place as
# WORKFLOW, Sortie's workflow. When its content changed, the time of its
# install is recorded, just before it goes in place: a job dispatched
# before then may hold an offer of the workflow before it.
nono_workflow_install() {
  local rendered=$1 wf=$2 sum rec
  rec=$(nono_installed_file)
  mkdir -p "$(nono_dir)"
  sum=$(sha256sum < "$rendered" | cut -d' ' -f1)
  if [[ -s $wf && $(sed -n 1p "$rec" 2> /dev/null) == "$sum" ]] && cmp -s "$rendered" "$wf"; then
    rm -f "$rendered"
    return 0
  fi
  printf '%s\n%s\n' "$sum" "$(nono_now)" > "$rec.tmp" && mv "$rec.tmp" "$rec"
  mv "$rendered" "$wf"
}

# nono_installed_at: when Sortie's workflow was last installed.
nono_installed_at() { sed -n 2p "$(nono_installed_file)" 2> /dev/null; }

# nono_stage KIT_PROFILE [PREVIOUS_COMMIT]: put in force what nono may run
# now. PREVIOUS_COMMIT is the kit's commit this host ran before this
# deploy: nono may still run that commit's profile (a kit before the
# rollout ran it from the checkout, as one that a failed deploy went back
# to does), so its hosts count as in force too.
nono_stage() {
  local kit=$1 prev=${2:-} force next removed
  force=$(nono_profile) next=$(nono_next)
  mkdir -p "$(nono_dir)"
  [[ -s $force ]] || cp "$kit" "$force"
  if [[ -n $prev ]] && git -C "$ROOT" show "$prev:control-plane/nono/egress-profile.json" > "$force.prev" 2> /dev/null && [[ -s $force.prev ]]; then
    removed=$(nono_py removed "$force.prev" "$force") || { rm -f "$force.prev"; return 1; }
    if [[ -n $removed ]]; then
      nono_py union "$force.prev" "$force" > "$force.tmp" || { rm -f "$force.prev" "$force.tmp"; return 1; }
      if [[ -s $force.tmp ]]; then mv "$force.tmp" "$force"; else rm -f "$force.tmp"; fi
      echo "nono may still run the profile of ${prev:0:12}: its hosts $(paste -sd' ' <<< "$removed") count as in force" >&2
    fi
  fi
  rm -f "$force.prev"
  removed=$(nono_py removed "$force" "$kit") || return 1
  if [[ -z $removed ]]; then
    cmp -s "$kit" "$force" || cp "$kit" "$force"
    rm -f "$next" "$(nono_pending_file)"
    return 0
  fi
  cmp -s "$kit" "$next" || cp "$kit" "$next"
  nono_py union "$force" "$kit" > "$force.tmp" || { rm -f "$force.tmp"; return 1; }
  if [[ ! -s $force.tmp ]] || cmp -s "$force.tmp" "$force"; then rm -f "$force.tmp"; else mv "$force.tmp" "$force"; fi
  nono_hold "Sortie has not been asked yet whether its offers carry them"
}

# nono_hold REASON: the narrowing waits, for REASON.
nono_hold() {
  local removed
  [[ -s $(nono_next) ]] || return 0
  removed=$(nono_py removed "$(nono_profile)" "$(nono_next)" | paste -sd' ')
  printf '%s\n' "nono's narrowing to the kit's profile is pending, and nono keeps ${removed:-the hosts it drops}: $1" > "$(nono_pending_file)"
  nono_pending >&2
}

# nono_state: Sortie's state API.
nono_state() { curl -sf --max-time 10 "http://127.0.0.1:$ORTUS_NOVA_SORTIE_PORT/api/v1/state"; }

# nono_narrow: put the pending kit profile in force once Sortie's state
# shows that the offers carry the hosts it drops (above); else keep the
# union, and the reason. With nothing pending it asks Sortie nothing.
nono_narrow() {
  local next install verdict='' state i wait=${ORTUS_NOVA_NONO_POLL_WAIT:-30}
  next=$(nono_next)
  if [[ ! -s $next ]]; then
    rm -f "$(nono_pending_file)"
    return 0
  fi
  install=$(nono_installed_at)
  if [[ -z $install ]]; then
    nono_hold "no install of Sortie's workflow is recorded ($(nono_installed_file))"
    return 0
  fi
  for (( i = 0; ; i++ )); do
    if ! state=$(nono_state); then
      verdict="Sortie's state API (127.0.0.1:$ORTUS_NOVA_SORTIE_PORT/api/v1/state) did not answer"
    else
      verdict=$(nono_py ready "$install" <<< "$state") || verdict="Sortie's state API answered what the kit cannot read"
    fi
    # Only Sortie's next poll is waited for, never a run.
    if [[ $verdict != "Sortie has not polled since"* && $verdict != "Sortie has not loaded"* ]] || (( i >= wait )); then
      break
    fi
    sleep 1
  done
  if [[ $verdict != ready ]]; then
    nono_hold "$verdict"
    return 0
  fi
  cp "$next" "$(nono_profile)"
  rm -f "$next" "$(nono_pending_file)"
  echo "nono's profile in force is the kit's now: Sortie offers the hosts it dropped since the workflow installed at $install, and no running or queued attempt holds an earlier offer" >&2
}
