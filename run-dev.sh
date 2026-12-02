#!/usr/bin/env bash
# Manually run the Ortus Nova dev stack in the foreground from the repo root.
#
# Usage:
#   ./run-dev.sh                Start all Ortus Nova dev services + periodic loops
#   ./run-dev.sh --no-periodic  Start only the 7 long-running services (skip
#                               store-sync, live-proofs, and previews loops)
#
# All services run in dedicated process groups owned by this script. Stopping
# this script (Ctrl-C, SIGTERM, SIGHUP, or exit) cleanly terminates every
# service and stops the Pomerium podman container. No systemd units are used.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ORTUS_NOVA_ENV=${ORTUS_NOVA_ENV:-dev}
ORTUS_NOVA_HOME=${ORTUS_NOVA_HOME:-$HOME/.local/share/ortus-nova/$ORTUS_NOVA_ENV}
export ORTUS_NOVA_ENV ORTUS_NOVA_HOME

WITH_PERIODIC=1
while (( $# > 0 )); do
  case $1 in
    --no-periodic) WITH_PERIODIC=0 ;;
    -h|--help)
      sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "run-dev.sh: unknown option: $1 (try --help)" >&2
      exit 2
      ;;
  esac
  shift
done

say() { printf '\033[1m==> [run-dev] %s\033[0m\n' "$*"; }
die() { printf 'run-dev.sh: %s\n' "$*" >&2; exit 1; }

# Resolve the deploy scripts directory: prefer explicit override, then the
# deployed live kit under $ORTUS_NOVA_HOME/kit/deploy, then $ROOT/deploy.
if [[ -n ${ORTUS_NOVA_KIT_DEPLOY:-} ]]; then
  KIT_DEPLOY=$ORTUS_NOVA_KIT_DEPLOY
elif [[ -x $ORTUS_NOVA_HOME/kit/deploy/run-sortie.sh ]]; then
  KIT_DEPLOY=$ORTUS_NOVA_HOME/kit/deploy
elif [[ -x $ROOT/deploy/run-sortie.sh ]]; then
  KIT_DEPLOY=$ROOT/deploy
else
  die "could not find deploy scripts (checked $ORTUS_NOVA_HOME/kit/deploy and $ROOT/deploy)"
fi

# shellcheck source=/dev/null
. "$KIT_DEPLOY/names.sh"
env_load "$ORTUS_NOVA_ENV"

for script in run-nono.sh run-sortie.sh run-egress-gate.sh run-pomerium.sh run-workbench.sh; do
  [[ -x $KIT_DEPLOY/$script ]] || die "missing executable: $KIT_DEPLOY/$script"
done
[[ -x $ORTUS_NOVA_HOME/bin/worker-daemon ]] || die "missing executable: $ORTUS_NOVA_HOME/bin/worker-daemon"
[[ -f $ORTUS_NOVA_HOME/worker.json ]] || die "missing worker config: $ORTUS_NOVA_HOME/worker.json"

POMERIUM_CONTAINER=${ORTUS_NOVA_PODMAN_PREFIX}pomerium

declare -a PGIDS=()
declare -a NAMES=()
STOPPING=0

start_service() {
  local name=$1
  shift
  # In a non-interactive script (set +m), a background subshell is not a
  # process group leader, so `exec setsid` creates a new session & process
  # group with PGID == $! without forking.
  (exec setsid "$@") > >(sed -u "s/^/[$name] /") 2>&1 &
  local pid=$!
  PGIDS+=("$pid")
  NAMES+=("$name")
  say "Started $name (pgid=$pid)"
}

start_periodic() {
  local name=$1 interval=$2 initial_delay=$3
  shift 3
  (
    # shellcheck disable=SC2016
    exec setsid bash -c '
      name=$1; interval=$2; delay=$3; shift 3
      trap "exit 0" INT TERM HUP
      if (( delay > 0 )); then
        sleep "$delay" &
        wait $! || exit 0
      fi
      while true; do
        "$@" || printf "[%s] pass exited %d\n" "$name" "$?" >&2
        sleep "$interval" &
        wait $! || exit 0
      done
    ' _ "$name" "$interval" "$initial_delay" "$@"
  ) > >(sed -u "s/^/[$name] /") 2>&1 &
  local pid=$!
  PGIDS+=("$pid")
  NAMES+=("$name")
  say "Started periodic loop $name (every ${interval}s, pgid=$pid)"
}

stop_all() {
  (( STOPPING )) && return 0
  STOPPING=1
  trap - INT TERM HUP EXIT
  say "Stopping all Ortus Nova ($ORTUS_NOVA_ENV) services..."

  # Send SIGTERM to every service process group (reverse startup order).
  local i pg
  for (( i=${#PGIDS[@]}-1; i>=0; i-- )); do
    pg=${PGIDS[$i]}
    kill -TERM -- "-$pg" 2>/dev/null || true
    kill -TERM "$pg" 2>/dev/null || true
  done

  # Explicitly stop the Pomerium container if podman is still holding it.
  if command -v podman >/dev/null 2>&1; then
    podman stop -t 10 "$POMERIUM_CONTAINER" >/dev/null 2>&1 || true
  fi

  # Wait up to 10 seconds for graceful exit before escalating to SIGKILL.
  local deadline=$(( SECONDS + 10 ))
  while (( SECONDS < deadline )); do
    local alive=0
    for pg in "${PGIDS[@]}"; do
      if kill -0 -- "-$pg" 2>/dev/null || kill -0 "$pg" 2>/dev/null; then
        alive=1
        break
      fi
    done
    (( alive == 0 )) && break
    sleep 0.25
  done

  for pg in "${PGIDS[@]}"; do
    kill -KILL -- "-$pg" 2>/dev/null || true
    kill -KILL "$pg" 2>/dev/null || true
  done

  if command -v podman >/dev/null 2>&1; then
    podman rm -f "$POMERIUM_CONTAINER" >/dev/null 2>&1 || true
  fi

  wait 2>/dev/null || true
  say "All services stopped."
}

trap stop_all INT TERM HUP EXIT

# Clean up any stale Pomerium container before starting.
if command -v podman >/dev/null 2>&1; then
  podman rm -f "$POMERIUM_CONTAINER" >/dev/null 2>&1 || true
fi

say "Starting Ortus Nova ($ORTUS_NOVA_ENV) using $KIT_DEPLOY"

start_service nono "$KIT_DEPLOY/run-nono.sh"
start_service nono-live-proof "$KIT_DEPLOY/run-nono.sh" live-proof
start_service sortie "$KIT_DEPLOY/run-sortie.sh"
SORTIE_PGID=${PGIDS[-1]}

say "Waiting for Sortie on 127.0.0.1:$ORTUS_NOVA_SORTIE_PORT/readyz ..."
ready=0
for _ in $(seq 60); do
  if ! kill -0 "$SORTIE_PGID" 2>/dev/null; then
    die "sortie exited before becoming ready"
  fi
  if curl -sf -o /dev/null "http://127.0.0.1:$ORTUS_NOVA_SORTIE_PORT/readyz"; then
    ready=1
    break
  fi
  sleep 1
done
(( ready == 1 )) || die "sortie did not become ready within 60s"

if [[ -x $KIT_DEPLOY/supervisor.sh ]]; then
  "$KIT_DEPLOY/supervisor.sh" "$ORTUS_NOVA_ENV" repause || true
fi

start_service egress-gate "$KIT_DEPLOY/run-egress-gate.sh"
start_service pomerium "$KIT_DEPLOY/run-pomerium.sh"
start_service workbench "$KIT_DEPLOY/run-workbench.sh"
start_service worker env \
  "PATH=$ORTUS_NOVA_HOME/bin:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin" \
  "$ORTUS_NOVA_HOME/bin/worker-daemon" run -config "$ORTUS_NOVA_HOME/worker.json"

if (( WITH_PERIODIC )); then
  [[ -x $KIT_DEPLOY/store-sync.sh ]] && start_periodic store-sync 60 60 "$KIT_DEPLOY/store-sync.sh"
  [[ -x $KIT_DEPLOY/run-live-proofs.sh ]] && start_periodic live-proofs 60 120 "$KIT_DEPLOY/run-live-proofs.sh"
  [[ -x $KIT_DEPLOY/run-previews.sh ]] && start_periodic previews 60 120 "$KIT_DEPLOY/run-previews.sh"
fi

say "Ready: workbench http://127.0.0.1:$ORTUS_NOVA_WORKBENCH_PORT | sortie http://127.0.0.1:$ORTUS_NOVA_SORTIE_PORT | pomerium ${ORTUS_NOVA_CP_PUBLIC_URL:-https://p1:8443}"
say "Press Ctrl-C (or send SIGTERM) to stop all services."

wait
