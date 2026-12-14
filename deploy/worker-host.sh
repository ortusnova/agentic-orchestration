#!/usr/bin/env bash
# On p1: add a worker host to the control plane's front, or remove one
# (README.md "Worker hosts"). Each worker host gets a client certificate from
# the control plane's CA, and Pomerium names the worker to Sortie from it;
# no tunnel, no port of its own (design D18).
#
#   deploy/worker-host.sh ENV add HOST         issue worker host HOST of ENV a certificate from
#                                              ENV's CA and copy it there, over the SSH
#                                              destination ENV's file declares for HOST
#   deploy/worker-host.sh ENV remove NAME      revoke NAME's certificate: Pomerium refuses it on
#                                              every route from then on
#   deploy/worker-host.sh ENV list             each listed worker, its expiry and its routes
#   deploy/worker-host.sh ENV carry HOST       copy every merge record of HOST's Sortie
#                                              into p1's, before HOST's Sortie stops
#
# HOST is a worker host of the environment file; it is reached by the SSH
# destination the file declares for it, which must work without a prompt
# (`ssh -o BatchMode=yes HOST true`). Run deploy.sh first: it sets up the
# CA and Pomerium. Nothing here restarts Sortie; Pomerium restarts onto the
# new worker list, so each worker's requests in flight are cut once and
# its daemon dials again.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
die() { printf 'worker-host.sh: %s\n' "$*" >&2; exit 1; }
usage() { die "usage: $0 ENV add HOST | ENV remove NAME | ENV list | ENV carry HOST"; }
[[ $# -gt 0 ]] || usage
ENV_NAME=$1
shift
# shellcheck source=names.sh
. "$KIT/names.sh"
env_load "$ENV_NAME"
# The environment file, through the loader: the hosts, what each runs and
# how this host reaches each (design D2, D3).
THIS_HOST=$(hostname -s | tr '[:upper:]' '[:lower:]')
env_file_load "$ENV_NAME" "$THIS_HOST" || die "environment $ENV_NAME: see above"
[[ $THIS_HOST == "$ORTUS_NOVA_ENV_CONTROL_HOST" ]] || die "$THIS_HOST does not run control in environment $ENV_NAME: run this on $ORTUS_NOVA_ENV_CONTROL_HOST"
# destination NAME: NAME's SSH destination in the environment file.
destination() {
  local pair
  for pair in $ORTUS_NOVA_ENV_HOST_SSH; do
    [[ ${pair%%=*} == "$1" ]] && { echo "${pair#*=}"; return 0; }
  done
  return 1
}
[[ -s $ORTUS_NOVA_HOME/$ORTUS_NOVA_SETTINGS_FILE ]] || die "$ORTUS_NOVA_HOME/$ORTUS_NOVA_SETTINGS_FILE is missing: run deploy/deploy.sh $ENV_NAME first"
# A worker host's state directory, as its own shell sees it (names.sh).
WORKER_HOST_HOME=$ORTUS_NOVA_WORKER_HOST_HOME
# shellcheck source=front-config.sh
. "$KIT/front-config.sh"
# shellcheck source=deploy-state.sh
. "$KIT/deploy-state.sh"

# front_ready: deploy.sh has set up the CA and cpctl.
front_ready() {
  [[ -x $ORTUS_NOVA_HOME/bin/cpctl && -s $ORTUS_NOVA_CP_HOME/settings.json ]] \
    || die "the control plane's front is not set up: run deploy/deploy.sh first"
}

# apply: Pomerium follows the worker list cpctl rendered.
apply() {
  if systemctl --user is-enabled -q "${ORTUS_NOVA_UNIT_PREFIX}pomerium.service" 2>/dev/null; then
    systemctl --user restart "${ORTUS_NOVA_UNIT_PREFIX}pomerium.service"
  fi
}

cmd=${1:-}
[[ $# -gt 0 ]] && shift
case $cmd in
  add)
    [[ $# == 1 ]] || usage
    name=$1
    # Only a worker host the environment file declares (design D5, check 1),
    # reached by the destination the file gives it.
    [[ " $ORTUS_NOVA_ENV_WORKER_HOSTS " == *" $name "* ]] \
      || die "$name is not a worker host of environment $ENV_NAME ($ORTUS_NOVA_ENV_FILE declares workers: $ORTUS_NOVA_ENV_WORKER_HOSTS)"
    [[ $name == "$ORTUS_NOVA_ENV_CONTROL_HOST" ]] && die "$name is the control host: its deploy issues its own worker's certificate"
    host=$(destination "$name")
    front_ready
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$host" true || die "ssh $host does not work without a prompt"
    cpctl worker issue "$name" > /dev/null || die "could not issue $name a certificate"
    dir=$ORTUS_NOVA_CP_HOME/workers/$name
    # The certificate and its key, the CA that signs Pomerium's, the egress
    # CA's certificate, so the worker's machines trust nono's interception
    # (its key stays on p1), and Pomerium's URL. The key is the one secret
    # a worker host keeps; it leaves p1 only here, and p1 deletes its copy.
    ssh -o BatchMode=yes "$host" "mkdir -p -m 700 $ORTUS_NOVA_WORKER_HOST_CONFIG" || die "could not reach $host"
    copy() { # copy FILE NAME MODE
      ssh -o BatchMode=yes "$host" "umask 077 && cat > $ORTUS_NOVA_WORKER_HOST_CONFIG/$2.tmp && chmod $3 $ORTUS_NOVA_WORKER_HOST_CONFIG/$2.tmp && mv $ORTUS_NOVA_WORKER_HOST_CONFIG/$2.tmp $ORTUS_NOVA_WORKER_HOST_CONFIG/$2" < "$1" \
        || die "could not copy $2 to $host"
    }
    copy "$dir/worker.crt" "${ORTUS_NOVA_WORKER_TLS_FILES[0]}" 644
    copy "$dir/worker.key" "${ORTUS_NOVA_WORKER_TLS_FILES[1]}" 600
    copy "$dir/ca.crt" "${ORTUS_NOVA_WORKER_TLS_FILES[2]}" 644
    copy "$ORTUS_NOVA_HOME/egress-ca/ca.crt" egress-ca.crt 644
    # The environment's control URL (design D5, check 2), which the host's
    # deploy compares with its environment file.
    copy <(printf '%s\n' "$ORTUS_NOVA_ENV_CONTROL_URL") control-plane-url 644
    # When a Hatchet tenant bearer token or dedicated mTLS Hatchet URL is
    # staged on the control host, distribute them beside the worker mTLS cert
    # so worker-daemon connects to Hatchet over Pomerium downstream_mtls.
    hatchet_tok=${ORTUS_NOVA_HATCHET_TOKEN_FILE:-$ORTUS_NOVA_HOME/hatchet-token}
    if [[ -s $hatchet_tok ]]; then
      copy "$hatchet_tok" hatchet-token 600
    fi
    if [[ -n ${ORTUS_NOVA_HATCHET_URL:-} ]]; then
      copy <(printf '%s\n' "$ORTUS_NOVA_HATCHET_URL") hatchet-url 644
    fi
    rm -f "$dir/worker.key"
    apply
    echo "worker $name: $host holds its certificate (~/$ORTUS_NOVA_WORKER_HOST_CONFIG); the next deploy/deploy.sh $ENV_NAME dials $ORTUS_NOVA_ENV_CONTROL_URL from it"
    ;;
  remove)
    [[ $# == 1 ]] || usage
    name=$1
    [[ $name =~ $FRONT_WORKER_NAME ]] || die "no worker $name"
    [[ $name == "$ORTUS_NOVA_ENV_CONTROL_HOST" ]] && die "$name is the control host's own worker, which its deploy runs"
    front_ready
    cpctl worker revoke "$name" > /dev/null || die "no worker $name"
    # A token the stage-1 edge's add minted for its notifications.
    rm -f "$ORTUS_NOVA_HOME/notify-tokens/$name.token"
    rm -rf "${ORTUS_NOVA_HOME:?}/hosts/$name"
    apply
    echo "revoked worker $name: Pomerium refuses its certificate on every route"
    ;;
  carry)
    # Before a worker host's Sortie stops (its move from the homelab
    # profile), p1's Sortie must hold every merge record it holds, or a
    # story blocked by a story that merged there waits on p1 for ever
    # (awaiting_merge_record). Run it again after a merge there; the host's
    # deploy.sh refuses to stop its Sortie until no record is left behind.
    [[ $# == 1 ]] || usage
    host=$1
    [[ $host =~ ^[A-Za-z0-9._@-]+$ ]] || die "HOST must be a plain SSH destination: $host"
    db=$ORTUS_NOVA_HOME/sortie/.sortie.db
    [[ -s $db ]] || die "p1's Sortie has no database at $db"
    rows=$(ssh -o BatchMode=yes "$host" python3 - dump "$WORKER_HOST_HOME/sortie/.sortie.db" < "$KIT/merges.py") \
      || die "could not read the merge records of $host's Sortie"
    carried=$(python3 "$KIT/merges.py" load "$db" <<< "$rows") || die "could not add $host's merge records to p1's Sortie"
    ssh -o BatchMode=yes "$host" "mkdir -p $WORKER_HOST_HOME && cat > $WORKER_HOST_HOME/merges-carried.json" <<< "$carried" \
      || die "could not tell $host which merge records p1's Sortie holds"
    n=$(python3 -c 'import json, sys; print(len(json.load(sys.stdin)))' <<< "$carried")
    echo "p1's Sortie holds the $n merge record(s) of $host's Sortie; on $host, deploy/deploy.sh $ENV_NAME may stop it now"
    ;;
  list)
    [[ $# == 0 ]] || usage
    front_ready
    cpctl worker list
    ;;
  *) usage ;;
esac
