#!/usr/bin/env bash
# Rehearse an agentic-orchestration PR revision in a disposable ENV=vm CoW
# Talos/Flux cluster via homelab's shared warm-vm-app-rehearsal.sh
# (openspec ci-mandatory-vm-rehearsal). Strictly ENV=vm; zero metal secrets.
set -euo pipefail

AO_ROOT=$(cd "$(dirname "$0")/../.." && pwd)
ENV=${ENV:-vm}
HOMELAB_REPO=${HOMELAB_DIR:-$HOME/dev/homelab}
ESTATE_REPO=${HOMELAB_ESTATE_DIR:-${ESTATE_DIR:-}}
APP=${APP:-agent-factory}
DRY_RUN=0

while (( $# )); do
  case $1 in
    --env)
      ENV=${2:?missing value for --env}
      shift 2
      ;;
    --homelab-dir)
      HOMELAB_REPO=${2:?missing value for --homelab-dir}
      shift 2
      ;;
    --estate-dir)
      ESTATE_REPO=${2:?missing value for --estate-dir}
      shift 2
      ;;
    --app)
      APP=${2:?missing value for --app}
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    *)
      echo "warm-vm-rehearsal: unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ $ENV != vm ]]; then
  echo "warm-vm-rehearsal: ENV=$ENV is refused (only ENV=vm is allowed; zero metal credentials)" >&2
  exit 2
fi
if [[ -n ${HOMELAB_YUBIKEY_STAND_IN:-} ]]; then
  echo "warm-vm-rehearsal: HOMELAB_YUBIKEY_STAND_IN must not be set" >&2
  exit 2
fi
if [[ ${SOPS_AGE_KEY_FILE:-} == *metal-sops* ]]; then
  echo "warm-vm-rehearsal: refusing SOPS_AGE_KEY_FILE pointing to metal-sops" >&2
  exit 2
fi
unset METAL_SOPS_IDENTITY SOPS_AGE_KEY_FILE

helper="$HOMELAB_REPO/scripts/vmhost/warm-vm-app-rehearsal.sh"
if [[ ! -x $helper ]]; then
  echo "warm-vm-rehearsal: missing executable homelab helper: $helper (set HOMELAB_DIR)" >&2
  exit 1
fi
if [[ -z $ESTATE_REPO ]]; then
  echo "warm-vm-rehearsal: estate checkout path required (pass --estate-dir or set ESTATE_DIR / HOMELAB_ESTATE_DIR)" >&2
  exit 1
fi
if [[ ! -d $ESTATE_REPO ]]; then
  echo "warm-vm-rehearsal: missing estate checkout: $ESTATE_REPO (pass --estate-dir or set ESTATE_DIR / HOMELAB_ESTATE_DIR)" >&2
  exit 1
fi

args=(--app "$APP" --estate-dir "$ESTATE_REPO" --ao-dir "$AO_ROOT")
if (( DRY_RUN )); then
  args+=(--dry-run)
fi

exec "$helper" "${args[@]}"
