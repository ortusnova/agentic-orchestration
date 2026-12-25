#!/usr/bin/env bash
# Rehearse an agentic-orchestration PR revision in a disposable ENV=vm CoW
# cluster via an operator-supplied rehearsal helper script.
# Strictly ENV=vm; zero production/metal credentials or operator defaults.
set -euo pipefail

AO_ROOT=$(cd "$(dirname "$0")/../.." && pwd)
ENV=${ENV:-vm}
INFRA_REPO=${INFRA_DIR:-}
ESTATE_REPO=${ESTATE_DIR:-}
APP=${REHEARSAL_APP:-}
REHEARSAL_HELPER=${REHEARSAL_HELPER:-}
DRY_RUN=0

while (( $# )); do
  case $1 in
    --env)
      ENV=${2:?missing value for --env}
      shift 2
      ;;
    --infra-dir)
      INFRA_REPO=${2:?missing value for --infra-dir}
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
    --helper)
      REHEARSAL_HELPER=${2:?missing value for --helper}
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
  echo "warm-vm-rehearsal: ENV=$ENV is refused (only ENV=vm is allowed; zero production credentials)" >&2
  exit 2
fi
if [[ -n ${PROD_YUBIKEY_STAND_IN:-} ]]; then
  echo "warm-vm-rehearsal: PROD_YUBIKEY_STAND_IN must not be set" >&2
  exit 2
fi
if [[ ${SOPS_AGE_KEY_FILE:-} == *metal-sops* || ${SOPS_AGE_KEY_FILE:-} == *prod-sops* ]]; then
  echo "warm-vm-rehearsal: refusing SOPS_AGE_KEY_FILE pointing to production/metal SOPS keys" >&2
  exit 2
fi
unset PROD_SOPS_IDENTITY SOPS_AGE_KEY_FILE

if [[ -z $REHEARSAL_HELPER ]]; then
  if [[ -z $INFRA_REPO ]]; then
    echo "warm-vm-rehearsal: set INFRA_DIR / --infra-dir or REHEARSAL_HELPER / --helper" >&2
    exit 1
  fi
  REHEARSAL_HELPER="$INFRA_REPO/scripts/vmhost/warm-vm-app-rehearsal.sh"
fi
if [[ ! -x $REHEARSAL_HELPER ]]; then
  echo "warm-vm-rehearsal: missing executable rehearsal helper: $REHEARSAL_HELPER" >&2
  exit 1
fi
if [[ -z $APP ]]; then
  echo "warm-vm-rehearsal: application name required (pass --app or set REHEARSAL_APP)" >&2
  exit 1
fi
if [[ -z $ESTATE_REPO ]]; then
  echo "warm-vm-rehearsal: estate checkout path required (pass --estate-dir or set ESTATE_DIR)" >&2
  exit 1
fi
if [[ ! -d $ESTATE_REPO ]]; then
  echo "warm-vm-rehearsal: missing estate checkout: $ESTATE_REPO (pass --estate-dir or set ESTATE_DIR)" >&2
  exit 1
fi

args=(--app "$APP" --estate-dir "$ESTATE_REPO" --ao-dir "$AO_ROOT")
if (( DRY_RUN )); then
  args+=(--dry-run)
fi

exec "$REHEARSAL_HELPER" "${args[@]}"
