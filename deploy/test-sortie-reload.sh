#!/usr/bin/env bash
# shellcheck disable=SC2015 # ok and fail always succeed
# What nono's narrowing reads of Sortie (spec store credential-egress,
# design D20; nono-rollout.sh), checked on the Sortie the kit pins: the
# sortie/ submodule, unless SORTIE_SRC names another checkout. Sortie runs
# here on a file tracker and the mock agent; GET /api/v1/state shows that a
# successful load of WORKFLOW.md moves health.workflow.last_success_at and
# leaves the check passing, and that a failed reload leaves last_success_at
# where it was, with the check failing. Without a checkout it skips, as
# test-review-gate.sh does; ORTUS_NOVA_TEST_NO_SKIP=1 makes that a failure.
set -euo pipefail

KIT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
src=${SORTIE_SRC:-$KIT/../sortie}
if [[ ! -f $src/internal/workflow/manager.go ]]; then
  if [[ -n ${SORTIE_SRC:-} || ${ORTUS_NOVA_TEST_NO_SKIP:-} == 1 ]]; then
    echo "test-sortie-reload: no Sortie checkout at $src: run git submodule update --init, or set SORTIE_SRC" >&2
    exit 1
  fi
  echo "test-sortie-reload: skipped, no Sortie checkout: run git submodule update --init, or set SORTIE_SRC"
  exit 0
fi
tmp=$(mktemp -d)
pid=''
trap '[[ -z $pid ]] || kill "$pid" 2> /dev/null || true; rm -rf "$tmp"' EXIT
failed=0
ok() { echo "ok: $1"; }
fail() { echo "FAIL: $1"; failed=1; }

(cd "$src" && GOWORK=off go build -o "$tmp/sortie" ./cmd/sortie)
mkdir -p "$tmp/run"
cd "$tmp/run"
echo '[]' > issues.json
workflow() {
  cat > WORKFLOW.md.tmp <<EOF
---
tracker: {kind: file, active_states: [Todo], terminal_states: [Done]}
file: {path: issues.json}
polling: {interval_ms: 500}
workspace: {root: ws}
agent: {kind: mock, max_turns: $1}
---
{{ .issue.identifier }}
EOF
  mv WORKFLOW.md.tmp WORKFLOW.md
}
workflow 1
port=''
for _ in $(seq 20); do
  p=$((20000 + RANDOM % 20000))
  if ! (exec 3<> "/dev/tcp/127.0.0.1/$p") 2> /dev/null; then port=$p; break; fi
done
[[ -n $port ]] || { echo "test-sortie-reload: no free port" >&2; exit 1; }
"$tmp/sortie" --port "$port" WORKFLOW.md > sortie.log 2>&1 &
pid=$!
# us TIME: TIME, RFC 3339 as Sortie writes it, in microseconds since the epoch.
us() { python3 -c "$US" "$1"; }
US='
import datetime, re, sys
def us(t):
    m = re.match(r"^(.*T\d\d:\d\d:\d\d)(\.\d+)?Z$", t or "")
    if not m:
        return "null"
    d = datetime.datetime.fromisoformat(m.group(1) + "+00:00")
    return str(int(d.timestamp()) * 10**6 + int(((m.group(2) or ".0")[1:] + "000000")[:6]))
print(" ".join(us(t) for t in sys.argv[1:]))'
# health: health.workflow's status, last_success_at and checked_at, the
# times in microseconds.
health() {
  local out
  out=$(curl -sf "http://127.0.0.1:$port/api/v1/state" | python3 -c '
import json, sys
w = json.load(sys.stdin)["health"]["workflow"]
print(w["status"], w["last_success_at"] or "", w["checked_at"] or "")') || return 1
  read -r s a b <<< "$out"
  echo "$s $(python3 -c "$US" "$a" "$b")"
}
for _ in $(seq 100); do health > /dev/null 2>&1 && break; sleep 0.1; done
read -r status first _ <<< "$(health)" || { fail "Sortie's state API did not answer: $(cat sortie.log)"; exit 1; }
[[ $status == pass && $first =~ ^[0-9]+$ ]] && ok "Sortie's state API shows health.workflow passing, with last_success_at" \
  || fail "health.workflow at start: $status $first"

loaded=$(us "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)")
workflow 2
sleep 2
read -r status after _ <<< "$(health)"
(( after > first && after > loaded )) && [[ $status == pass ]] \
  && ok "a successful reload of WORKFLOW.md moves health.workflow.last_success_at after the file's install ($first -> $after)" \
  || fail "after a valid change: $status $after, before $first, installed $loaded"

printf -- '---\ntracker: [\n---\n' > WORKFLOW.md
sleep 2
read -r status failed_at checked <<< "$(health)"
sleep 1
read -r status2 failed_at2 checked2 <<< "$(health)"
[[ $status == fail && $status2 == fail ]] && (( failed_at2 == failed_at && checked2 > checked && failed_at < checked )) \
  && ok "a failed reload leaves health.workflow failing and last_success_at where it was ($failed_at, checked $checked2)" \
  || fail "after a broken file: $status $failed_at $checked, then $status2 $failed_at2 $checked2"

workflow 3
sleep 2
read -r status fixed _ <<< "$(health)"
[[ $status == pass ]] && (( fixed > failed_at )) && ok "and the next successful load moves it again" || fail "after the fix: $status $fixed"
exit $failed
