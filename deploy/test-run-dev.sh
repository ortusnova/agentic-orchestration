#!/usr/bin/env bash
# Checks ../run-dev.sh: starts every service in its own process group, waits
# for Sortie's /readyz, and stops every service, child process and Pomerium
# container when run-dev.sh is terminated.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$KIT/.." && pwd)
SCRIPT=$ROOT/run-dev.sh

tmp=$(mktemp -d)
# shellcheck disable=SC2329
cleanup() {
  if [[ -n ${launcher_pid:-} ]]; then
    kill -KILL "$launcher_pid" 2>/dev/null || true
    wait "$launcher_pid" 2>/dev/null || true
  fi
  for f in "$tmp"/pids/* "$tmp"/children/*; do
    [[ -f $f ]] || continue
    kill -KILL "$(cat "$f")" 2>/dev/null || true
  done
  rm -rf "$tmp"
}
trap cleanup EXIT

failed=0
fail() { echo "FAIL: $*"; failed=1; }

[[ -x $SCRIPT ]] || { fail "run-dev.sh is not executable"; exit 1; }
"$SCRIPT" --help >/dev/null || fail "--help exited non-zero"
if "$SCRIPT" --bogus 2>/dev/null; then fail "unknown flag was accepted"; fi

# Pick a free loopback port for the stub Sortie /readyz server.
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')

home=$tmp/home
kit_stub=$tmp/kit
stub_bin=$tmp/stub-bin
mkdir -p "$home/bin" "$kit_stub" "$stub_bin" "$tmp/pids" "$tmp/children"
cp "$KIT/names.sh" "$kit_stub/names.sh"
printf '{}' > "$home/worker.json"
cat > "$home/host.env" <<EOF
ORTUS_NOVA_KIT_ROOT=$ROOT
EOF
cat > "$home/environment.env" <<EOF
ORTUS_NOVA_ENV=test
ORTUS_NOVA_ENV_SORTIE_PORT=$port
ORTUS_NOVA_ENV_WORKBENCH_PORT=18793
ORTUS_NOVA_ENV_NONO_PORT=17690
ORTUS_NOVA_ENV_NONO_LIVE_PROOF_PORT=17691
ORTUS_NOVA_ENV_EGRESS_GATE_PORT=17692
ORTUS_NOVA_ENV_PREVIEW_FIRST_PORT=18800
ORTUS_NOVA_ENV_TRACKER_URL=http://127.0.0.1:18087
ORTUS_NOVA_ENV_TRACKER_WORKSPACE=test
ORTUS_NOVA_ENV_TRACKER_PROJECT=TST
EOF

# Stub podman records calls so we verify stop/rm happen on shutdown.
cat > "$stub_bin/podman" <<EOF
#!/usr/bin/env bash
printf '%s\n' "\$*" >> "$tmp/podman.log"
exit 0
EOF
chmod +x "$stub_bin/podman"

# Helper to create a stub service that records its own PID and spawns a child.
make_stub() {
  local path=$1 name=$2
  cat > "$path" <<EOF
#!/usr/bin/env bash
label=$name
if [[ \${1:-} == live-proof ]]; then label=nono-live-proof; fi
echo \$\$ > "$tmp/pids/\$label"
sleep 300 &
echo \$! > "$tmp/children/\$label"
wait
EOF
  chmod +x "$path"
}

make_stub "$kit_stub/run-nono.sh" nono
make_stub "$kit_stub/run-egress-gate.sh" egress-gate
make_stub "$kit_stub/run-pomerium.sh" pomerium
make_stub "$kit_stub/run-workbench.sh" workbench
make_stub "$home/bin/worker-daemon" worker

# Stub Sortie serves HTTP 200 on /readyz and also spawns a child sleep process.
cat > "$kit_stub/run-sortie.sh" <<EOF
#!/usr/bin/env bash
echo \$\$ > "$tmp/pids/sortie"
sleep 300 &
echo \$! > "$tmp/children/sortie"
exec python3 -c '
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *args): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' "$port"
EOF
chmod +x "$kit_stub/run-sortie.sh"

PATH="$stub_bin:$PATH" \
  ORTUS_NOVA_ENV=test \
  ORTUS_NOVA_HOME="$home" \
  ORTUS_NOVA_KIT_DEPLOY="$kit_stub" \
  "$SCRIPT" --no-periodic >"$tmp/run.log" 2>&1 &
launcher_pid=$!

expected=(nono nono-live-proof sortie egress-gate pomerium workbench worker)
for _ in $(seq 50); do
  ready=1
  for svc in "${expected[@]}"; do
    if [[ ! -s $tmp/pids/$svc || ! -s $tmp/children/$svc ]]; then
      ready=0
      break
    fi
  done
  (( ready == 1 )) && break
  sleep 0.2
done

for svc in "${expected[@]}"; do
  [[ -s $tmp/pids/$svc ]] || fail "$svc did not start"
  [[ -s $tmp/children/$svc ]] || fail "$svc did not spawn child"
done

# Terminate run-dev.sh and verify it stops every service and child process.
kill -TERM "$launcher_pid"
wait "$launcher_pid" || true
launcher_pid=''

# Give the kernel a moment to reap terminated children.
sleep 0.3

for svc in "${expected[@]}"; do
  if [[ -s $tmp/pids/$svc ]]; then
    pid=$(cat "$tmp/pids/$svc")
    if kill -0 "$pid" 2>/dev/null; then fail "$svc (pid $pid) survived shutdown"; fi
  fi
  if [[ -s $tmp/children/$svc ]]; then
    cpid=$(cat "$tmp/children/$svc")
    if kill -0 "$cpid" 2>/dev/null; then fail "$svc child (pid $cpid) survived shutdown"; fi
  fi
done

grep -q 'stop -t 10 ortus-nova-test-pomerium' "$tmp/podman.log" \
  || fail "podman stop was not invoked for ortus-nova-test-pomerium"

(( failed == 0 )) && echo "ok: run-dev.sh"
exit "$failed"
