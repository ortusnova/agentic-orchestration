#!/usr/bin/env bash
# Live credential-proxy egress proof harness against unmodified upstream nono
# (pinned in /versions.yaml) chained behind `ao-control --role=egress`.
#
# Verifies four fail-closed security invariants against real processes:
#   1. Real final-hop secret injection via unmodified nono (zero raw secrets in caller)
#   2. Allowlist fail-closed rejection for unapproved hosts
#   3. Per-job LLM token/USD quota enforcement (HTTP 429)
#   4. Zero raw secret leakage in ao-control egress or nono logs
#
# Optionally runs `CP_EGRESS_LIVE_NONO=<nono> go test -v -run TestLive ./internal/egress`
# when RUN_GO_LIVE_TESTS=1 (or when CP_EGRESS_ANTHROPIC is set).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DEPS_PY="$REPO_ROOT/.github/scripts/deps.py"
NONO_VERSION="$(python3 "$DEPS_PY" get binaries.nono.version)"
NONO_OCI_IMAGE="$(python3 "$DEPS_PY" get oci_images.nono)"

log() {
  printf '==> %s\n' "$*" >&2
}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found on PATH: $1"
}

pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

resolve_nono_binary() {
  local out_dir="$1"
  if [[ -n "${CP_EGRESS_LIVE_NONO:-}" && -x "${CP_EGRESS_LIVE_NONO}" ]]; then
    printf '%s' "$CP_EGRESS_LIVE_NONO"
    return 0
  fi
  if command -v nono >/dev/null 2>&1; then
    command -v nono
    return 0
  fi

  local engine=""
  if command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
    engine="podman"
  elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    engine="docker"
  fi

  if [[ -n "$engine" ]]; then
    log "Extracting pinned nono v${NONO_VERSION} from ${NONO_OCI_IMAGE} via ${engine}"
    local cid=""
    cid="$("$engine" create "$NONO_OCI_IMAGE" /usr/bin/nono --version 2>/dev/null || true)"
    if [[ -n "$cid" ]]; then
      if "$engine" cp "${cid}:/usr/bin/nono" "${out_dir}/nono" >/dev/null 2>&1; then
        "$engine" rm -f "$cid" >/dev/null 2>&1 || true
        chmod 0755 "${out_dir}/nono"
        printf '%s' "${out_dir}/nono"
        return 0
      fi
      "$engine" rm -f "$cid" >/dev/null 2>&1 || true
    fi
  fi

  log "Downloading and SHA256-verifying pinned nono v${NONO_VERSION}"
  python3 "$DEPS_PY" install nono "$out_dir" || return 1
  [[ -x "${out_dir}/nono" ]] || return 1
  printf '%s' "${out_dir}/nono"
}

WORKDIR=""
LIVE_PIDS=()

cleanup_procs() {
  local p
  for p in "${LIVE_PIDS[@]}"; do
    kill "$p" >/dev/null 2>&1 || true
  done
  LIVE_PIDS=()
}

cleanup_all() {
  cleanup_procs
  if [[ -n "${WORKDIR:-}" ]]; then
    rm -rf "$WORKDIR"
  fi
}

run_offline_live_nono_proof() {
  local nono_bin="$1"
  local workdir="$2"

  require_cmd openssl
  require_cmd python3
  require_cmd go

  local ao_control_bin="$workdir/ao-control"
  log "Building ao-control binary for live egress proof"
  (
    cd "$REPO_ROOT/control-plane"
    CGO_ENABLED=0 GOWORK=off go build -trimpath -o "$ao_control_bin" ./cmd/ao-control
  )

  # 1. Generate disposable EC P-256 PKCS#8 CA + localhost leaf certificate.
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out "$workdir/ca.key" 2>/dev/null
  openssl req -x509 -new -nodes -key "$workdir/ca.key" -sha256 -days 2 \
    -subj "/CN=ao-live-egress-test-ca" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$workdir/ca.crt" 2>/dev/null

  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out "$workdir/upstream.key" 2>/dev/null
  openssl req -new -key "$workdir/upstream.key" -subj "/CN=localhost" -out "$workdir/upstream.csr" 2>/dev/null
  cat > "$workdir/upstream.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
keyUsage=critical,digitalSignature,keyEncipherment
EOF
  openssl x509 -req -in "$workdir/upstream.csr" \
    -CA "$workdir/ca.crt" -CAkey "$workdir/ca.key" -CAcreateserial \
    -out "$workdir/upstream.crt" -days 2 -sha256 \
    -extfile "$workdir/upstream.ext" 2>/dev/null

  local upstream_port nono_port cp_port egress_port
  upstream_port="$(pick_free_port)"
  nono_port="$(pick_free_port)"
  cp_port="$(pick_free_port)"
  egress_port="$(pick_free_port)"

  local raw_secret nono_pass ctrl_token job_token
  raw_secret="sk-live-nono-real-secret-$(openssl rand -hex 12)"
  nono_pass="$(openssl rand -hex 24)"
  ctrl_token="$(openssl rand -hex 24)"
  job_token="jobtok-$(openssl rand -hex 16)"

  printf '%s' "$nono_pass" > "$workdir/nono-pass"
  printf '%s' "$ctrl_token" > "$workdir/control-token"
  chmod 600 "$workdir/nono-pass" "$workdir/control-token"

  cat > "$workdir/nono-profile.json" <<EOF
{
  "meta": {
    "name": "ao-live-egress-proof",
    "description": "Strict fail-closed allowlist for live nono credential injection proof."
  },
  "network": {
    "allow_domain": ["localhost"],
    "credentials": ["live_llm"],
    "custom_credentials": {
      "live_llm": {
        "upstream": "https://localhost:${upstream_port}",
        "credential_key": "env://CP_EGRESS_LIVE_LLM",
        "inject_header": "Authorization",
        "credential_format": "Bearer {}"
      }
    }
  }
}
EOF

  cat > "$workdir/gateway-config.json" <<EOF
{
  "backends": {
    "live-llm": {
      "base_url": "https://localhost:${upstream_port}/v1",
      "protocol": "openai-chat",
      "transport": "nono",
      "billing_mode": "api",
      "timeout": "15s"
    }
  },
  "aliases": {
    "default": [
      {"backend": "live-llm", "model": "proof-model"}
    ]
  }
}
EOF

  LIVE_PIDS=()
  trap cleanup_procs RETURN

  # 2. Start local HTTPS upstream LLM mock + local introspection control-plane mock.
  UPSTREAM_PORT="$upstream_port" \
  CP_PORT="$cp_port" \
  EXPECTED_SECRET="$raw_secret" \
  EXPECTED_CTRL_TOKEN="$ctrl_token" \
  EXPECTED_JOB_TOKEN="$job_token" \
  UPSTREAM_CERT="$workdir/upstream.crt" \
  UPSTREAM_KEY="$workdir/upstream.key" \
  python3 - <<'PY' > "$workdir/mock.log" 2>&1 &
import http.server, json, os, ssl, threading

expected_secret = os.environ["EXPECTED_SECRET"]
expected_ctrl = os.environ["EXPECTED_CTRL_TOKEN"]
expected_job = os.environ["EXPECTED_JOB_TOKEN"]

class UpstreamHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length)
        auth = self.headers.get("Authorization", "")
        injected = (auth == f"Bearer {expected_secret}")
        if not injected:
            self.send_response(401)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "missing_real_injected_secret"}).encode())
            return
        resp = {
            "id": "chatcmpl-live-nono",
            "object": "chat.completion",
            "model": "proof-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "secret-injected-ok"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 60, "completion_tokens": 60, "total_tokens": 120},
        }
        body = json.dumps(resp).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

class IntrospectHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_GET(self):
        if self.headers.get("Authorization") != f"Bearer {expected_ctrl}":
            self.send_response(401)
            self.end_headers()
            return
        if self.path.startswith("/api/v1/internal/provider-routes"):
            body = json.dumps({"routes": []}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()
    def do_POST(self):
        if self.headers.get("Authorization") != f"Bearer {expected_ctrl}":
            self.send_response(401)
            self.end_headers()
            return
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        req = json.loads(raw.decode() or "{}")
        tok = req.get("token", "")
        if tok == expected_job:
            body = json.dumps({
                "active": True,
                "tenant_id": "tenant-live-proof",
                "job": "LIVE-NONO-1",
                "attempt": 1,
                "flow": "egress",
                "workstream_id": "ws-live-nono",
            }).encode()
        else:
            body = json.dumps({"active": False}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

up_srv = http.server.ThreadingHTTPServer(("127.0.0.1", int(os.environ["UPSTREAM_PORT"])), UpstreamHandler)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain(os.environ["UPSTREAM_CERT"], os.environ["UPSTREAM_KEY"])
up_srv.socket = ctx.wrap_socket(up_srv.socket, server_side=True)

cp_srv = http.server.ThreadingHTTPServer(("127.0.0.1", int(os.environ["CP_PORT"])), IntrospectHandler)
t = threading.Thread(target=cp_srv.serve_forever, daemon=True)
t.start()
up_srv.serve_forever()
PY
  LIVE_PIDS+=("$!")

  # 3. Start unmodified upstream nono proxy.
  NONO_PROXY_PASS="$nono_pass" \
  CP_EGRESS_LIVE_LLM="$raw_secret" \
  NONO_NO_UPDATE_CHECK=1 \
  SSL_CERT_FILE="$workdir/ca.crt" \
  HOME="$workdir/nono-home" \
  "$nono_bin" proxy -v \
    --listen 127.0.0.1 \
    --port "$nono_port" \
    --profile "$workdir/nono-profile.json" \
    --proxy-ca-cert "$workdir/ca.crt" \
    --proxy-ca-key "$workdir/ca.key" > "$workdir/nono.log" 2>&1 &
  LIVE_PIDS+=("$!")

  # 4. Start ao-control --role=egress chained in front of nono with tight token quota (100 tokens).
  SSL_CERT_FILE="$workdir/ca.crt" \
  NONO_NO_UPDATE_CHECK=1 \
  "$ao_control_bin" \
    --role=egress \
    -egress-listen="127.0.0.1:${egress_port}" \
    -control-plane="http://127.0.0.1:${cp_port}" \
    -control-token-file="$workdir/control-token" \
    -nono="127.0.0.1:${nono_port}" \
    -nono-pass-file="$workdir/nono-pass" \
    -llm-ca-cert="$workdir/ca.crt" \
    -llm-ca-key="$workdir/ca.key" \
    -llm-gateway-config="$workdir/gateway-config.json" \
    -llm-gateway-internal-token-file="$workdir/control-token" \
    -llm-job-max-tokens=100 > "$workdir/egress.log" 2>&1 &
  LIVE_PIDS+=("$!")

  # Wait for mock upstream/control-plane, nono, and ao-egress readiness.
  python3 - "$upstream_port" "$cp_port" "$nono_port" "$egress_port" <<'PY'
import socket, sys, time, urllib.request
upstream_port, cp_port, nono_port, egress_port = (int(a) for a in sys.argv[1:5])
deadline = time.time() + 20
last_err = None
while time.time() < deadline:
    try:
        for port in (upstream_port, cp_port, nono_port):
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                pass
        with urllib.request.urlopen(f"http://127.0.0.1:{egress_port}/readyz", timeout=1) as resp:
            if resp.status == 200:
                sys.exit(0)
    except Exception as exc:
        last_err = exc
        time.sleep(0.2)
raise SystemExit(f"timed out waiting for mock upstream/cp, nono, and ao-egress readiness: {last_err}")
PY

  # 5. Execute all 4 live security assertions.
  EGRESS_PORT="$egress_port" \
  JOB_TOKEN="$job_token" \
  RAW_SECRET="$raw_secret" \
  python3 - <<'PY'
import http.client, json, os, socket

egress_port = int(os.environ["EGRESS_PORT"])
job_token = os.environ["JOB_TOKEN"]
raw_secret = os.environ["RAW_SECRET"]

def llm_call(token):
    conn = http.client.HTTPConnection("127.0.0.1", egress_port, timeout=10)
    headers = {
        "Content-Type": "application/json",
        "X-AO-Worker-Identity": "live-proof-worker",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    payload = json.dumps({
        "model": "default",
        "messages": [{"role": "user", "content": "ping"}],
    })
    conn.request("POST", "/v1/llm/chat/completions", body=payload, headers=headers)
    resp = conn.getresponse()
    body = resp.read().decode("utf-8", errors="replace")
    conn.close()
    return resp.status, body

# 5a. Unauthenticated caller MUST fail closed (401).
st_unauth, body_unauth = llm_call("")
assert st_unauth == 401, f"unauthenticated /v1/llm expected 401, got {st_unauth}: {body_unauth}"
print("ok: unauthenticated caller rejected fail-closed (401)")

# 5b. Valid job token -> ao-egress -> real nono injects real secret -> upstream returns 200!
st1, body1 = llm_call(job_token)
assert st1 == 200, f"real nono secret injection expected 200, got {st1}: {body1}"
assert "secret-injected-ok" in body1, f"unexpected body: {body1}"
assert raw_secret not in body1, "raw secret leaked in HTTP response body!"
print("ok: real nono injected secret at final hop without exposing secret to caller (200)")

# 5c. Allowlist fail-closed: CONNECT to unapproved host via ao-egress -> nono MUST be refused.
s = socket.create_connection(("127.0.0.1", egress_port), timeout=5)
connect_req = (
    "CONNECT pastebin.com:443 HTTP/1.1\r\n"
    "Host: pastebin.com:443\r\n"
    f"Proxy-Authorization: Bearer {job_token}\r\n"
    "X-AO-Worker-Identity: live-proof-worker\r\n\r\n"
).encode()
s.sendall(connect_req)
status_line = s.recv(4096).decode("utf-8", errors="replace").splitlines()[0]
s.close()
assert " 200 " not in status_line, f"unapproved host pastebin.com was allowed: {status_line}"
print(f"ok: unapproved host pastebin.com rejected fail-closed ({status_line})")

# 5d. Quota enforcement: first call consumed 120 tokens > 100 token cap -> second call MUST fail closed (429)!
st2, body2 = llm_call(job_token)
assert st2 == 429, f"quota-exhausted job expected HTTP 429, got {st2}: {body2}"
assert raw_secret not in body2, "raw secret leaked in 429 response!"
print("ok: per-job token quota enforced fail-closed (429)")
PY

  # 6. Zero raw secret leakage across all process logs.
  if grep -Fq "$raw_secret" "$workdir/nono.log" "$workdir/egress.log" "$workdir/mock.log"; then
    die "RAW SECRET LEAKED INTO PROCESS LOGS!"
  fi
  log "ok: zero raw secret leakage in ao-egress and nono logs"
}

main() {
  WORKDIR="$(mktemp -d)"
  chmod 700 "$WORKDIR"
  trap cleanup_all EXIT

  mkdir -p "$WORKDIR/bin" "$WORKDIR/nono-home"
  local nono_bin=""
  nono_bin="$(resolve_nono_binary "$WORKDIR/bin")"
  log "Using real nono binary: ${nono_bin}"

  run_offline_live_nono_proof "$nono_bin" "$WORKDIR"

  if [[ "${RUN_GO_LIVE_TESTS:-0}" == "1" || -n "${CP_EGRESS_ANTHROPIC:-}" ]]; then
    log "Running Go live nono tests (TestLive*)"
    (
      cd "$REPO_ROOT/control-plane"
      CP_EGRESS_LIVE_NONO="$nono_bin" GOWORK=off go test -v -count=1 -run 'TestLive' ./internal/egress
    )
  fi

  log "Live nono credential proxy proof PASSED"
}

main "$@"
