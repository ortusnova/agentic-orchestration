#!/usr/bin/env bash
# shellcheck disable=SC2015 # ok and fail always succeed
# Smoke test for provider-blind harness execution:
#   - deploy/pack/opencode.json holds no model, no providers, and no plugins;
#     smol-builder/layers/base stays harness-agnostic (no opencode.json or
#     provider coupling, non-root UID 1000).
#   - Launching deploy/pack/agent-acp against a fixed internal gateway endpoint
#     (WORKER_LLM_URL=http://127.0.0.1:<port>/v1) with logical alias "build"
#     and zero provider env vars succeeds over OpenAI-compatible HTTP/SSE while
#     all external LLM provider domains and models.opencode.ai are blocked.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$KIT/.." && pwd)
tmp=$(mktemp -d)
pids=()
# shellcheck disable=SC2317,SC2329 # EXIT trap runs cleanup
cleanup() {
  local p
  for p in "${pids[@]}"; do
    kill "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
  done
  rm -rf "$tmp"
}
trap cleanup EXIT
failed=0
ok() { echo "ok: $*"; }
fail() { echo "FAIL: $*"; failed=1; }

# --- 1. Static provider-blind config checks ----------------------------------
python3 - "$KIT/pack/opencode.json" <<'PY' && ok "deploy/pack/opencode.json is 100% provider-blind" || fail "deploy/pack/opencode.json has provider assumptions"
import json, sys
raw = open(sys.argv[1]).read()
c = json.loads(raw)
assert "model" not in c and "providers" not in c, c
assert c.get("plugins") == [], c
for bad in ("anthropic", "openai", "deepinfra", "claude", "models.opencode.ai"):
    assert bad not in raw.lower(), f"found {bad}"
PY
[[ ! -e "$ROOT/smol-builder/layers/base/opencode.json" ]] \
  && ! grep -qiE 'opencode|anthropic|openai|deepinfra|claude|firecrawl' "$ROOT/smol-builder/layers/base/Dockerfile" \
  && grep -q '^USER 1000:1000$' "$ROOT/smol-builder/layers/base/Dockerfile" \
  && ok "smol-builder/layers/base is harness-agnostic and non-root (UID 1000)" \
  || fail "smol-builder/layers/base has harness/provider coupling or missing non-root USER"

# --- 2. Start local mock gateway + blocked-egress trap proxy -----------------
gw_port=$tmp/gw.port
gw_log=$tmp/gw.log
trap_port=$tmp/trap.port
trap_log=$tmp/trap.log

cat > "$tmp/servers.mjs" <<'EOF'
import fs from "node:fs"
import http from "node:http"

const gw = http.createServer((req, res) => {
  let raw = ""
  req.on("data", (c) => (raw += c))
  req.on("end", () => {
    fs.appendFileSync(process.env.GW_LOG, `${req.method} ${req.url} auth=${req.headers.authorization ?? ""}\n`)
    if (req.method === "GET" && req.url === "/v1/models") {
      res.writeHead(200, { "content-type": "application/json" })
      return res.end(JSON.stringify({ object: "list", data: [{ id: "build", object: "model", owned_by: "control-plane" }] }))
    }
    if (req.method === "POST" && req.url === "/v1/chat/completions") {
      const body = JSON.parse(raw || "{}")
      fs.appendFileSync(process.env.GW_LOG, `model=${body.model}\n`)
      if (body.model !== "build") {
        res.writeHead(400, { "content-type": "application/json" })
        return res.end(JSON.stringify({ error: { message: "unknown model alias", type: "invalid_request_error", code: "model_not_found" } }))
      }
      if (body.stream) {
        res.writeHead(200, { "content-type": "text/event-stream" })
        res.write(`data: ${JSON.stringify({ id: "c-1", object: "chat.completion.chunk", created: 1, model: "build", choices: [{ index: 0, delta: { role: "assistant", content: "ok" } }] })}\n\n`)
        res.write(`data: ${JSON.stringify({ id: "c-1", object: "chat.completion.chunk", created: 1, model: "build", choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 2, total_tokens: 12 } })}\n\n`)
        return res.end("data: [DONE]\n\n")
      }
      res.writeHead(200, { "content-type": "application/json" })
      return res.end(JSON.stringify({ id: "c-1", model: "build", choices: [{ message: { role: "assistant", content: "ok" } }] }))
    }
    res.writeHead(404)
    res.end()
  })
})
gw.listen(0, "127.0.0.1", () => fs.writeFileSync(process.env.GW_PORT, String(gw.address().port)))

const trap = http.createServer((req, res) => {
  fs.appendFileSync(process.env.TRAP_LOG, `BLOCKED ${req.method} ${req.url}\n`)
  res.writeHead(403)
  res.end("blocked by provider-blind egress policy")
})
trap.on("connect", (req, socket) => {
  fs.appendFileSync(process.env.TRAP_LOG, `BLOCKED CONNECT ${req.url}\n`)
  socket.write("HTTP/1.1 403 Forbidden\r\n\r\n")
  socket.destroy()
})
trap.listen(0, "127.0.0.1", () => fs.writeFileSync(process.env.TRAP_PORT, String(trap.address().port)))
EOF

GW_PORT=$gw_port GW_LOG=$gw_log TRAP_PORT=$trap_port TRAP_LOG=$trap_log node "$tmp/servers.mjs" &
pids+=($!)
for _ in $(seq 50); do [[ -s $gw_port && -s $trap_port ]] && break; sleep 0.1; done
[[ -s $gw_port && -s $trap_port ]] || { echo "FAIL: mock servers did not start"; exit 1; }

# --- 3. Provider-blind harness smoke run with external/catalog blocked -------
node_bin=$(command -v node || true)
[[ -x $node_bin ]] || { echo "FAIL: node binary not found in PATH"; exit 1; }
mkdir -p "$tmp/bin" "$tmp/home" "$tmp/ws"
ln -sf "$node_bin" "$tmp/bin/node"
cat > "$tmp/bin/opencode" <<'EOF'
#!/usr/bin/env node
import fs from "node:fs"
import http from "node:http"

const args = process.argv.slice(2)
if (args[0] === "auth") process.exit(0)
if (args[0] !== "acp") process.exit(2)

for (const k of ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "DEEPINFRA_API_KEY", "LLM_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN"]) {
  if (process.env[k]) {
    console.error(`unexpected provider key in env: ${k}`)
    process.exit(3)
  }
}
if (process.env.OPENCODE_DISABLE_MODELS_FETCH !== "1") {
  // Simulate touching models.opencode.ai if fetch is not disabled.
  http.get("http://models.opencode.ai/api.json", () => {})
  process.exit(4)
}
const cfg = JSON.parse(process.env.OPENCODE_CONFIG_CONTENT || "{}")
const [prov, alias] = String(cfg.model || "").split("/")
const p = cfg.providers?.[prov]
if (!p || alias !== "build") {
  console.error(`invalid gateway config: ${process.env.OPENCODE_CONFIG_CONTENT}`)
  process.exit(5)
}
const base = p.settings.baseURL.replace(/\/$/, "")
const r1 = await fetch(`${base}/models`)
if (!r1.ok) process.exit(6)
const r2 = await fetch(`${base}/chat/completions`, {
  method: "POST",
  headers: { "content-type": "application/json", authorization: "Bearer guest-dummy" },
  body: JSON.stringify({ model: alias, stream: true, messages: [{ role: "user", content: "hi" }] }),
})
const text = await r2.text()
if (!r2.ok || !text.includes("[DONE]")) {
  console.error(`chat failed: ${r2.status} ${text}`)
  process.exit(7)
}
fs.writeFileSync(process.env.SMOKE_OUT, text)
EOF
chmod +x "$tmp/bin/opencode"

smoke_out=$tmp/smoke.out
env -i \
  HOME="$tmp/home" \
  PATH="$tmp/bin:$PATH" \
  SORTIE_RULE=build \
  WORKER_LLM_URL="http://127.0.0.1:$(cat "$gw_port")/v1" \
  HTTPS_PROXY="http://127.0.0.1:$(cat "$trap_port")" \
  HTTP_PROXY="http://127.0.0.1:$(cat "$trap_port")" \
  https_proxy="http://127.0.0.1:$(cat "$trap_port")" \
  http_proxy="http://127.0.0.1:$(cat "$trap_port")" \
  NO_PROXY="127.0.0.1,localhost" \
  no_proxy="127.0.0.1,localhost" \
  SMOKE_OUT="$smoke_out" \
  sh "$KIT/pack/agent-acp" 2> "$tmp/acp.err" \
  && grep -q '\[DONE\]' "$smoke_out" \
  && ok "provider-blind smoke run succeeded with logical alias build and zero provider env vars" \
  || fail "provider-blind smoke run failed: $(cat "$tmp/acp.err" 2>/dev/null)"

grep -q 'GET /v1/models' "$gw_log" && grep -q 'POST /v1/chat/completions' "$gw_log" && grep -q 'model=build' "$gw_log" \
  && ok "gateway received /v1/models and /v1/chat/completions with model=build" \
  || fail "gateway log missing expected calls: $(cat "$gw_log" 2>/dev/null)"

[[ ! -s $trap_log ]] \
  && ok "zero external LLM provider or models.opencode.ai requests escaped" \
  || fail "blocked external request escaped: $(cat "$trap_log")"

# --- 4. Real opencode ACP smoke run when opencode is installed ---------------
opencode_bin=$(command -v opencode || true)
if [[ -n $opencode_bin ]]; then
  rm -f "$gw_log" "$trap_log"
  mkdir -p "$tmp/realhome/.config/opencode/plugins" "$tmp/realbin"
  cp "$KIT/pack/opencode.json" "$tmp/realhome/.config/opencode/opencode.json"
  cp "$KIT/pack/sortie-usage.js" "$tmp/realhome/.config/opencode/plugins/sortie-usage.js"
  cp "$KIT/pack/agent-acp" "$tmp/realbin/"
  chmod +x "$tmp/realbin/agent-acp"
  ln -sf "$node_bin" "$tmp/realbin/node"
  ln -sf "$opencode_bin" "$tmp/realbin/opencode"
  (cd "$tmp/ws" && env -i \
    HOME="$tmp/realhome" \
    XDG_CONFIG_HOME="$tmp/realhome/.config" \
    XDG_DATA_HOME="$tmp/realdata" \
    XDG_STATE_HOME="$tmp/realstate" \
    XDG_CACHE_HOME="$tmp/realcache" \
    PATH="$tmp/realbin:$PATH" \
    SORTIE_RULE=build \
    WORKER_LLM_URL="http://127.0.0.1:$(cat "$gw_port")/v1" \
    HTTPS_PROXY="http://127.0.0.1:$(cat "$trap_port")" \
    HTTP_PROXY="http://127.0.0.1:$(cat "$trap_port")" \
    https_proxy="http://127.0.0.1:$(cat "$trap_port")" \
    http_proxy="http://127.0.0.1:$(cat "$trap_port")" \
    NO_PROXY="127.0.0.1,localhost" \
    no_proxy="127.0.0.1,localhost" \
    node "$KIT/usage-test/acp-client.mjs" agent-acp > "$tmp/real.out" 2> "$tmp/real.err") \
    && grep -q '^stop: end_turn$' "$tmp/real.out" \
    && [[ ! -s $trap_log ]] \
    && ok "real opencode ACP completed turn against fixed internal gateway with external domains blocked" \
    || fail "real opencode smoke run: $(cat "$tmp/real.out" "$tmp/real.err" "$trap_log" 2>/dev/null)"
fi

exit $failed
