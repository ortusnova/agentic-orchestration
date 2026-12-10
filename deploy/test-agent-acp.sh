#!/usr/bin/env bash
# Checks the provider-neutral pack harness (pack/opencode.json + pack/agent-acp)
# against a fake opencode:
#   - pack/opencode.json bakes in no model provider, model ID, or plugin.
#   - For any OpenAI-compatible provider passed via flags (--base-url, --model,
#     --api-key-env, --provider) or ORTUS_LLM_* env vars, agent-acp synthesizes
#     a runtime OPENCODE_CONFIG_CONTENT (with no secret in it), imports the
#     placeholder API key into opencode's standalone store, and unsets the env
#     var so shell commands the agent runs never leak the placeholder into the
#     model's input (smolvm refuses a session if a request carries >1 placeholder).
#   - Legacy CLAUDE_CODE_OAUTH_TOKEN continues to work when no generic provider
#     is configured.
#   - Missing config/credentials fail cleanly without launching opencode acp.
#   - Usage file handling and claude-agent-acp dispatch work as before.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
fake=$(mktemp -d)
trap 'rm -rf "$fake"' EXIT
failed=0

cat > "$fake/opencode" <<'EOF'
#!/bin/sh
case "$1" in
  auth)
    if [ "$2" = logout ]; then echo "$*" > "$FAKE_DIR/logout"; fi
    if [ "$2" = import ]; then
      cp "$4" "$FAKE_DIR/imported"
      printf '%s\n' "${OPENCODE_CONFIG_CONTENT:-}" > "$FAKE_DIR/import-config"
    fi ;;
  acp)
    env > "$FAKE_DIR/acp-env"
    printf '%s\n' "$*" > "$FAKE_DIR/acp-args" ;;
esac
EOF
# shellcheck disable=SC2016 # expanded by the fake
printf '#!/bin/sh\nenv > "$FAKE_DIR/claude-env"\nprintf "%%s\\n" "$*" > "$FAKE_DIR/claude-args"\n' > "$fake/claude-agent-acp"
chmod +x "$fake/opencode" "$fake/claude-agent-acp"

check() { # check DESCRIPTION COMMAND...
  if "${@:2}"; then echo "ok: $1"; else echo "FAIL: $1"; failed=1; fi
}

# --- Provider-neutral pack/opencode.json -----------------------------------
check "pack/opencode.json has no hardcoded providers, model, or plugins" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert "providers" not in c and "model" not in c, c
assert c.get("plugins", []) == [], c' "$KIT/pack/opencode.json"

usage=$fake/home/.local/state/sortie/usage.json
mkdir -p "$(dirname "$usage")"

# --- Generic OpenAI-compatible path via CLI flags --------------------------
echo '{"input_tokens": 1}' > "$usage"
llm_key=llm-placeholder-$$-value
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build LLM_API_KEY="$llm_key" \
  sh "$KIT/pack/agent-acp" \
    --base-url https://api.example.test/v1/openai \
    --model org/model-v1 \
    --api-key-env LLM_API_KEY \
    -- --extra-flag 2> /dev/null

check "generic: logout targets default provider llm" grep -q "logout --standalone llm " "$fake/logout"
check "generic: store import carries key credential for llm" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert len(c) == 1 and c[0]["integrationID"] == "llm" and c[0]["value"] == {"type": "key", "key": sys.argv[2]}, c' \
  "$fake/imported" "$llm_key"
check "generic: opencode auth import sees runtime OPENCODE_CONFIG_CONTENT" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert c["model"] == "llm/org/model-v1", c
p = c["providers"]["llm"]
assert p["package"] == "@opencode/ai/providers/openai-compatible", p
assert p["settings"]["baseURL"] == "https://api.example.test/v1/openai", p
assert p["env"] == ["LLM_API_KEY"], p
assert p["models"]["org/model-v1"]["modelID"] == "org/model-v1", p
assert sys.argv[2] not in open(sys.argv[1]).read()' "$fake/import-config" "$llm_key"
check "generic: opencode acp ran" test -f "$fake/acp-env"
check "generic: opencode acp's environment lacks LLM_API_KEY" \
  sh -c "! grep -q '^LLM_API_KEY=' '$fake/acp-env'"
check "generic: opencode acp's environment lacks the key's value" \
  sh -c "! grep -q '$llm_key' '$fake/acp-env'"
check "generic: opencode acp receives OPENCODE_CONFIG_CONTENT" \
  grep -q '^OPENCODE_CONFIG_CONTENT=' "$fake/acp-env"
check "generic: trailing args after -- are forwarded to opencode acp" \
  grep -qx -- 'acp --extra-flag' "$fake/acp-args"
check "generic: opencode acp is told where to record the run's token usage" \
  grep -qx "SORTIE_USAGE_FILE=$usage" "$fake/acp-env"
check "generic: an earlier run's usage file is gone before opencode starts" test ! -e "$usage"

# --- Generic path via ORTUS_LLM_* env vars + OPENAI_API_KEY fallback -------
rm -f "$fake/acp-env" "$fake/imported" "$fake/logout" "$fake/import-config"
oai_key=oai-placeholder-$$-value
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build \
  ORTUS_LLM_PROVIDER=custom-prov ORTUS_LLM_BASE_URL=https://llm.local/v1 ORTUS_LLM_MODEL=my-model \
  OPENAI_API_KEY="$oai_key" \
  sh "$KIT/pack/agent-acp" 2> /dev/null

check "env-driven: store import targets custom provider" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert c[0]["integrationID"] == "custom-prov" and c[0]["value"] == {"type": "key", "key": sys.argv[2]}, c' \
  "$fake/imported" "$oai_key"
check "env-driven: opencode acp's environment lacks OPENAI_API_KEY and its value" \
  sh -c "! grep -q '^OPENAI_API_KEY=' '$fake/acp-env' && ! grep -q '$oai_key' '$fake/acp-env'"

# --- Validation failures on generic path -----------------------------------
rm -f "$fake/acp-env"
check "generic: --base-url without --model fails cleanly" \
  sh -c "! env -i HOME='$fake/home' FAKE_DIR='$fake' PATH='$fake:/usr/bin:/bin' LLM_API_KEY='$llm_key' sh '$KIT/pack/agent-acp' --base-url https://api.example.test/v1 2>'$fake/err1' && grep -q -- '--model' '$fake/err1' && test ! -e '$fake/acp-env'"
check "generic: unset --api-key-env fails cleanly" \
  sh -c "! env -i HOME='$fake/home' FAKE_DIR='$fake' PATH='$fake:/usr/bin:/bin' sh '$KIT/pack/agent-acp' --base-url https://api.example.test/v1 --model m1 --api-key-env MISSING_KEY 2>'$fake/err2' && grep -q 'MISSING_KEY' '$fake/err2' && test ! -e '$fake/acp-env'"

# --- Legacy/optional Claude OAuth token path -------------------------------
rm -f "$fake/acp-env" "$fake/imported" "$fake/logout"
echo '{"input_tokens": 1}' > "$usage"
token=placeholder-$$-value
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build CLAUDE_CODE_OAUTH_TOKEN="$token" \
  sh "$KIT/pack/agent-acp" 2> /dev/null

check "anthropic: logout targets anthropic" grep -q "logout --standalone anthropic " "$fake/logout"
check "anthropic: the store import carries the token" \
  sh -c "grep -q '\"integrationID\":\"anthropic\"' '$fake/imported' && grep -q '\"access\":\"$token\"' '$fake/imported'"
check "anthropic: opencode acp ran" test -f "$fake/acp-env"
check "anthropic: opencode acp's environment lacks CLAUDE_CODE_OAUTH_TOKEN" \
  sh -c "! grep -q '^CLAUDE_CODE_OAUTH_TOKEN=' '$fake/acp-env'"
check "anthropic: opencode acp's environment lacks the token's value" \
  sh -c "! grep -q '$token' '$fake/acp-env'"
check "anthropic: opencode acp is told where to record the run's token usage" \
  grep -qx "SORTIE_USAGE_FILE=$usage" "$fake/acp-env"
check "anthropic: an earlier run's usage file is gone before opencode starts" test ! -e "$usage"

# --- Missing provider / credentials fail cleanly ---------------------------
rm -f "$fake/acp-env" "$fake/imported" "$fake/logout"
if env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build \
  sh "$KIT/pack/agent-acp" > "$fake/missing.out" 2> "$fake/missing.err"; then
  echo "FAIL: missing credentials should fail"
  failed=1
else
  echo "ok: missing credentials fail non-zero"
fi
check "missing credentials prints a clear message" grep -q "no model provider configured" "$fake/missing.err"
check "missing credentials does not launch opencode acp" test ! -e "$fake/acp-env"

# --- Claude Code rule and --which ------------------------------------------
echo '{"input_tokens": 1}' > "$usage"
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=claude-build CLAUDE_CODE_OAUTH_TOKEN="$token" \
  sh "$KIT/pack/agent-acp" --base-url https://api.example.test/v1 --model m1 -- --claude-arg 2> /dev/null
check "a claude rule runs claude-agent-acp" test -f "$fake/claude-env"
check "a claude rule strips agent-acp flags and forwards trailing args" grep -qx -- '--claude-arg' "$fake/claude-args"
check "a Claude Code run leaves no earlier run's usage file" test ! -e "$usage"

echo '{"input_tokens": 1}' > "$usage"
env -i HOME="$fake/home" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build sh "$KIT/pack/agent-acp" --which > /dev/null
check "agent-acp --which, which agent-usage runs, leaves the usage file" test -e "$usage"

# --- Provider-blind WORKER_LLM_URL gateway mode (zero provider env vars) ----
rm -f "$fake/acp-env" "$fake/imported" "$fake/logout" "$fake/import-config"
echo '{"input_tokens": 1}' > "$usage"
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build \
  WORKER_LLM_URL=http://127.0.0.1:47803/v1 \
  OPENAI_API_KEY=stale-oai ANTHROPIC_API_KEY=stale-ant DEEPINFRA_API_KEY=stale-di CLAUDE_CODE_OAUTH_TOKEN=stale-oauth \
  sh "$KIT/pack/agent-acp" 2> /dev/null

check "gateway: defaults model to logical alias build and disables remote model fetches" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert c["model"] == "llm/build", c
assert c.get("plugins") == [], c
p = c["providers"]["llm"]
assert p["settings"]["baseURL"] == "http://127.0.0.1:47803/v1", p
assert p["env"] == [], p
for alias in ("build", "review", "fast", "local"):
    assert p["models"][alias]["modelID"] == alias, p
    assert p["models"][alias]["capabilities"]["tools"] is True, p' "$fake/import-config"
check "gateway: OPENCODE_DISABLE_MODELS_FETCH=1 and OPENCODE_DISABLE_AUTOUPDATE=1 are set" \
  sh -c "grep -qx 'OPENCODE_DISABLE_MODELS_FETCH=1' '$fake/acp-env' && grep -qx 'OPENCODE_DISABLE_AUTOUPDATE=1' '$fake/acp-env'"
check "gateway: strips all provider API keys and OAuth tokens from opencode acp env" \
  sh -c "! grep -qE '^(OPENAI_API_KEY|ANTHROPIC_API_KEY|DEEPINFRA_API_KEY|LLM_API_KEY|CLAUDE_CODE_OAUTH_TOKEN)=' '$fake/acp-env'"
check "gateway: imports non-secret gateway placeholder into standalone auth store" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert len(c) == 1 and c[0]["integrationID"] == "llm" and c[0]["value"] == {"type": "key", "key": "gateway-placeholder"}, c' \
  "$fake/imported"

# Custom logical alias (review) via --model alongside WORKER_LLM_URL
rm -f "$fake/acp-env" "$fake/import-config"
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=review \
  WORKER_LLM_URL=http://127.0.0.1:47803/v1 \
  sh "$KIT/pack/agent-acp" --model review 2> /dev/null
check "gateway: --model review selects llm/review with zero provider env vars" \
  python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))
assert c["model"] == "llm/review", c' "$fake/import-config"

# Fallback mode: agent-acp --acp-gateway-sandbox --model build strips acp-gateway flags cleanly
rm -f "$fake/acp-env" "$fake/import-config" "$fake/acp-args"
env -i HOME="$fake/home" FAKE_DIR="$fake" PATH="$fake:/usr/bin:/bin" SORTIE_RULE=build \
  WORKER_LLM_URL=http://127.0.0.1:47803/v1 \
  sh "$KIT/pack/agent-acp" --acp-gateway-sandbox --acp-gateway-url http://agent-factory-acp-gateway.homelab.svc:7692 --model build -- --extra-acp 2> /dev/null
check "acp-gateway fallback: strips --acp-gateway-sandbox/--acp-gateway-url and launches opencode acp" \
  sh -c "grep -qx -- 'acp --extra-acp' '$fake/acp-args' && python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))[\"model\"] == \"llm/build\"' '$fake/import-config'"
exit $failed
