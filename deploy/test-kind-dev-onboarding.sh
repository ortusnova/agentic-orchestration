#!/usr/bin/env bash
# Offline contract tests for deploy/kind/dev.sh onboarding, login-status
# detection, dual-config isolation, and safe config reset.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEV_SH="$SCRIPT_DIR/kind/dev.sh"

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

assert_eq() {
  local got="$1" want="$2" msg="$3"
  if [[ "$got" != "$want" ]]; then
    fail "${msg}: got='${got}', want='${want}'"
  fi
}

assert_file_exists() {
  [[ -f "$1" ]] || fail "expected file to exist: $1"
}

assert_file_missing() {
  [[ ! -e "$1" ]] || fail "expected file to not exist: $1"
}

TMP_ROOT="$(mktemp -d)"
trap 'rm -rf "$TMP_ROOT"' EXIT

# shellcheck source-path=SCRIPTDIR
# shellcheck source=kind/dev.sh
source "$DEV_SH"

# Override interactive/bcrypt helpers for deterministic offline tests.
is_interactive() { return 0; }
hash_dex_password() { printf '%s2a%s10%sstubbedhashvalueforofflinetestonly\n' '$' '$' '$'; }

setup_env() {
  CASE_DIR="$TMP_ROOT/$1"
  mkdir -p "$CASE_DIR/home" "$CASE_DIR/xdg_config" "$CASE_DIR/xdg_state" "$CASE_DIR/bin"
  export HOME="$CASE_DIR/home"
  export XDG_CONFIG_HOME="$CASE_DIR/xdg_config"
  export XDG_STATE_HOME="$CASE_DIR/xdg_state"
  unset AO_CONFIG AO_CREDENTIALS_FILE AO_URL || true
  _WIZARD_SKIP_LOCAL_ONBOARD=0
}

# 1. ao_is_logged_in_local must parse JSON and verify local URL + issuer
#    (ao login --status always exits 0 even when unauthenticated/expired).
setup_env case1_login_status
fake_ao="$CASE_DIR/bin/ao"
cat > "$fake_ao" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "${FAKE_STATUS_JSON:-"{}"}"
exit 0
EOF
chmod +x "$fake_ao"

export FAKE_STATUS_JSON='{"authenticated":false,"expired":false}'
if ao_is_logged_in_local "$fake_ao" "$XDG_CONFIG_HOME/ao/config.yml"; then
  fail "unauthenticated status (exit 0) must not count as logged in"
fi

export FAKE_STATUS_JSON='{"authenticated":false,"expired":true,"url":"http://ao.localhost:8793","issuer":"http://dex.localhost:5556/dex"}'
if ao_is_logged_in_local "$fake_ao" "$XDG_CONFIG_HOME/ao/config.yml"; then
  fail "expired local session must not count as logged in"
fi

export FAKE_STATUS_JSON='{"authenticated":true,"expired":false,"url":"https://ao.example.com","issuer":"https://idp.example.com"}'
if ao_is_logged_in_local "$fake_ao" "$XDG_CONFIG_HOME/ao/config.yml"; then
  fail "remote control-plane session must not count as logged in locally"
fi

export FAKE_STATUS_JSON='{"authenticated":true,"expired":false,"url":"http://ao.localhost:8793","issuer":"http://dex.localhost:5556/dex"}'
if ! ao_is_logged_in_local "$fake_ao" "$XDG_CONFIG_HOME/ao/config.yml"; then
  fail "valid local session should count as logged in"
fi
unset FAKE_STATUS_JSON

# 2. Existing remote ~/.config/ao/config.yml -> wizard defaults to dual-config
#    and leaves remote config + credentials untouched.
setup_env case2_dual_config
mkdir -p "$XDG_CONFIG_HOME/ao"
cat > "$XDG_CONFIG_HOME/ao/config.yml" <<'EOF'
control_plane_url: https://ao.example.com
tenant: remote-org
EOF
printf '{"url":"https://ao.example.com"}\n' > "$XDG_CONFIG_HOME/ao/credentials.json"

# Simulate wizard inputs with no harnesses on PATH:
#   cfg_action=dual, org=acme, mode=ao, email=dev@acme.local, user=dev, pw, confirm
OLD_PATH="$PATH"
PATH="$CASE_DIR/bin:/usr/bin:/bin"
wizard_configure_cli_and_providers 0 <<'EOF'
dual
acme
ao
dev@acme.local
dev
secretpass
secretpass
EOF
PATH="$OLD_PATH"

assert_eq "$(configured_ao_url "$XDG_CONFIG_HOME/ao/config.yml")" "https://ao.example.com" "remote config.yml must remain untouched"
assert_file_exists "$XDG_CONFIG_HOME/ao/config.dev.yml"
assert_eq "${AO_CONFIG:-}" "$XDG_CONFIG_HOME/ao/config.dev.yml" "dual mode should export AO_CONFIG to config.dev.yml"
assert_eq "$(configured_ao_url "$XDG_CONFIG_HOME/ao/config.dev.yml")" "http://ao.localhost:8793" "config.dev.yml URL"
assert_eq "$(configured_ao_credentials_file "$XDG_CONFIG_HOME/ao/config.dev.yml")" "$XDG_CONFIG_HOME/ao/credentials.dev.json" "config.dev.yml credentials_file"

# Even when AO_CONFIG is unset later, ao_config_path prefers config.dev.yml when default config.yml is remote.
unset AO_CONFIG
assert_eq "$(ao_config_path)" "$XDG_CONFIG_HOME/ao/config.dev.yml" "ao_config_path auto-selects config.dev.yml"

# 3. wizard_complete_onboarding: prompts login when unauthenticated, ignores remote AO_URL,
#    skips marker on doctor failure, writes marker on success.
setup_env case3_complete_onboarding
case3="$CASE_DIR"
mkdir -p "$XDG_CONFIG_HOME/ao" "$case3/repo/control-plane/bin"
cat > "$XDG_CONFIG_HOME/ao/config.dev.yml" <<EOF
control_plane_url: http://ao.localhost:8793
tenant: acme
credentials_file: ${XDG_CONFIG_HOME}/ao/credentials.dev.json
EOF
export AO_CONFIG="$XDG_CONFIG_HOME/ao/config.dev.yml"
export AO_URL="https://ao.example.com"

state_file="$case3/ao_state"
calls_log="$case3/ao_calls.log"
: > "$calls_log"
cat > "$case3/repo/control-plane/bin/ao" <<EOF
#!/usr/bin/env bash
printf 'AO_CONFIG=%s AO_URL=%s ARGS=%s\n' "\${AO_CONFIG:-}" "\${AO_URL:-}" "\$*" >> "$calls_log"
if [[ "\$*" == "--json login --status" ]]; then
  if [[ -f "$state_file" ]]; then
    printf '{"authenticated":true,"expired":false,"url":"http://ao.localhost:8793","issuer":"http://dex.localhost:5556/dex"}\n'
  else
    printf '{"authenticated":false,"expired":false}\n'
  fi
  exit 0
fi
case "\$1" in
  login)
    : > "$state_file"
    exit 0
    ;;
  provider)
    exit 0
    ;;
  doctor)
    exit "\${FAKE_DOCTOR_RC:-0}"
    ;;
  session)
    exit 0
    ;;
esac
EOF
chmod +x "$case3/repo/control-plane/bin/ao"

OLD_REPO_ROOT="$REPO_ROOT"
REPO_ROOT="$case3/repo"

# 3a: doctor fails -> marker must NOT be written
FAKE_DOCTOR_RC=1 wizard_complete_onboarding 0 <<< "Y"
assert_file_missing "$(dev_onboard_marker)"
grep -q "AO_CONFIG=${XDG_CONFIG_HOME}/ao/config.dev.yml AO_URL=http://ao.localhost:8793 ARGS=login" "$calls_log" \
  || fail "expected login to target local AO_URL and config.dev.yml"

# 3b: doctor passes -> marker IS written
FAKE_DOCTOR_RC=0 wizard_complete_onboarding 0 <<< ""
assert_file_exists "$(dev_onboard_marker)"

# 4. wizard_complete_onboarding refuses non-local config.yml without writing marker.
setup_env case4_refuse_remote
mkdir -p "$XDG_CONFIG_HOME/ao"
cat > "$XDG_CONFIG_HOME/ao/config.yml" <<'EOF'
control_plane_url: https://ao.example.com
tenant: prod
EOF
: > "$calls_log"
wizard_complete_onboarding 0 <<< ""
assert_file_missing "$(dev_onboard_marker)"
if [[ -s "$calls_log" ]]; then
  fail "expected zero ao calls when config.yml points to remote URL"
fi
REPO_ROOT="$OLD_REPO_ROOT"

# 5. cmd_reset --config --yes preserves remote config.yml and credentials.json.
setup_env case5_reset
mkdir -p "$XDG_CONFIG_HOME/ao" "$XDG_STATE_HOME/ao"
cat > "$XDG_CONFIG_HOME/ao/config.yml" <<'EOF'
control_plane_url: https://ao.example.com
tenant: prod
EOF
printf '{"url":"https://ao.example.com"}\n' > "$XDG_CONFIG_HOME/ao/credentials.json"
cat > "$XDG_CONFIG_HOME/ao/config.dev.yml" <<EOF
control_plane_url: http://ao.localhost:8793
tenant: local
credentials_file: ${XDG_CONFIG_HOME}/ao/credentials.dev.json
EOF
printf '{"url":"http://ao.localhost:8793"}\n' > "$XDG_CONFIG_HOME/ao/credentials.dev.json"
: > "$XDG_STATE_HOME/ao/kind-dev-onboarded"

# Stub cluster_exists so cmd_reset stays offline
cluster_exists() { return 1; }
cmd_reset --config --yes >/dev/null 2>&1

assert_file_exists "$XDG_CONFIG_HOME/ao/config.yml"
assert_file_exists "$XDG_CONFIG_HOME/ao/credentials.json"
assert_file_missing "$XDG_CONFIG_HOME/ao/config.dev.yml"
assert_file_missing "$XDG_CONFIG_HOME/ao/credentials.dev.json"
assert_file_missing "$XDG_STATE_HOME/ao/kind-dev-onboarded"

# Second reset with only remote config.yml still leaves remote files untouched.
: > "$XDG_STATE_HOME/ao/kind-dev-onboarded"
cmd_reset --config --yes >/dev/null 2>&1
assert_file_exists "$XDG_CONFIG_HOME/ao/config.yml"
assert_file_exists "$XDG_CONFIG_HOME/ao/credentials.json"
assert_file_missing "$XDG_STATE_HOME/ao/kind-dev-onboarded"

printf 'PASS: deploy/test-kind-dev-onboarding.sh\n'
