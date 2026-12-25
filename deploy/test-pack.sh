#!/usr/bin/env bash
# shellcheck disable=SC2015,SC2016 # ok and fail always succeed; the pins and fakes are literal
# Checks the default stage-0 agent pack (pack/): smol-builder.toml selects go,
# node, and python; smol-builder/layers/python/Dockerfile pins uv with SHA-256
# and installs python3; agent.Dockerfile pins golangci-lint (matching CI) and
# pinned shellcheck with SHA-256 and runs check-tools.sh as root and nobody;
# and check-tools.sh verifies AO_STACK_LAYERS and every required tool on
# PATH.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$KIT/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failed=0
ok() { echo "ok: $1"; }
fail() { echo "FAIL: $1"; failed=1; }

toml=$KIT/pack/smol-builder.toml
dockerfile=$KIT/pack/agent.Dockerfile
python_dockerfile=$ROOT/smol-builder/layers/python/Dockerfile
ci_yml=$ROOT/.github/workflows/ci.yml
pin() { sed -n "s/^ARG $1=//p" "$dockerfile"; }

grep -q '^layers = \["go", "node", "python"\]$' "$toml" \
  && grep -q '^project_layer = "agent\.Dockerfile"$' "$toml" \
  && ok "pack/smol-builder.toml declares layers = [go, node, python] and agent.Dockerfile" \
  || fail "pack/smol-builder.toml: $(cat "$toml")"

uv_pin=$(sed -n 's/^ARG UV_VERSION=//p' "$python_dockerfile")
uv_sha_amd64=$(sed -n 's/^ARG UV_SHA256_AMD64=//p' "$python_dockerfile")
uv_sha_arm64=$(sed -n 's/^ARG UV_SHA256_ARM64=//p' "$python_dockerfile")
py_pin=$(sed -n 's/^ARG PYTHON_VERSION=//p' "$python_dockerfile")
[[ -n $uv_pin && -n $py_pin && $uv_sha_amd64 =~ ^[0-9a-f]{64}$ && $uv_sha_arm64 =~ ^[0-9a-f]{64}$ ]] \
  && grep -q 'sha256sum -c' "$python_dockerfile" \
  && grep -q 'UV_PYTHON_BIN_DIR=/usr/local/bin' "$python_dockerfile" \
  && grep -q '^ENV AO_STACK_LAYERS=\${AO_STACK_LAYERS}+python$' "$python_dockerfile" \
  && ok "smol-builder/layers/python/Dockerfile pins uv $uv_pin (amd64+arm64 SHA-256) and Python $py_pin on /usr/local/bin" \
  || fail "smol-builder/layers/python/Dockerfile missing python/uv pins or PATH setup"

gl_pin=$(pin GOLANGCI_LINT_VERSION)
gl_sha=$(pin GOLANGCI_LINT_SHA256)
gl_sha_arm64=$(pin GOLANGCI_LINT_SHA256_ARM64)
sc_pin=$(pin SHELLCHECK_VERSION)
sc_sha=$(pin SHELLCHECK_SHA256)
sc_sha_arm64=$(pin SHELLCHECK_SHA256_ARM64)
ci_gl=$(sed -n 's/^  GOLANGCI_LINT_VERSION: v\{0,1\}//p' "$ci_yml" | head -n 1)
[[ -n $gl_pin && $gl_pin == "$ci_gl" && $gl_sha =~ ^[0-9a-f]{64}$ && $gl_sha_arm64 =~ ^[0-9a-f]{64}$ ]] \
  && ok "golangci-lint $gl_pin matches CI ($ci_gl) and is pinned by amd64+arm64 SHA-256" \
  || fail "golangci-lint pin ($gl_pin, sha=$gl_sha, arm64=$gl_sha_arm64) vs CI ($ci_gl)"
[[ -n $sc_pin && $sc_sha =~ ^[0-9a-f]{64}$ && $sc_sha_arm64 =~ ^[0-9a-f]{64}$ ]] \
  && ok "shellcheck $sc_pin is pinned by amd64+arm64 SHA-256" \
  || fail "shellcheck pin ($sc_pin, sha=$sc_sha, arm64=$sc_sha_arm64)"
[[ $(grep -c 'sha256sum -c' "$dockerfile") -ge 2 ]] \
  && grep -q -- '--no-same-owner' "$dockerfile" \
  && grep -q 'chmod 0755 /usr/local/bin/golangci-lint' "$dockerfile" \
  && grep -q 'chmod 0755 /usr/local/bin/shellcheck' "$dockerfile" \
  && grep -q 'check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}"' "$dockerfile" \
  && grep -q 'runuser -u nobody -- /opt/stage0-harness/check-tools.sh "${GOLANGCI_LINT_VERSION}" "${SHELLCHECK_VERSION}"' "$dockerfile" \
  && ok "agent.Dockerfile verifies checksums, sets 0755 permissions, and runs check-tools.sh as root and nobody" \
  || fail "agent.Dockerfile missing checksum, permission, or check-tools.sh invocation"

# Functional checks for pack/check-tools.sh against isolated fake tools so host
# binaries cannot hide a missing tool.
tools=$tmp/tools base=$tmp/base
mkdir -p "$tools" "$base"
ln -s "$(command -v awk)" "$base/awk"

fake_tools() { # GOLANGCI_LINT SHELLCHECK PYTHON UV
  rm -f "$tools"/*
  printf '#!/bin/sh\necho "golangci-lint has version %s built with go1.27"\n' "$1" > "$tools/golangci-lint"
  printf '#!/bin/sh\necho "ShellCheck - shell script analysis tool"\necho "version: %s"\n' "$2" > "$tools/shellcheck"
  printf '#!/bin/sh\necho "Python %s"\n' "$3" > "$tools/python3"
  printf '#!/bin/sh\necho "uv %s (x86_64-unknown-linux-gnu)"\n' "$4" > "$tools/uv"
  printf '#!/bin/sh\necho "go version go1.27.3 linux/amd64"\n' > "$tools/go"
  printf '#!/bin/sh\necho "v26.13.0"\n' > "$tools/node"
  printf '#!/bin/sh\necho "11.0.0"\n' > "$tools/npm"
  printf '#!/bin/sh\nexit 0\n' > "$tools/opencode"
  printf '#!/bin/sh\nexit 0\n' > "$tools/claude-agent-acp"
  printf '#!/bin/sh\necho "opencode"\n' > "$tools/agent-acp"
  printf '#!/bin/sh\nexit 0\n' > "$tools/agent-usage"
  printf '#!/bin/sh\nexit 0\n' > "$tools/git-credential-sortie-github"
  chmod 0755 "$tools"/*
}

check_tools() {
  PATH=$tools:$base AO_STACK_LAYERS=${1:-base+go+node+python} "$KIT/pack/check-tools.sh" "$gl_pin" "$sc_pin"
}

fake_tools "$gl_pin" "$sc_pin" "$py_pin" "$uv_pin"
check_tools "base+go+node+python" > "$tmp/out" 2>&1 \
  && grep -qx "AO_STACK_LAYERS base+go+node+python" "$tmp/out" \
  && grep -qx "golangci-lint $gl_pin" "$tmp/out" \
  && grep -qx "shellcheck $sc_pin" "$tmp/out" \
  && grep -qx "python3: Python $py_pin" "$tmp/out" \
  && grep -q "^uv: uv $uv_pin" "$tmp/out" \
  && ok "check-tools.sh passes when all pack tools and layers match" \
  || fail "check-tools.sh pass case: $(cat "$tmp/out")"

PATH=$tools:$base AO_STACK_LAYERS="" SORTIE_STACK_LAYERS="base+go+node+python" "$KIT/pack/check-tools.sh" "$gl_pin" "$sc_pin" > "$tmp/out" 2>&1 \
  && grep -qx "AO_STACK_LAYERS base+go+node+python" "$tmp/out" \
  && ok "check-tools.sh falls back to SORTIE_STACK_LAYERS when AO_STACK_LAYERS is unset" \
  || fail "check-tools.sh legacy SORTIE_STACK_LAYERS fallback: $(cat "$tmp/out")"

check_tools "base+go+node" > "$tmp/out" 2>&1 \
  && fail "check-tools.sh passed without +python layer" \
  || { grep -q '^AO_STACK_LAYERS: want base+go+node+python' "$tmp/out" && ok "check-tools.sh fails when +python is missing from AO_STACK_LAYERS"; } \
  || fail "check-tools.sh missing python layer: $(cat "$tmp/out")"

fake_tools "2.14.0" "0.10.0" "$py_pin" "$uv_pin"
check_tools "base+go+node+python" > "$tmp/out" 2>&1 \
  && fail "check-tools.sh passed wrong golangci-lint and shellcheck versions" \
  || { grep -q '^golangci-lint: want ' "$tmp/out" && grep -q '^shellcheck: want ' "$tmp/out" && ok "check-tools.sh rejects wrong golangci-lint and shellcheck versions"; } \
  || fail "check-tools.sh wrong linter versions: $(cat "$tmp/out")"

for missing in python3 uv shellcheck golangci-lint go node npm opencode claude-agent-acp agent-acp agent-usage git-credential-sortie-github; do
  fake_tools "$gl_pin" "$sc_pin" "$py_pin" "$uv_pin"
  rm "$tools/$missing"
  check_tools "base+go+node+python" > "$tmp/out" 2>&1 \
    && fail "check-tools.sh passed without $missing" \
    || { grep -q "^$missing is not on PATH$" "$tmp/out" && ok "check-tools.sh fails when $missing is missing from PATH"; } \
    || fail "check-tools.sh missing $missing: $(cat "$tmp/out")"
done

for broken in python3 uv; do
  fake_tools "$gl_pin" "$sc_pin" "$py_pin" "$uv_pin"
  printf '#!/bin/sh\necho "broken" >&2\nexit 1\n' > "$tools/$broken"
  chmod 0755 "$tools/$broken"
  check_tools "base+go+node+python" > "$tmp/out" 2>&1 \
    && fail "check-tools.sh passed when $broken failed" \
    || { grep -q "^$broken (" "$tmp/out" && ok "check-tools.sh fails when $broken exits non-zero"; } \
    || fail "check-tools.sh failing $broken: $(cat "$tmp/out")"
done

rc=0
PATH=$tools:$base "$KIT/pack/check-tools.sh" > "$tmp/out" 2>&1 || rc=$?
(( rc == 2 )) && ok "check-tools.sh rejects missing version arguments" || fail "check-tools.sh missing args: rc=$rc $(cat "$tmp/out")"

# install-harness.sh must resolve USER's primary GID via `id -g "$user"` rather
# than assuming a group named "$user" exists (homelab's builder user on NixOS
# dev hosts uses primary gid 100 / users, with no `builder` group).
harness=$KIT/pack/install-harness.sh
if grep -Fq 'group=$(id -g "$user")' "$harness" && ! grep -Fq -- '-o "$user" -g "$user"' "$harness"; then
  ok "install-harness.sh resolves primary group via id -g instead of assuming group == user"
else
  fail "install-harness.sh must use group=\$(id -g \"\$user\") instead of -o \"\$user\" -g \"\$user\""
fi

exit $failed
