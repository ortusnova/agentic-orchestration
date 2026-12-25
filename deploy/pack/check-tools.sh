#!/bin/sh
# check-tools.sh GOLANGCI_LINT SHELLCHECK: fail unless the stage-0 pack's
# stack layers (base+go+node+python), pinned linters, and runtime toolchains
# are installed on PATH and working. The pack's build runs it as root and as
# nobody (agent.Dockerfile).
set -eu
if [ "$#" -lt 2 ] || [ -z "$1" ] || [ -z "$2" ]; then
  echo "usage: $0 GOLANGCI_LINT_VERSION SHELLCHECK_VERSION" >&2
  exit 2
fi

fail=0
check() { # NAME WANT GOT
  if [ "$2" = "$3" ]; then
    echo "$1 $3"
  else
    echo "$1: want $2, got ${3:-nothing}" >&2
    fail=1
  fi
}

check_prefix() { # NAME PREFIX CMD [ARGS...]
  name=$1
  prefix=$2
  shift 2
  if ! command -v "$1" > /dev/null 2>&1; then
    echo "$name is not on PATH" >&2
    fail=1
    return 0
  fi
  if out=$("$@" 2>&1); then
    first=$(printf '%s\n' "$out" | awk 'NR == 1 {print; exit}')
    if [ -z "$first" ]; then
      echo "$name ($*) produced no output" >&2
      fail=1
    else
      case "$first" in
        "$prefix"*) echo "$name: $first" ;;
        *) echo "$name: want prefix '$prefix', got $first" >&2; fail=1 ;;
      esac
    fi
  else
    echo "$name ($*) failed: $out" >&2
    fail=1
  fi
}

check_on_path() { # CMD
  if p=$(command -v "$1" 2>/dev/null) && [ -x "$p" ]; then
    echo "$1: $p"
  else
    echo "$1 is not on PATH" >&2
    fail=1
  fi
}

stack_layers=${AO_STACK_LAYERS:-${SORTIE_STACK_LAYERS:-}}
check AO_STACK_LAYERS "base+go+node+python" "$stack_layers"

if command -v golangci-lint > /dev/null 2>&1; then
  gl_got=$(golangci-lint --version 2>/dev/null | awk '{for (i = 1; i <= NF; i++) if ($i == "version") {sub(/^v/, "", $(i + 1)); print $(i + 1); exit}}')
  check golangci-lint "$1" "$gl_got"
else
  echo "golangci-lint is not on PATH" >&2
  fail=1
fi

if command -v shellcheck > /dev/null 2>&1; then
  sc_got=$(shellcheck --version 2>/dev/null | awk '$1 == "version:" {print $2; exit}')
  check shellcheck "$2" "$sc_got"
else
  echo "shellcheck is not on PATH" >&2
  fail=1
fi

check_prefix python3 "Python " python3 --version
check_prefix uv "uv " uv --version
check_prefix go "go version go" go version
check_prefix node "v" node --version
check_prefix npm "" npm --version
check_on_path opencode
check_on_path claude-agent-acp
check_prefix agent-acp "" agent-acp --which
check_on_path agent-usage
check_on_path git-credential-sortie-github

exit "$fail"
