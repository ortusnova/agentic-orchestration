#!/usr/bin/env bash
# On p1: the nono scenarios of the egress flow against the real thing
# (control-plane/internal/egress/live_test.go): the pinned nono with the
# control plane's egress profile and the credentials on p1, through the
# egress gate, with a fake Sortie for introspection. Calls api.anthropic.com
# once, with the Claude subscription, through its placeholder, and checks
# that nono, which serves the credential hosts alone, refuses every other
# host: mcp.firecrawl.dev (opencode's websearch, a harness host the worker
# allows directly), registry.npmjs.org, and GitHub's for an attempt the gate
# holds no tokens for, each refusal in the gate's log with the job, the
# attempt and the host. Then an attempt's GitHub egress (TestLiveForgeNono):
# the pinned nono per attempt, with local echo servers in place of GitHub
# and no credential. Uses its own ports and CA, so the running units are
# untouched.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
export ORTUS_NOVA_HOME=${ORTUS_NOVA_HOME:-$HOME/.local/share/ortus-nova/test-a}
export ORTUS_NOVA_ENV=test-a
# shellcheck source=nono-version.sh
. "$KIT/nono-version.sh"
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
if [[ -x $ORTUS_NOVA_HOME/bin/nono && $(cat "$ORTUS_NOVA_HOME/bin/nono.pin" 2>/dev/null) == "$NONO_VERSION $(nono_sha256 "$(uname -m)")" ]]; then
  cp "$ORTUS_NOVA_HOME/bin/nono" "$bin/nono"
else
  nono_install "$bin"
fi
# shellcheck source=egress-credentials.sh
. "$KIT/egress-credentials.sh"
egress_credentials
cd "$KIT/../control-plane"
CP_EGRESS_LIVE_NONO=$bin/nono go test -count=1 -run '^(TestLiveNono|TestLiveForgeNono)$' -v ./internal/egress/
