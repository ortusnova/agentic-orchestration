#!/usr/bin/env bash
# Checks that opencode in a sandbox can search the web without prompting:
# deploy/pack/opencode.json selects Firecrawl's keyless provider and keeps
# webfetch denied, smol-builder/layers/base remains harness-agnostic, and
# nono's credential-only egress profile does not allow Firecrawl.
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$KIT/.." && pwd)
host=mcp.firecrawl.dev
failed=0

cfg=$KIT/pack/opencode.json
name=${cfg#"$ROOT"/}
if [[ $(jq -r '.websearch.provider // empty' "$cfg") == firecrawl ]]; then
  echo "ok: $name selects Firecrawl for websearch"
else
  echo "FAIL: $name sets no Firecrawl websearch provider"; failed=1
fi
if jq -e '.permissions[-1] == {action: "webfetch", resource: "*", effect: "deny"}' "$cfg" > /dev/null; then
  echo "ok: $name still denies webfetch"
else
  echo "FAIL: $name no longer ends with the webfetch deny"; failed=1
fi
if [[ ! -e "$ROOT/smol-builder/layers/base/opencode.json" ]]; then
  echo "ok: smol-builder/layers/base stays harness-agnostic (no opencode.json)"
else
  echo "FAIL: smol-builder/layers/base/opencode.json should not exist in harness-agnostic base"; failed=1
fi

if jq -e --arg h "$host" '.network.allow_domain | index($h)' "$ROOT/control-plane/nono/egress-profile.json" > /dev/null; then
  echo "FAIL: control-plane/nono/egress-profile.json allows $host, which is no credential host"; failed=1
else
  echo "ok: control-plane/nono/egress-profile.json leaves $host to the worker"
fi

exit $failed
