#!/usr/bin/env bash
# Print the spec store's plan graph for Sortie: the graph_command of the
# workflow's plan-store tracker (WORKFLOW.md), which Sortie runs at each
# poll.
#
#   plan-graph.sh STORE_URL PLANLIB_ARGS...
#                       fetch the store from STORE_URL, check its tip, and
#                       print planlib graph PLANLIB_ARGS for it
#   plan-graph.sh accept TIP
#                       accept TIP as the store's tip after its history was
#                       rewritten; TIP is the full commit id the refusal named
#
# The store is a clone of the kit's own, $ORTUS_NOVA_HOME/plan-store/store,
# with its full history, because planlib walks it to verify each signed
# decision. It follows the default branch of STORE_URL, never the working
# checkout that a person or a planning session edits.
#
# A tip that does not descend from the last tip a graph was printed for is
# refused (spec store plan-decisions-in-git, design D7): the history was
# rewritten, and a force-push could have removed a withdrawal. Nothing runs
# until the operator accepts the new tip by name. The last tip is kept in
# $ORTUS_NOVA_HOME/plan-store/verified-tip.
#
# planlib reads the forge with ORTUS_NOVA_GITHUB_TOKEN, Sortie's own token
# (run-sortie.sh), unless PLANLIB_GITHUB_TOKEN is set. ORTUS_NOVA_PLANLIB
# names another planlib, for the tests.
set -euo pipefail
die() { printf 'plan-graph.sh: %s\n' "$*" >&2; exit 1; }

: "${ORTUS_NOVA_HOME:?}"
dir=$ORTUS_NOVA_HOME/plan-store
clone=$dir/store
verified=$dir/verified-tip
mkdir -p "$dir"

if [[ ${1:-} == accept ]]; then
  tip=${2:-}
  [[ $tip =~ ^[0-9a-f]{40}$ ]] || die "accept needs the full commit id the refusal named"
  git -C "$clone" cat-file -e "$tip^{commit}" 2>/dev/null || die "$tip is not a commit of $clone"
  printf '%s\n' "$tip" > "$verified.tmp"
  mv "$verified.tmp" "$verified"
  echo "plan-graph.sh: accepted $tip as the store's tip" >&2
  exit 0
fi
(( $# >= 1 )) || die "usage: plan-graph.sh STORE_URL PLANLIB_ARGS... | plan-graph.sh accept TIP"
upstream=$1
shift

if [[ ! -d $clone/.git ]]; then
  rm -rf "$clone"
  git clone -q --no-checkout "$upstream" "$clone" || die "could not clone the store from $upstream"
fi
git -C "$clone" remote set-url origin "$upstream"
git -C "$clone" fetch -q --prune origin || die "could not fetch the store from $upstream"
[[ $(git -C "$clone" rev-parse --is-shallow-repository) == false ]] || die "$clone is shallow; planlib needs the full history"
git -C "$clone" remote set-head origin --auto > /dev/null || die "could not read the default branch of $upstream"
branch=$(git -C "$clone" symbolic-ref --short refs/remotes/origin/HEAD)
tip=$(git -C "$clone" rev-parse "$branch^{commit}")

if [[ -s $verified ]]; then
  last=$(cat "$verified")
  git -C "$clone" merge-base --is-ancestor "$last" "$tip" 2>/dev/null \
    || die "the store's tip $tip does not descend from $last, the last tip a graph was read from: its history was rewritten. Nothing runs until you check what changed and accept the tip: $0 accept $tip"
fi
git -C "$clone" -c advice.detachedHead=false checkout -q --force --detach "$tip"
git -C "$clone" clean -q -fdx

export PLANLIB_GITHUB_TOKEN=${PLANLIB_GITHUB_TOKEN:-${ORTUS_NOVA_GITHUB_TOKEN:-}}
out=$dir/graph.json
"${ORTUS_NOVA_PLANLIB:-$(dirname "$0")/../workbench/.venv/bin/planlib}" graph --store "$clone" "$@" -o "$out.tmp" \
  || die "planlib graph failed at $tip"
mv "$out.tmp" "$out"
printf '%s\n' "$tip" > "$verified.tmp"
mv "$verified.tmp" "$verified"
cat "$out"
