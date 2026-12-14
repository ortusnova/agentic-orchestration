# shellcheck shell=bash
# Shared helpers for staging and building smolvm packs (live-proof-pack.sh).
# Needs say, die, ROOT, KIT, ORTUS_NOVA_HOME, ORTUS_NOVA_WORKER_STATE, and REBUILD_PACK.

# shellcheck disable=SC2034 # callers read ORTUS_NOVA_GUEST_CA
ORTUS_NOVA_GUEST_CA=/usr/local/share/ca-certificates/ortus-egress.crt

# json_str S: S as a JSON string.
json_str() {
  local s=$1
  s=${s//\\/\\\\}
  s=${s//\"/\\\"}
  s=${s//$'\n'/\\n}
  s=${s//$'\t'/\\t}
  printf '"%s"' "$s"
}

guest_ca_setup() {
  cat <<EOF
set -eu
s=; [ "\$(id -u)" = 0 ] || s=sudo
printf '%s\\n' "\$ORTUS_EGRESS_CA" | \$s tee $ORTUS_NOVA_GUEST_CA > /dev/null
\$s update-ca-certificates > /dev/null
EOF
}

worker_jobs() {
  local n=0 d state=${ORTUS_NOVA_WORKER_STATE:-$ORTUS_NOVA_HOME/worker}
  for d in "$state"/jobs/*/; do
    [[ -d $d ]] && n=$((n + 1))
  done
  echo "$n"
}

# build_staged_pack NAME STAGE: build the pack of the build context STAGE,
# named by a hash of that context and of the toolchain, so a change to either
# builds a new one: $ORTUS_NOVA_HOME/packs/NAME-<hash>.smolmachine, with
# smol-builder's report in $ORTUS_NOVA_HOME/NAME-pack-report.json. While no job
# runs, the NAME packs it replaced are deleted. Sets STAGED_PACK to the pack.
build_staged_pack() {
  local name=$1 stage=$2 packs=$ORTUS_NOVA_HOME/packs hash pack old report
  report=$ORTUS_NOVA_HOME/$name-pack-report.json
  mkdir -p "$packs"
  hash=$({
    (cd "$stage" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum)
    # smol-builder's source, which embeds its layers; not its binary, which
    # Go stamps with the kit's commit, so every kit change would build anew.
    (cd "$ROOT" && find smol-builder -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum)
    smolvm --version
  } | sha256sum | cut -c1-16)
  pack=$packs/$name-$hash.smolmachine
  if [[ -n ${REBUILD_PACK:-} || ! -s $pack ]]; then
    say "Building the $name pack $hash (report $report)"
    smol-builder build --repo "$stage" --output "$pack.tmp" > "$report" \
      || { rm -f "$pack.tmp"; die "the $name pack did not build: $report"; }
    mv "$pack.tmp" "$pack"
  fi
  if (( $(worker_jobs) == 0 )); then
    for old in "$packs"/"$name"-*.smolmachine "$packs"/*.tmp; do
      [[ -e $old && $old != "$pack" ]] || continue
      rm -f "$old" && say "Deleted the unused pack $(basename "$old")"
    done
  fi
  # shellcheck disable=SC2034 # the caller reads it
  STAGED_PACK=$pack
}

# stage_harness DIR: the agent harness (pack/), as a pack built on a
# build context of its own installs it with install-harness.sh.
stage_harness() {
  mkdir -p "$1"
  cp "$KIT/pack/install-harness.sh" "$KIT/pack/install-opencode-plugins.sh" \
     "$KIT/pack/agent-acp" "$KIT/pack/agent-usage" "$KIT/pack/sortie-usage.js" \
     "$KIT/pack/claude-settings.json" "$KIT/pack/git-credential-sortie-github" "$KIT/pack/gitconfig-github" \
     "$KIT/pack/opencode.json" "$1/"
}
