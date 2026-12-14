#!/usr/bin/env bash
# Pin every external base image in control-plane/images/*.Dockerfile (and any
# upstream `image:` in compose.yaml while it exists) by digest: each reference
# becomes NAME:TAG@sha256:DIGEST, the digest of the manifest (or manifest
# list) the registry serves for NAME:TAG now. Run it after changing a tag, on
# a host that reaches the registries, and commit the result;
# `make -C control-plane pins` fails while any upstream image has no digest.
#
#   control-plane/pin-images.sh            pin from each tag
#   control-plane/pin-images.sh --check    only list the images and their pins
#
# Needs skopeo (or set SKOPEO to a compatible command).
set -euo pipefail

CP=$(cd "$(dirname "$0")" && pwd)
IMAGES_DIR=${DOCKERFILES_DIR:-$CP/images}
FILE=${COMPOSE_FILE:-$CP/compose.yaml}
SKOPEO=${SKOPEO:-skopeo}
die() { printf 'pin-images.sh: %s\n' "$*" >&2; exit 1; }

check=0
[[ ${1:-} == --check ]] && check=1

shopt -s nullglob
dockerfiles=("$IMAGES_DIR"/*.Dockerfile)
shopt -u nullglob
((${#dockerfiles[@]} > 0)) || die "no *.Dockerfile found in $IMAGES_DIR"

extract_dockerfile_refs() {
  local df=$1
  awk '
    { sub(/\r$/, "") }
    toupper($1) == "FROM" {
      ref = ""
      for (i = 2; i <= NF; i++) {
        if ($i !~ /^--/) { ref = $i; break }
      }
      if (ref != "" && tolower(ref) != "scratch" && !(tolower(ref) in stages)) {
        print ref
      }
      for (i = 2; i < NF; i++) {
        if (toupper($i) == "AS") { stages[tolower($(i+1))] = 1 }
      }
    }
  ' "$df"
}

refs=$(
  {
    for df in "${dockerfiles[@]}"; do
      extract_dockerfile_refs "$df"
    done
    if [[ -f $FILE ]]; then
      sed -n 's/^[[:space:]]*image:[[:space:]]*\([^[:space:]]*\).*/\1/p' "$FILE" | grep -v '^localhost/ortus-nova/' || true
    fi
  } | sort -u
)
[[ -n $refs ]] || die "no upstream image found in $IMAGES_DIR or $FILE"

if ((check)); then
  bad=0
  while IFS= read -r ref; do
    [[ -n $ref ]] || continue
    if [[ $ref =~ ^[^@[:space:]]+:[^@[:space:]/]+@sha256:[0-9a-f]{64}$ ]]; then
      echo "pinned   $ref"
    else
      echo "UNPINNED $ref"
      bad=1
    fi
  done <<< "$refs"
  exit "$bad"
fi

command -v "$SKOPEO" > /dev/null || die "$SKOPEO is not installed"

declare -A resolved=()
while IFS= read -r ref; do
  [[ -n $ref ]] || continue
  name=${ref%@*}
  digest=sha256:$("$SKOPEO" inspect --raw "docker://$name" | sha256sum | cut -d' ' -f1)
  [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || die "no digest for $name"
  echo "$name@$digest"
  resolved["$ref"]="$name@$digest"
done <<< "$refs"

tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT

for df in "${dockerfiles[@]}"; do
  cp "$df" "$tmp"
  for old in "${!resolved[@]}"; do
    new=${resolved[$old]}
    awk -v old="$old" -v new="$new" '
      toupper($1) == "FROM" {
        for (i = 2; i <= NF; i++) {
          if ($i !~ /^--/) {
            if ($i == old) {
              idx = index($0, old)
              print substr($0, 1, idx - 1) new substr($0, idx + length(old))
              next
            }
            break
          }
        }
      }
      { print }
    ' "$tmp" > "$tmp.new"
    mv "$tmp.new" "$tmp"
  done
  cp "$tmp" "$df"
done

if [[ -f $FILE ]]; then
  cp "$FILE" "$tmp"
  for old in "${!resolved[@]}"; do
    new=${resolved[$old]}
    awk -v old="$old" -v new="$new" '
      { line = $0; sub(/^[[:space:]]*image:[[:space:]]*/, "", line); sub(/[[:space:]].*$/, "", line) }
      $0 ~ /^[[:space:]]*image:/ && line == old {
        idx = index($0, old)
        print substr($0, 1, idx - 1) new substr($0, idx + length(old))
        next
      }
      { print }
    ' "$tmp" > "$tmp.new"
    mv "$tmp.new" "$tmp"
  done
  cp "$tmp" "$FILE"
fi
