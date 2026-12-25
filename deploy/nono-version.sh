# shellcheck shell=bash
# The pinned upstream nono release archive and its SHA-256 checksums:
# the release's SHA256SUMS.txt, also in nono's flake.nix after each release.
# To move to a new release, change NONO_VERSION and both sums together;
# `make -C deploy check-latest` says when a newer one is out.
NONO_VERSION=0.84.0
NONO_RELEASES=${NONO_RELEASES:-https://github.com/nolabs-ai/nono/releases/download}
export NONO_OCI_IMAGE="ghcr.io/nolabs-ai/nono:0.84.0@sha256:a9597cbe13e04655a07cc139dd05bb8872c8664f35979d737212caf883f38c98"

# nono_sha256 ARCH: the pinned sum of the archive for ARCH (uname -m).
nono_sha256() {
  case $1 in
    x86_64) echo 2d113ca50d83caf8c8ce3e04a7cc563c5a7e27056f591eaf44dc0d555baf7b85 ;;
    aarch64) echo 537361bf7d6d442e393f7879c7dd0867a451141a0f7523857c5da068fe7a5d11 ;;
    *) return 1 ;;
  esac
}

# nono_install DIR: install the pinned nono as DIR/nono, unless it is
# there already. An archive whose sum is not the pinned one is refused.
nono_install() {
  local dir=$1 arch sum archive tmp
  arch=$(uname -m)
  sum=$(nono_sha256 "$arch") || { echo "nono_install: no pinned nono for $arch" >&2; return 1; }
  if [[ -x $dir/nono && $(cat "$dir/nono.pin" 2>/dev/null) == "$NONO_VERSION $sum" ]]; then
    return 0
  fi
  archive=nono-v$NONO_VERSION-$arch-unknown-linux-gnu.tar.gz
  tmp=$(mktemp -d)
  if ! curl -fsSL -o "$tmp/$archive" "$NONO_RELEASES/v$NONO_VERSION/$archive"; then
    rm -rf "$tmp"
    echo "nono_install: could not download $archive" >&2
    return 1
  fi
  if ! (cd "$tmp" && echo "$sum  $archive" | sha256sum -c --status -); then
    rm -rf "$tmp"
    echo "nono_install: $archive does not match its pinned sum $sum" >&2
    return 1
  fi
  if ! tar -xzf "$tmp/$archive" -C "$tmp" nono; then
    rm -rf "$tmp"
    echo "nono_install: $archive holds no nono" >&2
    return 1
  fi
  install -m 0755 "$tmp/nono" "$dir/nono"
  echo "$NONO_VERSION $sum" > "$dir/nono.pin"
  rm -rf "$tmp"
}

# nono_latest: the tag of nono's latest stable release (network).
nono_latest() {
  curl -fsSL https://api.github.com/repos/nolabs-ai/nono/releases/latest \
    | sed -n 's/^ *"tag_name": *"v\{0,1\}\([^"]*\)".*/\1/p'
}
