#!/usr/bin/env bash
# Local kind split-role dev stack orchestrator for agentic-orchestration.
# Supports both Docker and rootless Podman with zero external credentials.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
MANIFESTS_DIR="$SCRIPT_DIR/manifests"
E2E_OVERLAY_DIR="$SCRIPT_DIR/overlays/e2e"
KIND_CONFIG="$SCRIPT_DIR/kind-config.yaml"
ENV_LOCAL="$SCRIPT_DIR/.env.local"

CLUSTER_NAME="${CLUSTER_NAME:-ao-dev}"
KUBE_CONTEXT="kind-${CLUSTER_NAME}"
WARM_POOL_REPLICAS="${WARM_POOL_REPLICAS:-1}"
HATCHET_UI_REPLICAS="${HATCHET_UI_REPLICAS:-1}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-300s}"
SKIP_BUILD="${SKIP_BUILD:-0}"
FORCE_LOAD="${FORCE_LOAD:-0}"
IMAGE_JOBS="${IMAGE_JOBS:-4}"
AUTO_RECREATE_CLUSTER="${AUTO_RECREATE_CLUSTER:-1}"
AO_DEV_E2E_FIXTURES="${AO_DEV_E2E_FIXTURES:-0}"

HATCHET_TENANT_ID="707d0855-80ab-4e1f-a156-f1c4546cbf52"
HATCHET_ADMIN_IMAGE="ghcr.io/hatchet-dev/hatchet/hatchet-admin:v0.124.6@sha256:fb2bde4817a811f9be3968b5c58a24e72262cb0d715e0d3d0f3891796ac36c90"
HATCHET_MIGRATE_IMAGE="ghcr.io/hatchet-dev/hatchet/hatchet-migrate:v0.124.6@sha256:617de6f2939c2346426d6a17a114c1e8205e8fc59dacdfbb2c5baaedcafade6b"
LOCAL_CONTROL_PLANE_URL="http://ao.localhost:8793"
LOCAL_OIDC_ISSUER="http://dex.localhost:5556/dex"

CORE_IMAGES=(ao-control worker-daemon ao-sandbox org-context ao-acp)
FIXTURE_IMAGES=(fake-llm fake-git)

log() {
  printf '==> %s\n' "$*" >&2
}

warn() {
  printf 'WARNING: %s\n' "$*" >&2
}

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found on PATH: $1"
}

detect_engine() {
  if [[ -n "${CONTAINER_ENGINE:-}" ]]; then
    case "$CONTAINER_ENGINE" in
      podman|docker)
        require_cmd "$CONTAINER_ENGINE"
        ;;
      *)
        die "unsupported CONTAINER_ENGINE='$CONTAINER_ENGINE' (expected 'podman' or 'docker')"
        ;;
    esac
  else
    if command -v podman >/dev/null 2>&1 && podman info >/dev/null 2>&1; then
      CONTAINER_ENGINE="podman"
    elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
      CONTAINER_ENGINE="docker"
    elif command -v podman >/dev/null 2>&1; then
      CONTAINER_ENGINE="podman"
    elif command -v docker >/dev/null 2>&1; then
      CONTAINER_ENGINE="docker"
    else
      die "neither podman nor docker found on PATH"
    fi
  fi

  export CONTAINER_ENGINE
  if [[ "$CONTAINER_ENGINE" == "podman" ]]; then
    export KIND_EXPERIMENTAL_PROVIDER=podman
  fi
}

kube() {
  kubectl --context "$KUBE_CONTEXT" "$@"
}

wait_rollout() {
  local ns="$1"
  local res="$2"
  local out=""
  if ! out="$(kube -n "$ns" rollout status "$res" --timeout="$WAIT_TIMEOUT" 2>&1)"; then
    printf '%s\n' "$out" >&2
    return 1
  fi
  log "Ready (1 of 1): ${ns}/${res}"
}

cluster_exists() {
  if kind get clusters 2>/dev/null | grep -Fxq "$CLUSTER_NAME"; then
    return 0
  fi
  "$CONTAINER_ENGINE" ps -a --filter "label=io.x-k8s.kind.cluster=${CLUSTER_NAME}" --format '{{.Names}}' 2>/dev/null | grep -q .
}

containerd_store_healthy() {
  local node="${CLUSTER_NAME}-control-plane"
  if ! "$CONTAINER_ENGINE" exec "$node" ctr --namespace=k8s.io version >/dev/null 2>&1; then
    return 1
  fi
  "$CONTAINER_ENGINE" exec -i "$node" sh -s <<'EOF'
dir=/var/lib/containerd/io.containerd.content.v1.content/blobs/sha256
[ -d "$dir" ] || exit 0
for f in "$dir"/*; do
  [ -f "$f" ] || continue
  if ! { true <"$f"; } 2>/dev/null; then
    printf 'unreadable containerd blob: %s\n' "$f" >&2
    exit 1
  fi
done
EOF
}

ensure_cluster() {
  if cluster_exists; then
    log "Using existing kind cluster '$CLUSTER_NAME' (engine: $CONTAINER_ENGINE)"
    local all_nodes running_nodes node
    local -a stopped_nodes=()
    local recreate_reason=""
    all_nodes="$("$CONTAINER_ENGINE" ps -a --filter "label=io.x-k8s.kind.cluster=${CLUSTER_NAME}" --format '{{.Names}}' 2>/dev/null || true)"
    running_nodes="$("$CONTAINER_ENGINE" ps --filter "label=io.x-k8s.kind.cluster=${CLUSTER_NAME}" --format '{{.Names}}' 2>/dev/null || true)"
    while IFS= read -r node; do
      [[ -n "$node" ]] || continue
      if ! printf '%s\n' "$running_nodes" | grep -Fxq "$node"; then
        stopped_nodes+=("$node")
      fi
    done <<< "$all_nodes"
    if (("${#stopped_nodes[@]}" > 0)); then
      log "Starting stopped kind node container(s): ${stopped_nodes[*]}"
      if ! "$CONTAINER_ENGINE" start "${stopped_nodes[@]}" >/dev/null; then
        recreate_reason="failed to start stopped kind node container(s)"
      fi
    fi

    if [[ -z "$recreate_reason" ]]; then
      kind export kubeconfig --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
      local attempt api_ok=0
      for ((attempt = 1; attempt <= 30; attempt++)); do
        if kube cluster-info >/dev/null 2>&1; then
          api_ok=1
          break
        fi
        sleep 2
      done
      if ((api_ok == 0)); then
        recreate_reason="API server did not become reachable within 60s"
      elif ! containerd_store_healthy; then
        recreate_reason="containerd content store has unreadable blobs or is unresponsive (e.g. kernel/fs-verity change across reboot)"
      fi
    fi

    if [[ -z "$recreate_reason" ]]; then
      return 0
    fi

    if [[ "$AUTO_RECREATE_CLUSTER" != "1" ]]; then
      die "existing kind cluster '$CLUSTER_NAME' is unhealthy ($recreate_reason); run 'make dev-destroy && make dev-up' or unset AUTO_RECREATE_CLUSTER=0"
    fi

    warn "Existing kind cluster '$CLUSTER_NAME' is unhealthy ($recreate_reason); recreating disposable dev cluster"
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
  fi

  log "Creating kind cluster '$CLUSTER_NAME' (engine: $CONTAINER_ENGINE)"
  kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG"
  kube cluster-info >/dev/null
}

patch_coredns() {
  log "Ensuring CoreDNS split-horizon *.localhost rewrites"
  local current updated
  current="$(kube -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}')"
  updated="$(CURRENT_COREFILE="$current" python3 - <<'PY'
import os, sys

corefile = os.environ["CURRENT_COREFILE"]
marker = "# ao-dev-localhost-rewrites"
if marker in corefile:
    sys.stdout.write(corefile)
    sys.exit(0)

rewrites = """        # ao-dev-localhost-rewrites
        rewrite name exact dex.localhost dex.ao-dev.svc.cluster.local
        rewrite name exact ao.localhost ao-control.ao-dev.svc.cluster.local
        rewrite name exact hatchet.localhost hatchet-frontend.ao-dev.svc.cluster.local
        rewrite name exact fake-llm.localhost fake-llm.ao-dev.svc.cluster.local
        rewrite name exact fake-git.localhost fake-git.ao-dev.svc.cluster.local
        rewrite name exact org-context.localhost org-context.ao-dev.svc.cluster.local
"""

lines = corefile.splitlines(keepends=True)
out = []
inserted = False
for line in lines:
    out.append(line)
    if not inserted and line.strip().startswith("ready"):
        out.append(rewrites)
        inserted = True

if not inserted:
    out = []
    for line in lines:
        out.append(line)
        if not inserted and ".:53 {" in line:
            out.append(rewrites)
            inserted = True

sys.stdout.write("".join(out))
PY
)"

  if [[ "$updated" != "$current" ]]; then
    local tmp_cm
    tmp_cm="$(mktemp)"
    printf '%s' "$updated" > "$tmp_cm"
    kube -n kube-system create configmap coredns \
      --from-file=Corefile="$tmp_cm" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null
    rm -f "$tmp_cm"
    kube -n kube-system rollout restart deployment/coredns >/dev/null
    kube -n kube-system rollout status deployment/coredns --timeout=120s >/dev/null
  fi
}

install_ao_cli() {
  local src="$REPO_ROOT/control-plane/bin/ao"
  local bin_dir="${AO_BIN_DIR:-}"
  if [[ -z "$bin_dir" ]]; then
    if [[ ":$PATH:" == *":${HOME}/.local/bin:"* ]]; then
      bin_dir="${HOME}/.local/bin"
    else
      local d
      local -a path_dirs=()
      IFS=':' read -r -a path_dirs <<< "$PATH"
      for d in "${path_dirs[@]}"; do
        [[ -n "$d" && "$d" == "${HOME}"/* && -d "$d" && -w "$d" ]] || continue
        bin_dir="$d"
        break
      done
      bin_dir="${bin_dir:-${HOME}/.local/bin}"
    fi
  fi

  if ! mkdir -p "$bin_dir" 2>/dev/null || [[ ! -w "$bin_dir" ]]; then
    warn "Cannot write to '$bin_dir'; add '$REPO_ROOT/control-plane/bin' to PATH to use 'ao'"
    return 0
  fi

  local dst="${bin_dir}/ao"
  if [[ -e "$dst" && ! -L "$dst" ]]; then
    if ! "$dst" help 2>&1 | grep -q 'ao - thin operator CLI'; then
      warn "Refusing to overwrite unrelated binary at $dst; add '$REPO_ROOT/control-plane/bin' to PATH instead"
      return 0
    fi
  fi

  ln -sfn "$src" "$dst"
  log "Linked ao CLI at $dst -> $src"
  if [[ ":$PATH:" != *":${bin_dir}:"* ]]; then
    warn "'$bin_dir' is not in PATH; add 'export PATH=\"${bin_dir}:\$PATH\"' to your shell profile"
  fi
}

build_ao_cli() {
  log "Building local control-plane/bin/ao CLI"
  (
    cd "$REPO_ROOT/control-plane"
    CGO_ENABLED=0 GOWORK=off go build -trimpath -o bin/ao ./cmd/ao
  )
  install_ao_cli
}

is_interactive() {
  [[ "${DEV_NON_INTERACTIVE:-0}" != "1" && -z "${CI:-}" && -t 0 && -t 1 ]]
}

expand_home_path() {
  local p="$1"
  local tilde='~'
  case "$p" in
    "$tilde")    printf '%s' "$HOME" ;;
    "$tilde"/*)  printf '%s/%s' "$HOME" "${p#"${tilde}/"}" ;;
    *)           printf '%s' "$p" ;;
  esac
}

default_ao_config_path() {
  local dir="${XDG_CONFIG_HOME:-${HOME}/.config}/ao"
  if [[ -f "${dir}/config.yml" ]]; then
    printf '%s' "${dir}/config.yml"
  elif [[ -f "${dir}/config.yaml" ]]; then
    printf '%s' "${dir}/config.yaml"
  else
    printf '%s' "${dir}/config.yml"
  fi
}

dev_ao_config_path() {
  printf '%s' "${XDG_CONFIG_HOME:-${HOME}/.config}/ao/config.dev.yml"
}

dev_ao_credentials_path() {
  printf '%s' "${XDG_CONFIG_HOME:-${HOME}/.config}/ao/credentials.dev.json"
}

is_local_dev_url() {
  local u="${1%/}"
  [[ "$u" == "${LOCAL_CONTROL_PLANE_URL%/}" ]]
}

configured_ao_url() {
  local cfg_path="${1:-$(ao_config_path)}"
  [[ -f "$cfg_path" ]] || return 0
  CFG_PATH="$cfg_path" python3 - <<'PY'
import os, pathlib, re
raw = pathlib.Path(os.environ["CFG_PATH"]).read_text(encoding="utf-8", errors="ignore")
for key in ("control_plane_url", "url"):
    m = re.search(rf'^\s*{key}\s*:\s*["\']?([^"\'\s#]+)["\']?', raw, re.M)
    if m:
        print(m.group(1).strip().rstrip("/"))
        raise SystemExit(0)
PY
}

configured_ao_credentials_file() {
  local cfg_path="${1:-$(ao_config_path)}"
  [[ -f "$cfg_path" ]] || return 0
  local raw
  raw="$(CFG_PATH="$cfg_path" python3 - <<'PY'
import os, pathlib, re
raw = pathlib.Path(os.environ["CFG_PATH"]).read_text(encoding="utf-8", errors="ignore")
m = re.search(r'^\s*credentials_file\s*:\s*["\']?([^"\'\n#]+?)["\']?\s*(?:#.*)?$', raw, re.M)
if m:
    print(m.group(1).strip())
PY
)"
  if [[ -n "$raw" ]]; then
    expand_home_path "$raw"
  fi
}

ao_config_path() {
  if [[ -n "${AO_CONFIG:-}" ]]; then
    expand_home_path "$AO_CONFIG"
    return 0
  fi
  local def dev def_url
  def="$(default_ao_config_path)"
  dev="$(dev_ao_config_path)"
  if [[ -f "$dev" ]]; then
    if [[ ! -f "$def" ]]; then
      printf '%s' "$dev"
      return 0
    fi
    def_url="$(configured_ao_url "$def")"
    if [[ -n "$def_url" ]] && ! is_local_dev_url "$def_url"; then
      printf '%s' "$dev"
      return 0
    fi
  fi
  printf '%s' "$def"
}

derived_dev_credentials_path() {
  local cfg_path="$1"
  if [[ -n "${AO_CREDENTIALS_FILE:-}" ]]; then
    expand_home_path "$AO_CREDENTIALS_FILE"
    return 0
  fi
  local def_dir="${XDG_CONFIG_HOME:-${HOME}/.config}/ao"
  if [[ "$cfg_path" == "${def_dir}/config.yml" || "$cfg_path" == "${def_dir}/config.yaml" ]]; then
    return 0
  fi
  local base stem
  base="$(basename "$cfg_path")"
  stem="${base%.yml}"
  stem="${stem%.yaml}"
  stem="${stem#config.}"
  if [[ -z "$stem" || "$stem" == "config" ]]; then
    stem="dev"
  fi
  printf '%s/credentials.%s.json' "$(dirname "$cfg_path")" "$stem"
}

ao_run_local() {
  local ao_bin="$1"
  local cfg_path="$2"
  shift 2
  AO_CONFIG="$cfg_path" AO_URL="$LOCAL_CONTROL_PLANE_URL" "$ao_bin" "$@"
}

ao_is_logged_in_local() {
  local ao_bin="$1"
  local cfg_path="$2"
  local status_json=""
  status_json="$(ao_run_local "$ao_bin" "$cfg_path" --json login --status 2>/dev/null || true)"
  [[ -n "$status_json" ]] || return 1
  STATUS_JSON="$status_json" EXPECTED_URL="$LOCAL_CONTROL_PLANE_URL" EXPECTED_ISSUER="$LOCAL_OIDC_ISSUER" python3 - <<'PY'
import json, os, sys
try:
    doc = json.loads(os.environ["STATUS_JSON"])
except Exception:
    sys.exit(1)
if not doc.get("authenticated", False) or doc.get("expired", False):
    sys.exit(1)
url = str(doc.get("url") or "").strip().rstrip("/")
issuer = str(doc.get("issuer") or "").strip().rstrip("/")
expected_url = os.environ["EXPECTED_URL"].strip().rstrip("/")
expected_issuer = os.environ["EXPECTED_ISSUER"].strip().rstrip("/")
if url and url != expected_url:
    sys.exit(1)
if issuer and issuer != expected_issuer:
    sys.exit(1)
if not url and not issuer:
    sys.exit(1)
sys.exit(0)
PY
}

dev_onboard_marker() {
  printf '%s' "${XDG_STATE_HOME:-${HOME}/.local/state}/ao/kind-dev-onboarded"
}

dev_user_state_file() {
  printf '%s' "${XDG_STATE_HOME:-${HOME}/.local/state}/ao/kind-dev-user.json"
}

read_dev_user_field() {
  local field="$1"
  local f
  f="$(dev_user_state_file)"
  [[ -f "$f" ]] || return 0
  USER_FILE="$f" USER_FIELD="$field" python3 - <<'PY'
import json, os, pathlib
try:
    doc = json.loads(pathlib.Path(os.environ["USER_FILE"]).read_text(encoding="utf-8"))
except Exception:
    raise SystemExit(0)
val = doc.get(os.environ["USER_FIELD"], "")
if isinstance(val, str):
    print(val)
PY
}

prompt_password_hidden() {
  local __var="$1"
  local __prompt="$2"
  local __reply=""
  printf '%s: ' "$__prompt" >&2
  if [[ -t 0 ]]; then
    IFS= read -r -s __reply || true
    printf '\n' >&2
  else
    IFS= read -r __reply || true
  fi
  printf -v "$__var" '%s' "$__reply"
}

hash_dex_password() {
  local tmp_dir
  tmp_dir="$(mktemp -d)"
  trap 'rm -rf "$tmp_dir"' RETURN
  cat > "$tmp_dir/main.go" <<'GO'
package main

import (
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

func main() {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	pw := strings.TrimRight(string(raw), "\r\n")
	if pw == "" {
		fmt.Fprintln(os.Stderr, "empty password")
		os.Exit(1)
	}
	h, err := bcrypt.GenerateFromPassword([]byte(pw), bcrypt.DefaultCost)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(string(h))
}
GO
  (cd "$REPO_ROOT/control-plane" && GOWORK=off go run "$tmp_dir/main.go")
  rm -rf "$tmp_dir"
  trap - RETURN
}

default_user_email() {
  local org_slug="$1"
  local git_email
  git_email="$(git config --get user.email 2>/dev/null || true)"
  if [[ -n "$git_email" && "$git_email" == *@* ]]; then
    printf '%s' "$git_email"
    return 0
  fi
  local u="${USER:-admin}"
  printf '%s@%s.local' "$u" "$org_slug"
}

default_user_name() {
  local email="$1"
  local u="${USER:-}"
  if [[ -n "$u" ]]; then
    printf '%s' "$u"
    return 0
  fi
  printf '%s' "${email%@*}"
}

needs_first_run_wizard() {
  local marker cfg
  marker="$(dev_onboard_marker)"
  cfg="$(ao_config_path)"
  [[ ! -f "$marker" || ! -f "$cfg" ]]
}

prompt_default() {
  local __var="$1"
  local __prompt="$2"
  local __default="$3"
  local __reply=""
  printf '%s [%s]: ' "$__prompt" "$__default" >&2
  IFS= read -r __reply || true
  if [[ -z "$__reply" ]]; then
    __reply="$__default"
  fi
  printf -v "$__var" '%s' "$__reply"
}

default_org_name() {
  local raw
  raw="$(hostname -s 2>/dev/null || hostname 2>/dev/null || printf 'local')"
  raw="$(printf '%s' "$raw" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9-]/-/g; s/^-*//; s/-*$//; s/--*/-/g' | cut -c1-63)"
  if [[ -z "$raw" ]]; then
    raw="local"
  fi
  printf '%s' "$raw"
}

sanitize_tenant_slug() {
  local raw="$1"
  raw="$(printf '%s' "$raw" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9-]/-/g; s/^-*//; s/-*$//; s/--*/-/g' | cut -c1-63)"
  if [[ -z "$raw" ]]; then
    raw="local"
  fi
  printf '%s' "$raw"
}

configured_ao_tenant() {
  local cfg_path="${1:-$(ao_config_path)}"
  if [[ ! -f "$cfg_path" ]]; then
    return 0
  fi
  CFG_PATH="$cfg_path" python3 - <<'PY'
import os, pathlib, re
raw = pathlib.Path(os.environ["CFG_PATH"]).read_text(encoding="utf-8", errors="ignore")
m = re.search(r'^\s*tenant\s*:\s*["\']?([A-Za-z0-9_-]+)["\']?', raw, re.M)
if m:
    print(m.group(1).strip().lower())
PY
}

prompt_radio() {
  local __var="$1"
  local __title="$2"
  local __default_idx="$3"
  shift 3
  local __py_script __selected
  IFS= read -r -d '' __py_script <<'PY' || true
import os, select, sys, termios, tty

title = sys.argv[1]
default_idx = int(sys.argv[2])
items = []
for raw in sys.argv[3:]:
    val, desc = raw.split("|", 1)
    items.append((val, desc))

idx = max(0, min(default_idx, len(items) - 1))
err = sys.stderr

def render(first=False):
    if not first:
        err.write(f"\x1b[{len(items)}A")
    for i, (val, desc) in enumerate(items):
        mark = "*" if i == idx else " "
        line = f"({mark}) {val}: {desc}"
        if err.isatty() and i == idx:
            err.write(f"\r\x1b[K\x1b[1m{line}\x1b[0m\n")
        else:
            err.write(f"\r\x1b[K{line}\n")
    err.flush()

err.write(f"{title}\n")
render(first=True)

if not (sys.stdin.isatty() and err.isatty()):
    fd0 = sys.stdin.fileno()
    raw_line = bytearray()
    while True:
        b = os.read(fd0, 1)
        if not b or b == b"\n":
            break
        raw_line.extend(b)
    line = raw_line.decode("utf-8", errors="ignore").strip()
    if line.isdigit():
        n = int(line) - 1
        if 0 <= n < len(items):
            idx = n
    elif line:
        for i, (val, _) in enumerate(items):
            if val == line:
                idx = i
                break
    sys.stdout.write(items[idx][0])
    sys.exit(0)

fd = sys.stdin.fileno()
old_attrs = termios.tcgetattr(fd)
try:
    tty.setcbreak(fd)
    err.write("\x1b[?25l")
    err.flush()
    while True:
        ch = os.read(fd, 1)
        if not ch or ch in (b"\r", b"\n"):
            break
        if ch == b"\x03":
            raise KeyboardInterrupt
        if ch in (b"k", b"K"):
            idx = (idx - 1) % len(items)
            render()
        elif ch in (b"j", b"J"):
            idx = (idx + 1) % len(items)
            render()
        elif ch == b"\x1b":
            seq = b""
            for _ in range(2):
                r, _, _ = select.select([fd], [], [], 0.05)
                if not r:
                    break
                seq += os.read(fd, 1)
            if seq in (b"[A", b"OA"):
                idx = (idx - 1) % len(items)
                render()
            elif seq in (b"[B", b"OB"):
                idx = (idx + 1) % len(items)
                render()
        elif b"1" <= ch <= b"9":
            n = ch[0] - ord("1")
            if 0 <= n < len(items):
                idx = n
                render()
except KeyboardInterrupt:
    sys.exit(130)
finally:
    termios.tcsetattr(fd, termios.TCSADRAIN, old_attrs)
    err.write("\x1b[?25h")
    err.flush()

sys.stdout.write(items[idx][0])
PY
  __selected="$(python3 -c "$__py_script" "$__title" "$__default_idx" "$@")"
  printf -v "$__var" '%s' "$__selected"
}

prompt_checkbox() {
  local __var="$1"
  local __title="$2"
  shift 2
  local __py_script __selected
  IFS= read -r -d '' __py_script <<'PY' || true
import os, select, sys, termios, tty

title = sys.argv[1]
items = []
checked = []
for raw in sys.argv[2:]:
    parts = raw.split("|", 2)
    val = parts[0]
    desc = parts[1] if len(parts) > 1 else ""
    init = parts[2] == "1" if len(parts) > 2 else False
    items.append((val, desc))
    checked.append(init)

idx = 0
err = sys.stderr

def render(first=False):
    if not first:
        err.write(f"\x1b[{len(items)}A")
    for i, (val, desc) in enumerate(items):
        mark = "x" if checked[i] else " "
        pointer = ">" if (err.isatty() and i == idx) else " "
        line = f"{pointer} [{mark}] {val}: {desc}"
        if err.isatty() and i == idx:
            err.write(f"\r\x1b[K\x1b[1m{line}\x1b[0m\n")
        else:
            err.write(f"\r\x1b[K{line}\n")
    err.flush()

err.write(f"{title}\n")
render(first=True)

if not (sys.stdin.isatty() and err.isatty()):
    fd0 = sys.stdin.fileno()
    raw_line = bytearray()
    while True:
        b = os.read(fd0, 1)
        if not b or b == b"\n":
            break
        raw_line.extend(b)
    line = raw_line.decode("utf-8", errors="ignore").strip()
    if line.lower() == "none":
        checked = [False] * len(items)
    elif line:
        checked = [False] * len(items)
        tokens = [t for t in line.replace(",", " ").split() if t]
        for tok in tokens:
            if tok.isdigit():
                n = int(tok) - 1
                if 0 <= n < len(items):
                    checked[n] = True
            else:
                for i, (val, _) in enumerate(items):
                    if val == tok:
                        checked[i] = True
    sys.stdout.write(" ".join(items[i][0] for i in range(len(items)) if checked[i]))
    sys.exit(0)

fd = sys.stdin.fileno()
old_attrs = termios.tcgetattr(fd)
try:
    tty.setcbreak(fd)
    err.write("\x1b[?25l")
    err.flush()
    while True:
        ch = os.read(fd, 1)
        if not ch or ch in (b"\r", b"\n"):
            break
        if ch == b"\x03":
            raise KeyboardInterrupt
        if ch == b" ":
            checked[idx] = not checked[idx]
            render()
        elif ch in (b"k", b"K"):
            idx = (idx - 1) % len(items)
            render()
        elif ch in (b"j", b"J"):
            idx = (idx + 1) % len(items)
            render()
        elif ch == b"\x1b":
            seq = b""
            for _ in range(2):
                r, _, _ = select.select([fd], [], [], 0.05)
                if not r:
                    break
                seq += os.read(fd, 1)
            if seq in (b"[A", b"OA"):
                idx = (idx - 1) % len(items)
                render()
            elif seq in (b"[B", b"OB"):
                idx = (idx + 1) % len(items)
                render()
        elif b"1" <= ch <= b"9":
            n = ch[0] - ord("1")
            if 0 <= n < len(items):
                idx = n
                checked[n] = not checked[n]
                render()
except KeyboardInterrupt:
    sys.exit(130)
finally:
    termios.tcsetattr(fd, termios.TCSADRAIN, old_attrs)
    err.write("\x1b[?25h")
    err.flush()

sys.stdout.write(" ".join(items[i][0] for i in range(len(items)) if checked[i]))
PY
  __selected="$(python3 -c "$__py_script" "$__title" "$@")"
  printf -v "$__var" '%s' "$__selected"
}

merge_json_mcp_server() {
  local target_file="$1"
  local root_key="$2"
  local server_json="$3"
  TARGET_FILE="$target_file" ROOT_KEY="$root_key" SERVER_JSON="$server_json" python3 - <<'PY'
import json, os, pathlib, sys

path = pathlib.Path(os.environ["TARGET_FILE"])
root_key = os.environ["ROOT_KEY"]
server_cfg = json.loads(os.environ["SERVER_JSON"])

data = {}
if path.exists():
    raw = path.read_text(encoding="utf-8").strip()
    if raw:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            sys.stderr.write(f"WARNING: skipping {path}: invalid JSON ({exc})\n")
            sys.exit(1)
        if not isinstance(data, dict):
            sys.stderr.write(f"WARNING: skipping {path}: expected top-level JSON object\n")
            sys.exit(1)

section = data.get(root_key)
if section is None:
    section = {}
elif not isinstance(section, dict):
    sys.stderr.write(f"WARNING: skipping {path}: '{root_key}' is not a JSON object\n")
    sys.exit(1)

section["ao"] = server_cfg
data[root_key] = section
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
PY
}

configure_local_harness() {
  local harness="$1"
  local cfg_home="${XDG_CONFIG_HOME:-${HOME}/.config}"
  case "$harness" in
    pi)
      local pi_ext_dir="${HOME}/.pi/agent/extensions"
      local pi_ext="${pi_ext_dir}/ao-mode.ts"
      local old_pi_ext="${pi_ext_dir}/ao-mcp.ts"
      local src_ext="${REPO_ROOT}/acp-broker/examples/pi/ao-mode.ts"
      mkdir -p "$pi_ext_dir"
      if [[ -f "$old_pi_ext" ]] && grep -q "managed by ao dev-setup" "$old_pi_ext"; then
        rm -f "$old_pi_ext"
      fi
      if [[ -f "$pi_ext" ]] && ! grep -q "managed by ao dev-setup" "$pi_ext"; then
        warn "Leaving existing custom Pi extension untouched: $pi_ext"
        return 0
      fi
      cp "$src_ext" "$pi_ext"
      log "Installed Pi AO mode/MCP extension at $pi_ext"
      ;;
    claude)
      if merge_json_mcp_server "${HOME}/.claude.json" "mcpServers" '{"command":"ao","args":["mcp-serve"]}'; then
        log "Configured Claude Code MCP server 'ao' in ${HOME}/.claude.json"
      fi
      ;;
    opencode)
      if merge_json_mcp_server "${cfg_home}/opencode/opencode.json" "mcp" '{"type":"local","command":["ao","mcp-serve"],"enabled":true}'; then
        log "Configured OpenCode MCP server 'ao' in ${cfg_home}/opencode/opencode.json"
      fi
      ;;
    agy)
      if merge_json_mcp_server "${HOME}/.gemini/config/mcp_config.json" "mcpServers" '{"command":"ao","args":["mcp-serve"]}'; then
        log "Configured Antigravity MCP server 'ao' in ${HOME}/.gemini/config/mcp_config.json"
      fi
      ;;
    codex)
      local codex_cfg="${HOME}/.codex/config.toml"
      mkdir -p "$(dirname "$codex_cfg")"
      if [[ -f "$codex_cfg" ]] && grep -q '^\[mcp_servers\.ao\]' "$codex_cfg"; then
        log "Codex MCP server 'ao' already configured in $codex_cfg"
      else
        cat >> "$codex_cfg" <<'EOF'

[mcp_servers.ao]
command = "ao"
args = ["mcp-serve"]
EOF
        log "Configured Codex MCP server 'ao' in $codex_cfg"
      fi
      ;;
    *)
      warn "Unknown harness '$harness'; skipping"
      ;;
  esac
}

write_ao_config_file() {
  local cfg_path="$1"
  local tenant="$2"
  local mode="$3"
  local creds_file="${4:-}"
  mkdir -p "$(dirname "$cfg_path")"
  {
    printf 'control_plane_url: %s\n' "$LOCAL_CONTROL_PLANE_URL"
    printf 'tenant: %s\n' "$tenant"
    if [[ -n "$creds_file" ]]; then
      printf 'credentials_file: %s\n' "$creds_file"
    fi
    printf 'forge_access: off\n'
    printf 'telemetry:\n'
    printf '  listen: 127.0.0.1:4318\n'
    printf '  execution_mode: %s\n' "$mode"
  } > "$cfg_path"
  log "Wrote $cfg_path"
}

_WIZARD_ORG_NAME=""
_WIZARD_SKIP_LOCAL_ONBOARD=0

wizard_configure_cli_and_providers() {
  local force="${1:-0}"
  _WIZARD_SKIP_LOCAL_ONBOARD=0
  if ! is_interactive; then
    return 0
  fi
  if [[ "$force" != "1" ]] && ! needs_first_run_wizard; then
    return 0
  fi

  local cfg_path
  cfg_path="$(ao_config_path)"
  printf '\n=== First-Run Local Dev Setup Wizard ===\n' >&2
  printf 'Configure local harnesses and ao CLI defaults (press Enter for defaults).\n\n' >&2

  # Step 1: Detect installed local harnesses and offer checkboxes (only pi pre-checked)
  local -a harness_items=()
  local h_name h_label h_flag
  for h_name in pi claude opencode codex agy; do
    command -v "$h_name" >/dev/null 2>&1 || continue
    case "$h_name" in
      pi)       h_label="Pi (~/.pi/agent/extensions/ao-mode.ts)" ;;
      claude)   h_label="Claude Code (~/.claude.json)" ;;
      opencode) h_label="OpenCode (~/.config/opencode/opencode.json)" ;;
      codex)    h_label="OpenAI Codex (~/.codex/config.toml)" ;;
      agy)      h_label="Antigravity (~/.gemini/config/mcp_config.json)" ;;
    esac
    h_flag="0"
    if [[ "$h_name" == "pi" ]]; then
      h_flag="1"
    fi
    harness_items+=("${h_name}|${h_label}|${h_flag}")
  done
  if (("${#harness_items[@]}" == 0)); then
    log "No supported local harnesses (pi, claude, opencode, codex, agy) detected on PATH; skipping harness configuration"
  else
    local selected_harnesses=""
    prompt_checkbox selected_harnesses "Select detected harnesses to configure (Space to toggle, Enter to confirm):" "${harness_items[@]}"
    if [[ -n "$selected_harnesses" ]]; then
      local h
      for h in $selected_harnesses; do
        configure_local_harness "$h"
      done
    fi
  fi

  # Step 2: Onboard company/organization + first admin user + default harness mode
  local user_file
  user_file="$(dev_user_state_file)"
  local tenant="" existing_url="" write_cfg=0 cfg_action=""
  existing_url="$(configured_ao_url "$cfg_path")"
  if [[ -f "$cfg_path" && -n "$existing_url" ]] && ! is_local_dev_url "$existing_url"; then
    printf '\n' >&2
    if [[ -z "${AO_CONFIG:-}" ]]; then
      prompt_radio cfg_action "Existing ${cfg_path} points to ${existing_url} (not local kind ${LOCAL_CONTROL_PLANE_URL}):" 0 \
        "dual|keep ${cfg_path} untouched; write separate $(dev_ao_config_path) + $(dev_ao_credentials_path)" \
        "overwrite|overwrite ${cfg_path} to point to ${LOCAL_CONTROL_PLANE_URL}" \
        "keep|leave ${cfg_path} unchanged and skip local ao CLI onboarding"
    else
      prompt_radio cfg_action "Existing ${cfg_path} points to ${existing_url} (not local kind ${LOCAL_CONTROL_PLANE_URL}):" 0 \
        "overwrite|overwrite ${cfg_path} to point to ${LOCAL_CONTROL_PLANE_URL}" \
        "keep|leave ${cfg_path} unchanged and skip local ao CLI onboarding"
    fi
    case "$cfg_action" in
      dual)
        cfg_path="$(dev_ao_config_path)"
        export AO_CONFIG="$cfg_path"
        write_cfg=1
        ;;
      overwrite)
        write_cfg=1
        ;;
      *)
        _WIZARD_SKIP_LOCAL_ONBOARD=1
        write_cfg=0
        ;;
    esac
  elif [[ "$force" == "1" || ! -f "$cfg_path" ]]; then
    write_cfg=1
  fi

  if ((write_cfg == 1)); then
    printf '\n' >&2
    local org_default org_input mode creds_file
    org_default="$(default_org_name)"
    prompt_default org_input "Your company/organization" "$org_default"
    _WIZARD_ORG_NAME="$org_input"
    tenant="$(sanitize_tenant_slug "$org_input")"
    prompt_radio mode "Select default harness mode:" 0 \
      "ao|sandboxed through AO using only AO's configured models/providers (subagents also sandboxed via AO MCP)" \
      "direct|run locally against your own providers/tools; forward OTLP telemetry only"
    creds_file="$(derived_dev_credentials_path "$cfg_path")"
    write_ao_config_file "$cfg_path" "$tenant" "$mode" "$creds_file"
  else
    tenant="$(configured_ao_tenant "$cfg_path")"
    tenant="${tenant:-$(default_org_name)}"
    log "Keeping existing $cfg_path"
  fi

  # Step 3: Onboard first admin user belonging to the organization (hashed locally with bcrypt)
  if [[ "$force" == "1" || ! -f "$user_file" ]]; then
    printf '\n--- First Admin User (%s) ---\n' "$tenant" >&2
    local email_def user_def user_email user_name pw1 pw2 pw_hash
    email_def="$(default_user_email "$tenant")"
    prompt_default user_email "Email" "$email_def"
    user_def="$(default_user_name "$user_email")"
    prompt_default user_name "Username" "$user_def"
    while true; do
      pw1=""
      pw2=""
      prompt_password_hidden pw1 "Password"
      if [[ -z "$pw1" ]]; then
        warn "Password cannot be empty"
        continue
      fi
      prompt_password_hidden pw2 "Confirm password"
      if [[ "$pw1" != "$pw2" ]]; then
        warn "Passwords do not match; please try again"
        continue
      fi
      break
    done
    log "Hashing password with bcrypt (plaintext is never stored)"
    pw_hash="$(printf '%s\n' "$pw1" | hash_dex_password)"
    unset pw1 pw2
    mkdir -p "$(dirname "$user_file")"
    local tmp_u
    tmp_u="$(mktemp)"
    chmod 600 "$tmp_u"
    USER_EMAIL="$user_email" USER_NAME="$user_name" USER_HASH="$pw_hash" ORG_TID="$tenant" ORG_NAME="${_WIZARD_ORG_NAME:-$tenant}" python3 - <<'PY' > "$tmp_u"
import json, os
doc = {
    "user_id": "00000000-0000-0000-0000-000000000101",
    "email": os.environ["USER_EMAIL"].strip(),
    "username": os.environ["USER_NAME"].strip(),
    "hash": os.environ["USER_HASH"].strip(),
    "tenant_id": os.environ["ORG_TID"].strip(),
    "org_name": os.environ["ORG_NAME"].strip(),
}
print(json.dumps(doc, indent=2))
PY
    mv "$tmp_u" "$user_file"
    chmod 600 "$user_file"
    log "Saved local Dex user profile for ${user_email} in $user_file (bcrypt hash only)"
  else
    log "Keeping existing local Dex user profile ($user_file)"
  fi
}

wizard_complete_onboarding() {
  local force="${1:-0}"
  if ! is_interactive; then
    return 0
  fi
  if ((_WIZARD_SKIP_LOCAL_ONBOARD == 1)); then
    log "Skipping local ao onboarding (existing config left unchanged). For dual-config local dev, run: AO_CONFIG=$(dev_ao_config_path) make dev-setup"
    return 0
  fi
  local marker
  marker="$(dev_onboard_marker)"
  if [[ "$force" != "1" && -f "$marker" ]]; then
    return 0
  fi

  local ao_bin="$REPO_ROOT/control-plane/bin/ao"
  if [[ ! -x "$ao_bin" ]]; then
    return 0
  fi

  local cfg_path cfg_url
  cfg_path="$(ao_config_path)"
  cfg_url="$(configured_ao_url "$cfg_path")"
  if [[ -f "$cfg_path" && -n "$cfg_url" ]] && ! is_local_dev_url "$cfg_url"; then
    warn "Refusing to run local onboarding against non-local control_plane_url '${cfg_url}' in ${cfg_path}; run 'make dev-setup' or 'AO_CONFIG=$(dev_ao_config_path) make dev-setup'"
    return 0
  fi
  if [[ -n "${AO_URL:-}" ]] && ! is_local_dev_url "$AO_URL"; then
    warn "Ignoring shell AO_URL='${AO_URL}' during local onboarding (targeting ${LOCAL_CONTROL_PLANE_URL})"
  fi

  local onboarding_ok=1
  printf '\n=== Completing Local Onboarding ===\n' >&2
  if ao_is_logged_in_local "$ao_bin" "$cfg_path"; then
    log "Already signed in to local ao-control (${LOCAL_CONTROL_PLANE_URL})"
  else
    local active_org onboarded_email
    active_org="$(configured_ao_tenant "$cfg_path")"
    onboarded_email="$(read_dev_user_field email)"
    if [[ -n "$onboarded_email" ]]; then
      printf 'Sign in to %s as %s with the password you just set.\n' "${active_org:-local}" "$onboarded_email" >&2
    fi
    local do_login
    prompt_default do_login "Sign in with 'ao login' now? (Y/n)" "Y"
    if [[ ! "$do_login" =~ ^[Nn] ]]; then
      if ! ao_run_local "$ao_bin" "$cfg_path" login; then
        warn "'ao login' did not complete; you can sign in anytime with 'ao login'"
        onboarding_ok=0
      fi
    else
      onboarding_ok=0
    fi
  fi

  if ao_is_logged_in_local "$ao_bin" "$cfg_path"; then
    log "Configuring LLM/ACP providers via 'ao provider setup' (live catalog from ao-control)"
    if ! ao_run_local "$ao_bin" "$cfg_path" provider setup; then
      warn "'ao provider setup' did not complete; re-run anytime with 'ao provider setup'"
      onboarding_ok=0
    fi
    log "Running 'ao doctor'"
    if ! ao_run_local "$ao_bin" "$cfg_path" doctor; then
      warn "'ao doctor' reported failures; re-run anytime with 'ao doctor'"
      onboarding_ok=0
    fi
    log "Available AO models ('ao session models')"
    ao_run_local "$ao_bin" "$cfg_path" session models || true
  else
    onboarding_ok=0
  fi

  if ((onboarding_ok == 1)); then
    mkdir -p "$(dirname "$marker")"
    : > "$marker"
    log "First-run onboarding complete. Subsequent 'make dev-up' runs will start the stack directly (re-run setup anytime with 'make dev-setup' or 'ao provider setup')."
    if [[ "$cfg_path" != "$(default_ao_config_path)" ]]; then
      log "Dual-config active — target local kind in your shell with: export AO_CONFIG=\"${cfg_path}\""
    fi
  else
    warn "Local onboarding did not complete cleanly; re-run 'make dev-setup' (or next 'make dev-up' will retry)."
  fi
}

dockerfile_for_image() {
  case "$1" in
    ao-control|ao-acp|worker-daemon|ao-sandbox|org-context)
      printf '%s/control-plane/images/%s.Dockerfile' "$REPO_ROOT" "$1"
      ;;
    fake-llm|fake-git)
      printf '%s/deploy/kind/fixtures/%s/Dockerfile' "$REPO_ROOT" "$1"
      ;;
    *)
      die "unknown image component: $1"
      ;;
  esac
}

context_for_image() {
  case "$1" in
    ao-control|ao-acp|worker-daemon|ao-sandbox|org-context)
      printf '%s' "$REPO_ROOT"
      ;;
    fake-llm|fake-git)
      printf '%s/deploy/kind/fixtures/%s' "$REPO_ROOT" "$1"
      ;;
    *)
      die "unknown image component: $1"
      ;;
  esac
}

build_image() {
  local name="$1"
  local ref="localhost/ao-dev/${name}:dev"
  local df ctx
  df="$(dockerfile_for_image "$name")"
  ctx="$(context_for_image "$name")"

  if [[ ! -f "$df" ]]; then
    die "Dockerfile not found for '$name': $df"
  fi

  log "Building $ref ($CONTAINER_ENGINE)"
  if [[ "$CONTAINER_ENGINE" == "docker" ]]; then
    if [[ -n "${DOCKER_BUILDX_CACHE_DIR:-}" ]]; then
      local -a cache_args=()
      local src_dir="${DOCKER_BUILDX_CACHE_DIR}/${name}"
      local dst_dir="${DOCKER_BUILDX_CACHE_DIR}-new/${name}"
      mkdir -p "$dst_dir"
      if [[ -f "${src_dir}/index.json" ]]; then
        cache_args+=(--cache-from "type=local,src=${src_dir}")
      fi
      cache_args+=(--cache-to "type=local,dest=${dst_dir},mode=max")
      docker buildx build --load "${cache_args[@]}" --build-arg REVISION=dev -f "$df" -t "$ref" "$ctx"
    elif [[ -n "${DOCKER_BUILDX_CACHE_FLAGS:-}" ]]; then
      local -a cache_flags=()
      read -r -a cache_flags <<< "${DOCKER_BUILDX_CACHE_FLAGS}"
      docker buildx build --load "${cache_flags[@]}" --build-arg REVISION=dev -f "$df" -t "$ref" "$ctx"
    else
      DOCKER_BUILDKIT=1 docker build --build-arg REVISION=dev -f "$df" -t "$ref" "$ctx"
    fi
  else
    podman build --layers=true --build-arg REVISION=dev -f "$df" -t "$ref" "$ctx"
  fi
}

prepull_base_images() {
  local jobs="$1"
  shift
  local -a imgs=("$@")
  local base_refs ref
  base_refs="$({
    local img df
    for img in "${imgs[@]}"; do
      df="$(dockerfile_for_image "$img")"
      [[ -f "$df" ]] || continue
      awk '
        { sub(/\r$/, "") }
        toupper($1) == "FROM" {
          ref = ""
          for (i = 2; i <= NF; i++) { if ($i !~ /^--/) { ref = $i; break } }
          if (ref != "" && !(tolower(ref) in stages) && ref ~ /@sha256:/) print ref
          for (i = 2; i < NF; i++) { if (toupper($i) == "AS") stages[tolower($(i+1))] = 1 }
        }' "$df"
    done
  } | sort -u)"

  local -a pull_pids=()
  while IFS= read -r ref; do
    [[ -n "$ref" ]] || continue
    local has_img=0
    if [[ "$CONTAINER_ENGINE" == "podman" ]]; then
      podman image exists "$ref" && has_img=1 || true
    else
      docker image inspect "$ref" >/dev/null 2>&1 && has_img=1 || true
    fi
    if ((has_img == 0)); then
      log "Pulling base image $ref"
      "$CONTAINER_ENGINE" pull -q "$ref" >/dev/null &
      pull_pids+=($!)
      if (("${#pull_pids[@]}" >= jobs)); then
        wait "${pull_pids[0]}"
        pull_pids=("${pull_pids[@]:1}")
      fi
    fi
  done <<< "$base_refs"
  local pid
  for pid in "${pull_pids[@]}"; do
    wait "$pid"
  done
}

load_image() {
  local name="$1"
  local ref="localhost/ao-dev/${name}:dev"
  local node="${CLUSTER_NAME}-control-plane"

  if [[ "$FORCE_LOAD" != "1" ]]; then
    local local_id node_id
    local_id="$("$CONTAINER_ENGINE" image inspect --format '{{.Id}}' "$ref" 2>/dev/null | tr -d '[:space:]' || true)"
    local_id="${local_id#sha256:}"
    if [[ -n "$local_id" ]]; then
      node_id="$("$CONTAINER_ENGINE" exec "$node" crictl inspecti -o go-template --template '{{.status.id}}' "$ref" 2>/dev/null | tr -d '[:space:]' || true)"
      node_id="${node_id#sha256:}"
      if [[ "$local_id" == "$node_id" ]]; then
        log "Image $ref already up to date in kind node $node (${local_id:0:12}); skipping load"
        return 0
      fi
    fi
  fi

  log "Loading $ref into kind node $node"

  if "$CONTAINER_ENGINE" save "$ref" \
      | "$CONTAINER_ENGINE" exec -i "$node" ctr --namespace=k8s.io images import - >/dev/null; then
    return 0
  fi

  warn "Direct streaming import failed for $ref; falling back to immediate-cleanup archive load"
  local cache_dir="${HOME}/.cache/ao-dev-kind"
  mkdir -p "$cache_dir"
  local tar_path="${cache_dir}/${name}-$$.tar"
  trap 'rm -f "$tar_path"' RETURN
  "$CONTAINER_ENGINE" save -o "$tar_path" "$ref"
  kind load image-archive --name "$CLUSTER_NAME" "$tar_path"
  rm -f "$tar_path"
  trap - RETURN
}

build_and_load_all() {
  if [[ "$SKIP_BUILD" == "1" ]]; then
    log "SKIP_BUILD=1: skipping local image builds"
    return 0
  fi

  local -a imgs=("${CORE_IMAGES[@]}")
  if [[ "$AO_DEV_E2E_FIXTURES" == "1" ]]; then
    local img df
    for img in "${FIXTURE_IMAGES[@]}"; do
      df="$(dockerfile_for_image "$img")"
      if [[ -f "$df" ]]; then
        imgs+=("$img")
      else
        warn "Fixture Dockerfile $df not yet present; skipping build for $img"
      fi
    done
  fi

  local jobs="$IMAGE_JOBS"
  if ! [[ "$jobs" =~ ^[0-9]+$ ]] || ((jobs < 1)); then
    jobs=1
  fi

  if ((jobs > 1 && ${#imgs[@]} > 1)); then
    prepull_base_images "$jobs" "${imgs[@]}"
    local log_dir
    log_dir="$(mktemp -d)"
    declare -A pid_by_img=()
    local -a active_pids=()
    for img in "${imgs[@]}"; do
      log "Queueing build for localhost/ao-dev/${img}:dev ($CONTAINER_ENGINE, IMAGE_JOBS=$jobs)"
      build_image "$img" > "${log_dir}/${img}.log" 2>&1 &
      local pid=$!
      pid_by_img["$img"]="$pid"
      active_pids+=("$pid")
      if (("${#active_pids[@]}" >= jobs)); then
        wait "${active_pids[0]}" || true
        active_pids=("${active_pids[@]:1}")
      fi
    done

    local failed=0
    for img in "${imgs[@]}"; do
      local rc=0
      wait "${pid_by_img[$img]}" || rc=$?
      if ((rc != 0)); then
        failed=1
        printf 'ERROR: build failed for localhost/ao-dev/%s:dev (exit %d):\n' "$img" "$rc" >&2
        cat "${log_dir}/${img}.log" >&2
      else
        log "Built localhost/ao-dev/${img}:dev"
      fi
    done
    rm -rf "$log_dir"
    if ((failed != 0)); then
      return 1
    fi
    for img in "${imgs[@]}"; do
      load_image "$img"
    done
  else
    for img in "${imgs[@]}"; do
      build_image "$img"
      load_image "$img"
    done
  fi
}

find_system_ca_bundle() {
  local candidate
  for candidate in \
    /etc/ssl/certs/ca-certificates.crt \
    /etc/pki/tls/certs/ca-bundle.crt \
    /etc/ssl/cert.pem; do
    if [[ -r "$candidate" ]]; then
      printf '%s' "$candidate"
      return 0
    fi
  done
  return 1
}

ensure_dev_ca() {
  if kube -n ao-dev get secret dev-ca >/dev/null 2>&1 \
    && kube -n ao-dev get secret dev-tls-fixtures >/dev/null 2>&1 \
    && kube -n ao-dev get configmap dev-ca-bundle >/dev/null 2>&1 \
    && kube -n agent-sandboxes get configmap dev-ca-bundle >/dev/null 2>&1; then
    log "Reusing existing disposable local dev CA and fixture TLS certs"
    return 0
  fi

  log "Generating disposable local dev CA (PKCS#8) and fixture SAN certificates"
  local workdir
  workdir="$(mktemp -d)"
  chmod 700 "$workdir"
  trap 'rm -rf "$workdir"' RETURN

  # EC P-256 PKCS#8 private key (required by nono's ring/rcgen --proxy-ca-key)
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 \
    -out "$workdir/ca.key" 2>/dev/null
  openssl req -x509 -new -nodes -key "$workdir/ca.key" -sha256 -days 365 \
    -subj "/CN=ao-dev-local-ca" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -out "$workdir/ca.crt" 2>/dev/null

  generate_leaf_cert() {
    local svc="$1"
    local sans="$2"
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 \
      -out "$workdir/${svc}.key" 2>/dev/null
    openssl req -new -key "$workdir/${svc}.key" \
      -subj "/CN=${svc}.ao-dev.svc" \
      -out "$workdir/${svc}.csr" 2>/dev/null
    cat > "$workdir/${svc}.ext" <<EOF
subjectAltName=${sans}
extendedKeyUsage=serverAuth
keyUsage=critical,digitalSignature,keyEncipherment
EOF
    openssl x509 -req -in "$workdir/${svc}.csr" \
      -CA "$workdir/ca.crt" -CAkey "$workdir/ca.key" -CAcreateserial \
      -out "$workdir/${svc}.crt" -days 365 -sha256 \
      -extfile "$workdir/${svc}.ext" 2>/dev/null
  }

  generate_leaf_cert "fake-llm" \
    "DNS:fake-llm,DNS:fake-llm.ao-dev.svc,DNS:fake-llm.ao-dev.svc.cluster.local,DNS:fake-llm.localhost,DNS:localhost,IP:127.0.0.1"
  generate_leaf_cert "fake-git" \
    "DNS:fake-git,DNS:fake-git.ao-dev.svc,DNS:fake-git.ao-dev.svc.cluster.local,DNS:fake-git.localhost,DNS:localhost,IP:127.0.0.1"

  local sys_ca=""
  if sys_ca="$(find_system_ca_bundle)"; then
    cat "$sys_ca" > "$workdir/ca-bundle.crt"
    printf '\n' >> "$workdir/ca-bundle.crt"
  else
    : > "$workdir/ca-bundle.crt"
  fi
  cat "$workdir/ca.crt" >> "$workdir/ca-bundle.crt"

  kube -n ao-dev create secret generic dev-ca \
    --from-file=ca.crt="$workdir/ca.crt" \
    --from-file=ca.key="$workdir/ca.key" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null

  kube -n ao-dev create secret generic dev-tls-fixtures \
    --from-file=fake-llm.crt="$workdir/fake-llm.crt" \
    --from-file=fake-llm.key="$workdir/fake-llm.key" \
    --from-file=fake-git.crt="$workdir/fake-git.crt" \
    --from-file=fake-git.key="$workdir/fake-git.key" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null

  local ns
  for ns in ao-dev agent-sandboxes; do
    kube -n "$ns" create configmap dev-ca-bundle \
      --from-file=ca.crt="$workdir/ca.crt" \
      --from-file=ca-bundle.crt="$workdir/ca-bundle.crt" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null
  done

  rm -rf "$workdir"
  trap - RETURN
}

ensure_ao_secrets() {
  if kube -n ao-dev get secret ao-dev-secrets >/dev/null 2>&1; then
    local existing_db_url existing_org_db_url
    existing_db_url="$(read_secret_key ao-dev ao-dev-secrets database-url 2>/dev/null || true)"
    existing_org_db_url="$(read_secret_key ao-dev ao-dev-secrets org-context-database-url 2>/dev/null || true)"
    if [[ "$existing_db_url" == postgres://ao:* || "$existing_db_url" == postgresql://ao:* \
      || "$existing_org_db_url" == postgres://ao:* || "$existing_org_db_url" == postgresql://ao:* ]]; then
      die "existing ao-dev-secrets still uses superuser 'ao' DB URLs; run 'make dev-destroy && make dev-up' to recreate with least-privilege NOBYPASSRLS roles (ao_app / orgctx_app)"
    fi

    local patch_args=()
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.openbao-token}' 2>/dev/null | grep -q .; then
      local ob_b64
      ob_b64="$(openssl rand -hex 24 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"openbao-token\":\"${ob_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.github-app-key}' 2>/dev/null | grep -q .; then
      local gh_b64
      gh_b64="$(openssl genrsa 2048 2>/dev/null | base64 -w0)"
      patch_args+=("\"github-app-key\":\"${gh_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.ao-app-password}' 2>/dev/null | grep -q .; then
      local ao_pw_b64
      ao_pw_b64="$(openssl rand -hex 24 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"ao-app-password\":\"${ao_pw_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.orgctx-app-password}' 2>/dev/null | grep -q .; then
      local org_pw_b64
      org_pw_b64="$(openssl rand -hex 24 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"orgctx-app-password\":\"${org_pw_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.dex-app-password}' 2>/dev/null | grep -q .; then
      local dex_pw_b64
      dex_pw_b64="$(openssl rand -hex 24 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"dex-app-password\":\"${dex_pw_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.worker-token}' 2>/dev/null | grep -q .; then
      local wtok_b64
      wtok_b64="$(openssl rand -hex 32 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"worker-token\":\"${wtok_b64}\"")
    fi
    if ! kube -n ao-dev get secret ao-dev-secrets -o jsonpath='{.data.worker-operator-token}' 2>/dev/null | grep -q .; then
      local wop_b64
      wop_b64="$(openssl rand -hex 32 | tr -d '\n' | base64 -w0)"
      patch_args+=("\"worker-operator-token\":\"${wop_b64}\"")
    fi
    if [[ ${#patch_args[@]} -gt 0 ]]; then
      log "Patching existing ao-dev-secrets with new keys"
      local joined
      joined="$(IFS=,; echo "${patch_args[*]}")"
      kube -n ao-dev patch secret ao-dev-secrets --type=merge -p "{\"data\":{${joined}}}" >/dev/null
    else
      log "Reusing existing ao-dev-secrets"
    fi
    return 0
  fi

  log "Generating disposable dev secrets (ao-dev-secrets)"

  local pg_pass ao_app_pass orgctx_app_pass dex_app_pass control_tok worker_tok worker_op_tok session_sec nono_pass intake_tok openbao_tok github_app_pem
  pg_pass="$(openssl rand -hex 24)"
  ao_app_pass="$(openssl rand -hex 24)"
  orgctx_app_pass="$(openssl rand -hex 24)"
  dex_app_pass="$(openssl rand -hex 24)"
  control_tok="$(openssl rand -hex 32)"
  worker_tok="$(openssl rand -hex 32)"
  worker_op_tok="$(openssl rand -hex 32)"
  session_sec="$(openssl rand -hex 32)"
  nono_pass="$(openssl rand -hex 32)"
  intake_tok="$(openssl rand -hex 32)"
  openbao_tok="$(openssl rand -hex 24)"
  github_app_pem="$(openssl genrsa 2048 2>/dev/null)"

  kube -n ao-dev create secret generic ao-dev-secrets \
    --from-literal=postgres-password="$pg_pass" \
    --from-literal=ao-app-password="$ao_app_pass" \
    --from-literal=orgctx-app-password="$orgctx_app_pass" \
    --from-literal=dex-app-password="$dex_app_pass" \
    --from-literal=database-url="postgres://ao_app:${ao_app_pass}@postgres.ao-dev.svc:5432/ao_control?sslmode=disable" \
    --from-literal=org-context-database-url="postgresql://orgctx_app:${orgctx_app_pass}@postgres.ao-dev.svc:5432/org_context?sslmode=disable" \
    --from-literal=control-token="$control_tok" \
    --from-literal=worker-token="$worker_tok" \
    --from-literal=worker-operator-token="$worker_op_tok" \
    --from-literal=session-secret="$session_sec" \
    --from-literal=oidc-client-secret="ao-workbench-dev-secret" \
    --from-literal=nono-pass="$nono_pass" \
    --from-literal=event-intake-token="$intake_tok" \
    --from-literal=fake-llm-api-key="ao-dev-fake-llm-key" \
    --from-literal=forge-token="ao-dev-fake-git-token" \
    --from-literal=openbao-token="$openbao_tok" \
    --from-literal=github-app-key="$github_app_pem" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null
}

read_secret_key() {
  local ns="$1"
  local name="$2"
  local key="$3"
  kube -n "$ns" get secret "$name" -o "jsonpath={.data.${key}}" | base64 -d
}

ensure_hatchet_keysets() {
  if kube -n ao-dev get secret hatchet-secrets >/dev/null 2>&1; then
    log "Reusing existing Hatchet Tink keysets (hatchet-secrets)"
    return 0
  fi

  log "[1/5] Hatchet bootstrap: generating Tink keysets"
  local keys_dir
  keys_dir="$(mktemp -d)"
  chmod 700 "$keys_dir"
  trap 'rm -rf "$keys_dir"' RETURN

  local run_args=(run --rm --network=none)
  if [[ "$CONTAINER_ENGINE" == "podman" ]]; then
    run_args+=(--security-opt label=disable --user 0:0)
  else
    run_args+=(--user "$(id -u):$(id -g)")
  fi

  "$CONTAINER_ENGINE" "${run_args[@]}" \
    -v "${keys_dir}:/keys" \
    "$HATCHET_ADMIN_IMAGE" \
    /hatchet/hatchet-admin keyset create-local-keys --key-dir /keys >/dev/null

  local master_key priv_key pub_key
  master_key="$(tr -d ' \t\r\n' < "$keys_dir/master.key")"
  priv_key="$(tr -d ' \t\r\n' < "$keys_dir/private_ec256.key")"
  pub_key="$(tr -d ' \t\r\n' < "$keys_dir/public_ec256.key")"

  if [[ -z "$master_key" || -z "$priv_key" || -z "$pub_key" ]]; then
    die "hatchet-admin keyset create-local-keys produced an empty keyset"
  fi

  local pg_pass cookie1 cookie2 admin_tok
  pg_pass="$(read_secret_key ao-dev ao-dev-secrets postgres-password)"
  cookie1="$(openssl rand -hex 16)"
  cookie2="$(openssl rand -hex 16)"
  admin_tok="$(openssl rand -hex 32)"

  kube -n ao-dev create secret generic hatchet-secrets \
    --from-literal=DATABASE_URL="postgres://ao:${pg_pass}@postgres.ao-dev.svc:5432/hatchet?sslmode=disable" \
    --from-literal=SERVER_ENCRYPTION_MASTER_KEYSET="$master_key" \
    --from-literal=SERVER_ENCRYPTION_JWT_PRIVATE_KEYSET="$priv_key" \
    --from-literal=SERVER_ENCRYPTION_JWT_PUBLIC_KEYSET="$pub_key" \
    --from-literal=SERVER_AUTH_COOKIE_SECRETS="${cookie1} ${cookie2}" \
    --from-literal=SERVER_INTERNAL_ADMIN_TOKEN="$admin_tok" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null

  rm -rf "$keys_dir"
  trap - RETURN
}

ensure_hatchet_seed_and_token() {
  if kube -n ao-dev get secret hatchet-client-secret >/dev/null 2>&1 \
    && kube -n agent-sandboxes get secret hatchet-client-secret >/dev/null 2>&1; then
    local patch_args=()
    if ! kube -n agent-sandboxes get secret hatchet-client-secret -o jsonpath='{.data.worker-token}' 2>/dev/null | grep -q .; then
      local wtok_b64
      wtok_b64="$(read_secret_key ao-dev ao-dev-secrets worker-token | base64 -w0)"
      patch_args+=("\"worker-token\":\"${wtok_b64}\"")
    fi
    if ! kube -n agent-sandboxes get secret hatchet-client-secret -o jsonpath='{.data.worker-operator-token}' 2>/dev/null | grep -q .; then
      local wop_b64
      wop_b64="$(read_secret_key ao-dev ao-dev-secrets worker-operator-token | base64 -w0)"
      patch_args+=("\"worker-operator-token\":\"${wop_b64}\"")
    fi
    if [[ ${#patch_args[@]} -gt 0 ]]; then
      local joined
      joined="$(IFS=,; echo "${patch_args[*]}")"
      kube -n agent-sandboxes patch secret hatchet-client-secret --type=merge -p "{\"data\":{${joined}}}" >/dev/null
    fi
    log "Reusing existing Hatchet tenant token (hatchet-client-secret)"
    return 0
  fi

  log "[3/5] Hatchet bootstrap: running database migrations"
  kube -n ao-dev apply -f "$MANIFESTS_DIR/hatchet.yaml" >/dev/null
  kube -n ao-dev delete job hatchet-bootstrap --ignore-not-found >/dev/null

  cat <<EOF | kube apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata:
  name: hatchet-bootstrap
  namespace: ao-dev
spec:
  backoffLimit: 3
  ttlSecondsAfterFinished: 120
  template:
    spec:
      restartPolicy: OnFailure
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      initContainers:
        - name: migrate
          image: ${HATCHET_MIGRATE_IMAGE}
          imagePullPolicy: IfNotPresent
          env:
            - name: HOME
              value: /tmp
            - name: TMPDIR
              value: /tmp
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: hatchet-secrets
                  key: DATABASE_URL
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: tmp
              mountPath: /tmp
      containers:
        - name: bootstrap
          image: ${HATCHET_ADMIN_IMAGE}
          imagePullPolicy: IfNotPresent
          command:
            - /bin/sh
            - -ec
            - |
              /hatchet/hatchet-admin seed --config /hatchet/config >&2
              /hatchet/hatchet-admin token create --config /hatchet/config --tenant-id "${HATCHET_TENANT_ID}" --name dev-local --expiresIn 8760h
          envFrom:
            - configMapRef:
                name: hatchet-config
            - secretRef:
                name: hatchet-secrets
          env:
            - name: HOME
              value: /tmp
            - name: TMPDIR
              value: /tmp
            - name: ADMIN_EMAIL
              value: admin@example.local
            - name: ADMIN_PASSWORD
              value: Admin122!!
            - name: DEFAULT_TENANT_ID
              value: "${HATCHET_TENANT_ID}"
            - name: DEFAULT_TENANT_NAME
              value: "AO Local Dev"
            - name: DEFAULT_TENANT_SLUG
              value: "ao-local-dev"
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: hatchet-cfg
              mountPath: /hatchet/config
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: hatchet-cfg
          emptyDir: {}
        - name: tmp
          emptyDir: {}
EOF

  local mig_try mig_done=0
  for ((mig_try = 1; mig_try <= 90; mig_try++)); do
    if kube -n ao-dev get pods -l job-name=hatchet-bootstrap \
      -o jsonpath='{.items[0].status.initContainerStatuses[0].state.terminated.exitCode}' 2>/dev/null | grep -qx '0'; then
      mig_done=1
      break
    fi
    if kube -n ao-dev get job hatchet-bootstrap -o jsonpath='{.status.succeeded}' 2>/dev/null | grep -qx '1'; then
      mig_done=1
      break
    fi
    sleep 1
  done
  if ((mig_done == 1)); then
    log "[4/5] Hatchet bootstrap: seeding Hatchet tenant"
  fi

  kube -n ao-dev wait --for=condition=complete job/hatchet-bootstrap --timeout="$WAIT_TIMEOUT" >/dev/null

  log "[5/5] Hatchet bootstrap: minting and storing API token"
  local jwt worker_tok worker_op_tok
  jwt="$(kube -n ao-dev logs job/hatchet-bootstrap -c bootstrap | grep -E '^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$' | tail -n 1 | tr -d ' \t\r\n')"
  if [[ -z "$jwt" ]]; then
    die "failed to extract Hatchet JWT from job/hatchet-bootstrap logs"
  fi
  worker_tok="$(read_secret_key ao-dev ao-dev-secrets worker-token)"
  worker_op_tok="$(read_secret_key ao-dev ao-dev-secrets worker-operator-token)"

  kube -n ao-dev create secret generic hatchet-client-secret \
    --from-literal=hatchet-api-token="$jwt" \
    --from-literal=hatchet-tenant-id="$HATCHET_TENANT_ID" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null

  # Security invariant: NEVER copy master control-token into untrusted agent-sandboxes.
  # worker-daemon receives only least-privilege worker-token (mint/bundles/OTLP/ACP),
  # tenant-bound worker-operator-token, and a minted tenant-scoped steward-token.
  kube -n agent-sandboxes create secret generic hatchet-client-secret \
    --from-literal=hatchet-api-token="$jwt" \
    --from-literal=hatchet-tenant-id="$HATCHET_TENANT_ID" \
    --from-literal=worker-token="$worker_tok" \
    --from-literal=worker-operator-token="$worker_op_tok" \
    --from-literal=steward-token="$worker_op_tok" \
    --dry-run=client -o yaml | kube apply -f - >/dev/null

  kube -n ao-dev delete job hatchet-bootstrap --ignore-not-found >/dev/null
}

apply_dex_dev_user() {
  local include_e2e="${1:-0}"
  local user_file
  user_file="$(dev_user_state_file)"
  if [[ ! -f "$user_file" && "$include_e2e" != "1" ]]; then
    return 0
  fi

  local tmp_dex
  tmp_dex="$(mktemp)"
  chmod 600 "$tmp_dex"
  trap 'rm -rf "$tmp_dex"' RETURN

  USER_FILE="$user_file" INCLUDE_E2E="$include_e2e" python3 - <<'PY' > "$tmp_dex"
import json, os, pathlib

user_file = pathlib.Path(os.environ["USER_FILE"])
include_e2e = os.environ.get("INCLUDE_E2E", "0") == "1"

users = []
if user_file.exists():
    doc = json.loads(user_file.read_text(encoding="utf-8"))
    if doc.get("email") and doc.get("hash") and doc.get("user_id"):
        users.append({
            "email": doc["email"],
            "hash": doc["hash"],
            "username": doc.get("username") or doc["email"].split("@")[0],
            "userID": doc["user_id"],
            "groups": ["ao-operators", "ao-planners", "ao-approvers"],
        })

if include_e2e or not users:
    dev_hash = "$2a$10$aAf2bxLyBXKbdg1d/sgmGOapJkh4GCYrQWk4fdxu.63tnVQ7uE/RK"
    users.extend([
        {"email": "approver@example.local", "hash": dev_hash, "username": "approver", "userID": "00000000-0000-0000-0000-000000000001", "groups": ["ao-operators", "ao-planners", "ao-approvers"]},
        {"email": "planner@example.local", "hash": dev_hash, "username": "planner", "userID": "00000000-0000-0000-0000-000000000002", "groups": ["ao-operators", "ao-planners"]},
        {"email": "operator@example.local", "hash": dev_hash, "username": "operator", "userID": "00000000-0000-0000-0000-000000000003", "groups": ["ao-operators"]},
        {"email": "approver-b@example.local", "hash": dev_hash, "username": "approver-b", "userID": "00000000-0000-0000-0000-000000000011", "groups": ["ao-operators", "ao-planners", "ao-approvers"]},
        {"email": "operator-b@example.local", "hash": dev_hash, "username": "operator-b", "userID": "00000000-0000-0000-0000-000000000013", "groups": ["ao-operators"]},
    ])

def yaml_quote(s: str) -> str:
    return json.dumps(s)

lines = [
    "issuer: http://dex.localhost:5556/dex",
    "storage:",
    "  type: postgres",
    "  config:",
    "    host: postgres.ao-dev.svc",
    "    port: 5432",
    "    database: dex",
    "    user: dex_app",
    "    password: $DEX_POSTGRES_PASSWORD",
    "    ssl:",
    "      mode: disable",
    "expiry:",
    '  signingKeys: "720h"',
    '  idTokens: "168h"',
    "  refreshTokens:",
    '    reuseInterval: "3s"',
    '    validIfNotUsedFor: "720h"',
    '    absoluteLifetime: "2160h"',
    "web:",
    "  http: 0.0.0.0:5556",
    "telemetry:",
    "  http: 0.0.0.0:5558",
    "oauth2:",
    "  skipApprovalScreen: true",
    "enablePasswordDB: true",
    "staticClients:",
    "  - id: ao-workbench",
    '    name: "AO Workbench"',
    "    secret: ao-workbench-dev-secret",
    "    redirectURIs:",
    "      - http://ao.localhost:8793/api/auth/callback",
    "  - id: ao-cli",
    '    name: "AO CLI"',
    "    public: true",
    "    redirectURIs:",
    "      - /dex/device/callback",
    "staticPasswords:",
]
for u in users:
    lines.append(f"  - email: {yaml_quote(u['email'])}")
    lines.append(f"    hash: {yaml_quote(u['hash'])}")
    lines.append(f"    username: {yaml_quote(u['username'])}")
    lines.append(f"    userID: {yaml_quote(u['userID'])}")
    lines.append("    groups:")
    for g in u["groups"]:
        lines.append(f"      - {g}")
print("\n".join(lines))
PY

  local prev_dex_hash="${2:-}"
  if [[ -z "$prev_dex_hash" ]]; then
    prev_dex_hash="$(kube -n ao-dev get configmap dex-config -o jsonpath='{.data.config\.yaml}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  fi
  local cur_dex_hash new_dex_hash dex_ready
  cur_dex_hash="$(kube -n ao-dev get configmap dex-config -o jsonpath='{.data.config\.yaml}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  new_dex_hash="$(sha256sum "$tmp_dex" | awk '{print $1}')"
  dex_ready="$(kube -n ao-dev get deployment dex -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"

  if [[ "$cur_dex_hash" != "$new_dex_hash" ]]; then
    log "Ensuring PostgreSQL database 'dex' exists for persistent OIDC signing keys"
    kube -n ao-dev exec deploy/postgres -- \
      psql -U ao -d postgres -v ON_ERROR_STOP=1 -tAc "SELECT 1 FROM pg_database WHERE datname = 'dex'" | grep -q 1 \
      || kube -n ao-dev exec deploy/postgres -- psql -U ao -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE dex;" >/dev/null
    log "Configuring Dex OIDC identity provider"
    kube -n ao-dev create configmap dex-config \
      --from-file=config.yaml="$tmp_dex" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null
  fi
  rm -f "$tmp_dex"
  trap - RETURN

  if [[ "$prev_dex_hash" == "$new_dex_hash" && -n "$dex_ready" && "$dex_ready" != "0" ]]; then
    log "Dex OIDC config unchanged; skipping restart"
    return 0
  fi

  kube -n ao-dev rollout restart deployment/dex >/dev/null
  wait_rollout ao-dev deployment/dex
}

seed_dev_org_state() {
  local org_tid org_name user_file
  org_tid="$(configured_ao_tenant)"
  if [[ -z "$org_tid" ]]; then
    if is_interactive; then
      org_tid="$(default_org_name)"
    else
      org_tid="tenant-a"
    fi
  fi
  org_name="${_WIZARD_ORG_NAME:-$(read_dev_user_field org_name)}"
  org_name="${org_name:-$org_tid}"
  user_file="$(dev_user_state_file)"

  log "Seeding organization '${org_tid}' (user membership and worker token)"
  wait_rollout ao-dev deployment/ao-control

  # If PostgreSQL was wiped while ao-control remained running, restart ao-control
  # so its embedded SQL migrations create the schema before seeding.
  local has_tenants
  has_tenants="$(kube -n ao-dev exec deploy/postgres -- psql -tAc "SELECT to_regclass('public.tenants');" -U ao_app -d ao_control 2>/dev/null | tr -d '[:space:]' || true)"
  if [[ "$has_tenants" != "tenants" && "$has_tenants" != "public.tenants" ]]; then
    log "Schema not initialized in ao_control database; restarting ao-control to run migrations"
    kube -n ao-dev rollout restart deployment/ao-control >/dev/null
    wait_rollout ao-dev deployment/ao-control
  fi

  local seed_sql
  seed_sql="$(ORG_TID="$org_tid" ORG_NAME="$org_name" USER_FILE="$user_file" ENV_LOCAL_PATH="$ENV_LOCAL" python3 - <<'PY'
import base64, json, os, pathlib, re

def dex_sub(user_id: str, conn_id: str = "local") -> str:
    # Dex IDTokenSubject protobuf: field 1 = user_id (string), field 2 = conn_id (string)
    u = user_id.encode("utf-8")
    c = conn_id.encode("utf-8")
    wire = bytes([0x0a, len(u)]) + u + bytes([0x12, len(c)]) + c
    return base64.b64encode(wire).decode("ascii")

tid = os.environ.get("ORG_TID", "").strip().lower()
if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", tid):
    tid = "local"
name = (os.environ.get("ORG_NAME", "").strip() or tid).replace("'", "''")
issuer = "http://dex.localhost:5556/dex"

memberships = []
ufile = pathlib.Path(os.environ.get("USER_FILE", ""))
if ufile.exists():
    doc = json.loads(ufile.read_text(encoding="utf-8"))
    if doc.get("user_id"):
        memberships.append((doc["user_id"], '["operator","planner","approver"]'))

if not memberships:
    # Non-interactive / CI fallback personas
    memberships = [
        ("00000000-0000-0000-0000-000000000001", '["operator","planner","approver"]'),
        ("00000000-0000-0000-0000-000000000002", '["operator","planner"]'),
        ("00000000-0000-0000-0000-000000000003", '["operator"]'),
    ]

print(f"""
INSERT INTO tenants (id, slug, name, status, created_at)
VALUES ('{tid}', '{tid}', '{name}', 'active', EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (id) DO UPDATE SET status = 'active', name = EXCLUDED.name;
""")
for uid, roles_json in memberships:
    sub = dex_sub(uid)
    print(f"""
INSERT INTO tenant_memberships (issuer, subject, tenant_id, roles_json, created_at, updated_at)
VALUES ('{issuer}', '{sub}', '{tid}', '{roles_json}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (issuer, subject, tenant_id) DO UPDATE
  SET roles_json = EXCLUDED.roles_json, updated_at = EXTRACT(EPOCH FROM NOW());
""")

has_deepinfra = False
env_local = pathlib.Path(os.environ.get("ENV_LOCAL_PATH", ""))
if env_local.is_file():
    for raw_line in env_local.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if line.startswith("DEEPINFRA_API_KEY="):
            val = line.split("=", 1)[1].strip().strip("'\"")
            if val:
                has_deepinfra = True
                break

if has_deepinfra:
    di_model = (os.environ.get("DEEPINFRA_MODEL", "").strip() or "deepseek-ai/DeepSeek-V4.1-Flash-1214").replace("'", "''")
    di_url = (os.environ.get("DEEPINFRA_BASE_URL", "").strip() or "https://api.deepinfra.com/v1/openai").rstrip("/").replace("'", "''")
    di_meta = json.dumps({"protocol": "openai-chat", "scope": "org", "category": "api", "base_url": di_url}).replace("'", "''")
    print(f"""
BEGIN;
SET LOCAL app.tenant_id = '{tid}';
INSERT INTO provider_routes (tenant_id, id, alias, provider, model, billing_mode, priority, enabled, fallback_alias, metadata_json, created_at, updated_at)
VALUES ('{tid}', 'route-deepinfra-default', 'build', 'deepinfra', '{di_model}', 'api', 10, 1, '', '{di_meta}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (tenant_id, alias, provider, model) DO UPDATE
  SET enabled = 1, priority = EXCLUDED.priority, metadata_json = EXCLUDED.metadata_json, updated_at = EXTRACT(EPOCH FROM NOW());
""")
    for uid, _ in memberships:
        sub = dex_sub(uid)
        principal = f"user:{sub}"
        print(f"""
INSERT INTO user_provider_connections (tenant_id, principal, provider, account, status, opt_in_autonomous, scopes_json, connected_at, revoked_at, updated_at, metadata_json)
VALUES ('{tid}', '{principal}', 'deepinfra', 'env:DEEPINFRA_API_KEY', 'connected', 0, '["org"]'::jsonb, EXTRACT(EPOCH FROM NOW()), NULL, EXTRACT(EPOCH FROM NOW()), '{{"source":"nono-env"}}'::jsonb)
ON CONFLICT (tenant_id, principal, provider) DO UPDATE
  SET status = 'connected', revoked_at = NULL, updated_at = EXTRACT(EPOCH FROM NOW());
""")
    print("COMMIT;")
PY
)"
  printf '%s\n' "$seed_sql" | kube -n ao-dev exec -i deploy/postgres -- psql -v ON_ERROR_STOP=1 -U ao_app -d ao_control >/dev/null

  # Wait for the kind NodePort path (127.0.0.1:8793 -> svc/ao-control) to finish
  # programming endpoints; kube-proxy/Docker port-forwarding can briefly reset
  # connections (curl exit 56) immediately after pod rollout completes.
  require_cmd curl
  local ready_ok=0 _try
  for _try in $(seq 1 30); do
    if curl -fsS --max-time 2 http://127.0.0.1:8793/readyz >/dev/null 2>&1; then
      ready_ok=1
      break
    fi
    sleep 1
  done
  if [[ "$ready_ok" != "1" ]]; then
    die "ao-control NodePort http://127.0.0.1:8793/readyz did not become ready within 30s"
  fi

  # Reuse the existing tenant-scoped steward token when it is still active for
  # this org with >=4h TTL remaining, avoiding unnecessary worker-daemon restarts.
  local existing_steward_tok control_tok introspect_resp worker_ready
  existing_steward_tok="$(read_secret_key agent-sandboxes hatchet-client-secret steward-token 2>/dev/null || true)"
  control_tok="$(read_secret_key ao-dev ao-dev-secrets control-token 2>/dev/null || true)"
  worker_ready="$(kube -n agent-sandboxes get deployment worker-daemon -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
  if [[ -n "$existing_steward_tok" && -n "$control_tok" && -n "$worker_ready" && "$worker_ready" != "0" ]]; then
    local introspect_body
    introspect_body="$(TOK="$existing_steward_tok" python3 -c 'import json, os; print(json.dumps({"token": os.environ["TOK"]}))')"
    if introspect_resp="$(curl -fsS --max-time 3 \
      -X POST http://127.0.0.1:8793/api/v1/tokens/introspect \
      -H "Authorization: Bearer ${control_tok}" \
      -H "Content-Type: application/json" \
      -d "$introspect_body" 2>/dev/null)"; then
      if INTROSPECT_RESP="$introspect_resp" ORG_TID="$org_tid" python3 - <<'PY'
import datetime, json, os, sys
doc = json.loads(os.environ["INTROSPECT_RESP"])
if doc.get("tenant_id") != os.environ["ORG_TID"] or doc.get("job") != "kind-steward":
    sys.exit(1)
exp_raw = (doc.get("expires_at") or "").strip()
if not exp_raw:
    sys.exit(1)
exp = datetime.datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
now = datetime.datetime.now(datetime.timezone.utc)
if (exp - now).total_seconds() < 4 * 3600:
    sys.exit(1)
PY
      then
        log "Reusing valid steward token for '${org_tid}' (worker-daemon unchanged)"
        return 0
      fi
    fi
  fi

  # Mint a tenant-scoped steward token via ao-control using the dedicated worker-token
  # so worker-daemon can access /mcp/ro/{cluster-ro,factory-state} without holding
  # master control-token.
  local worker_tok minted_resp="" steward_tok mint_ok=0
  worker_tok="$(read_secret_key ao-dev ao-dev-secrets worker-token)"
  for _try in $(seq 1 10); do
    if minted_resp="$(curl -fsS --max-time 5 \
      -X POST http://127.0.0.1:8793/api/v1/tokens/mint \
      -H "Authorization: Bearer ${worker_tok}" \
      -H "Content-Type: application/json" \
      -d "{\"tenant_id\":\"${org_tid}\",\"job\":\"kind-steward\",\"attempt\":1,\"flow\":\"mcp\",\"allowed_mcp\":[\"cluster-ro\",\"factory-state\"],\"ttl_seconds\":86400}")"; then
      mint_ok=1
      break
    fi
    sleep 1
  done
  if [[ "$mint_ok" != "1" ]]; then
    die "failed to mint tenant-scoped steward token via http://127.0.0.1:8793/api/v1/tokens/mint"
  fi
  steward_tok="$(MINT_RESP="$minted_resp" python3 - <<'PY'
import json, os
raw = os.environ.get("MINT_RESP", "").strip()
if not raw:
    raise SystemExit(1)
doc = json.loads(raw)
tok = doc.get("token", "").strip()
if not tok:
    raise SystemExit(1)
print(tok)
PY
)" || die "ao-control /api/v1/tokens/mint returned an invalid or empty steward token payload"

  local st_b64
  st_b64="$(printf '%s' "$steward_tok" | base64 -w0)"
  kube -n agent-sandboxes patch secret hatchet-client-secret --type=merge \
    -p "{\"data\":{\"steward-token\":\"${st_b64}\"}}" >/dev/null
  kube -n agent-sandboxes rollout restart deployment/worker-daemon >/dev/null
}

seed_e2e_tenants() {
  apply_dex_dev_user 1
  log "Seeding two-tenant E2E fixtures (tenant-a, tenant-b, demo repos)"
  local seed_sql
  seed_sql="$(python3 - <<'PY'
import base64

def dex_sub(user_id: str, conn_id: str = "local") -> str:
    u = user_id.encode("utf-8")
    c = conn_id.encode("utf-8")
    wire = bytes([0x0a, len(u)]) + u + bytes([0x12, len(c)]) + c
    return base64.b64encode(wire).decode("ascii")

issuer = "http://dex.localhost:5556/dex"
memberships = [
    ("00000000-0000-0000-0000-000000000001", "tenant-a", '["operator","planner","approver"]'),
    ("00000000-0000-0000-0000-000000000002", "tenant-a", '["operator","planner"]'),
    ("00000000-0000-0000-0000-000000000003", "tenant-a", '["operator"]'),
    ("00000000-0000-0000-0000-000000000011", "tenant-b", '["operator","planner","approver"]'),
    ("00000000-0000-0000-0000-000000000013", "tenant-b", '["operator"]'),
]

print("""
INSERT INTO tenants (id, slug, name, status, created_at)
VALUES
  ('tenant-a', 'tenant-a', 'Tenant A', 'active', EXTRACT(EPOCH FROM NOW())),
  ('tenant-b', 'tenant-b', 'Tenant B', 'active', EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (id) DO UPDATE SET status = 'active', name = EXCLUDED.name;
""")
for uid, tid, roles_json in memberships:
    sub = dex_sub(uid)
    print(f"""
INSERT INTO tenant_memberships (issuer, subject, tenant_id, roles_json, created_at, updated_at)
VALUES ('{issuer}', '{sub}', '{tid}', '{roles_json}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (issuer, subject, tenant_id) DO UPDATE
  SET roles_json = EXCLUDED.roles_json, updated_at = EXTRACT(EPOCH FROM NOW());
""")

print("""
BEGIN;
SET LOCAL app.tenant_id = 'tenant-a';
INSERT INTO projects (tenant_id, id, slug, name, description, default_branch, spec_store_path, metadata_json, created_at, updated_at)
VALUES ('tenant-a', 'proj-demo', 'spec-store', 'Demo Project', 'Local kind demo project', 'main', '', '{}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW()))
ON CONFLICT (tenant_id, id) DO UPDATE SET slug = EXCLUDED.slug, updated_at = EXTRACT(EPOCH FROM NOW());
INSERT INTO repositories (tenant_id, id, project_id, forge_kind, slug, default_branch, metadata_json, created_at, updated_at)
VALUES
  ('tenant-a', 'repo-demo-sample-app', 'proj-demo', 'github', 'demo/sample-app', 'main', '{}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW())),
  ('tenant-a', 'repo-demo-sample-specs', 'proj-demo', 'github', 'demo/sample-specs', 'main', '{}'::jsonb, EXTRACT(EPOCH FROM NOW()), EXTRACT(EPOCH FROM NOW()))
ON CONFLICT DO NOTHING;
COMMIT;
""")
PY
)"
  printf '%s\n' "$seed_sql" | kube -n ao-dev exec -i deploy/postgres -- psql -v ON_ERROR_STOP=1 -U ao_app -d ao_control >/dev/null
}

apply_env_local_overrides() {
  local prev_nono_hash="${1:-}"
  local prev_egress_hash="${2:-}"
  local skip_restart="${3:-0}"
  if [[ ! -f "$ENV_LOCAL" && -z "${DEEPINFRA_API_KEY:-}" ]]; then
    return 0
  fi

  log "Applying local provider overrides (env / deploy/kind/.env.local; values redacted)"
  local workdir
  workdir="$(mktemp -d)"
  chmod 700 "$workdir"
  trap 'rm -rf "$workdir"' RETURN

  ENV_LOCAL_PATH="$ENV_LOCAL" OUT_DIR="$workdir" INCLUDE_E2E_FIXTURES="$AO_DEV_E2E_FIXTURES" python3 - <<'PY'
import json, os, pathlib, urllib.parse

env_path = pathlib.Path(os.environ["ENV_LOCAL_PATH"])
out_dir = pathlib.Path(os.environ["OUT_DIR"])
include_fixtures = os.environ.get("INCLUDE_E2E_FIXTURES", "0") == "1"
vals = {}
if env_path.is_file():
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
            v = v[1:-1]
        vals[k] = v

# Only opt-in provider keys placed explicitly in deploy/kind/.env.local are
# wired automatically (never silently scrape ambient shell environment variables).

allow_domains = []
credentials = []
custom_creds = {}
backends = {}
if include_fixtures:
    allow_domains = [
        "fake-llm.ao-dev.svc",
        "fake-llm.ao-dev.svc.cluster.local",
        "fake-llm",
    ]
    credentials = ["fake_llm"]
    custom_creds = {
        "fake_llm": {
            "upstream": "https://fake-llm.ao-dev.svc:8443",
            "credential_key": "env://CP_EGRESS_FAKE_LLM",
            "inject_header": "Authorization",
            "credential_format": "Bearer {}",
        }
    }
    backends = {
        "fake-llm": {
            "base_url": "https://fake-llm.ao-dev.svc:8443/v1",
            "protocol": "openai-chat",
            "transport": "nono",
            "billing_mode": "api",
            "timeout": "60s",
        }
    }
secret_env = {}
chat_backend = None
chat_model = None

def add_domain(url_str: str) -> str:
    parsed = urllib.parse.urlparse(url_str)
    if parsed.scheme != "https" or not parsed.hostname:
        raise SystemExit(f"real provider URL must be https:// with a hostname: {url_str}")
    if parsed.hostname not in allow_domains:
        allow_domains.append(parsed.hostname)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    return origin

if vals.get("DEEPINFRA_API_KEY"):
    base_url = vals.get("DEEPINFRA_BASE_URL", "https://api.deepinfra.com/v1/openai").rstrip("/")
    origin = add_domain(base_url)
    credentials.append("deepinfra")
    custom_creds["deepinfra"] = {
        "upstream": origin,
        "credential_key": "env://CP_EGRESS_DEEPINFRA",
        "inject_header": "Authorization",
        "credential_format": "Bearer {}",
    }
    backends["deepinfra"] = {
        "base_url": base_url,
        "protocol": "openai-chat",
        "transport": "nono",
        "billing_mode": "api",
        "timeout": "90s",
    }
    secret_env["CP_EGRESS_DEEPINFRA"] = vals["DEEPINFRA_API_KEY"]
    chat_backend = "deepinfra"
    chat_model = vals.get("DEEPINFRA_MODEL", "deepseek-ai/DeepSeek-V4.1-Flash-1214")

if vals.get("AO_DEV_OPENAI_API_KEY"):
    base_url = vals.get("AO_DEV_OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    origin = add_domain(base_url)
    credentials.append("openai")
    custom_creds["openai"] = {
        "upstream": origin,
        "credential_key": "env://CP_EGRESS_OPENAI",
        "inject_header": "Authorization",
        "credential_format": "Bearer {}",
    }
    backends["openai"] = {
        "base_url": base_url,
        "protocol": "openai-chat",
        "transport": "nono",
        "billing_mode": "api",
        "timeout": "90s",
    }
    secret_env["CP_EGRESS_OPENAI"] = vals["AO_DEV_OPENAI_API_KEY"]
    chat_backend = "openai"
    chat_model = vals.get("AO_DEV_OPENAI_MODEL", "gpt-4.1")

if vals.get("AO_DEV_ANTHROPIC_API_KEY"):
    base_url = vals.get("AO_DEV_ANTHROPIC_BASE_URL", "https://api.anthropic.com/v1").rstrip("/")
    origin = add_domain(base_url)
    credentials.append("anthropic")
    custom_creds["anthropic"] = {
        "upstream": origin,
        "credential_key": "env://CP_EGRESS_ANTHROPIC",
        "inject_header": "x-api-key",
        "credential_format": "{}",
    }
    backends["anthropic"] = {
        "base_url": base_url,
        "protocol": "anthropic-messages",
        "transport": "nono",
        "billing_mode": "api",
        "timeout": "90s",
    }
    secret_env["CP_EGRESS_ANTHROPIC"] = vals["AO_DEV_ANTHROPIC_API_KEY"]
    if chat_backend is None:
        chat_backend = "anthropic"
        chat_model = vals.get("AO_DEV_ANTHROPIC_MODEL", "claude-sonnet-4-20250514")

embed_backend = "fake-llm" if include_fixtures else None
embed_model = "dev-embed" if include_fixtures else None
if vals.get("AO_DEV_EMBED_BASE_URL") and vals.get("AO_DEV_EMBED_API_KEY"):
    ebase = vals["AO_DEV_EMBED_BASE_URL"].rstrip("/")
    origin = add_domain(ebase)
    credentials.append("embed_provider")
    custom_creds["embed_provider"] = {
        "upstream": origin,
        "credential_key": "env://CP_EGRESS_EMBED",
        "inject_header": "Authorization",
        "credential_format": "Bearer {}",
    }
    backends["embed-provider"] = {
        "base_url": ebase,
        "protocol": "openai-chat",
        "transport": "nono",
        "billing_mode": "api",
        "timeout": "60s",
    }
    secret_env["CP_EGRESS_EMBED"] = vals["AO_DEV_EMBED_API_KEY"]
    embed_backend = "embed-provider"
    embed_model = vals.get("AO_DEV_EMBED_MODEL", "text-embedding-3-small")

if chat_backend is None:
    (out_dir / "noop").write_text("1", encoding="utf-8")
else:
    nono_profile = {
        "meta": {
            "name": "ao-dev-egress-local",
            "description": "Local kind dev egress profile with configured real providers.",
        },
        "network": {
            "allow_domain": allow_domains,
            "credentials": credentials,
            "custom_credentials": custom_creds,
        },
    }
    aliases = {
        "build": [{"backend": chat_backend, "model": chat_model}],
        "plan": [{"backend": chat_backend, "model": chat_model}],
        "review": [{"backend": chat_backend, "model": chat_model}],
        "default": [{"backend": chat_backend, "model": chat_model}],
    }
    if embed_backend and embed_model:
        aliases["embed"] = [{"backend": embed_backend, "model": embed_model}]
    if include_fixtures:
        aliases["local"] = [{"backend": "fake-llm", "model": "dev-local"}]
        aliases["fault-primary"] = [
            {"backend": "fake-llm", "model": "fault-primary"},
            {"backend": "fake-llm", "model": "dev-fallback"},
        ]
        aliases["fallback"] = [{"backend": "fake-llm", "model": "dev-fallback"}]
    gateway_cfg = {
        "backends": backends,
        "aliases": aliases,
    }
    (out_dir / "egress-profile.json").write_text(json.dumps(nono_profile, indent=2) + "\n", encoding="utf-8")
    (out_dir / "gateway-config.json").write_text(json.dumps(gateway_cfg, indent=2) + "\n", encoding="utf-8")
    env_lines = [f"{k}={v}" for k, v in sorted(secret_env.items())]
    (out_dir / "provider.env").write_text("\n".join(env_lines) + "\n", encoding="utf-8")
PY

  if [[ ! -f "$workdir/noop" ]]; then
    if [[ -z "$prev_nono_hash" ]]; then
      prev_nono_hash="$(kube -n ao-dev get configmap nono-config -o jsonpath='{.data.egress-profile\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
    fi
    if [[ -z "$prev_egress_hash" ]]; then
      prev_egress_hash="$(kube -n ao-dev get configmap ao-egress-config -o jsonpath='{.data.gateway-config\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
    fi
    local new_nono_hash new_egress_hash had_provider_env=0
    new_nono_hash="$(sha256sum "$workdir/egress-profile.json" | awk '{print $1}')"
    new_egress_hash="$(sha256sum "$workdir/gateway-config.json" | awk '{print $1}')"
    if kube -n ao-dev get secret nono-provider-env >/dev/null 2>&1; then
      had_provider_env=1
    fi

    kube -n ao-dev create secret generic nono-provider-env \
      --from-env-file="$workdir/provider.env" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null
    kube -n ao-dev create configmap nono-config \
      --from-file=egress-profile.json="$workdir/egress-profile.json" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null
    kube -n ao-dev create configmap ao-egress-config \
      --from-file=gateway-config.json="$workdir/gateway-config.json" \
      --dry-run=client -o yaml | kube apply --server-side --force-conflicts -f - >/dev/null

    if [[ "$skip_restart" != "1" ]]; then
      if [[ "$prev_nono_hash" != "$new_nono_hash" || "$had_provider_env" == "0" ]]; then
        kube -n ao-dev rollout restart deployment/nono >/dev/null
      fi
      if [[ "$prev_egress_hash" != "$new_egress_hash" ]]; then
        kube -n ao-dev rollout restart deployment/ao-egress >/dev/null
      fi
    elif [[ "$had_provider_env" == "0" ]]; then
      kube -n ao-dev rollout restart deployment/nono >/dev/null
    fi
  fi

  rm -rf "$workdir"
  trap - RETURN
}

wait_for_stack() {
  log "Waiting for split-role AO stack to become Ready (timeout: $WAIT_TIMEOUT)"
  wait_rollout agent-sandbox-system deployment/agent-sandbox-controller
  wait_rollout ao-dev deployment/postgres
  wait_rollout ao-dev deployment/openbao
  wait_rollout ao-dev deployment/dex
  wait_rollout ao-dev statefulset/hatchet-engine
  wait_rollout ao-dev deployment/hatchet-api
  if [[ "$HATCHET_UI_REPLICAS" != "0" ]]; then
    wait_rollout ao-dev deployment/hatchet-frontend
  fi
  if [[ "$AO_DEV_E2E_FIXTURES" == "1" ]]; then
    wait_rollout ao-dev deployment/fake-llm
    wait_rollout ao-dev deployment/fake-git
  fi
  wait_rollout ao-dev deployment/nono
  wait_rollout ao-dev deployment/ao-control
  wait_rollout ao-dev deployment/ao-egress
  wait_rollout ao-dev deployment/ao-acp
  wait_rollout ao-dev deployment/org-context
  wait_rollout agent-sandboxes deployment/worker-daemon
}

apply_kustomize_stack() {
  local pre_apply_dex_hash="" pre_apply_nono_hash="" pre_apply_egress_hash=""
  local pre_apply_acp_hash="" pre_apply_org_context_hash="" pre_apply_worker_hash=""
  pre_apply_dex_hash="$(kube -n ao-dev get configmap dex-config -o jsonpath='{.data.config\.yaml}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  pre_apply_nono_hash="$(kube -n ao-dev get configmap nono-config -o jsonpath='{.data.egress-profile\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  pre_apply_egress_hash="$(kube -n ao-dev get configmap ao-egress-config -o jsonpath='{.data.gateway-config\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  pre_apply_acp_hash="$(kube -n ao-dev get configmap ao-acp-config -o jsonpath='{.data.acp-gateway\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  pre_apply_org_context_hash="$(kube -n ao-dev get configmap org-context-config -o jsonpath='{.data.sources\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  pre_apply_worker_hash="$(kube -n agent-sandboxes get configmap worker-daemon-config -o jsonpath='{.data.config\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"

  if [[ "$AO_DEV_E2E_FIXTURES" == "1" ]]; then
    log "Applying full split-role Kustomize stack with E2E test fixtures overlay"
    kube apply --server-side --force-conflicts -k "$E2E_OVERLAY_DIR" >/dev/null
  else
    log "Applying full split-role Kustomize stack (clean local dev, no fake E2E fixtures)"
    kube apply --server-side --force-conflicts -k "$MANIFESTS_DIR" >/dev/null
    kube -n ao-dev delete deployment/fake-llm deployment/fake-git service/fake-llm service/fake-git --ignore-not-found >/dev/null
  fi

  apply_env_local_overrides "$pre_apply_nono_hash" "$pre_apply_egress_hash" 1
  apply_dex_dev_user 0 "$pre_apply_dex_hash"

  local post_nono_hash post_egress_hash post_acp_hash post_org_context_hash post_worker_hash
  post_nono_hash="$(kube -n ao-dev get configmap nono-config -o jsonpath='{.data.egress-profile\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  post_egress_hash="$(kube -n ao-dev get configmap ao-egress-config -o jsonpath='{.data.gateway-config\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  post_acp_hash="$(kube -n ao-dev get configmap ao-acp-config -o jsonpath='{.data.acp-gateway\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  post_org_context_hash="$(kube -n ao-dev get configmap org-context-config -o jsonpath='{.data.sources\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"
  post_worker_hash="$(kube -n agent-sandboxes get configmap worker-daemon-config -o jsonpath='{.data.config\.json}' 2>/dev/null | sha256sum | awk '{print $1}' || true)"

  if [[ -n "$pre_apply_nono_hash" && "$pre_apply_nono_hash" != "$post_nono_hash" ]]; then
    kube -n ao-dev rollout restart deployment/nono >/dev/null
  fi
  if [[ -n "$pre_apply_egress_hash" && "$pre_apply_egress_hash" != "$post_egress_hash" ]]; then
    kube -n ao-dev rollout restart deployment/ao-egress >/dev/null
  fi
  if [[ -n "$pre_apply_acp_hash" && "$pre_apply_acp_hash" != "$post_acp_hash" ]]; then
    kube -n ao-dev rollout restart deployment/ao-acp >/dev/null
  fi
  if [[ -n "$pre_apply_org_context_hash" && "$pre_apply_org_context_hash" != "$post_org_context_hash" ]]; then
    kube -n ao-dev rollout restart deployment/org-context >/dev/null
  fi
  if [[ -n "$pre_apply_worker_hash" && "$pre_apply_worker_hash" != "$post_worker_hash" ]]; then
    kube -n agent-sandboxes rollout restart deployment/worker-daemon >/dev/null
  fi
}

cmd_up() {
  require_cmd kind
  require_cmd kubectl
  require_cmd openssl
  require_cmd python3
  require_cmd go
  detect_engine

  wizard_configure_cli_and_providers 0

  ensure_cluster
  patch_coredns
  build_ao_cli
  build_and_load_all

  log "Applying namespaces and agent-sandbox CRDs"
  kube apply -f "$MANIFESTS_DIR/namespaces.yaml" >/dev/null
  kube apply --server-side -f "$MANIFESTS_DIR/agent-sandbox/crds.yaml" >/dev/null

  ensure_dev_ca
  ensure_ao_secrets
  ensure_hatchet_keysets

  if ! hatchet_secrets_ready; then
    log "[2/5] Hatchet bootstrap: starting PostgreSQL"
    kube apply -f "$MANIFESTS_DIR/postgres.yaml" >/dev/null
    wait_rollout ao-dev deployment/postgres
  fi

  ensure_hatchet_seed_and_token

  apply_kustomize_stack

  kube -n agent-sandboxes patch sandboxwarmpool ao-sandbox-warm --type=merge \
    -p "{\"spec\":{\"replicas\":${WARM_POOL_REPLICAS}}}" >/dev/null
  kube -n ao-dev scale deployment/hatchet-frontend --replicas="$HATCHET_UI_REPLICAS" >/dev/null

  seed_dev_org_state
  wait_for_stack
  wizard_complete_onboarding 0
  cmd_status
}

rebootstrap_hatchet_and_dependents() {
  ensure_hatchet_keysets
  if ! kube -n ao-dev get secret hatchet-client-secret >/dev/null 2>&1 \
    || ! kube -n agent-sandboxes get secret hatchet-client-secret >/dev/null 2>&1; then
    log "[2/5] Hatchet bootstrap: verifying PostgreSQL"
    wait_rollout ao-dev deployment/postgres
  fi
  ensure_hatchet_seed_and_token
  kube -n ao-dev rollout restart statefulset/hatchet-engine deployment/hatchet-api deployment/ao-control deployment/org-context >/dev/null
  kube -n agent-sandboxes rollout restart deployment/worker-daemon >/dev/null
  wait_rollout ao-dev statefulset/hatchet-engine
  wait_rollout ao-dev deployment/hatchet-api
  wait_rollout ao-dev deployment/ao-control
  wait_rollout ao-dev deployment/org-context
  wait_rollout agent-sandboxes deployment/worker-daemon
}

hatchet_secrets_ready() {
  kube -n ao-dev get secret hatchet-secrets >/dev/null 2>&1 \
    && kube -n ao-dev get secret hatchet-client-secret >/dev/null 2>&1 \
    && kube -n agent-sandboxes get secret hatchet-client-secret >/dev/null 2>&1
}

cmd_setup() {
  if ! is_interactive; then
    die "'setup' requires an interactive terminal"
  fi
  wizard_configure_cli_and_providers 1

  if command -v kubectl >/dev/null 2>&1 && command -v kind >/dev/null 2>&1; then
    detect_engine
    if cluster_exists && kube cluster-info >/dev/null 2>&1; then
      if ! hatchet_secrets_ready; then
        rebootstrap_hatchet_and_dependents
      fi
      apply_env_local_overrides
      apply_dex_dev_user 0
      seed_dev_org_state
      if [[ ! -x "$REPO_ROOT/control-plane/bin/ao" ]]; then
        build_ao_cli
      else
        install_ao_cli
      fi
      wizard_complete_onboarding 1
      return 0
    fi
  fi
  log "Local configuration saved. Run 'make dev-up' to start the stack and complete sign-in."
}

cmd_down() {
  require_cmd kind
  detect_engine
  if ! cluster_exists; then
    log "kind cluster '$CLUSTER_NAME' does not exist"
    return 0
  fi
  local running_nodes node
  local -a to_stop=()
  running_nodes="$("$CONTAINER_ENGINE" ps --filter "label=io.x-k8s.kind.cluster=${CLUSTER_NAME}" --format '{{.Names}}' 2>/dev/null || true)"
  while IFS= read -r node; do
    [[ -n "$node" ]] || continue
    to_stop+=("$node")
  done <<< "$running_nodes"
  if (("${#to_stop[@]}" == 0)); then
    log "kind cluster '$CLUSTER_NAME' is already stopped (state preserved; run 'make dev-destroy' to delete)"
    return 0
  fi
  log "Stopping kind cluster '$CLUSTER_NAME' node container(s): ${to_stop[*]} (state preserved; run 'make dev-destroy' to delete)"
  "$CONTAINER_ENGINE" stop "${to_stop[@]}" >/dev/null
}

cmd_destroy() {
  require_cmd kind
  detect_engine
  if cluster_exists; then
    log "Deleting kind cluster '$CLUSTER_NAME'"
    kind delete cluster --name "$CLUSTER_NAME"
  else
    log "kind cluster '$CLUSTER_NAME' does not exist"
  fi
}

cmd_reload() {
  local comp="${1:-}"
  if [[ -z "$comp" ]]; then
    die "usage: $0 reload <ao-control|ao-egress|ao-acp|worker-daemon|ao-sandbox|org-context|fake-llm|fake-git|nono|config>"
  fi
  require_cmd kind
  require_cmd kubectl
  detect_engine
  cluster_exists || die "kind cluster '$CLUSTER_NAME' is not running (run 'make dev-up' first)"

  case "$comp" in
    ao-control)
      build_ao_cli
      build_image ao-control
      load_image ao-control
      if ! hatchet_secrets_ready; then
        rebootstrap_hatchet_and_dependents
      else
        kube -n ao-dev rollout restart deployment/ao-control >/dev/null
        wait_rollout ao-dev deployment/ao-control
      fi
      ;;
    ao-egress)
      build_image ao-control
      load_image ao-control
      kube -n ao-dev rollout restart deployment/ao-egress >/dev/null
      wait_rollout ao-dev deployment/ao-egress
      ;;
    ao-acp)
      build_image ao-acp
      load_image ao-acp
      kube -n ao-dev rollout restart deployment/ao-acp >/dev/null
      wait_rollout ao-dev deployment/ao-acp
      ;;
    worker-daemon)
      build_image worker-daemon
      load_image worker-daemon
      if ! hatchet_secrets_ready; then
        rebootstrap_hatchet_and_dependents
      else
        kube -n agent-sandboxes rollout restart deployment/worker-daemon >/dev/null
        wait_rollout agent-sandboxes deployment/worker-daemon
      fi
      ;;
    ao-sandbox)
      build_image ao-sandbox
      load_image ao-sandbox
      kube -n agent-sandboxes delete pods -l app.kubernetes.io/name=ao-sandbox-dev --ignore-not-found >/dev/null
      ;;
    org-context)
      build_image org-context
      load_image org-context
      kube -n ao-dev rollout restart deployment/org-context >/dev/null
      wait_rollout ao-dev deployment/org-context
      ;;
    fake-llm)
      build_image fake-llm
      load_image fake-llm
      kube -n ao-dev rollout restart deployment/fake-llm >/dev/null
      wait_rollout ao-dev deployment/fake-llm
      ;;
    fake-git)
      build_image fake-git
      load_image fake-git
      kube -n ao-dev rollout restart deployment/fake-git >/dev/null
      wait_rollout ao-dev deployment/fake-git
      ;;
    nono|config)
      kube apply --server-side -f "$MANIFESTS_DIR/nono.yaml" -f "$MANIFESTS_DIR/ao-egress.yaml" >/dev/null
      apply_env_local_overrides
      kube -n ao-dev rollout restart deployment/nono deployment/ao-egress >/dev/null
      wait_rollout ao-dev deployment/nono
      wait_rollout ao-dev deployment/ao-egress
      ;;
    *)
      die "unknown component '$comp' (supported: ao-control, ao-egress, ao-acp, worker-daemon, ao-sandbox, org-context, fake-llm, fake-git, nono, config)"
      ;;
  esac
}

prompt_confirm() {
  local __prompt="$1"
  local __reply=""
  printf '%s [y/N]: ' "$__prompt" >&2
  IFS= read -r __reply || true
  [[ "$__reply" =~ ^[Yy]([Ee][Ss])?$ ]]
}

cmd_reset() {
  local want_config=0 want_db=0 want_fixtures=0 assume_yes=0 explicit=0
  while (($# > 0)); do
    case "$1" in
      --config)   want_config=1; explicit=1 ;;
      --db)       want_db=1; explicit=1 ;;
      --fixtures) want_fixtures=1; explicit=1 ;;
      --all)      want_config=1; want_db=1; want_fixtures=1; explicit=1 ;;
      --yes|-y)   assume_yes=1 ;;
      -h|--help)
        printf 'Usage: %s reset [--config] [--db] [--fixtures] [--all] [--yes]\n' "$0" >&2
        return 0
        ;;
      *)
        die "unknown reset option '$1' (supported: --config, --db, --fixtures, --all, --yes)"
        ;;
    esac
    shift
  done

  local has_cluster=0
  if command -v kubectl >/dev/null 2>&1 && command -v kind >/dev/null 2>&1; then
    detect_engine
    if cluster_exists && kube cluster-info >/dev/null 2>&1; then
      has_cluster=1
    fi
  fi

  if ((explicit == 0)); then
    if ! is_interactive && ((assume_yes == 0)); then
      die "'reset' requires an interactive terminal for confirmations (or pass explicit flags like --fixtures --yes)"
    fi
    if ((assume_yes == 1)); then
      want_config=1
      want_db=1
      want_fixtures=1
    else
      printf '\n=== Local Dev Reset (destructive actions require confirmation) ===\n' >&2
      if prompt_confirm "Reset local AO config, credentials, and onboarding state (~/.config/ao, ~/.local/state/ao, deploy/kind/.env.local)?"; then
        want_config=1
      fi
      if ((has_cluster == 1)); then
        if prompt_confirm "Reset PostgreSQL databases (ao_control, hatchet, org_context) and OpenBao vault in kind?"; then
          want_db=1
        fi
        if kube -n ao-dev get deployment fake-llm >/dev/null 2>&1 || kube -n ao-dev get deployment fake-git >/dev/null 2>&1; then
          if prompt_confirm "Reset fake-llm and fake-git E2E fixture state?"; then
            want_fixtures=1
          fi
        fi
      else
        log "kind cluster '$CLUSTER_NAME' is not running; skipping cluster DB/fixture reset prompts"
      fi
    fi
  elif ((assume_yes == 0)); then
    if ! is_interactive; then
      die "destructive reset flags require --yes when non-interactive"
    fi
    if ((want_config == 1)) && ! prompt_confirm "Confirm: reset local AO config, credentials, and onboarding state?"; then
      want_config=0
    fi
    if ((want_db == 1)) && ! prompt_confirm "Confirm: wipe PostgreSQL databases and OpenBao vault in kind?"; then
      want_db=0
    fi
    if ((want_fixtures == 1)) && ! prompt_confirm "Confirm: reset fake-llm and fake-git fixture state?"; then
      want_fixtures=0
    fi
  fi

  if ((want_config == 0 && want_db == 0 && want_fixtures == 0)); then
    log "Nothing selected to reset."
    return 0
  fi

  if ((want_config == 1)); then
    local cfg_path cfg_url creds_path marker user_file
    cfg_path="$(ao_config_path)"
    cfg_url="$(configured_ao_url "$cfg_path")"
    marker="$(dev_onboard_marker)"
    user_file="$(dev_user_state_file)"
    if [[ -f "$cfg_path" && -n "$cfg_url" ]] && ! is_local_dev_url "$cfg_url"; then
      warn "Leaving non-local AO config untouched: ${cfg_path} (${cfg_url})"
      rm -f "$marker" "$user_file" "$ENV_LOCAL"
    else
      creds_path="$(configured_ao_credentials_file "$cfg_path")"
      if [[ -z "$creds_path" ]]; then
        if [[ "$cfg_path" == "$(default_ao_config_path)" ]]; then
          creds_path="$(dirname "$cfg_path")/credentials.json"
        else
          creds_path="$(derived_dev_credentials_path "$cfg_path")"
        fi
      fi
      rm -f "$cfg_path" "$creds_path" "$marker" "$user_file" "$ENV_LOCAL"
    fi
    log "Reset local AO config, credentials, and onboarding state"
  fi

  if ((want_db == 1)); then
    if ((has_cluster == 0)); then
      warn "kind cluster '$CLUSTER_NAME' is not running; cannot reset in-cluster DB"
    else
      log "Wiping PostgreSQL databases, OpenBao vault, control-plane bundle storage, and Hatchet bootstrap secrets in kind"
      kube -n ao-dev delete secret hatchet-secrets hatchet-client-secret --ignore-not-found >/dev/null
      kube -n agent-sandboxes delete secret hatchet-client-secret --ignore-not-found >/dev/null
      kube -n ao-dev delete job hatchet-bootstrap --ignore-not-found >/dev/null
      kube -n ao-dev scale deployment/postgres deployment/openbao deployment/ao-control deployment/dex --replicas=0 >/dev/null 2>&1 || true
      kube -n ao-dev wait --for=delete pod -l 'app.kubernetes.io/name in (postgres,openbao,ao-control,dex)' --timeout=60s >/dev/null 2>&1 || true
      kube -n ao-dev delete pvc postgres-data openbao-data ao-control-data --ignore-not-found >/dev/null
      kube apply --server-side -f "$MANIFESTS_DIR/postgres.yaml" -f "$MANIFESTS_DIR/openbao.yaml" -f "$MANIFESTS_DIR/ao-control.yaml" >/dev/null
      kube -n ao-dev scale deployment/postgres deployment/openbao deployment/ao-control deployment/dex --replicas=1 >/dev/null 2>&1 || true
      wait_rollout ao-dev deployment/postgres
      wait_rollout ao-dev deployment/openbao
      wait_rollout ao-dev deployment/dex
      rebootstrap_hatchet_and_dependents
      log "Database and vault reset complete (kind cluster and loaded images preserved)"
    fi
  fi

  if ((want_fixtures == 1)); then
    if ((has_cluster == 0)); then
      warn "kind cluster '$CLUSTER_NAME' is not running; cannot reset fixtures"
    else
      log "Resetting fake-llm and fake-git fixture state"
      if command -v curl >/dev/null 2>&1; then
        curl -fsS -X POST http://127.0.0.1:8090/__admin/reset >/dev/null || warn "fake-llm reset endpoint unavailable"
        curl -fsS -X POST http://127.0.0.1:8091/__admin/reset >/dev/null || warn "fake-git reset endpoint unavailable"
      else
        warn "curl not found on PATH; skipping HTTP fixture reset"
      fi
      if ((want_db == 0)); then
        log "Restarting ao-control to resync seeded specs and deliveries"
        kube -n ao-dev rollout restart deployment/ao-control >/dev/null
        wait_rollout ao-dev deployment/ao-control
      fi
    fi
  fi

  if ((want_config == 1 || want_db == 1)); then
    log "Reset complete. Run 'make dev-setup' (or 'make dev-up') to onboard cleanly."
  fi
}

cmd_status() {
  require_cmd kubectl
  detect_engine
  if ! cluster_exists; then
    printf 'kind cluster %s is not running. Run: make dev-up\n' "$CLUSTER_NAME"
    return 1
  fi

  printf '\n=== Pods (ao-dev, agent-sandbox-system, agent-sandboxes) ===\n'
  kube get pods -n ao-dev -o wide
  kube get pods -n agent-sandbox-system -o wide
  kube get pods -n agent-sandboxes -o wide

  local has_fixtures=0
  if kube -n ao-dev get deployment fake-llm >/dev/null 2>&1 || kube -n ao-dev get deployment fake-git >/dev/null 2>&1; then
    has_fixtures=1
  fi

  printf '\n=== Local URLs (127.0.0.1 extraPortMappings) ===\n'
  printf '  AO Workbench & API : http://ao.localhost:8793\n'
  printf '  Dex OIDC Provider  : http://dex.localhost:5556/dex\n'
  printf '  Hatchet Dashboard  : http://hatchet.localhost:8088\n'
  if ((has_fixtures == 1)); then
    printf '  fake-llm Admin     : http://fake-llm.localhost:8090/__admin/requests\n'
    printf '  fake-git Repos/PRs : http://fake-git.localhost:8091\n'
  fi
  printf '  org-context MCP    : http://org-context.localhost:8092/mcp/org-context\n'

  local active_org onboarded_email
  active_org="$(configured_ao_tenant)"
  active_org="${active_org:-$(default_org_name)}"
  onboarded_email="$(read_dev_user_field email)"
  if [[ -n "$onboarded_email" ]]; then
    printf '\n=== Local Dex OIDC Account (%s) ===\n' "$active_org"
    printf '  %s  roles: [operator, planner, approver]\n' "$onboarded_email"
  else
    printf '\n=== Local Dex OIDC Account (%s) ===\n' "$active_org"
    printf "  Run 'make dev-setup' to configure your admin user account.\n"
  fi

  printf '\n=== CLI Quickstart ===\n'
  if ! command -v ao >/dev/null 2>&1; then
    printf "  export PATH=\"%s/control-plane/bin:\$PATH\"\n" "$REPO_ROOT"
  fi
  local active_cfg def_cfg active_cfg_url
  active_cfg="$(ao_config_path)"
  def_cfg="$(default_ao_config_path)"
  active_cfg_url="$(configured_ao_url "$active_cfg")"
  if [[ ! -f "$active_cfg" ]]; then
    printf '  export AO_URL="%s"\n' "$LOCAL_CONTROL_PLANE_URL"
  elif [[ "$active_cfg" != "$def_cfg" ]]; then
    printf '  export AO_CONFIG="%s"\n' "$active_cfg"
  elif [[ -n "$active_cfg_url" ]] && ! is_local_dev_url "$active_cfg_url"; then
    printf '  export AO_CONFIG="%s"  # keeps %s (%s) untouched\n' "$(dev_ao_config_path)" "$active_cfg" "$active_cfg_url"
  fi
  printf '  ao login\n'
  printf '  ao provider setup\n'

  printf '\n=== Non-RFC-6761 DNS Fallback (/etc/hosts) ===\n'
  if ((has_fixtures == 1)); then
    printf '  127.0.0.1 ao.localhost dex.localhost hatchet.localhost fake-llm.localhost fake-git.localhost org-context.localhost\n\n'
  else
    printf '  127.0.0.1 ao.localhost dex.localhost hatchet.localhost org-context.localhost\n\n'
  fi
}

cmd_logs() {
  local comp="${1:-}"
  require_cmd kubectl
  detect_engine
  cluster_exists || die "kind cluster '$CLUSTER_NAME' is not running"

  case "$comp" in
    "")
      kube -n ao-dev logs --tail=50 -l app.kubernetes.io/part-of=agentic-orchestration --prefix=true
      ;;
    worker-daemon)
      kube -n agent-sandboxes logs --tail=200 -f deployment/worker-daemon
      ;;
    agent-sandbox-controller)
      kube -n agent-sandbox-system logs --tail=200 -f deployment/agent-sandbox-controller
      ;;
    hatchet-engine)
      kube -n ao-dev logs --tail=200 -f statefulset/hatchet-engine
      ;;
    ao-control|ao-egress|ao-acp|nono|openbao|org-context|dex|postgres|hatchet-api|hatchet-frontend|fake-llm|fake-git)
      kube -n ao-dev logs --tail=200 -f "deployment/${comp}"
      ;;
    *)
      die "unknown log target '$comp'"
      ;;
  esac
}

cmd_e2e() {
  require_cmd kubectl
  require_cmd go
  require_cmd curl
  require_cmd python3
  detect_engine
  cluster_exists || die "kind cluster '$CLUSTER_NAME' is not running (run 'make dev-up' first)"

  local ao_bin="$REPO_ROOT/control-plane/bin/ao"
  if [[ ! -x "$ao_bin" ]]; then
    build_ao_cli
  fi

  _E2E_TEMP_FIXTURES=0
  if ! kube -n ao-dev get deployment fake-llm >/dev/null 2>&1 || ! kube -n ao-dev get deployment fake-git >/dev/null 2>&1; then
    log "Enabling temporary E2E test fixtures overlay (fake-llm, fake-git) for make e2e"
    _E2E_TEMP_FIXTURES=1
    AO_DEV_E2E_FIXTURES=1
    if [[ "$SKIP_BUILD" != "1" ]]; then
      local img
      for img in "${FIXTURE_IMAGES[@]}"; do
        build_image "$img"
        load_image "$img"
      done
    fi
    apply_kustomize_stack
    wait_for_stack
  fi

  seed_e2e_tenants

  _E2E_WORKDIR="$(mktemp -d)"
  _E2E_PF_PID=""
  _E2E_EGRESS_PF_PID=""
  chmod 700 "$_E2E_WORKDIR"
  cleanup_e2e() {
    if [[ -n "${_E2E_PF_PID:-}" ]]; then
      kill "$_E2E_PF_PID" >/dev/null 2>&1 || true
    fi
    if [[ -n "${_E2E_EGRESS_PF_PID:-}" ]]; then
      kill "$_E2E_EGRESS_PF_PID" >/dev/null 2>&1 || true
    fi
    if [[ -n "${_E2E_WORKDIR:-}" ]]; then
      rm -rf "$_E2E_WORKDIR"
    fi
    if [[ "${_E2E_TEMP_FIXTURES:-0}" == "1" ]]; then
      log "Removing temporary E2E test fixtures and restoring clean local dev stack"
      AO_DEV_E2E_FIXTURES=0
      apply_kustomize_stack >/dev/null 2>&1 || true
      wait_for_stack >/dev/null 2>&1 || true
    fi
  }
  trap cleanup_e2e EXIT

  read_secret_key ao-dev ao-dev-secrets control-token > "$_E2E_WORKDIR/control-token"
  read_secret_key ao-dev ao-dev-secrets event-intake-token > "$_E2E_WORKDIR/event-intake-token"
  read_secret_key ao-dev hatchet-client-secret hatchet-api-token > "$_E2E_WORKDIR/hatchet-api-token"
  chmod 600 "$_E2E_WORKDIR/control-token" "$_E2E_WORKDIR/event-intake-token" "$_E2E_WORKDIR/hatchet-api-token"

  local hatchet_tenant hatchet_url="http://hatchet.localhost:8088"
  hatchet_tenant="$(read_secret_key ao-dev hatchet-client-secret hatchet-tenant-id)"

  local ui_ready
  ui_ready="$(kube -n ao-dev get deployment hatchet-frontend -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
  if [[ -z "$ui_ready" || "$ui_ready" == "0" ]]; then
    local pf_port
    pf_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
    kube -n ao-dev port-forward svc/hatchet-api "${pf_port}:8080" >/dev/null 2>&1 &
    _E2E_PF_PID="$!"
    hatchet_url="http://127.0.0.1:${pf_port}"
    local _
    for _ in $(seq 1 20); do
      if curl -fsS "${hatchet_url}/api/ready" >/dev/null 2>&1; then
        break
      fi
      sleep 0.5
    done
  fi

  # Port-forward svc/ao-egress on an ephemeral localhost port so flow.sandbox.network_egress_isolation
  # exercises the live ao-egress -> nono proxy path rather than skipping direct egress checks.
  local egress_pf_port egress_url egress_ready=0
  egress_pf_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
  kube -n ao-dev port-forward svc/ao-egress "${egress_pf_port}:7691" >/dev/null 2>&1 &
  _E2E_EGRESS_PF_PID="$!"
  egress_url="http://127.0.0.1:${egress_pf_port}"
  local _i
  for _i in $(seq 1 20); do
    if curl -fsS "${egress_url}/readyz" >/dev/null 2>&1; then
      egress_ready=1
      break
    fi
    sleep 0.5
  done
  if [[ "$egress_ready" != "1" ]]; then
    die "port-forward to svc/ao-egress (${egress_url}/readyz) did not become ready"
  fi

  log "Running portable E2E suite (env=local, enforce-ratchet)"
  "$ao_bin" e2e \
    --env local \
    --flows "$REPO_ROOT/e2e/flows.yaml" \
    --auth-mode oidc \
    --control-url http://ao.localhost:8793 \
    --egress-url "$egress_url" \
    --oidc-issuer http://dex.localhost:5556/dex \
    --fake-llm-url http://fake-llm.localhost:8090 \
    --fake-git-url http://fake-git.localhost:8091 \
    --org-context-url http://org-context.localhost:8092 \
    --hatchet-url "$hatchet_url" \
    --hatchet-tenant "$hatchet_tenant" \
    --hatchet-token-file "$_E2E_WORKDIR/hatchet-api-token" \
    --control-token-file "$_E2E_WORKDIR/control-token" \
    --event-intake-token-file "$_E2E_WORKDIR/event-intake-token" \
    --enforce-ratchet \
    "$@"
}

main() {
  local subcmd="${1:-}"
  shift || true
  case "$subcmd" in
    up)      cmd_up "$@" ;;
    setup)   cmd_setup "$@" ;;
    down)    cmd_down "$@" ;;
    destroy) cmd_destroy "$@" ;;
    reload)  cmd_reload "$@" ;;
    reset)   cmd_reset "$@" ;;
    status)  cmd_status "$@" ;;
    logs)    cmd_logs "$@" ;;
    e2e)     cmd_e2e "$@" ;;
    *)
      die "usage: $0 <up|setup|down|destroy|reload <component>|reset [--config|--db|--fixtures|--all|--yes]|status|logs [component]|e2e [ao e2e flags...]>"
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
