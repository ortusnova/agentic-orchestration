#!/usr/bin/env python3
"""Canonical third-party dependency pin manager, drift checker, and installer.

Single source of truth: /versions.yaml (PRODUCT.md Invariant #13).
Pure Python 3 stdlib (zero external packages).

Subcommands:
  check         Fail closed on any drift from versions.yaml, any unpinned
                external OCI image tag, or any legacy *-version.sh script.
  sync          Deterministically rewrite all consumer files from versions.yaml.
  get <path>    Print a pin value for shell scripts (e.g. oci_images.nono or
                binaries.nono.version).
  install <name> <dest-dir>
                Download, verify SHA-256 against versions.yaml, and install a
                pinned binary (nono, smolvm, ael, kind, kubectl).
  check-latest  Concurrently query upstream release feeds for pinned binaries
                and packages (network required).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import difflib
import hashlib
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
VERSIONS_PATH = REPO_ROOT / "versions.yaml"

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SHA512_RE = re.compile(r"^[0-9a-f]{128}$")
DIGEST_REF_RE = re.compile(r"^[^@\s]+:[^@\s/]+@sha256:[0-9a-f]{64}$")
FROM_RE = re.compile(r"(?i)^FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?")
YAML_IMAGE_RE = re.compile(r"^(\s*(?:-\s+)?image:\s*)(\S+)(\s*(?:#.*)?)$")


def parse_versions_yaml(path: Path = VERSIONS_PATH) -> dict[str, dict[str, dict[str, str]]]:
    """Parse our strict 3-level versions.yaml schema using stdlib only."""
    data: dict[str, dict[str, dict[str, str]]] = {}
    section: str | None = None
    entry: str | None = None
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if ":" not in stripped:
            raise ValueError(f"{path}:{lineno}: expected key: value, got {raw!r}")
        key, val = stripped.split(":", 1)
        key = key.strip()
        val = val.strip()
        if val and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if indent == 0:
            if val != "":
                raise ValueError(f"{path}:{lineno}: top-level section {key!r} must be a mapping")
            section = key
            entry = None
            data.setdefault(section, {})
        elif indent == 2:
            if section is None or val != "":
                raise ValueError(f"{path}:{lineno}: entry {key!r} must be a mapping under a section")
            entry = key
            data[section].setdefault(entry, {})
        elif indent == 4:
            if section is None or entry is None:
                raise ValueError(f"{path}:{lineno}: field {key!r} missing parent entry")
            data[section][entry][key] = val
        else:
            raise ValueError(f"{path}:{lineno}: unsupported indentation ({indent} spaces)")
    return data


def oci_ref(versions: dict, key: str) -> str:
    ent = versions["oci_images"][key]
    return f"{ent['image']}:{ent['tag']}@{ent['digest']}"


def validate_manifest(versions: dict) -> list[str]:
    errs: list[str] = []
    for req_sec in ("oci_images", "binaries", "packages"):
        if req_sec not in versions or not versions[req_sec]:
            errs.append(f"versions.yaml missing required section {req_sec!r}")
    for key, ent in versions.get("oci_images", {}).items():
        for field in ("image", "tag", "digest"):
            if not ent.get(field):
                errs.append(f"versions.yaml oci_images.{key} missing {field!r}")
        dig = ent.get("digest", "")
        if not dig.startswith("sha256:") or not SHA256_RE.match(dig.removeprefix("sha256:")):
            errs.append(f"versions.yaml oci_images.{key}.digest must be sha256:<64-hex>, got {dig!r}")
    for key, ent in versions.get("binaries", {}).items():
        if not ent.get("version"):
            errs.append(f"versions.yaml binaries.{key} missing 'version'")
        has_sum = False
        for k, v in ent.items():
            if k.startswith("sha256_"):
                has_sum = True
                if not SHA256_RE.match(v):
                    errs.append(f"versions.yaml binaries.{key}.{k} must be 64-hex sha256, got {v!r}")
            elif k.startswith("sha512_"):
                has_sum = True
                if not SHA512_RE.match(v):
                    errs.append(f"versions.yaml binaries.{key}.{k} must be 128-hex sha512, got {v!r}")
        if not has_sum:
            errs.append(f"versions.yaml binaries.{key} must pin at least one sha256_* or sha512_* checksum")
    for key, ent in versions.get("packages", {}).items():
        if not ent.get("version"):
            errs.append(f"versions.yaml packages.{key} missing 'version'")
    return errs


def replace_arg(content: str, name: str, value: str) -> str:
    pattern = re.compile(rf"^(ARG\s+{re.escape(name)}=).*$", re.MULTILINE)
    updated, count = pattern.subn(rf"\g<1>{value}", content)
    if count == 0:
        raise ValueError(f"ARG {name}= not found")
    return updated


def replace_env(content: str, name: str, value: str) -> str:
    pattern = re.compile(rf"^(\s+{re.escape(name)}:\s*).*$", re.MULTILINE)
    updated, count = pattern.subn(rf"\g<1>{value}", content)
    if count == 0:
        raise ValueError(f"workflow env {name}: not found")
    return updated


def replace_from_by_repo(content: str, repo: str, full_ref: str) -> str:
    # Matches e.g. `FROM docker.io/library/golang:<anything> [AS stage]`
    pattern = re.compile(
        rf"^(FROM\s+(?:--\S+\s+)*){re.escape(repo)}:[^\s]+(.*)$",
        re.MULTILINE,
    )
    updated, count = pattern.subn(rf"\g<1>{full_ref}\g<2>", content)
    if count == 0:
        raise ValueError(f"FROM {repo}:... not found")
    return updated


def replace_yaml_image_by_repo(content: str, repo: str, full_ref: str) -> str:
    # Also normalizes bare Docker Hub shorthand like `pgvector/pgvector:pg17`
    short_repo = repo.removeprefix("docker.io/")
    repo_alt = f"(?:{re.escape(repo)}|{re.escape(short_repo)})" if short_repo != repo else re.escape(repo)
    pattern = re.compile(
        rf"^(\s*(?:-\s+)?image:\s*){repo_alt}:[^\s]+(\s*(?:#.*)?)$",
        re.MULTILINE,
    )
    updated, count = pattern.subn(rf"\g<1>{full_ref}\g<2>", content)
    if count == 0:
        raise ValueError(f"image: {repo}:... not found")
    return updated


def replace_shell_var(content: str, var: str, value: str) -> str:
    pattern = re.compile(rf'^({re.escape(var)}=)"[^"]*"$', re.MULTILINE)
    updated, count = pattern.subn(rf'\g<1>"{value}"', content)
    if count == 0:
        raise ValueError(f'{var}="..." not found')
    return updated


def render_synced_files(repo_root: Path, versions: dict) -> dict[Path, str]:
    """Compute the canonical synced contents of every consumer file."""
    img = versions["oci_images"]
    bins = versions["binaries"]
    pkgs = versions["packages"]

    go_img = oci_ref(versions, "golang")
    node_img = oci_ref(versions, "node")
    deb_img = oci_ref(versions, "debian_slim")
    nono_img = oci_ref(versions, "nono")
    pg_img = oci_ref(versions, "pgvector")
    openbao_img = oci_ref(versions, "openbao")
    dex_img = oci_ref(versions, "dex")
    h_mig_img = oci_ref(versions, "hatchet_migrate")
    h_adm_img = oci_ref(versions, "hatchet_admin")
    h_eng_img = oci_ref(versions, "hatchet_engine")
    h_api_img = oci_ref(versions, "hatchet_api")
    h_ui_img = oci_ref(versions, "hatchet_frontend")
    as_ctrl_img = oci_ref(versions, "agent_sandbox_controller")

    def read(rel: str) -> tuple[Path, str]:
        p = repo_root / rel
        return p, p.read_text(encoding="utf-8")

    targets: dict[Path, str] = {}

    # 1. Lean OCI images (control-plane/images/*.Dockerfile)
    p, s = read("control-plane/images/ao-control.Dockerfile")
    s = replace_from_by_repo(s, img["node"]["image"], node_img)
    s = replace_from_by_repo(s, img["golang"]["image"], go_img)
    s = replace_from_by_repo(s, img["nono"]["image"], nono_img)
    s = replace_from_by_repo(s, img["debian_slim"]["image"], deb_img)
    targets[p] = s

    p, s = read("control-plane/images/ao-acp.Dockerfile")
    s = replace_from_by_repo(s, img["golang"]["image"], go_img)
    s = replace_from_by_repo(s, img["node"]["image"], node_img)
    s = replace_arg(s, "PI_CODING_AGENT_PKG", f"{pkgs['pi_coding_agent']['package']}@{pkgs['pi_coding_agent']['version']}")
    s = replace_arg(s, "AGY_VERSION", bins["agy"]["version"])
    s = replace_arg(s, "AGY_AMD64_SHA512", bins["agy"]["sha512_amd64"])
    s = replace_arg(s, "AGY_ARM64_SHA512", bins["agy"]["sha512_arm64"])
    targets[p] = s

    p, s = read("control-plane/images/ao-sandbox.Dockerfile")
    s = replace_from_by_repo(s, img["golang"]["image"], go_img)
    s = replace_from_by_repo(s, img["node"]["image"], node_img)
    s = replace_from_by_repo(s, img["debian_slim"]["image"], deb_img)
    s = replace_arg(s, "UV_VERSION", bins["uv"]["version"])
    s = replace_arg(s, "UV_SHA256_AMD64", bins["uv"]["sha256_amd64"])
    s = replace_arg(s, "UV_SHA256_ARM64", bins["uv"]["sha256_arm64"])
    targets[p] = s

    for rel in (
        "control-plane/images/org-context.Dockerfile",
        "control-plane/images/worker-daemon.Dockerfile",
        "deploy/kind/fixtures/fake-git/Dockerfile",
        "deploy/kind/fixtures/fake-llm/Dockerfile",
    ):
        p, s = read(rel)
        s = replace_from_by_repo(s, img["golang"]["image"], go_img)
        s = replace_from_by_repo(s, img["debian_slim"]["image"], deb_img)
        targets[p] = s

    # 2. Local kind manifests & dev.sh
    for rel, key in (
        ("deploy/kind/manifests/agent-sandbox/controller.yaml", "agent_sandbox_controller"),
        ("deploy/kind/manifests/dex.yaml", "dex"),
        ("deploy/kind/manifests/nono.yaml", "nono"),
        ("deploy/kind/manifests/openbao.yaml", "openbao"),
        ("deploy/kind/manifests/postgres.yaml", "pgvector"),
    ):
        p, s = read(rel)
        s = replace_yaml_image_by_repo(s, img[key]["image"], oci_ref(versions, key))
        targets[p] = s

    p, s = read("deploy/kind/manifests/hatchet.yaml")
    s = replace_yaml_image_by_repo(s, img["hatchet_migrate"]["image"], h_mig_img)
    s = replace_yaml_image_by_repo(s, img["hatchet_engine"]["image"], h_eng_img)
    s = replace_yaml_image_by_repo(s, img["hatchet_api"]["image"], h_api_img)
    s = replace_yaml_image_by_repo(s, img["hatchet_frontend"]["image"], h_ui_img)
    targets[p] = s

    p, s = read("deploy/kind/dev.sh")
    s = replace_shell_var(s, "HATCHET_ADMIN_IMAGE", h_adm_img)
    s = replace_shell_var(s, "HATCHET_MIGRATE_IMAGE", h_mig_img)
    targets[p] = s

    # 3. smol-builder layers
    p, s = read("smol-builder/layers/base/Dockerfile")
    s = replace_from_by_repo(s, img["debian_slim"]["image"], deb_img)
    targets[p] = s

    p, s = read("smol-builder/layers/go/Dockerfile")
    s = replace_arg(s, "GO_VERSION", bins["go"]["version"])
    s = replace_arg(s, "GO_SHA256_AMD64", bins["go"]["sha256_amd64"])
    s = replace_arg(s, "GO_SHA256_ARM64", bins["go"]["sha256_arm64"])
    targets[p] = s

    p, s = read("smol-builder/layers/node/Dockerfile")
    s = replace_arg(s, "NODE_VERSION", bins["node"]["version"])
    s = replace_arg(s, "NODE_SHA256_AMD64", bins["node"]["sha256_amd64"])
    s = replace_arg(s, "NODE_SHA256_ARM64", bins["node"]["sha256_arm64"])
    targets[p] = s

    p, s = read("smol-builder/layers/python/Dockerfile")
    s = replace_arg(s, "UV_VERSION", bins["uv"]["version"])
    s = replace_arg(s, "UV_SHA256_AMD64", bins["uv"]["sha256_amd64"])
    s = replace_arg(s, "UV_SHA256_ARM64", bins["uv"]["sha256_arm64"])
    s = replace_arg(s, "PYTHON_VERSION", pkgs["python"]["version"])
    targets[p] = s

    p, s = read("smol-builder/layers/rust/Dockerfile")
    s = replace_arg(s, "RUSTUP_VERSION", bins["rustup"]["version"])
    s = replace_arg(s, "RUSTUP_SHA256_AMD64", bins["rustup"]["sha256_amd64"])
    s = replace_arg(s, "RUSTUP_SHA256_ARM64", bins["rustup"]["sha256_arm64"])
    targets[p] = s

    # 4. deploy packs
    p, s = read("deploy/live-proof-pack/Dockerfile")
    s = replace_arg(s, "PASST_VERSION", pkgs["passt"]["version"])
    s = replace_arg(s, "DNSMASQ_VERSION", pkgs["dnsmasq_base"]["version"])
    s = replace_arg(s, "SMOLVM_VERSION", bins["smolvm"]["version"])
    s = replace_arg(s, "SMOLVM_SHA256", bins["smolvm"]["sha256_amd64"])
    s = replace_arg(s, "SMOLVM_SHA256_ARM64", bins["smolvm"]["sha256_arm64"])
    s = replace_arg(s, "GO_VERSION", bins["go"]["version"])
    targets[p] = s

    p, s = read("deploy/pack/agent.Dockerfile")
    s = replace_arg(s, "GOLANGCI_LINT_VERSION", bins["golangci_lint"]["version"])
    s = replace_arg(s, "GOLANGCI_LINT_SHA256", bins["golangci_lint"]["sha256_amd64"])
    s = replace_arg(s, "GOLANGCI_LINT_SHA256_ARM64", bins["golangci_lint"]["sha256_arm64"])
    s = replace_arg(s, "SHELLCHECK_VERSION", bins["shellcheck"]["version"])
    s = replace_arg(s, "SHELLCHECK_SHA256", bins["shellcheck"]["sha256_amd64"])
    s = replace_arg(s, "SHELLCHECK_SHA256_ARM64", bins["shellcheck"]["sha256_arm64"])
    targets[p] = s

    # 5. GitHub Actions workflows
    p, s = read(".github/workflows/architecture.yml")
    s = replace_env(s, "AEL_VERSION", bins["ael"]["version"])
    s = replace_env(s, "AEL_SHA256_LINUX_AMD64", bins["ael"]["sha256_amd64"])
    s = replace_env(s, "ACTIONLINT_VERSION", pkgs["actionlint"]["version"])
    targets[p] = s

    p, s = read(".github/workflows/ci.yml")
    s = replace_env(s, "GOLANGCI_LINT_VERSION", "v" + bins["golangci_lint"]["version"].lstrip("v"))
    s = replace_env(s, "GOVULNCHECK_VERSION", pkgs["govulncheck"]["version"])
    s = replace_env(s, "OPENSPEC_VERSION", pkgs["openspec"]["version"])
    s = replace_yaml_image_by_repo(s, img["pgvector"]["image"], pg_img)
    targets[p] = s

    p, s = read(".github/workflows/e2e-kind.yml")
    s = replace_env(s, "KIND_VERSION", bins["kind"]["version"])
    s = replace_env(s, "KIND_SHA256_LINUX_AMD64", bins["kind"]["sha256_amd64"])
    s = replace_env(s, "KUBECTL_VERSION", bins["kubectl"]["version"])
    s = replace_env(s, "KUBECTL_SHA256_LINUX_AMD64", bins["kubectl"]["sha256_amd64"])
    targets[p] = s

    return targets


def scan_unpinned_or_legacy(repo_root: Path, versions: dict) -> list[str]:
    """Fail closed on legacy *-version.sh scripts or unpinned external images."""
    errs: list[str] = []

    # 1. Forbid per-tool *-version.sh scripts anywhere in deploy/.
    for p in sorted((repo_root / "deploy").rglob("*-version.sh")):
        rel = p.relative_to(repo_root)
        errs.append(f"forbidden per-tool version script {rel}: declare pins exclusively in versions.yaml")

    allowed_oci = {oci_ref(versions, k) for k in versions.get("oci_images", {})}

    # 2. Scan all Dockerfiles for unpinned or unlisted external FROM images.
    dockerfiles: list[Path] = []
    for base_dir in ("control-plane/images", "deploy", "smol-builder/layers"):
        d = repo_root / base_dir
        if not d.exists():
            continue
        for p in sorted(d.rglob("*Dockerfile*")):
            if p.is_file() and "testdata" not in p.parts:
                dockerfiles.append(p)

    for df in dockerfiles:
        stages: set[str] = set()
        for lineno, raw in enumerate(df.read_text(encoding="utf-8").splitlines(), start=1):
            line = raw.strip()
            m = FROM_RE.match(line)
            if not m:
                continue
            ref, stage = m.group(1), m.group(2)
            low = ref.lower()
            if stage:
                stages.add(stage.lower())
            if low == "scratch" or ref.startswith("$") or low in stages:
                continue
            rel = df.relative_to(repo_root)
            if not DIGEST_REF_RE.match(ref):
                errs.append(f"{rel}:{lineno}: unpinned external FROM image {ref!r} (must be repo:tag@sha256:...)")
            elif ref not in allowed_oci:
                errs.append(f"{rel}:{lineno}: external FROM image {ref!r} is not declared in versions.yaml")

    # 3. Scan K8s manifests & GitHub workflows for unpinned or unlisted external `image:` refs.
    yaml_files: list[Path] = []
    for glob_root, pattern in (
        (repo_root / "deploy/kind/manifests", "*.yaml"),
        (repo_root / "deploy/kind/overlays", "*.yaml"),
        (repo_root / ".github/workflows", "*.yml"),
    ):
        if glob_root.exists():
            for p in sorted(glob_root.rglob(pattern)):
                if p.name == "crds.yaml":
                    continue
                yaml_files.append(p)

    for yf in yaml_files:
        for lineno, raw in enumerate(yf.read_text(encoding="utf-8").splitlines(), start=1):
            m = YAML_IMAGE_RE.match(raw)
            if not m:
                continue
            ref = m.group(2).strip().strip("'\"")
            if not ref or ref.startswith("$") or ref.startswith("localhost/ao-dev/"):
                continue
            rel = yf.relative_to(repo_root)
            if not DIGEST_REF_RE.match(ref):
                errs.append(f"{rel}:{lineno}: unpinned external image {ref!r} (must be repo:tag@sha256:...)")
            elif ref not in allowed_oci:
                errs.append(f"{rel}:{lineno}: external image {ref!r} is not declared in versions.yaml")

    return errs


def cmd_check(repo_root: Path) -> int:
    versions = parse_versions_yaml(repo_root / "versions.yaml")
    errs = validate_manifest(versions)
    errs.extend(scan_unpinned_or_legacy(repo_root, versions))

    targets = render_synced_files(repo_root, versions)
    drifted: list[str] = []
    for path, want in sorted(targets.items()):
        got = path.read_text(encoding="utf-8")
        if got != want:
            rel = str(path.relative_to(repo_root))
            drifted.append(rel)
            diff = "".join(
                difflib.unified_diff(
                    got.splitlines(keepends=True),
                    want.splitlines(keepends=True),
                    fromfile=f"{rel} (current)",
                    tofile=f"{rel} (versions.yaml)",
                    n=1,
                )
            )
            errs.append(f"drift in {rel} (run `make deps-sync`):\n{diff.rstrip()}")

    if errs:
        for e in errs:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1
    print(f"deps-check: ok ({len(versions['oci_images'])} oci images, {len(versions['binaries'])} binaries, {len(versions['packages'])} packages, {len(targets)} synced files)")
    return 0


def cmd_sync(repo_root: Path) -> int:
    versions = parse_versions_yaml(repo_root / "versions.yaml")
    errs = validate_manifest(versions)
    if errs:
        for e in errs:
            print(f"ERROR: {e}", file=sys.stderr)
        return 1
    targets = render_synced_files(repo_root, versions)
    changed = 0
    for path, want in sorted(targets.items()):
        got = path.read_text(encoding="utf-8")
        if got != want:
            path.write_text(want, encoding="utf-8")
            print(f"updated {path.relative_to(repo_root)}")
            changed += 1
    print(f"deps-sync: ok ({changed} file(s) updated)")
    return 0


def cmd_get(repo_root: Path, key_path: str) -> int:
    versions = parse_versions_yaml(repo_root / "versions.yaml")
    parts = key_path.split(".")
    if len(parts) == 2 and parts[0] == "oci_images":
        print(oci_ref(versions, parts[1]))
        return 0
    cur: object = versions
    for part in parts:
        if not isinstance(cur, dict) or part not in cur:
            print(f"ERROR: unknown versions.yaml path {key_path!r}", file=sys.stderr)
            return 1
        cur = cur[part]
    if not isinstance(cur, str):
        print(f"ERROR: path {key_path!r} is a mapping, specify a leaf field", file=sys.stderr)
        return 1
    print(cur)
    return 0


def normalize_arch(raw: str | None = None) -> str:
    m = (raw or platform.machine()).lower()
    if m in ("x86_64", "amd64"):
        return "amd64"
    if m in ("aarch64", "arm64"):
        return "arm64"
    raise ValueError(f"unsupported architecture: {m}")


def cmd_install(repo_root: Path, name: str, dest_dir: Path, arch_override: str | None = None) -> int:
    versions = parse_versions_yaml(repo_root / "versions.yaml")
    if name not in versions.get("binaries", {}):
        print(f"ERROR: unknown binary {name!r} in versions.yaml", file=sys.stderr)
        return 1
    ent = versions["binaries"][name]
    arch = normalize_arch(arch_override)
    sum_key = f"sha256_{arch}"
    expected_sha = ent.get(sum_key, "")
    if not expected_sha:
        print(f"ERROR: binaries.{name} has no {sum_key} pin in versions.yaml", file=sys.stderr)
        return 1
    ver = ent["version"]

    dest_dir.mkdir(parents=True, exist_ok=True)
    bin_path = dest_dir / name
    pin_path = dest_dir / f"{name}.pin"
    want_pin = f"{ver} {expected_sha}\n"
    if bin_path.is_file() and os.access(bin_path, os.X_OK) and pin_path.is_file() and pin_path.read_text(encoding="utf-8") == want_pin:
        return 0

    if name == "nono":
        gnu_arch = "x86_64" if arch == "amd64" else "aarch64"
        base = os.environ.get("NONO_RELEASES", f"https://github.com/{ent['repo']}/releases/download")
        url = f"{base}/v{ver}/nono-v{ver}-{gnu_arch}-unknown-linux-gnu.tar.gz"
        mode = "tar_member"
        member = "nono"
    elif name == "smolvm":
        smol_arch = "x86_64" if arch == "amd64" else "arm64"
        base = os.environ.get("SMOLVM_RELEASES", f"https://github.com/{ent['repo']}/releases/download")
        url = f"{base}/v{ver}/smolvm-{ver}-linux-{smol_arch}.tar.gz"
        mode = "tar_dir"
        member = "smolvm"
    elif name == "ael":
        gnu_arch = "x86_64" if arch == "amd64" else "aarch64"
        url = f"https://github.com/{ent['repo']}/releases/download/{ver}/ael-{gnu_arch}-unknown-linux-gnu.tar.gz"
        mode = "tar_member"
        member = "ael"
    elif name == "kind":
        url = f"https://kind.sigs.k8s.io/dl/{ver}/kind-linux-{arch}"
        mode = "raw"
        member = "kind"
    elif name == "kubectl":
        url = f"https://dl.k8s.io/release/{ver}/bin/linux/{arch}/kubectl"
        mode = "raw"
        member = "kubectl"
    else:
        print(f"ERROR: install recipe not implemented for {name!r}", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix=f"ao-install-{name}-") as td:
        tmp_file = Path(td) / "download"
        try:
            urllib.request.urlretrieve(url, tmp_file)
        except Exception as exc:
            print(f"ERROR: download {url}: {exc}", file=sys.stderr)
            return 1

        digest = hashlib.sha256(tmp_file.read_bytes()).hexdigest()
        if digest != expected_sha:
            print(f"ERROR: {name} v{ver} SHA-256 mismatch: got {digest}, want {expected_sha}", file=sys.stderr)
            return 1

        if mode == "raw":
            shutil.copy2(tmp_file, bin_path)
            bin_path.chmod(0o755)
        elif mode == "tar_member":
            with tarfile.open(tmp_file, "r:gz") as tf:
                found = None
                for m in tf.getmembers():
                    if Path(m.name).name == member and m.isfile():
                        found = m
                        break
                if found is None:
                    print(f"ERROR: archive for {name} contains no {member!r} binary", file=sys.stderr)
                    return 1
                extracted = tf.extractfile(found)
                assert extracted is not None
                bin_path.write_bytes(extracted.read())
                bin_path.chmod(0o755)
        elif mode == "tar_dir":
            opt_dir = dest_dir / f".{name}-dist"
            if opt_dir.exists():
                shutil.rmtree(opt_dir)
            opt_dir.mkdir(parents=True)
            with tarfile.open(tmp_file, "r:gz") as tf:
                # Strip single top-level directory safely without path traversal.
                for m in tf.getmembers():
                    parts = Path(m.name).parts
                    if len(parts) <= 1:
                        continue
                    rel = Path(*parts[1:])
                    if rel.is_absolute() or ".." in rel.parts:
                        raise ValueError(f"unsafe tar path: {m.name}")
                    dst = opt_dir / rel
                    if m.isdir():
                        dst.mkdir(parents=True, exist_ok=True)
                    elif m.isfile():
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        fobj = tf.extractfile(m)
                        assert fobj is not None
                        dst.write_bytes(fobj.read())
                        dst.chmod(m.mode & 0o777)
            real_bin = opt_dir / member
            if not real_bin.is_file():
                print(f"ERROR: extracted {name} archive missing {member}", file=sys.stderr)
                return 1
            if bin_path.exists() or bin_path.is_symlink():
                bin_path.unlink()
            bin_path.symlink_to(real_bin)

    pin_path.write_text(want_pin, encoding="utf-8")
    return 0


def _http_json(url: str, gh_token: str = "") -> object:
    headers = {"User-Agent": "agentic-orchestration-deps-check"}
    if gh_token and "api.github.com" in url:
        headers["Authorization"] = f"Bearer {gh_token}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _gh_latest_tag(repo: str, gh_token: str) -> str:
    data = _http_json(f"https://api.github.com/repos/{repo}/releases/latest", gh_token)
    assert isinstance(data, dict)
    return str(data.get("tag_name", "")).strip()


def _norm_ver(v: str) -> str:
    return v.strip().lstrip("v")


def cmd_check_latest(repo_root: Path) -> int:
    versions = parse_versions_yaml(repo_root / "versions.yaml")
    gh_token = os.environ.get("GH_TOKEN", "").strip()
    if not gh_token and shutil.which("gh"):
        try:
            gh_token = subprocess.check_output(["gh", "auth", "token"], text=True, stderr=subprocess.DEVNULL).strip()
        except Exception:
            gh_token = ""

    checks: list[tuple[str, str, callable]] = []
    for name in ("smolvm", "nono", "uv", "golangci_lint", "shellcheck", "kind"):
        ent = versions["binaries"][name]
        checks.append((f"binaries.{name}", ent["version"], lambda r=ent["repo"]: _gh_latest_tag(r, gh_token)))

    checks.append((
        "packages.actionlint",
        versions["packages"]["actionlint"]["version"],
        lambda: _gh_latest_tag(versions["packages"]["actionlint"]["repo"], gh_token),
    ))

    def latest_go() -> str:
        data = _http_json("https://go.dev/dl/?mode=json")
        assert isinstance(data, list)
        for rel in data:
            if rel.get("stable"):
                return str(rel["version"]).removeprefix("go")
        raise RuntimeError("no stable Go release found")

    def latest_node_lts() -> str:
        data = _http_json("https://nodejs.org/dist/index.json")
        assert isinstance(data, list)
        for rel in data:
            if rel.get("lts"):
                return str(rel["version"]).lstrip("v")
        raise RuntimeError("no Node LTS release found")

    checks.append(("binaries.go", versions["binaries"]["go"]["version"], latest_go))
    checks.append(("binaries.node", versions["binaries"]["node"]["version"], latest_node_lts))

    failures: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = {pool.submit(fn): (label, pinned) for label, pinned, fn in checks}
        for fut in concurrent.futures.as_completed(futs):
            label, pinned = futs[fut]
            try:
                latest = fut.result()
            except Exception as exc:
                failures.append(f"{label}: fetch failed: {exc}")
                continue
            if _norm_ver(latest) != _norm_ver(pinned):
                failures.append(f"{label}: pinned {pinned}, latest stable is {latest}")
            else:
                print(f"ok: {label} ({pinned})")

    if failures:
        for f in sorted(failures):
            print(f"OUTDATED: {f}", file=sys.stderr)
        return 1
    print(f"deps check-latest: ok ({len(checks)} pins current)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Canonical versions.yaml checker, syncer, and installer")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")
    sub.add_parser("sync")
    p_get = sub.add_parser("get")
    p_get.add_argument("path")
    p_inst = sub.add_parser("install")
    p_inst.add_argument("name")
    p_inst.add_argument("dest_dir", type=Path)
    p_inst.add_argument("--arch", default=None)
    sub.add_parser("check-latest")
    args = parser.parse_args(argv)

    if args.cmd == "check":
        return cmd_check(args.repo_root)
    if args.cmd == "sync":
        return cmd_sync(args.repo_root)
    if args.cmd == "get":
        return cmd_get(args.repo_root, args.path)
    if args.cmd == "install":
        return cmd_install(args.repo_root, args.name, args.dest_dir, args.arch)
    if args.cmd == "check-latest":
        return cmd_check_latest(args.repo_root)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
