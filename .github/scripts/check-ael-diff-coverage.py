#!/usr/bin/env python3
"""Diff-scoped AEL coverage ratchet for multi-module manifest external deps,
new SQL migrations, and new Go package directories.

Non-AST asset ownership (`.sql`, `.svelte`, `.sh`, `Dockerfile`, `Makefile`,
`deploy/**`, `control-plane/images/**`, `pkg/workclass/presets/*.json`) is
enforced natively by `ortusnova/ael` via `[ael] track_assets` in `.ael/kcl.mod`
and `ael vet --fail-on all`. This script closes the remaining manifest-level
external dependency and new-package/migration diff checks (tracked upstream in
0xff-ai/ael#126) without hardcoding a duplicate component map.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from typing import Iterable


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Translate a repo-relative AEL glob (`*` single-segment, `**` multi-segment)
    into an anchored regular expression matching normalized `/` paths."""
    pat = pattern.lstrip("./")
    i = 0
    n = len(pat)
    out: list[str] = ["^"]
    while i < n:
        ch = pat[i]
        if ch == "*":
            if i + 1 < n and pat[i + 1] == "*":
                if i + 2 < n and pat[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                else:
                    out.append(".*")
                    i += 2
            else:
                out.append("[^/]*")
                i += 1
        elif ch == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(ch))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def path_matches_globs(path: str, globs: Iterable[str]) -> bool:
    norm = path.replace("\\", "/").lstrip("./")
    return any(glob_to_regex(g).match(norm) is not None for g in globs)


def run_cmd(cmd: list[str], cwd: Path, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        text=True,
        capture_output=True,
        check=check,
    )


def load_ael_model(repo_root: Path, ael_bin: str) -> tuple[list[tuple[str, str]], set[str]]:
    """Query `.ael/` ownership globs and external package bindings via `ael inspect --all --json`."""
    proc = run_cmd([ael_bin, "--no-daemon", "inspect", "--all", "--json"], cwd=repo_root, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"`{ael_bin} --no-daemon inspect --all --json` failed (exit {proc.returncode}):\n"
            f"{proc.stderr.strip() or proc.stdout.strip()}"
        )
    data = json.loads(proc.stdout)
    matches = data.get("matches") or []
    owned_globs: list[tuple[str, str]] = []
    external_packages: set[str] = set()
    for item in matches:
        entity = item.get("entity") or {}
        key = entity.get("key") or {}
        if key.get("kind") != "component":
            continue
        comp_id = str(key.get("id") or "")
        comp_body = (entity.get("body") or {}).get("Component") or {}
        binding = item.get("impl_binding") or {}
        if comp_body.get("external"):
            if comp_id:
                external_packages.add(comp_id)
            for pkg in binding.get("packages") or []:
                external_packages.add(str(pkg))
        else:
            for glob in binding.get("owns") or []:
                owned_globs.append((comp_id, str(glob)))

    allowlist_path = repo_root / ".ael" / "external-deps-allowlist.txt"
    if allowlist_path.is_file():
        for raw_line in allowlist_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if line:
                external_packages.add(line)

    return owned_globs, external_packages


def parse_go_work_modules(repo_root: Path) -> set[str]:
    """Return local Go module paths declared across `go.work` and `**/go.mod`."""
    local_modules: set[str] = set()
    for mod_path in repo_root.rglob("go.mod"):
        if "node_modules" in mod_path.parts or ".git" in mod_path.parts:
            continue
        for line in mod_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            stripped = line.strip()
            if stripped.startswith("module "):
                parts = stripped.split()
                if len(parts) >= 2:
                    local_modules.add(parts[1].strip('"'))
                break
    return local_modules


def parse_go_mod_direct_deps(text: str) -> set[str]:
    """Parse direct (non-`// indirect`) module paths from a `go.mod` file."""
    deps: set[str] = set()
    in_require = False
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("//"):
            continue
        is_indirect = "// indirect" in line
        code = line.split("//", 1)[0].strip()
        if not code:
            continue
        if in_require:
            if code.startswith(")"):
                in_require = False
                continue
            if not is_indirect:
                parts = code.split()
                if parts:
                    deps.add(parts[0].strip('"'))
            continue
        if code.startswith("require (") or code == "require(":
            in_require = True
            continue
        if code.startswith("require "):
            rest = code[len("require ") :].strip()
            if rest.startswith("("):
                in_require = True
                continue
            if not is_indirect:
                parts = rest.split()
                if parts:
                    deps.add(parts[0].strip('"'))
    return deps


def parse_package_json_deps(text: str) -> set[str]:
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return set()
    deps = data.get("dependencies")
    if not isinstance(deps, dict):
        return set()
    return {str(k).strip() for k in deps.keys() if str(k).strip()}


PEP508_NAME_RE = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")


def normalize_python_pkg(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name.strip().lower())


def parse_pyproject_deps(text: str) -> set[str]:
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError:
        return set()
    project = data.get("project")
    if not isinstance(project, dict):
        return set()
    raw_deps = project.get("dependencies")
    if not isinstance(raw_deps, list):
        return set()
    deps: set[str] = set()
    for item in raw_deps:
        if not isinstance(item, str):
            continue
        m = PEP508_NAME_RE.match(item)
        if m:
            deps.add(normalize_python_pkg(m.group(1)))
    return deps


def external_dep_is_bound(dep: str, kind: str, bound_packages: set[str]) -> bool:
    if kind == "python":
        norm_dep = normalize_python_pkg(dep)
        for pkg in bound_packages:
            if normalize_python_pkg(pkg) == norm_dep:
                return True
        return False
    # Go and TypeScript/JS: exact match or path-prefix match (`pkg/...`).
    for pkg in bound_packages:
        if dep == pkg or dep.startswith(pkg + "/"):
            return True
    return False


def git_show_file(repo_root: Path, rev: str, path: str) -> str | None:
    proc = run_cmd(["git", "show", f"{rev}:{path}"], cwd=repo_root, check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout


def git_name_status(repo_root: Path, args: list[str]) -> list[tuple[str, str]]:
    proc = run_cmd(["git", "diff", "--name-status", "--find-renames", *args], cwd=repo_root, check=True)
    out: list[tuple[str, str]] = []
    for raw in proc.stdout.splitlines():
        if not raw.strip():
            continue
        parts = raw.split("\t")
        status = parts[0]
        if status.startswith(("R", "C")) and len(parts) >= 3:
            out.append((status[0], parts[2]))
        elif len(parts) >= 2:
            out.append((status[0], parts[1]))
    return out


def collect_changed_paths(repo_root: Path, base: str, include_worktree: bool) -> dict[str, set[str]]:
    """Return mapping `path -> set(status_letters)` across `<base>...HEAD` and optionally worktree."""
    statuses: dict[str, set[str]] = {}

    def record(status: str, path: str) -> None:
        norm = path.replace("\\", "/").lstrip("./")
        statuses.setdefault(norm, set()).add(status)

    for st, path in git_name_status(repo_root, [f"{base}...HEAD"]):
        record(st, path)

    if include_worktree:
        for st, path in git_name_status(repo_root, ["--cached"]):
            record(st, path)
        for st, path in git_name_status(repo_root, []):
            record(st, path)
        untracked = run_cmd(
            ["git", "ls-files", "--others", "--exclude-standard"], cwd=repo_root, check=True
        )
        for raw in untracked.stdout.splitlines():
            p = raw.strip()
            if p:
                record("A", p)
    return statuses


def read_target_file(repo_root: Path, path: str, include_worktree: bool) -> str | None:
    if include_worktree:
        fs_path = repo_root / path
        if fs_path.is_file():
            return fs_path.read_text(encoding="utf-8", errors="ignore")
        return None
    return git_show_file(repo_root, "HEAD", path)


def base_go_package_dirs(repo_root: Path, base: str) -> set[str]:
    proc = run_cmd(["git", "ls-tree", "-r", "--name-only", base], cwd=repo_root, check=True)
    dirs: set[str] = set()
    for line in proc.stdout.splitlines():
        p = line.strip()
        if p.endswith(".go") and not p.endswith("_test.go"):
            dirs.add(str(Path(p).parent).replace("\\", "/"))
    return dirs


def base_files_set(repo_root: Path, base: str) -> set[str]:
    proc = run_cmd(["git", "ls-tree", "-r", "--name-only", base], cwd=repo_root, check=True)
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


def check_diff_coverage(
    repo_root: Path,
    base: str,
    include_worktree: bool = False,
    ael_bin: str = "ael",
) -> list[str]:
    """Run all diff-scoped coverage checks and return a list of violation messages."""
    violations: list[str] = []
    owned_pairs, external_packages = load_ael_model(repo_root, ael_bin)
    owned_globs = [glob for _, glob in owned_pairs]
    local_go_modules = parse_go_work_modules(repo_root)

    changed = collect_changed_paths(repo_root, base, include_worktree)
    if not changed:
        return []

    base_files = base_files_set(repo_root, base)
    base_go_dirs = base_go_package_dirs(repo_root, base)

    for path, status_set in sorted(changed.items()):
        if status_set == {"D"}:
            continue
        parts = Path(path).parts
        if "node_modules" in parts or "testdata" in parts or ".git" in parts:
            continue

        # 1. Newly added direct external dependencies in manifests (zero blanket `.ael/` bypass).
        name = Path(path).name
        if name in {"go.mod", "package.json", "pyproject.toml"}:
            after_text = read_target_file(repo_root, path, include_worktree)
            if after_text is not None:
                before_text = git_show_file(repo_root, base, path) or ""
                if name == "go.mod":
                    before_deps = parse_go_mod_direct_deps(before_text)
                    after_deps = parse_go_mod_direct_deps(after_text)
                    added = sorted(after_deps - before_deps - local_go_modules)
                    kind = "go"
                elif name == "package.json":
                    before_deps = parse_package_json_deps(before_text)
                    after_deps = parse_package_json_deps(after_text)
                    added = sorted(after_deps - before_deps)
                    kind = "js"
                else:
                    before_deps = parse_pyproject_deps(before_text)
                    after_deps = parse_pyproject_deps(after_text)
                    added = sorted(after_deps - before_deps)
                    kind = "python"
                for dep in added:
                    if not external_dep_is_bound(dep, kind, external_packages):
                        violations.append(
                            f"unmodeled external dependency `{dep}` added in `{path}`: "
                            "bind it in `.ael/` external component `packages` or `.ael/external-deps-allowlist.txt`"
                        )

        # 2. Newly added SQL migrations must be covered by an `.ael/` component `owns` glob.
        if path.endswith(".sql") and "migrations" in parts and path not in base_files:
            if not path_matches_globs(path, owned_globs):
                violations.append(
                    f"newly added SQL migration `{path}` is not owned by any `.ael/` component `owns` glob"
                )

        # 3. Newly created Go package directories must be covered by an `.ael/` component `owns` glob.
        if path.endswith(".go") and not path.endswith("_test.go"):
            pkg_dir = str(Path(path).parent).replace("\\", "/")
            if pkg_dir not in base_go_dirs and not path_matches_globs(path, owned_globs):
                violations.append(
                    f"new Go package directory `{pkg_dir}` (`{path}`) is not owned by any `.ael/` component `owns` glob"
                )

    # 4. Prevent recursive `**` globs from creeping back onto source-code components.
    # Only explicitly exempted non-package tooling/deploy trees may use `**`.
    exempt_recursive_globs = {"deploy/**", ".github/**"}
    for comp_id, glob_pat in owned_pairs:
        if "**" in glob_pat and glob_pat not in exempt_recursive_globs:
            violations.append(
                f"recursive `**` ownership glob `{glob_pat}` on component `{comp_id}` is forbidden; "
                "use explicit single-level `*` package globs so new packages fail closed on bind/unowned-file"
            )

    return violations


def resolve_default_base(repo_root: Path) -> str:
    for ref in ("origin/main", "main"):
        proc = run_cmd(["git", "merge-base", ref, "HEAD"], cwd=repo_root, check=False)
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    return "HEAD"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Diff-scoped AEL ratchet for manifest external deps, new SQL migrations, and new Go packages."
    )
    parser.add_argument("--root", default=".", help="Repository root directory")
    parser.add_argument("--base", default=None, help="Base git ref/commit (default: merge-base with origin/main or main)")
    parser.add_argument(
        "--include-worktree",
        action="store_true",
        help="Also inspect staged, unstaged, and untracked working-tree changes",
    )
    parser.add_argument(
        "--ael-bin",
        default=os.environ.get("AEL_BIN", "ael"),
        help="Path to the ael binary (default: $AEL_BIN or `ael`)",
    )
    args = parser.parse_args(argv)

    repo_root = Path(args.root).resolve()
    base = args.base or resolve_default_base(repo_root)
    try:
        violations = check_diff_coverage(
            repo_root=repo_root,
            base=base,
            include_worktree=args.include_worktree,
            ael_bin=args.ael_bin,
        )
    except Exception as exc:
        print(f"ael-diff-coverage: ERROR: {exc}", file=sys.stderr)
        return 2

    if violations:
        print(f"ael-diff-coverage: FAILED ({len(violations)} violation(s) against base {base[:12]}):", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        return 1

    print(f"ael-diff-coverage: ok (base={base[:12]}, worktree={args.include_worktree})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
