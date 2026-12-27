#!/usr/bin/env python3
"""Fail-closed repo-wide guard forbidding retired orchestrator names.

Every tracked file path and file body in agentic-orchestration must contain
zero case-insensitive references to retired orchestrator identifiers.
There are no skip lists or exemptions.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import subprocess
import sys

# Construct banned tokens dynamically so this guard script itself contains zero
# literal matches when scanned by itself or by `git grep -i`.
RETIRED_TOKENS: tuple[str, ...] = (
    "sor" + "tie",
)

FORBIDDEN_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(re.escape(tok), re.IGNORECASE) for tok in RETIRED_TOKENS
)


def list_tracked_files(root: pathlib.Path, pathspecs: list[str] | None = None) -> list[str]:
    cmd = ["git", "-C", str(root), "ls-files", "-z"]
    if pathspecs:
        cmd.append("--")
        cmd.extend(pathspecs)
    proc = subprocess.run(cmd, capture_output=True, check=False)
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git ls-files failed (exit {proc.returncode}): {stderr}")
    raw = proc.stdout.decode("utf-8", errors="surrogateescape")
    return [entry for entry in raw.split("\0") if entry]


def scan_file(root: pathlib.Path, rel: str) -> list[str]:
    errors: list[str] = []
    if any(p.search(rel) for p in FORBIDDEN_PATTERNS):
        errors.append(f"{rel}: file path contains retired orchestrator name")

    path = root / rel
    if not path.is_file() or path.is_symlink():
        return errors

    data = path.read_bytes()
    text = data.decode("utf-8", errors="ignore")
    hit_lines = [
        lineno
        for lineno, line in enumerate(text.splitlines(), start=1)
        if any(p.search(line) for p in FORBIDDEN_PATTERNS)
    ]
    if hit_lines:
        errors.append(
            f"{rel}: found {len(hit_lines)} retired orchestrator name reference(s) "
            f"at lines {hit_lines[:10]}"
        )
    return errors


def scan_repo(root: pathlib.Path, pathspecs: list[str] | None = None) -> list[str]:
    files = list_tracked_files(root, pathspecs)
    errors: list[str] = []
    for rel in files:
        errors.extend(scan_file(root, rel))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fail closed if any tracked file path or content contains a retired orchestrator name."
    )
    parser.add_argument(
        "--root",
        type=pathlib.Path,
        default=pathlib.Path(__file__).resolve().parents[2],
        help="Repository root to scan (defaults to this repository).",
    )
    parser.add_argument(
        "pathspecs",
        nargs="*",
        help="Optional git ls-files pathspecs to scope the scan (defaults to all tracked files).",
    )
    args = parser.parse_args(argv)

    try:
        errors = scan_repo(args.root, args.pathspecs or None)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if errors:
        print(
            "ERROR: retired orchestrator name reference(s) detected in tracked files:",
            file=sys.stderr,
        )
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print("check-no-retired-names: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
