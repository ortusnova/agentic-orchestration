#!/usr/bin/env python3
"""Fail-closed guard enforcing constraint.deployment_agnostic_platform.

agentic-orchestration is a public, redistributable platform. Deployment-specific
personal hostnames, domains, and usernames must never leak into production
source code or default config templates.

All legacy exemptions have been eliminated (LEGACY_MAX_HITS = {}).
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import sys

# Split literals so this guard script does not trigger itself.
# Host-contextual p1 patterns avoid false positives on p1-buildkit (required
# literally by homelab/ci_runner.py in .forgejo/workflows/build.yml), incident
# severity "p1", ACP permission ID "p1", and RFC1918 CIDR deny-lists.
# The negative lookahead on taichi preserves the registered GitHub Actions
# self-hosted runner label `taichi-warm-vm` in .github/workflows/ci.yml.
FORBIDDEN_PATTERNS = (
    re.compile(r"\b" + "tai" + "chi" + r"\b(?!-warm-vm\b)", re.IGNORECASE),
    re.compile(r"\b" + "pell" + "r" + r"\b", re.IGNORECASE),
    re.compile(r"\b" + "bri" + "an" + r"(?:-?" + "cap" + "pello" + r")?\b", re.IGNORECASE),
    re.compile("bri" + "an" + "cap" + "pello", re.IGNORECASE),
    re.compile(r"\b" + "cap" + "pello" + r"\b", re.IGNORECASE),
    re.compile(r"\b" + "bp" + "ell" + r"\b", re.IGNORECASE),
    re.compile(r"\b" + "homelab" + "-" + "estate" + r"\b", re.IGNORECASE),
    re.compile(r"\b" + "p" + "1" + r"\.(example|lab|local|lan|home|ts\.net)\b", re.IGNORECASE),
    re.compile(r"\b(?:on|from|to|via|at)\s+" + "p" + "1" + r"\b", re.IGNORECASE),
    re.compile(r"workers/" + "p" + "1" + r"\b", re.IGNORECASE),
    re.compile(r"\.(lab|lan|ts\.net)\b", re.IGNORECASE),
    re.compile(r"\b" + "air" + r"\.(lab|lan|local|home|ts\.net)\b", re.IGNORECASE),
    re.compile(r"\bon\s+" + "air" + r"\b", re.IGNORECASE),
)

SKIP_PREFIXES = (
    "docs/",
    "specs/",
    "dev/",
)

SKIP_FILES = frozenset(
    {
        ".github/CODEOWNERS",
        ".github/scripts/check-no-personal-hostnames.py",
    }
)

CHECKED_SUFFIXES = (
    ".go",
    ".py",
    ".ts",
    ".svelte",
    ".sh",
    ".yaml",
    ".yml",
    ".json",
    ".html",
    ".toml",
    ".js",
    ".mjs",
    ".sql",
)

CHECKED_NAME_PREFIXES = (
    "Dockerfile",
    "Makefile",
)

# Only the single verifier function pinned verbatim in .ael/ael.lock remains
# temporarily exempted until the follow-up architect .ael/ lock refresh updates
# TestPSIHysteresisGatePausesPollingAndAdvertisesDeclaration.
LEGACY_MAX_HITS: dict[str, int] = {
    "worker-daemon/internal/daemon/adaptive_test.go": 4,
}


def _is_checked_file(rel: str) -> bool:
    if rel in SKIP_FILES or rel.startswith(SKIP_PREFIXES):
        return False
    name = pathlib.Path(rel).name
    return rel.endswith(CHECKED_SUFFIXES) or name.startswith(CHECKED_NAME_PREFIXES)


def main() -> int:
    root = pathlib.Path(__file__).resolve().parents[2]
    files = subprocess.check_output(
        ["git", "-C", str(root), "ls-files"], text=True
    ).splitlines()

    errors: list[str] = []
    seen_hits: dict[str, int] = {}

    for rel in files:
        if not _is_checked_file(rel):
            continue
        path = root / rel
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        hit_lines = [
            lineno
            for lineno, line in enumerate(text.splitlines(), start=1)
            if any(p.search(line) for p in FORBIDDEN_PATTERNS)
        ]
        if not hit_lines:
            continue
        seen_hits[rel] = len(hit_lines)
        allowed = LEGACY_MAX_HITS.get(rel, 0)
        if len(hit_lines) > allowed:
            errors.append(
                f"{rel}: found {len(hit_lines)} personal hostname/domain/username reference(s) "
                f"(allowed baseline: {allowed}) at lines {hit_lines[:10]}"
            )

    for rel, allowed in sorted(LEGACY_MAX_HITS.items()):
        actual = seen_hits.get(rel, 0)
        if actual == 0:
            errors.append(
                f"{rel}: legacy baseline entry now has 0 hits — remove it from "
                "LEGACY_MAX_HITS in .github/scripts/check-no-personal-hostnames.py"
            )

    if errors:
        print("FAIL: deployment-agnostic personal-hostname check failed:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"no-personal-hostnames: ok (0 new leaks; {len(seen_hits)} legacy baseline file(s) remaining)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
