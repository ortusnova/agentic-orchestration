#!/usr/bin/env python3
"""Fail-closed ratchet enforcing constraint.deployment_agnostic_platform.

agentic-orchestration is a public, redistributable platform. Deployment-specific
personal hostnames and domains must never leak into production source code or
default config templates.

Existing legacy leaks are pinned to an exact per-file maximum count below so
that zero new leaks can be introduced while Steps A-C eliminate the remaining
references. Remove entries as files reach zero hits.
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import sys

# Split literals so this guard script does not trigger itself.
FORBIDDEN_PATTERNS = (
    re.compile(r"\b" + "tai" + "chi" + r"\b", re.IGNORECASE),
    re.compile(r"\b" + "pellr" + r"\." + "com" + r"\b", re.IGNORECASE),
)

SKIP_PREFIXES = (
    "docs/",
    "specs/",
    ".github/",
    "dev/",
    "deploy/environments/",
)

CHECKED_SUFFIXES = (".go", ".py", ".ts", ".svelte", ".sh", ".yaml", ".yml", ".json")

# Legacy baseline (strict upper bound per file; ratchet down to zero in Steps A-C).
LEGACY_MAX_HITS: dict[str, int] = {
    "control-plane/egress/llm-gateway.json": 4,
    "control-plane/livetest/run.sh": 1,
    "deploy/deploy.sh": 5,
    "deploy/homelab-inputs.sh": 1,
    "deploy/merges.py": 1,
    "deploy/worker-config.sh": 2,
    "workbench/src/workbench/ao_cli.py": 1,
    "workbench/src/workbench/config.py": 1,
    "workbench/src/workbench/fleet.py": 1,
    "workbench/src/workbench/interactive_sessions.py": 3,
    "worker-daemon/internal/config/config.go": 1,
    "worker-daemon/internal/interactive/hatchet.go": 1,
    "worker-daemon/internal/interactive/lease.go": 1,
    "worker-daemon/internal/interactive/types.go": 3,
}


def _is_test_file(rel: str) -> bool:
    name = pathlib.Path(rel).name
    return (
        rel.endswith("_test.go")
        or "/tests/" in rel
        or "/testdata/" in rel
        or (rel.startswith("deploy/") and name.startswith("test-"))
    )


def main() -> int:
    root = pathlib.Path(__file__).resolve().parents[2]
    files = subprocess.check_output(
        ["git", "-C", str(root), "ls-files"], text=True
    ).splitlines()

    errors: list[str] = []
    seen_hits: dict[str, int] = {}

    for rel in files:
        if rel.startswith(SKIP_PREFIXES) or _is_test_file(rel):
            continue
        if not rel.endswith(CHECKED_SUFFIXES):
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
                f"{rel}: found {len(hit_lines)} personal hostname/domain reference(s) "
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
