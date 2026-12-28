#!/usr/bin/env python3
"""Monotonic Ratchet Guard & Base-Branch CODEOWNERS Approval Gate.

Allows autonomous agents and contributors to monotonically tighten numeric
performance, coverage, and resource budgets freely without human review, while
failing closed on ANY loosening (higher ceiling, lower floor, deleted metric or
flow) OR ANY edit to CODEOWNERS-protected governance paths unless a verified
non-bot human CODEOWNER `APPROVED` review exists on the exact `HEAD` commit.

Design invariants:
1. Base-branch authority: `.github/CODEOWNERS` and baseline ratchet/budget files
   are ALWAYS loaded from `<base>` via `git show <base>:<path>`, never from the
   PR working tree.
2. Monotonic tightening auto-PASSes: lowering a max ceiling, raising a min
   floor, adding a new budget key, adding a new E2E flow, or promoting a flow
   tier requires zero human review.
3. Fail-closed on loosening or governance edits: requires an `APPROVED` GitHub
   PR review on the exact `HEAD` commit SHA from a non-bot human user
   (`user.type == "User"`, not ending in `[bot]`, `reviewer != pr_author`) who
   is a CODEOWNER (or write/maintain/admin collaborator when a team `@org/team`
   owns the path or no base CODEOWNERS entry exists).
4. Solo-maintainer bootstrap handling: GitHub forbids self-reviewing your own
   PR. When a PR author is a non-bot human AND is the sole CODEOWNER for every
   flagged path (no other individual or team owners), the guard STILL fails
   closed by default, but accepts category-scoped human-applied labels verified
   via the issue events audit trail (`actor.type == "User"`,
   `actor in human_owners`, write/maintain/admin permission):
   - `ratchet-approved` strictly for loosened/removed numeric performance or
     budget ratchets.
   - `arch-approved` strictly for architecture / CODEOWNERS-protected
     governance edits (`.ael/`, `.github/CODEOWNERS`, `pkg/workclass/`, etc.).
   If a PR touches both categories, BOTH labels are required. Bot-authored PRs
   NEVER qualify for label approval and ALWAYS require a human CODEOWNER
   `APPROVED` review on exact `HEAD`.

Zero third-party dependencies (Python 3 stdlib only).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_API_BASE = "https://api.github.com"
DEFAULT_APPROVAL_LABEL = "ratchet-approved"
DEFAULT_ARCH_APPROVAL_LABEL = "arch-approved"
ALLOWED_PERMISSIONS = frozenset({"admin", "write"})
DISALLOWED_ROLES = frozenset({"read", "triage", "none"})

# Hardcoded governance paths that remain protected even before `.github/CODEOWNERS`
# exists on the base branch.
DEFAULT_PROTECTED_PATTERNS: tuple[str, ...] = (
    "/.ael/",
    "/PRODUCT.md",
    "/AGENTS.md",
    "/Makefile",
    "/docs/REVIEW_BASELINE.md",
    "/docs/go-architecture-conventions.md",
    "/docs/architecture-review-and-cleanup-plan.md",
    "/tools/archlint/",
    "/control-plane/internal/archtest/",
    "/control-plane/features/",
    ".golangci.yml",
    "/pkg/workclass/",
    "/.github/CODEOWNERS",
    "/.github/workflows/architecture.yml",
    "/.github/workflows/ci.yml",
    "/.github/workflows/e2e-kind.yml",
    "/.github/scripts/",
    "/.github/scripts/check-no-retired-names.py",
    "/.github/scripts/test_no_retired_names.py",
)

# Metadata keys in JSON budget files that do not alter numeric enforcement.
BENIGN_METADATA_KEYS = frozenset(
    {
        "comment",
        "comments",
        "description",
        "measured_at",
        "notes",
        "rationale",
        "source",
        "title",
        "updated_at",
    }
)

# Structural metadata keys in JSON budget files that are NOT numeric thresholds.
STRUCTURAL_METADATA_KEYS = frozenset(
    {
        "direction",
        "schema_version",
        "unit",
        "units",
        "version",
    }
)

ENFORCEMENT_BOOL_KEYS = frozenset(
    {
        "enabled",
        "enforce",
        "fail_closed",
        "required",
        "strict",
    }
)

TIER_RANK: dict[str, int] = {
    "uncovered": 0,
    "structural_only": 1,
    "behavioral_e2e": 2,
}


class GitHubAPIError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"GitHub API HTTP {status}: {message}")
        self.status = status
        self.message = message


@dataclass(frozen=True)
class CodeownerRule:
    pattern: str
    owners: tuple[str, ...]


@dataclass(frozen=True)
class MetricChange:
    file: str
    metric: str
    direction: str  # "max" | "min" | "tier" | "structural"
    base_value: Any
    head_value: Any
    kind: str  # "tightened" | "loosened"
    detail: str = ""


@dataclass(frozen=True)
class FlaggedFile:
    path: str
    reasons: tuple[str, ...]
    owners: tuple[str, ...]
    category: str = "architecture"  # "ratchet" | "architecture"


@dataclass
class GuardResult:
    ok: bool
    base_ref: str
    head_ref: str
    head_sha: str
    changed_files: list[str] = field(default_factory=list)
    tightened: list[MetricChange] = field(default_factory=list)
    loosened: list[MetricChange] = field(default_factory=list)
    flagged_files: list[FlaggedFile] = field(default_factory=list)
    approval_required: bool = False
    approval_granted: bool = False
    approval_method: str = ""
    approval_message: str = ""
    base_codeowners_present: bool = False


GitRunner = Callable[[list[str], Path], tuple[int, str, str]]
RequestFn = Callable[..., tuple[Any, dict[str, str]]]


def default_run_git(args: list[str], cwd: Path) -> tuple[int, str, str]:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        text=True,
        capture_output=True,
        check=False,
    )
    return proc.returncode, proc.stdout, proc.stderr


def default_request_fn(
    url: str,
    token: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
) -> tuple[Any, dict[str, str]]:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "ortusnova-ratchet-guard",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data: bytes | None = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode("utf-8")
            body = json.loads(raw) if raw else None
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            return body, resp_headers
    except urllib.error.HTTPError as exc:
        err_body = ""
        with contextlib.suppress(OSError, ValueError):
            err_body = exc.read().decode("utf-8", errors="replace")[:300]
        raise GitHubAPIError(exc.code, err_body or str(exc.reason)) from exc
    except urllib.error.URLError as exc:
        raise GitHubAPIError(0, str(exc.reason)) from exc


def _next_link(headers: dict[str, str]) -> str | None:
    link = headers.get("link", "")
    if not link:
        return None
    for part in link.split(","):
        segs = [s.strip() for s in part.split(";")]
        if len(segs) >= 2 and segs[1] == 'rel="next"':
            url = segs[0]
            if url.startswith("<") and url.endswith(">"):
                return url[1:-1]
    return None


def _paginate(
    initial_url: str,
    token: str,
    request_fn: RequestFn = default_request_fn,
    max_pages: int = 20,
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    url: str | None = initial_url
    pages = 0
    while url and pages < max_pages:
        body, headers = request_fn(url, token, method="GET", payload=None)
        if not isinstance(body, list):
            raise GitHubAPIError(500, f"expected JSON list from {url}")
        items.extend(item for item in body if isinstance(item, dict))
        url = _next_link(headers)
        pages += 1
    return items


# ---------------------------------------------------------------------------
# CODEOWNERS parsing & matching
# ---------------------------------------------------------------------------


def parse_codeowners(text: str) -> list[CodeownerRule]:
    """Parse GitHub CODEOWNERS syntax into ordered rules (last match wins)."""
    rules: list[CodeownerRule] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        # Strip inline comments (not preceded by backslash).
        cleaned_chars: list[str] = []
        escaped = False
        for ch in line:
            if escaped:
                cleaned_chars.append(ch)
                escaped = False
                continue
            if ch == "\\":
                escaped = True
                continue
            if ch == "#":
                break
            cleaned_chars.append(ch)
        cleaned = "".join(cleaned_chars).strip()
        if not cleaned:
            continue
        tokens = cleaned.split()
        if len(tokens) < 2:
            continue
        pattern = tokens[0]
        owners = tuple(tok.strip() for tok in tokens[1:] if tok.strip())
        if owners:
            rules.append(CodeownerRule(pattern=pattern, owners=owners))
    return rules


def _glob_to_regex(glob_expr: str) -> str:
    """Convert a gitignore/CODEOWNERS glob fragment into a regex string."""
    out: list[str] = []
    i = 0
    n = len(glob_expr)
    while i < n:
        ch = glob_expr[i]
        if ch == "*":
            if i + 1 < n and glob_expr[i + 1] == "*":
                if i + 2 < n and glob_expr[i + 2] == "/":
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
    return "".join(out)


def match_codeowners_pattern(pattern: str, rel_path: str) -> bool:
    """Match a repo-relative path against a GitHub CODEOWNERS pattern."""
    path = rel_path.lstrip("/").removeprefix("./")
    if not path:
        return False

    pat = pattern.strip()
    if not pat:
        return False
    if pat == "*":
        return True

    anchored = pat.startswith("/") or ("/" in pat.rstrip("/"))
    dir_only = pat.endswith("/")
    core = pat.lstrip("/").rstrip("/")
    if not core:
        return True

    regex_core = _glob_to_regex(core)
    if dir_only:
        if anchored:
            regex = f"^{regex_core}/.*$"
        else:
            regex = f"^(?:.*/)?{regex_core}/.*$"
    else:
        if anchored:
            regex = f"^{regex_core}(?:/.*)?$"
        else:
            regex = f"^(?:.*/)?{regex_core}(?:/.*)?$"

    return re.match(regex, path) is not None


def owners_for_path(rules: list[CodeownerRule], rel_path: str) -> tuple[str, ...]:
    """Return CODEOWNERS handles for rel_path (last matching rule wins)."""
    matched: tuple[str, ...] = ()
    for rule in rules:
        if match_codeowners_pattern(rule.pattern, rel_path):
            matched = rule.owners
    return matched


def is_default_protected_path(rel_path: str) -> bool:
    return any(match_codeowners_pattern(pat, rel_path) for pat in DEFAULT_PROTECTED_PATTERNS)


def is_ratchet_json_path(rel_path: str) -> bool:
    name = Path(rel_path).name
    return name.endswith("-budgets.json")


def is_ratchet_yaml_path(rel_path: str) -> bool:
    norm = rel_path.lstrip("/")
    name = Path(norm).name
    if name == "e2e-flows.yaml":
        return True
    return norm in ("e2e/flows.yaml", "catalog/flows.yaml")


def is_numeric_ratchet_path(rel_path: str) -> bool:
    return is_ratchet_json_path(rel_path) or is_ratchet_yaml_path(rel_path)


# ---------------------------------------------------------------------------
# Numeric JSON budget comparison
# ---------------------------------------------------------------------------


def _is_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _infer_direction(key: str, inherited: str | None) -> str:
    low = key.lower()
    if (
        low == "min"
        or low.startswith("min_")
        or low.endswith("_min")
        or "floor" in low
        or "min_pct" in low
        or "min_coverage" in low
    ):
        return "min"
    if (
        low == "max"
        or low.startswith("max_")
        or low.endswith("_max")
        or "ceiling" in low
        or "budget" in low
        or "limit" in low
    ):
        return "max"
    return inherited or "max"


def _collect_added_metrics(
    file_path: str,
    prefix: str,
    obj: Any,
    inherited_dir: str | None,
    tightened: list[MetricChange],
) -> None:
    if isinstance(obj, dict):
        local_dir = obj.get("direction") if isinstance(obj.get("direction"), str) else inherited_dir
        for k, v in sorted(obj.items()):
            if k in STRUCTURAL_METADATA_KEYS or k in BENIGN_METADATA_KEYS:
                continue
            sub = f"{prefix}.{k}" if prefix else k
            if _is_number(v):
                direction = _infer_direction(k, local_dir)
                tightened.append(
                    MetricChange(
                        file=file_path,
                        metric=sub,
                        direction=direction,
                        base_value=None,
                        head_value=v,
                        kind="tightened",
                        detail="added new numeric budget",
                    )
                )
            elif isinstance(v, dict):
                _collect_added_metrics(file_path, sub, v, local_dir, tightened)


def _compare_json_nodes(
    file_path: str,
    prefix: str,
    base_node: Any,
    head_node: Any,
    inherited_dir: str | None,
    tightened: list[MetricChange],
    loosened: list[MetricChange],
) -> None:
    if isinstance(base_node, dict) and isinstance(head_node, dict):
        base_dir = base_node.get("direction")
        head_dir = head_node.get("direction")
        if base_dir != head_dir:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=f"{prefix}.direction" if prefix else "direction",
                    direction="structural",
                    base_value=base_dir,
                    head_value=head_dir,
                    kind="loosened",
                    detail="budget direction changed",
                )
            )
        effective_dir = base_dir if isinstance(base_dir, str) else inherited_dir

        for k, b_val in sorted(base_node.items()):
            sub = f"{prefix}.{k}" if prefix else k
            if k == "direction":
                continue
            if k not in head_node:
                if k in BENIGN_METADATA_KEYS and not _is_number(b_val) and not isinstance(b_val, dict):
                    continue
                loosened.append(
                    MetricChange(
                        file=file_path,
                        metric=sub,
                        direction=_infer_direction(k, effective_dir) if _is_number(b_val) else "structural",
                        base_value=b_val,
                        head_value=None,
                        kind="loosened",
                        detail="deleted protected key",
                    )
                )
                continue

            h_val = head_node[k]
            if k in STRUCTURAL_METADATA_KEYS:
                if b_val != h_val:
                    loosened.append(
                        MetricChange(
                            file=file_path,
                            metric=sub,
                            direction="structural",
                            base_value=b_val,
                            head_value=h_val,
                            kind="loosened",
                            detail="structural metadata modified",
                        )
                    )
                continue

            if isinstance(b_val, dict) and isinstance(h_val, dict):
                _compare_json_nodes(file_path, sub, b_val, h_val, effective_dir, tightened, loosened)
            elif _is_number(b_val):
                direction = _infer_direction(k, effective_dir)
                if not _is_number(h_val):
                    loosened.append(
                        MetricChange(
                            file=file_path,
                            metric=sub,
                            direction=direction,
                            base_value=b_val,
                            head_value=h_val,
                            kind="loosened",
                            detail="numeric threshold replaced with non-numeric value",
                        )
                    )
                elif h_val == b_val:
                    continue
                elif direction == "max":
                    if h_val < b_val:
                        tightened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="max",
                                base_value=b_val,
                                head_value=h_val,
                                kind="tightened",
                            )
                        )
                    else:
                        loosened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="max",
                                base_value=b_val,
                                head_value=h_val,
                                kind="loosened",
                                detail="ceiling raised",
                            )
                        )
                else:  # direction == "min"
                    if h_val > b_val:
                        tightened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="min",
                                base_value=b_val,
                                head_value=h_val,
                                kind="tightened",
                            )
                        )
                    else:
                        loosened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="min",
                                base_value=b_val,
                                head_value=h_val,
                                kind="loosened",
                                detail="floor lowered",
                            )
                        )
            elif isinstance(b_val, bool):
                if b_val != h_val:
                    if k.lower() in ENFORCEMENT_BOOL_KEYS and b_val is False and h_val is True:
                        tightened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="structural",
                                base_value=b_val,
                                head_value=h_val,
                                kind="tightened",
                                detail="enforcement enabled",
                            )
                        )
                    else:
                        loosened.append(
                            MetricChange(
                                file=file_path,
                                metric=sub,
                                direction="structural",
                                base_value=b_val,
                                head_value=h_val,
                                kind="loosened",
                                detail="boolean policy changed",
                            )
                        )
            else:
                if b_val != h_val:
                    if k in BENIGN_METADATA_KEYS and isinstance(b_val, str) and isinstance(h_val, str):
                        continue
                    loosened.append(
                        MetricChange(
                            file=file_path,
                            metric=sub,
                            direction="structural",
                            base_value=b_val,
                            head_value=h_val,
                            kind="loosened",
                            detail="non-numeric field modified",
                        )
                    )

        for k, h_val in sorted(head_node.items()):
            if k in base_node or k in STRUCTURAL_METADATA_KEYS or k in BENIGN_METADATA_KEYS:
                continue
            sub = f"{prefix}.{k}" if prefix else k
            if _is_number(h_val):
                tightened.append(
                    MetricChange(
                        file=file_path,
                        metric=sub,
                        direction=_infer_direction(k, effective_dir),
                        base_value=None,
                        head_value=h_val,
                        kind="tightened",
                        detail="added new numeric budget",
                    )
                )
            elif isinstance(h_val, dict):
                _collect_added_metrics(file_path, sub, h_val, effective_dir, tightened)
    else:
        if base_node != head_node:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=prefix or "<root>",
                    direction="structural",
                    base_value=base_node,
                    head_value=head_node,
                    kind="loosened",
                    detail="JSON structure changed",
                )
            )


def compare_budget_json(
    file_path: str,
    base_text: str | None,
    head_text: str | None,
) -> tuple[list[MetricChange], list[MetricChange]]:
    """Compare base vs head JSON budget files monotonically."""
    tightened: list[MetricChange] = []
    loosened: list[MetricChange] = []

    if base_text is None and head_text is not None:
        try:
            head_obj = json.loads(head_text)
        except json.JSONDecodeError as exc:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric="<parse>",
                    direction="structural",
                    base_value=None,
                    head_value=None,
                    kind="loosened",
                    detail=f"invalid JSON in new budget file: {exc}",
                )
            )
            return tightened, loosened
        _collect_added_metrics(file_path, "", head_obj, None, tightened)
        if not tightened:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric="<file>",
                    direction="structural",
                    base_value=None,
                    head_value="added",
                    kind="tightened",
                    detail="added new budget file",
                )
            )
        return tightened, loosened

    if base_text is not None and head_text is None:
        loosened.append(
            MetricChange(
                file=file_path,
                metric="<file>",
                direction="structural",
                base_value="present",
                head_value=None,
                kind="loosened",
                detail="deleted budget file",
            )
        )
        return tightened, loosened

    assert base_text is not None and head_text is not None
    try:
        base_obj = json.loads(base_text)
    except json.JSONDecodeError as exc:
        loosened.append(
            MetricChange(
                file=file_path,
                metric="<parse>",
                direction="structural",
                base_value=None,
                head_value=None,
                kind="loosened",
                detail=f"invalid base JSON: {exc}",
            )
        )
        return tightened, loosened

    try:
        head_obj = json.loads(head_text)
    except json.JSONDecodeError as exc:
        loosened.append(
            MetricChange(
                file=file_path,
                metric="<parse>",
                direction="structural",
                base_value=None,
                head_value=None,
                kind="loosened",
                detail=f"invalid head JSON: {exc}",
            )
        )
        return tightened, loosened

    _compare_json_nodes(file_path, "", base_obj, head_obj, None, tightened, loosened)
    return tightened, loosened


# ---------------------------------------------------------------------------
# Stdlib-only YAML ratchet parser & comparator (E2E flow registries)
# ---------------------------------------------------------------------------


def _strip_yaml_comment(line: str) -> str:
    in_single = False
    in_double = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            return line[:idx]
    return line


def _parse_yaml_scalar(raw: str) -> Any:
    val = raw.strip()
    if not val:
        return None
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    if val in ("null", "~"):
        return None
    if val.lower() == "true":
        return True
    if val.lower() == "false":
        return False
    if val.startswith("[") and val.endswith("]"):
        inner = val[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(part) for part in inner.split(",")]
    try:
        if "." in val:
            return float(val)
        return int(val)
    except ValueError:
        return val


@dataclass
class ParsedRatchetYaml:
    ratchets: dict[str, float] = field(default_factory=dict)
    flows: dict[str, str] = field(default_factory=dict)
    flow_environments: dict[str, set[str]] = field(default_factory=dict)
    profile_capabilities: dict[str, set[str]] = field(default_factory=dict)


def parse_ratchet_yaml(text: str) -> ParsedRatchetYaml:
    """Deterministic stdlib extractor for E2E flow/ratchet YAML files.

    Extracts:
    - `ratchet:` numeric floors (`ratchet.<key>`)
    - Any `ratchet_floor_pct` numeric keys (top-level or nested)
    - `flows:` entries (`id` -> `tier`, and optional `environments`)
    - `profiles:` entries (`<profile>` -> `capabilities` set)
    """
    parsed = ParsedRatchetYaml()
    lines = text.splitlines()

    top_section: str | None = None
    section_indent = 0

    current_profile: str | None = None
    profile_indent = 0
    in_capabilities = False
    capabilities_indent = 0

    current_flow_id: str | None = None
    flow_item_indent = 0
    in_flow_envs = False
    flow_envs_indent = 0

    # Track nested path for arbitrary ratchet_floor_pct keys.
    key_stack: list[tuple[int, str]] = []
    # Skip multiline block scalars (`>-`, `|`, etc.).
    block_scalar_indent: int | None = None

    for raw_line in lines:
        cleaned = _strip_yaml_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        stripped = cleaned.strip()

        if block_scalar_indent is not None:
            if indent > block_scalar_indent:
                continue
            block_scalar_indent = None

        # Maintain indentation key stack for nested `ratchet_floor_pct`.
        while key_stack and key_stack[-1][0] >= indent:
            key_stack.pop()

        if indent == 0:
            in_capabilities = False
            in_flow_envs = False
            current_profile = None
            current_flow_id = None
            if ":" in stripped:
                k, rest = stripped.split(":", 1)
                k = k.strip()
                rest_val = rest.strip()
                top_section = k
                section_indent = 0
                key_stack.append((0, k))
                if rest_val in (">", ">-", "|", "|-"):
                    block_scalar_indent = 0
                    continue
                if k == "ratchet_floor_pct" or k.endswith("_floor_pct"):
                    val = _parse_yaml_scalar(rest_val)
                    if _is_number(val):
                        parsed.ratchets[k] = float(val)
            continue

        # Inside top-level `ratchet:` section.
        if top_section == "ratchet" and indent > section_indent and ":" in stripped and not stripped.startswith("-"):
            k, rest = stripped.split(":", 1)
            k = k.strip()
            rest_val = rest.strip()
            if rest_val in (">", ">-", "|", "|-"):
                block_scalar_indent = indent
                continue
            val = _parse_yaml_scalar(rest_val)
            if _is_number(val):
                parsed.ratchets[f"ratchet.{k}"] = float(val)
            continue

        # Inside top-level `profiles:` section.
        if top_section == "profiles" and indent > section_indent:
            if in_capabilities and indent >= capabilities_indent and stripped.startswith("- "):
                if current_profile is not None:
                    cap = _parse_yaml_scalar(stripped[2:])
                    if isinstance(cap, str) and cap:
                        parsed.profile_capabilities.setdefault(current_profile, set()).add(cap)
                continue
            if in_capabilities and indent <= capabilities_indent and not stripped.startswith("- "):
                in_capabilities = False

            if ":" in stripped and not stripped.startswith("-"):
                k, rest = stripped.split(":", 1)
                k = k.strip()
                rest_val = rest.strip()
                if rest_val in (">", ">-", "|", "|-"):
                    block_scalar_indent = indent
                    continue
                if current_profile is None or indent <= profile_indent:
                    current_profile = k
                    profile_indent = indent
                    parsed.profile_capabilities.setdefault(current_profile, set())
                    key_stack.append((indent, k))
                else:
                    key_stack.append((indent, k))
                    if k == "capabilities":
                        if rest_val.startswith("["):
                            caps = _parse_yaml_scalar(rest_val)
                            if isinstance(caps, list):
                                parsed.profile_capabilities.setdefault(current_profile, set()).update(
                                    str(c) for c in caps if c
                                )
                        else:
                            in_capabilities = True
                            capabilities_indent = indent
                    elif k == "ratchet_floor_pct" or k.endswith("_floor_pct"):
                        val = _parse_yaml_scalar(rest_val)
                        if _is_number(val):
                            parsed.ratchets[f"profiles.{current_profile}.{k}"] = float(val)
            continue

        # Inside top-level `flows:` section.
        if top_section == "flows" and indent > section_indent:
            if stripped.startswith("- "):
                in_flow_envs = False
                flow_item_indent = indent
                after_dash = stripped[2:].strip()
                if after_dash.startswith("id:"):
                    fid = _parse_yaml_scalar(after_dash.split(":", 1)[1])
                    current_flow_id = str(fid) if fid is not None else None
                    if current_flow_id:
                        parsed.flows.setdefault(current_flow_id, "")
                else:
                    current_flow_id = None
                continue

            if in_flow_envs and indent > flow_envs_indent and stripped.startswith("- "):
                if current_flow_id is not None:
                    env_name = _parse_yaml_scalar(stripped[2:])
                    if isinstance(env_name, str) and env_name:
                        parsed.flow_environments.setdefault(current_flow_id, set()).add(env_name)
                continue
            if in_flow_envs and indent <= flow_envs_indent:
                in_flow_envs = False

            if ":" in stripped and current_flow_id is not None and indent > flow_item_indent:
                k, rest = stripped.split(":", 1)
                k = k.strip()
                rest_val = rest.strip()
                if rest_val in (">", ">-", "|", "|-"):
                    block_scalar_indent = indent
                    continue
                if k == "id":
                    fid = _parse_yaml_scalar(rest_val)
                    current_flow_id = str(fid) if fid is not None else current_flow_id
                    if current_flow_id:
                        parsed.flows.setdefault(current_flow_id, "")
                elif k == "tier":
                    tier_val = _parse_yaml_scalar(rest_val)
                    if isinstance(tier_val, str):
                        parsed.flows[current_flow_id] = tier_val
                elif k == "environments":
                    if rest_val.startswith("["):
                        envs = _parse_yaml_scalar(rest_val)
                        if isinstance(envs, list):
                            parsed.flow_environments[current_flow_id] = {str(e) for e in envs if e}
                    else:
                        in_flow_envs = True
                        flow_envs_indent = indent
            continue

        # Fallback: detect any nested `ratchet_floor_pct` key anywhere else.
        if ":" in stripped and not stripped.startswith("-"):
            k, rest = stripped.split(":", 1)
            k = k.strip()
            rest_val = rest.strip()
            if rest_val in (">", ">-", "|", "|-"):
                block_scalar_indent = indent
                continue
            key_stack.append((indent, k))
            if k == "ratchet_floor_pct" or k.endswith("_floor_pct"):
                val = _parse_yaml_scalar(rest_val)
                if _is_number(val):
                    dotted = ".".join(part for _, part in key_stack)
                    parsed.ratchets[dotted] = float(val)

    return parsed


def compare_ratchet_yaml(
    file_path: str,
    base_text: str | None,
    head_text: str | None,
) -> tuple[list[MetricChange], list[MetricChange]]:
    """Compare base vs head E2E flow/ratchet YAML monotonically."""
    tightened: list[MetricChange] = []
    loosened: list[MetricChange] = []

    if base_text is None and head_text is not None:
        head_parsed = parse_ratchet_yaml(head_text)
        for k, v in sorted(head_parsed.ratchets.items()):
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric=k,
                    direction="min",
                    base_value=None,
                    head_value=v,
                    kind="tightened",
                    detail="added new ratchet floor",
                )
            )
        if not tightened:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric="<file>",
                    direction="structural",
                    base_value=None,
                    head_value="added",
                    kind="tightened",
                    detail="added new ratchet YAML file",
                )
            )
        return tightened, loosened

    if base_text is not None and head_text is None:
        loosened.append(
            MetricChange(
                file=file_path,
                metric="<file>",
                direction="structural",
                base_value="present",
                head_value=None,
                kind="loosened",
                detail="deleted ratchet YAML file",
            )
        )
        return tightened, loosened

    assert base_text is not None and head_text is not None
    base_parsed = parse_ratchet_yaml(base_text)
    head_parsed = parse_ratchet_yaml(head_text)

    # 1. Compare ratchet floors (higher is tighter).
    for k, b_val in sorted(base_parsed.ratchets.items()):
        if k not in head_parsed.ratchets:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=k,
                    direction="min",
                    base_value=b_val,
                    head_value=None,
                    kind="loosened",
                    detail="deleted ratchet floor",
                )
            )
            continue
        h_val = head_parsed.ratchets[k]
        if h_val > b_val:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric=k,
                    direction="min",
                    base_value=b_val,
                    head_value=h_val,
                    kind="tightened",
                )
            )
        elif h_val < b_val:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=k,
                    direction="min",
                    base_value=b_val,
                    head_value=h_val,
                    kind="loosened",
                    detail="ratchet floor lowered",
                )
            )

    for k, h_val in sorted(head_parsed.ratchets.items()):
        if k not in base_parsed.ratchets:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric=k,
                    direction="min",
                    base_value=None,
                    head_value=h_val,
                    kind="tightened",
                    detail="added new ratchet floor",
                )
            )

    # 2. Compare profiles & capabilities (removing a profile or capability shrinks denominator).
    for prof, b_caps in sorted(base_parsed.profile_capabilities.items()):
        if prof not in head_parsed.profile_capabilities:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=f"profiles.{prof}",
                    direction="structural",
                    base_value=sorted(b_caps),
                    head_value=None,
                    kind="loosened",
                    detail="deleted profile",
                )
            )
            continue
        h_caps = head_parsed.profile_capabilities[prof]
        removed = sorted(b_caps - h_caps)
        if removed:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=f"profiles.{prof}.capabilities",
                    direction="structural",
                    base_value=sorted(b_caps),
                    head_value=sorted(h_caps),
                    kind="loosened",
                    detail=f"removed capabilities: {', '.join(removed)}",
                )
            )
        added = sorted(h_caps - b_caps)
        if added:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric=f"profiles.{prof}.capabilities",
                    direction="structural",
                    base_value=sorted(b_caps),
                    head_value=sorted(h_caps),
                    kind="tightened",
                    detail=f"added capabilities: {', '.join(added)}",
                )
            )

    # 3. Compare flows (deleting a flow or downgrading tier is loosening; adding/promoting is tightening).
    for fid, b_tier in sorted(base_parsed.flows.items()):
        if fid not in head_parsed.flows:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=f"flows.{fid}",
                    direction="tier",
                    base_value=b_tier,
                    head_value=None,
                    kind="loosened",
                    detail="deleted E2E flow",
                )
            )
            continue
        h_tier = head_parsed.flows[fid]
        if b_tier != h_tier:
            b_rank = TIER_RANK.get(b_tier, -1)
            h_rank = TIER_RANK.get(h_tier, -1)
            if h_rank > b_rank >= 0:
                tightened.append(
                    MetricChange(
                        file=file_path,
                        metric=f"flows.{fid}.tier",
                        direction="tier",
                        base_value=b_tier,
                        head_value=h_tier,
                        kind="tightened",
                        detail="promoted flow tier",
                    )
                )
            else:
                loosened.append(
                    MetricChange(
                        file=file_path,
                        metric=f"flows.{fid}.tier",
                        direction="tier",
                        base_value=b_tier,
                        head_value=h_tier,
                        kind="loosened",
                        detail="downgraded flow tier",
                    )
                )

        b_envs = base_parsed.flow_environments.get(fid, set())
        h_envs = head_parsed.flow_environments.get(fid, set())
        removed_envs = sorted(b_envs - h_envs)
        if removed_envs:
            loosened.append(
                MetricChange(
                    file=file_path,
                    metric=f"flows.{fid}.environments",
                    direction="structural",
                    base_value=sorted(b_envs),
                    head_value=sorted(h_envs),
                    kind="loosened",
                    detail=f"removed environments: {', '.join(removed_envs)}",
                )
            )

    for fid, h_tier in sorted(head_parsed.flows.items()):
        if fid not in base_parsed.flows:
            tightened.append(
                MetricChange(
                    file=file_path,
                    metric=f"flows.{fid}",
                    direction="tier",
                    base_value=None,
                    head_value=h_tier or "added",
                    kind="tightened",
                    detail="added E2E flow",
                )
            )

    return tightened, loosened


# ---------------------------------------------------------------------------
# GitHub PR review & solo-maintainer label verification
# ---------------------------------------------------------------------------


def _is_human_user(user: dict[str, Any] | None) -> tuple[bool, str]:
    if not isinstance(user, dict):
        return False, ""
    login = str(user.get("login") or "")
    utype = str(user.get("type") or "")
    if utype != "User" or not login or login.lower().endswith("[bot]"):
        return False, login
    return True, login


def _has_write_permission(
    repo: str,
    login: str,
    token: str,
    api_base: str,
    request_fn: RequestFn,
    cache: dict[str, bool],
) -> bool:
    key = login.lower()
    if key in cache:
        return cache[key]
    encoded = urllib.parse.quote(login, safe="")
    url = f"{api_base}/repos/{repo}/collaborators/{encoded}/permission"
    try:
        resp, _ = request_fn(url, token, method="GET", payload=None)
    except GitHubAPIError:
        cache[key] = False
        return False
    if not isinstance(resp, dict):
        cache[key] = False
        return False
    permission = str(resp.get("permission") or "").lower()
    role_name = str(resp.get("role_name") or "").lower()
    allowed = permission in ALLOWED_PERMISSIONS and role_name not in DISALLOWED_ROLES
    cache[key] = allowed
    return allowed


def _split_owners(owners: tuple[str, ...]) -> tuple[set[str], set[str]]:
    """Split CODEOWNERS handles into (individual_logins_lower, team_handles_lower)."""
    individuals: set[str] = set()
    teams: set[str] = set()
    for owner in owners:
        cleaned = owner.strip()
        if not cleaned:
            continue
        if cleaned.startswith("@"):
            handle = cleaned[1:].lower()
            if "/" in handle:
                teams.add(handle)
            elif handle:
                individuals.add(handle)
    return individuals, teams


def verify_human_codeowner_approval(
    *,
    repo: str,
    pr_number: int,
    head_sha: str,
    flagged_files: list[FlaggedFile],
    token: str,
    approval_label: str = DEFAULT_APPROVAL_LABEL,
    arch_approval_label: str = DEFAULT_ARCH_APPROVAL_LABEL,
    api_base: str = DEFAULT_API_BASE,
    base_codeowners_present: bool = True,
    request_fn: RequestFn = default_request_fn,
) -> tuple[bool, str, str]:
    """Fail-closed verification of human CODEOWNER approval on exact HEAD SHA.

    Returns (granted, method, detail_message).
    """
    if not token:
        return False, "none", "fail closed: GITHUB_TOKEN is required to verify human CODEOWNER approval"
    if not repo or pr_number <= 0:
        return False, "none", "fail closed: GITHUB_REPOSITORY and PR_NUMBER are required to verify approval"
    if not head_sha:
        return False, "none", "fail closed: HEAD_SHA is required to verify exact-commit approval"

    pr_url = f"{api_base}/repos/{repo}/pulls/{pr_number}"
    try:
        pr_data, _ = request_fn(pr_url, token, method="GET", payload=None)
    except GitHubAPIError as exc:
        return False, "none", f"fail closed: unable to query PR #{pr_number}: {exc}"

    if not isinstance(pr_data, dict):
        return False, "none", f"fail closed: unexpected PR #{pr_number} response"

    pr_user = pr_data.get("user") if isinstance(pr_data.get("user"), dict) else {}
    author_is_human, pr_author = _is_human_user(pr_user)

    reviews_url = f"{api_base}/repos/{repo}/pulls/{pr_number}/reviews?per_page=100"
    try:
        reviews = _paginate(reviews_url, token, request_fn=request_fn)
    except GitHubAPIError as exc:
        return False, "none", f"fail closed: unable to query PR #{pr_number} reviews: {exc}"

    # Track each reviewer's latest decisive review state (COMMENTED/PENDING do not clear APPROVED).
    effective_reviews: dict[str, dict[str, Any]] = {}
    for rev in reviews:
        state = str(rev.get("state") or "").upper()
        if state not in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED"):
            continue
        user = rev.get("user") if isinstance(rev.get("user"), dict) else {}
        login = str(user.get("login") or "")
        if not login:
            continue
        effective_reviews[login.lower()] = rev

    # Filter to valid human approvers on exact HEAD_SHA (reviewer != pr_author).
    valid_approvers: dict[str, str] = {}  # login_lower -> original login
    rejected_notes: list[str] = []
    for login_lower, rev in effective_reviews.items():
        state = str(rev.get("state") or "").upper()
        if state != "APPROVED":
            continue
        user = rev.get("user") if isinstance(rev.get("user"), dict) else {}
        is_human, orig_login = _is_human_user(user)
        if not is_human:
            rejected_notes.append(f"ignored non-human review from '{orig_login or '<unknown>'}'")
            continue
        if pr_author and login_lower == pr_author.lower():
            rejected_notes.append(f"ignored self-review from PR author '{orig_login}'")
            continue
        commit_id = str(rev.get("commit_id") or "")
        if commit_id != head_sha:
            rejected_notes.append(
                f"ignored stale approval from '{orig_login}' on commit {commit_id[:12] or '<none>'} (HEAD is {head_sha[:12]})"
            )
            continue
        valid_approvers[login_lower] = orig_login

    perm_cache: dict[str, bool] = {}

    def _approver_covers_file(approver_lower: str, approver_orig: str, flagged: FlaggedFile) -> bool:
        individuals, teams = _split_owners(flagged.owners)
        if approver_lower in individuals:
            return True
        # Team CODEOWNER or fallback (no individual/team owner listed for path):
        # require repo write/maintain/admin permission.
        if teams or not individuals:
            return _has_write_permission(repo, approver_orig, token, api_base, request_fn, perm_cache)
        return False

    uncovered: list[FlaggedFile] = []
    covering_approvers: set[str] = set()
    for flagged in flagged_files:
        matched_here = [
            orig
            for low, orig in valid_approvers.items()
            if _approver_covers_file(low, orig, flagged)
        ]
        if matched_here:
            covering_approvers.update(matched_here)
        else:
            uncovered.append(flagged)

    if not uncovered:
        approver_list = ", ".join(sorted(covering_approvers))
        return (
            True,
            "pr-review",
            f"verified human CODEOWNER APPROVED review on {head_sha[:12]} by: {approver_list}",
        )

    # -----------------------------------------------------------------------
    # Solo-maintainer bootstrap fallback (ONLY for human-authored PRs!)
    # -----------------------------------------------------------------------
    # GitHub does not allow a human PR author to approve their own PR. When
    # pr_author is a non-bot human AND is the sole CODEOWNER for every
    # uncovered path (or CODEOWNERS is not yet present on base), accept
    # category-scoped human-applied labels verified via the issue events
    # audit trail (`ratchet-approved` for numeric ratchets, `arch-approved`
    # for architecture/governance edits). NEVER accept labels for bot PRs!
    if author_is_human and pr_author:
        sole_owner_eligible = True
        for flagged in uncovered:
            individuals, teams = _split_owners(flagged.owners)
            if base_codeowners_present and flagged.owners:
                if teams or individuals != {pr_author.lower()}:
                    sole_owner_eligible = False
                    break
            elif base_codeowners_present and not flagged.owners:
                # Path not explicitly listed in base CODEOWNERS; require sole-maintainer check via admin/write.
                sole_owner_eligible = _has_write_permission(
                    repo, pr_author, token, api_base, request_fn, perm_cache
                )
                if not sole_owner_eligible:
                    break
            else:
                # Bootstrap PR before `.github/CODEOWNERS` exists on base branch.
                sole_owner_eligible = _has_write_permission(
                    repo, pr_author, token, api_base, request_fn, perm_cache
                )
                if not sole_owner_eligible:
                    break

        if sole_owner_eligible:
            required_labels: list[str] = []
            if any(f.category == "ratchet" for f in uncovered):
                required_labels.append(approval_label)
            if any(f.category != "ratchet" for f in uncovered):
                if arch_approval_label not in required_labels:
                    required_labels.append(arch_approval_label)

            verified_msgs: list[str] = []
            all_labels_ok = True
            for req_label in required_labels:
                label_ok, label_msg = _verify_solo_maintainer_label(
                    repo=repo,
                    pr_number=pr_number,
                    pr_data=pr_data,
                    allowed_actor=pr_author.lower(),
                    approval_label=req_label,
                    token=token,
                    api_base=api_base,
                    request_fn=request_fn,
                    perm_cache=perm_cache,
                )
                if label_ok:
                    verified_msgs.append(label_msg)
                else:
                    all_labels_ok = False
                    rejected_notes.append(label_msg)
            if all_labels_ok and verified_msgs:
                return True, "solo-maintainer-label", "; ".join(verified_msgs)

    missing_desc = "; ".join(
        f"{f.path} (owners: {', '.join(f.owners) if f.owners else 'repo maintainer'})"
        for f in uncovered
    )
    extra = f" [{'; '.join(rejected_notes)}]" if rejected_notes else ""
    if not author_is_human:
        extra += " [bot-authored PRs always require a human CODEOWNER APPROVED review on exact HEAD]"
    return (
        False,
        "none",
        f"fail closed: missing verified human CODEOWNER APPROVED review on {head_sha[:12]} for: {missing_desc}{extra}",
    )


def _verify_solo_maintainer_label(
    *,
    repo: str,
    pr_number: int,
    pr_data: dict[str, Any],
    allowed_actor: str,
    approval_label: str,
    token: str,
    api_base: str,
    request_fn: RequestFn,
    perm_cache: dict[str, bool],
) -> tuple[bool, str]:
    labels_raw = pr_data.get("labels")
    if labels_raw is None:
        issue_url = f"{api_base}/repos/{repo}/issues/{pr_number}"
        try:
            issue_data, _ = request_fn(issue_url, token, method="GET", payload=None)
        except GitHubAPIError as exc:
            return False, f"unable to query PR #{pr_number} labels: {exc}"
        labels_raw = issue_data.get("labels") if isinstance(issue_data, dict) else []

    current_labels = {
        str(lbl.get("name"))
        for lbl in (labels_raw or [])
        if isinstance(lbl, dict) and lbl.get("name")
    }
    if approval_label not in current_labels:
        return (
            False,
            f"solo-maintainer PR lacks '{approval_label}' label (apply '{approval_label}' or obtain another CODEOWNER APPROVED review)",
        )

    events_url = f"{api_base}/repos/{repo}/issues/{pr_number}/events?per_page=100"
    try:
        events = _paginate(events_url, token, request_fn=request_fn)
    except GitHubAPIError as exc:
        return False, f"unable to query PR #{pr_number} events: {exc}"

    last_event: dict[str, Any] | None = None
    for ev in events:
        ev_type = ev.get("event")
        ev_label = (ev.get("label") or {}).get("name") if isinstance(ev.get("label"), dict) else None
        if ev_type in ("labeled", "unlabeled") and ev_label == approval_label:
            last_event = ev

    if last_event is None or last_event.get("event") != "labeled":
        return False, f"no active 'labeled' audit event for '{approval_label}' on PR #{pr_number}"

    actor = last_event.get("actor") if isinstance(last_event.get("actor"), dict) else {}
    actor_is_human, actor_login = _is_human_user(actor)
    if not actor_is_human:
        return False, f"label '{approval_label}' was applied by non-human actor '{actor_login or '<unknown>'}'"
    if actor_login.lower() != allowed_actor:
        return (
            False,
            f"label '{approval_label}' actor '{actor_login}' does not match sole CODEOWNER '{allowed_actor}'",
        )
    if not _has_write_permission(repo, actor_login, token, api_base, request_fn, perm_cache):
        return False, f"label '{approval_label}' actor '{actor_login}' lacks write/maintain/admin permission"

    return (
        True,
        f"verified solo-maintainer human CODEOWNER '{actor_login}' applied '{approval_label}' label",
    )


# ---------------------------------------------------------------------------
# Main evaluation engine
# ---------------------------------------------------------------------------


def _git_show_optional(base_or_head: str, rel_path: str, cwd: Path, run_git: GitRunner) -> str | None:
    rc, out, _ = run_git(["show", f"{base_or_head}:{rel_path}"], cwd)
    if rc != 0:
        return None
    return out


def evaluate_ratchet_guard(
    *,
    repo_root: Path,
    base_ref: str,
    head_ref: str = "HEAD",
    head_sha: str = "",
    repo: str = "",
    pr_number: int = 0,
    token: str = "",
    approval_label: str = DEFAULT_APPROVAL_LABEL,
    arch_approval_label: str = DEFAULT_ARCH_APPROVAL_LABEL,
    api_base: str = DEFAULT_API_BASE,
    run_git: GitRunner | None = None,
    request_fn: RequestFn | None = None,
) -> GuardResult:
    """Evaluate monotonic ratchets and base-branch CODEOWNERS protections."""
    if run_git is None:
        run_git = default_run_git
    if request_fn is None:
        request_fn = default_request_fn
    resolved_head_sha = head_sha.strip()
    if not resolved_head_sha:
        rc, out, err = run_git(["rev-parse", head_ref], repo_root)
        if rc != 0:
            return GuardResult(
                ok=False,
                base_ref=base_ref,
                head_ref=head_ref,
                head_sha="",
                approval_required=True,
                approval_message=f"fail closed: unable to resolve {head_ref}: {err.strip()}",
            )
        resolved_head_sha = out.strip()

    # Load CODEOWNERS strictly from base branch authority (never PR working tree).
    base_codeowners_text = _git_show_optional(base_ref, ".github/CODEOWNERS", repo_root, run_git)
    codeowners_rules = parse_codeowners(base_codeowners_text) if base_codeowners_text is not None else []
    base_codeowners_present = base_codeowners_text is not None

    # List changed files between base and head.
    rc, diff_out, diff_err = run_git(["diff", "--name-only", f"{base_ref}...{head_ref}"], repo_root)
    if rc != 0:
        # Fallback to two-dot diff if three-dot fails (e.g., unrelated histories or detached commit).
        rc, diff_out, diff_err = run_git(["diff", "--name-only", base_ref, head_ref], repo_root)
        if rc != 0:
            return GuardResult(
                ok=False,
                base_ref=base_ref,
                head_ref=head_ref,
                head_sha=resolved_head_sha,
                approval_required=True,
                approval_message=f"fail closed: git diff failed: {diff_err.strip()}",
                base_codeowners_present=base_codeowners_present,
            )

    changed_files = [line.strip() for line in diff_out.splitlines() if line.strip()]
    result = GuardResult(
        ok=True,
        base_ref=base_ref,
        head_ref=head_ref,
        head_sha=resolved_head_sha,
        changed_files=changed_files,
        base_codeowners_present=base_codeowners_present,
    )

    for rel_path in changed_files:
        base_owners = owners_for_path(codeowners_rules, rel_path)
        if is_numeric_ratchet_path(rel_path):
            base_text = _git_show_optional(base_ref, rel_path, repo_root, run_git)
            head_text = _git_show_optional(head_ref, rel_path, repo_root, run_git)
            if is_ratchet_json_path(rel_path):
                t_list, l_list = compare_budget_json(rel_path, base_text, head_text)
            else:
                t_list, l_list = compare_ratchet_yaml(rel_path, base_text, head_text)
            result.tightened.extend(t_list)
            result.loosened.extend(l_list)
            if l_list:
                reasons = tuple(
                    f"ratchet loosened: {m.metric} ({m.base_value} -> {m.head_value}; {m.detail})"
                    for m in l_list
                )
                result.flagged_files.append(
                    FlaggedFile(path=rel_path, reasons=reasons, owners=base_owners, category="ratchet")
                )
            continue

        # Non-ratchet file: check base CODEOWNERS and hardcoded protected governance paths.
        if base_owners or is_default_protected_path(rel_path):
            reason = (
                "CODEOWNERS-protected path modified"
                if base_owners
                else "protected governance path modified"
            )
            result.flagged_files.append(
                FlaggedFile(path=rel_path, reasons=(reason,), owners=base_owners, category="architecture")
            )

    if not result.flagged_files:
        result.ok = True
        result.approval_required = False
        if result.tightened:
            result.approval_message = (
                f"auto-PASS: monotonic tightening only ({len(result.tightened)} tightened metric(s), 0 loosened, 0 governance edits)"
            )
        else:
            result.approval_message = "auto-PASS: no ratchet loosening or protected governance edits"
        return result

    result.approval_required = True
    granted, method, msg = verify_human_codeowner_approval(
        repo=repo,
        pr_number=pr_number,
        head_sha=resolved_head_sha,
        flagged_files=result.flagged_files,
        token=token,
        approval_label=approval_label,
        arch_approval_label=arch_approval_label,
        api_base=api_base,
        base_codeowners_present=base_codeowners_present,
        request_fn=request_fn,
    )
    result.ok = granted
    result.approval_granted = granted
    result.approval_method = method
    result.approval_message = msg
    return result


# ---------------------------------------------------------------------------
# Summary formatting & CLI
# ---------------------------------------------------------------------------


def format_markdown_summary(result: GuardResult) -> str:
    status_badge = "PASS" if result.ok else "FAIL"
    lines: list[str] = [
        f"## Monotonic Ratchet Guard: {status_badge}",
        "",
        f"- **Base:** `{result.base_ref}`",
        f"- **Head SHA:** `{result.head_sha}`",
        f"- **Approval Required:** `{'yes' if result.approval_required else 'no'}`",
        f"- **Decision:** {result.approval_message}",
        "",
    ]

    if result.tightened:
        lines.extend(
            [
                "### Tightened Metrics (Auto-Allowed)",
                "",
                "| File | Metric | Direction | Base | Head | Note |",
                "| --- | --- | --- | --- | --- | --- |",
            ]
        )
        for m in result.tightened:
            lines.append(
                f"| `{m.file}` | `{m.metric}` | `{m.direction}` | `{m.base_value}` | `{m.head_value}` | {m.detail or 'tightened'} |"
            )
        lines.append("")

    if result.loosened:
        lines.extend(
            [
                "### Loosened / Removed Ratchets (Requires Human CODEOWNER Approval)",
                "",
                "| File | Metric | Direction | Base | Head | Reason |",
                "| --- | --- | --- | --- | --- | --- |",
            ]
        )
        for m in result.loosened:
            lines.append(
                f"| `{m.file}` | `{m.metric}` | `{m.direction}` | `{m.base_value}` | `{m.head_value}` | {m.detail} |"
            )
        lines.append("")

    if result.flagged_files:
        lines.extend(
            [
                "### Protected Paths Flagged for Human CODEOWNER Approval",
                "",
                "| Path | Required Owners (from base) | Reasons |",
                "| --- | --- | --- |",
            ]
        )
        for f in result.flagged_files:
            owners_str = ", ".join(f"`{o}`" for o in f.owners) if f.owners else "`<repo maintainer>`"
            reasons_str = "; ".join(f.reasons)
            lines.append(f"| `{f.path}` | {owners_str} | {reasons_str} |")
        lines.append("")

    return "\n".join(lines)


def main(
    argv: list[str] | None = None,
    *,
    run_git: GitRunner | None = None,
    request_fn: RequestFn | None = None,
) -> int:
    parser = argparse.ArgumentParser(
        description="Enforce monotonic ratchets and base-branch CODEOWNERS approval on exact HEAD."
    )
    parser.add_argument("--repo-root", default=".", help="Git repository root (default: .)")
    parser.add_argument("--base", required=True, help="Base commit/ref for CODEOWNERS and ratchet baseline")
    parser.add_argument("--head", default="HEAD", help="Head git ref (default: HEAD)")
    parser.add_argument("--head-sha", default=os.environ.get("HEAD_SHA", ""), help="Exact HEAD commit SHA")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""), help="GitHub owner/repo")
    parser.add_argument(
        "--pr",
        type=int,
        default=int(os.environ.get("PR_NUMBER", "0") or "0"),
        help="GitHub pull request number",
    )
    parser.add_argument(
        "--approval-label",
        default=DEFAULT_APPROVAL_LABEL,
        help="Solo-maintainer bootstrap approval label for loosened numeric ratchets (never accepted for bot PRs)",
    )
    parser.add_argument(
        "--arch-approval-label",
        default=DEFAULT_ARCH_APPROVAL_LABEL,
        help="Solo-maintainer bootstrap approval label for architecture/governance edits (never accepted for bot PRs)",
    )
    parser.add_argument(
        "--summary-file",
        default=os.environ.get("GITHUB_STEP_SUMMARY", ""),
        help="Optional Markdown summary file to append to (default: GITHUB_STEP_SUMMARY)",
    )
    parser.add_argument(
        "--json-out",
        default="",
        help="Optional path to write machine-readable JSON result",
    )

    args = parser.parse_args(argv)
    token = os.environ.get("GITHUB_TOKEN", "")
    api_base = os.environ.get("GITHUB_API_URL", DEFAULT_API_BASE).rstrip("/")

    result = evaluate_ratchet_guard(
        repo_root=Path(args.repo_root).resolve(),
        base_ref=args.base,
        head_ref=args.head,
        head_sha=args.head_sha,
        repo=args.repo,
        pr_number=args.pr,
        token=token,
        approval_label=args.approval_label,
        arch_approval_label=args.arch_approval_label,
        api_base=api_base,
        run_git=run_git,
        request_fn=request_fn,
    )

    summary_md = format_markdown_summary(result)
    if args.summary_file:
        with open(args.summary_file, "a", encoding="utf-8") as fh:
            fh.write(summary_md + "\n")

    if args.json_out:
        payload = {
            "ok": result.ok,
            "base_ref": result.base_ref,
            "head_ref": result.head_ref,
            "head_sha": result.head_sha,
            "approval_required": result.approval_required,
            "approval_granted": result.approval_granted,
            "approval_method": result.approval_method,
            "approval_message": result.approval_message,
            "tightened_count": len(result.tightened),
            "loosened_count": len(result.loosened),
            "flagged_paths": [f.path for f in result.flagged_files],
        }
        Path(args.json_out).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    if result.ok:
        print(f"ratchet-guard: PASS — {result.approval_message}")
        for m in result.tightened:
            print(f"  [tightened] {m.file}:{m.metric} ({m.base_value} -> {m.head_value})")
        return 0

    print(f"ratchet-guard: FAIL — {result.approval_message}", file=sys.stderr)
    for m in result.loosened:
        print(
            f"  [loosened] {m.file}:{m.metric} ({m.base_value} -> {m.head_value}; {m.detail})",
            file=sys.stderr,
        )
    for f in result.flagged_files:
        print(
            f"  [flagged] {f.path} (owners={list(f.owners) or ['<maintainer>']}): {'; '.join(f.reasons)}",
            file=sys.stderr,
        )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
