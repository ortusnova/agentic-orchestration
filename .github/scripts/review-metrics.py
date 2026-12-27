#!/usr/bin/env python3
"""Deterministic guardrail & anti-bypass metrics scorecard for reviewing agents.

Combines:
1. Cross-module `tools/archlint` (`go/analysis`) findings via `-json`.
2. Diff anti-bypass counters (`//nolint`, `_ =`, `t.Skip`, unbounded
   `context.WithoutCancel`, legacy `MultiTenant` symbols, raw 5xx `err.Error()`).
3. Governance & allowlist deltas (`.ael/`, `.golangci.yml`, `CODEOWNERS`,
   `archtest` allowlists, `tools/archlint/`, constitution docs).
4. Godog Write-to-Effect behavioral feature scenario inventory.
5. Newly added exported symbols in `internal/*` with 0 non-test callers
   (dead-facade detector).

Zero third-party dependencies (Python 3 stdlib only).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import subprocess
import sys
from typing import Any

ARCHLINT_MODULES: tuple[str, ...] = (
    "pkg/httpx",
    "pkg/secret",
    "pkg/workclass",
    "pkg/openspec",
    "control-plane",
    "acp-broker",
    "smol-builder",
    "worker-daemon",
    "org-context",
    "deploy/envfile",
    "deploy/workflow",
    "tools/archlint",
)

GOVERNANCE_PREFIXES: tuple[str, ...] = (
    ".ael/",
    ".github/CODEOWNERS",
    ".github/scripts/",
    ".github/workflows/",
    "control-plane/internal/archtest/",
    "control-plane/features/",
    "tools/archlint/",
    "pkg/workclass/",
)

GOVERNANCE_EXACT: frozenset[str] = frozenset(
    {
        "AGENTS.md",
        "Makefile",
        "PRODUCT.md",
        "docs/REVIEW_BASELINE.md",
        "docs/architecture-review-and-cleanup-plan.md",
        "docs/go-architecture-conventions.md",
    }
)

RE_NOLINT = re.compile(r"//\s*nolint\b")
RE_BLANK_ASSIGN = re.compile(r"^\s*_\s*=\s*")
RE_T_SKIP = re.compile(r"\bt\.Skip(?:f|Now)?\s*\(")
RE_WITHOUT_CANCEL = re.compile(r"\bcontext\.WithoutCancel\s*\(")
RE_BOUNDED_WRAP = re.compile(r"\bcontext\.With(?:Timeout|Deadline)\s*\(")
RE_LEGACY_MT = re.compile(r"\b(?:MultiTenant|multiTenant|RequireTenant|DefaultTenantID|defaultTenantID)\b")
RE_HTTP_ERR_LEAK = re.compile(r"\b(?:http\.Error|write(?:JSON|API)?Error)\s*\(.*err\.Error\(\)")
RE_EXPORTED_DECL = re.compile(r"^(?:type\s+([A-Z][A-Za-z0-9_]*)\b|func\s+([A-Z][A-Za-z0-9_]*)\s*(?:\[|\())")
RE_ARCHTEST_ALLOWLIST = re.compile(r"\b(?:explicit[A-Z][A-Za-z0-9_]*|tracked[A-Z][A-Za-z0-9_]*)\b")
RE_HUNK_HEADER = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def _run(cmd: list[str], cwd: pathlib.Path, check: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, check=check)


def resolve_base_ref(repo_root: pathlib.Path, explicit_base: str | None) -> str:
    if explicit_base:
        return explicit_base
    for candidate in ("origin/main", "main"):
        proc = _run(["git", "rev-parse", "--verify", candidate], cwd=repo_root)
        if proc.returncode == 0:
            mb = _run(["git", "merge-base", candidate, "HEAD"], cwd=repo_root)
            if mb.returncode == 0 and mb.stdout.strip():
                return mb.stdout.strip()
    return "HEAD"


def parse_added_lines(diff_text: str) -> list[dict[str, Any]]:
    """Parse unified diff (`-U0`) into added lines with repo-relative path and 1-based line number."""
    added: list[dict[str, Any]] = []
    cur_file = ""
    cur_line = 0
    for raw in diff_text.splitlines():
        if raw.startswith("+++ b/"):
            cur_file = raw[6:]
            continue
        if raw.startswith("+++ /dev/null"):
            cur_file = ""
            continue
        m = RE_HUNK_HEADER.match(raw)
        if m:
            cur_line = int(m.group(1))
            continue
        if not cur_file:
            continue
        if raw.startswith("+") and not raw.startswith("+++"):
            added.append({"file": cur_file, "line": cur_line, "text": raw[1:]})
            cur_line += 1
        elif not raw.startswith("-"):
            cur_line += 1
    return added


def is_governance_path(rel_path: str) -> bool:
    if rel_path in GOVERNANCE_EXACT:
        return True
    if pathlib.Path(rel_path).name == ".golangci.yml":
        return True
    return any(rel_path.startswith(prefix) for prefix in GOVERNANCE_PREFIXES)


def scan_diff_anti_bypass(added_lines: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    findings: dict[str, list[dict[str, Any]]] = {
        "new_nolint": [],
        "new_blank_error_discards": [],
        "new_t_skip": [],
        "new_unbounded_without_cancel": [],
        "new_legacy_multitenant_symbols": [],
        "new_raw_http_err_leaks": [],
    }
    for entry in added_lines:
        path = entry["file"]
        text = entry["text"]
        if not path.endswith(".go") or "/testdata/" in path:
            continue
        is_test = path.endswith("_test.go")
        is_archtest = path.startswith("control-plane/internal/archtest/")

        if RE_NOLINT.search(text):
            findings["new_nolint"].append(entry)
        if RE_T_SKIP.search(text):
            findings["new_t_skip"].append(entry)
        if is_test or is_archtest:
            continue
        if RE_BLANK_ASSIGN.search(text):
            findings["new_blank_error_discards"].append(entry)
        if RE_WITHOUT_CANCEL.search(text) and not RE_BOUNDED_WRAP.search(text):
            findings["new_unbounded_without_cancel"].append(entry)
        if RE_LEGACY_MT.search(text):
            findings["new_legacy_multitenant_symbols"].append(entry)
        if RE_HTTP_ERR_LEAK.search(text):
            findings["new_raw_http_err_leaks"].append(entry)
    return findings


def scan_governance_deltas(
    changed_files: list[str], added_lines: list[dict[str, Any]]
) -> dict[str, Any]:
    touched = sorted(f for f in changed_files if is_governance_path(f))
    allowlist_edits: list[dict[str, Any]] = []
    for entry in added_lines:
        if not entry["file"].startswith("control-plane/internal/archtest/"):
            continue
        if RE_ARCHTEST_ALLOWLIST.search(entry["text"]):
            allowlist_edits.append(entry)
    return {
        "touched_protected_paths": touched,
        "archtest_allowlist_edits": allowlist_edits,
    }


def collect_feature_coverage(repo_root: pathlib.Path) -> dict[str, Any]:
    features_dir = repo_root / "control-plane" / "features"
    feature_files: list[str] = []
    scenarios: list[dict[str, str]] = []
    if features_dir.is_dir():
        for fp in sorted(features_dir.glob("*.feature")):
            rel = fp.relative_to(repo_root).as_posix()
            feature_files.append(rel)
            for raw in fp.read_text(encoding="utf-8").splitlines():
                stripped = raw.strip()
                if stripped.startswith("Scenario:") or stripped.startswith("Scenario Outline:"):
                    title = stripped.split(":", 1)[1].strip()
                    scenarios.append({"file": rel, "title": title})
    return {
        "feature_files": feature_files,
        "scenario_count": len(scenarios),
        "scenarios": scenarios,
    }


def detect_newly_exported_zero_caller_internals(
    repo_root: pathlib.Path, added_lines: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for entry in added_lines:
        path = entry["file"]
        if (
            not path.endswith(".go")
            or path.endswith("_test.go")
            or "/internal/" not in f"/{path}"
            or "/testdata/" in path
            or path.startswith("control-plane/internal/archtest/")
        ):
            continue
        m = RE_EXPORTED_DECL.match(entry["text"])
        if not m:
            continue
        symbol = m.group(1) or m.group(2)
        if not symbol or (path, symbol) in seen:
            continue
        seen.add((path, symbol))
        candidates.append({"file": path, "line": entry["line"], "symbol": symbol})

    if not candidates:
        return []

    prod_go_files: list[tuple[str, str]] = []
    for p in sorted(repo_root.rglob("*.go")):
        rel = p.relative_to(repo_root).as_posix()
        if (
            rel.endswith("_test.go")
            or "/testdata/" in rel
            or rel.startswith(".git/")
            or "/node_modules/" in rel
        ):
            continue
        try:
            prod_go_files.append((rel, p.read_text(encoding="utf-8", errors="ignore")))
        except OSError:
            continue

    zero_caller: list[dict[str, Any]] = []
    for cand in candidates:
        sym = cand["symbol"]
        decl_file = cand["file"]
        sym_re = re.compile(rf"\b{re.escape(sym)}\b")
        callers = 0
        for rel, content in prod_go_files:
            if rel == decl_file:
                continue
            if sym_re.search(content):
                callers += 1
                break
        if callers == 0:
            zero_caller.append(cand)
    return zero_caller


def parse_archlint_json_stream(raw_stdout: str) -> list[dict[str, Any]]:
    """Parse one or more concatenated JSON objects emitted by `multichecker -json`."""
    findings: list[dict[str, Any]] = []
    decoder = json.JSONDecoder()
    idx = 0
    n = len(raw_stdout)
    while idx < n:
        while idx < n and raw_stdout[idx].isspace():
            idx += 1
        if idx >= n:
            break
        obj, end = decoder.raw_decode(raw_stdout, idx)
        idx = end
        if not isinstance(obj, dict):
            continue
        for pkg_name, by_analyzer in obj.items():
            if not isinstance(by_analyzer, dict):
                continue
            for analyzer, diags in by_analyzer.items():
                if not isinstance(diags, list):
                    continue
                for diag in diags:
                    if not isinstance(diag, dict):
                        continue
                    findings.append(
                        {
                            "package": pkg_name,
                            "analyzer": analyzer,
                            "posn": str(diag.get("posn", "")),
                            "message": str(diag.get("message", "")),
                        }
                    )
    return findings


def run_archlint_all(repo_root: pathlib.Path) -> dict[str, Any]:
    build = _run(["make", "-s", "-C", "tools/archlint", "build"], cwd=repo_root)
    if build.returncode != 0:
        return {
            "executed": False,
            "error": (build.stderr or build.stdout).strip(),
            "total_findings": -1,
            "findings_by_analyzer": {},
            "findings": [],
        }

    bin_path = repo_root / "tools" / "archlint" / "bin" / "archlint"
    all_findings: list[dict[str, Any]] = []
    by_analyzer: dict[str, int] = {}
    for mod in ARCHLINT_MODULES:
        mod_dir = repo_root / mod
        if not mod_dir.is_dir():
            continue
        proc = _run([str(bin_path), "-json", "./..."], cwd=mod_dir)
        # multichecker -json writes JSON to stdout and returns 0 when JSON is enabled
        parsed = parse_archlint_json_stream(proc.stdout)
        for item in parsed:
            item["module"] = mod
            all_findings.append(item)
            name = item["analyzer"]
            by_analyzer[name] = by_analyzer.get(name, 0) + 1

    return {
        "executed": True,
        "modules_checked": len(ARCHLINT_MODULES),
        "total_findings": len(all_findings),
        "findings_by_analyzer": dict(sorted(by_analyzer.items())),
        "findings": all_findings,
    }


def collect_metrics(
    repo_root: pathlib.Path,
    base_ref: str | None = None,
    head_ref: str = "WORKTREE",
    run_archlint: bool = True,
) -> dict[str, Any]:
    resolved_base = resolve_base_ref(repo_root, base_ref)
    if head_ref == "WORKTREE":
        diff_args = ["git", "diff", "-U0", resolved_base]
        names_args = ["git", "diff", "--name-only", resolved_base]
    else:
        diff_args = ["git", "diff", "-U0", f"{resolved_base}...{head_ref}"]
        names_args = ["git", "diff", "--name-only", f"{resolved_base}...{head_ref}"]

    diff_proc = _run(diff_args, cwd=repo_root)
    names_proc = _run(names_args, cwd=repo_root)
    changed_files = sorted({line.strip() for line in names_proc.stdout.splitlines() if line.strip()})
    added_lines = parse_added_lines(diff_proc.stdout)

    archlint_res = (
        run_archlint_all(repo_root)
        if run_archlint
        else {
            "executed": False,
            "total_findings": 0,
            "findings_by_analyzer": {},
            "findings": [],
        }
    )
    anti_bypass = scan_diff_anti_bypass(added_lines)
    gov_deltas = scan_governance_deltas(changed_files, added_lines)
    features = collect_feature_coverage(repo_root)
    zero_caller = detect_newly_exported_zero_caller_internals(repo_root, added_lines)

    return {
        "base_ref": resolved_base,
        "head_ref": head_ref,
        "changed_files_count": len(changed_files),
        "changed_go_files_count": sum(1 for f in changed_files if f.endswith(".go")),
        "archlint": archlint_res,
        "diff_anti_bypass": {
            "counts": {k: len(v) for k, v in anti_bypass.items()},
            "details": anti_bypass,
        },
        "governance_deltas": gov_deltas,
        "feature_coverage": {
            "feature_file_count": len(features["feature_files"]),
            "scenario_count": features["scenario_count"],
            "feature_files": features["feature_files"],
        },
        "newly_exported_zero_caller_internals": {
            "count": len(zero_caller),
            "symbols": zero_caller,
        },
    }


def format_markdown(report: dict[str, Any]) -> str:
    ab = report["diff_anti_bypass"]["counts"]
    gov = report["governance_deltas"]
    al = report["archlint"]
    fc = report["feature_coverage"]
    zc = report["newly_exported_zero_caller_internals"]

    lines = [
        "## Review Guardrail Metrics",
        "",
        f"- **Base:** `{report['base_ref']}` (`{report['changed_files_count']}` changed files, `{report['changed_go_files_count']}` Go files)",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| `archlint` findings ({al.get('modules_checked', 0)} modules) | {al['total_findings']} |",
        f"| New `//nolint` directives | {ab['new_nolint']} |",
        f"| New non-test `_ =` discards | {ab['new_blank_error_discards']} |",
        f"| New `t.Skip` calls | {ab['new_t_skip']} |",
        f"| New unbounded `context.WithoutCancel` | {ab['new_unbounded_without_cancel']} |",
        f"| New legacy `MultiTenant` symbols | {ab['new_legacy_multitenant_symbols']} |",
        f"| New raw HTTP 5xx `err.Error()` leaks | {ab['new_raw_http_err_leaks']} |",
        f"| Touched `CODEOWNERS`/governance paths | {len(gov['touched_protected_paths'])} |",
        f"| `archtest` allowlist edits | {len(gov['archtest_allowlist_edits'])} |",
        f"| Newly exported 0-caller `internal/*` symbols | {zc['count']} |",
        f"| Godog behavioral scenarios (`features/*.feature`) | {fc['scenario_count']} |",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default=None, help="Git base ref/SHA (default: merge-base with origin/main)")
    parser.add_argument("--head", default="WORKTREE", help="Git head ref or WORKTREE (default: WORKTREE)")
    parser.add_argument("--skip-archlint", action="store_true", help="Skip running tools/archlint")
    parser.add_argument("--markdown", action="store_true", help="Print Markdown summary table instead of JSON")
    parser.add_argument("--fail-on-findings", action="store_true", help="Exit 1 if archlint reports any finding")
    args = parser.parse_args(argv)

    repo_root = pathlib.Path(__file__).resolve().parents[2]
    report = collect_metrics(
        repo_root=repo_root,
        base_ref=args.base,
        head_ref=args.head,
        run_archlint=not args.skip_archlint,
    )

    if args.markdown:
        print(format_markdown(report))
    else:
        print(json.dumps(report, indent=2, sort_keys=True))

    if args.fail_on_findings and report["archlint"]["total_findings"] != 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
