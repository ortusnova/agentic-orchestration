#!/usr/bin/env python3
"""Compute path-gated CI job execution plan and reuse passing PR job hashes."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import urllib.parse
from typing import Callable

SHARED_CI_PATHS = [
    ".github/workflows/ci.yml",
    ".github/scripts/ci-changes.py",
]

GO_SHARED_PATHS = [
    "go.work",
    "go.work.sum",
    *SHARED_CI_PATHS,
]

JOB_SPECS: dict[str, dict[str, object]] = {
    "pkg/workclass": {
        "check_name": "Go (pkg/workclass)",
        "paths": ["pkg/workclass", *GO_SHARED_PATHS],
    },
    "pkg/httpx": {
        "check_name": "Go (pkg/httpx)",
        "paths": ["pkg/httpx", *GO_SHARED_PATHS],
    },
    "pkg/secret": {
        "check_name": "Go (pkg/secret)",
        "paths": ["pkg/secret", *GO_SHARED_PATHS],
    },
    "acp-broker": {
        "check_name": "Go (acp-broker)",
        "paths": ["acp-broker", "pkg/secret", *GO_SHARED_PATHS],
    },
    "control-plane": {
        "check_name": "Go (control-plane)",
        "paths": ["control-plane", "pkg", *GO_SHARED_PATHS],
    },
    "pkg/openspec": {
        "check_name": "Go (pkg/openspec)",
        "paths": ["pkg/openspec", *GO_SHARED_PATHS],
    },
    "smol-builder": {
        "check_name": "Go (smol-builder)",
        "paths": ["smol-builder", "pkg/secret", *GO_SHARED_PATHS],
    },
    "worker-daemon": {
        "check_name": "Go (worker-daemon)",
        "paths": [
            "worker-daemon",
            "pkg",
            "control-plane/cmd/ao-control",
            "control-plane/internal",
            "control-plane/go.mod",
            *GO_SHARED_PATHS,
        ],
    },
    "workbench": {
        "check_name": "Workbench",
        "paths": [
            "workbench",
            ".nvmrc",
            *SHARED_CI_PATHS,
        ],
    },
    "org-context": {
        "check_name": "Org context",
        "paths": [
            "org-context",
            "pkg/httpx",
            "pkg/secret",
            *GO_SHARED_PATHS,
        ],
    },
    "deploy": {
        "check_name": "Deploy kit",
        "paths": [
            "deploy",
            "versions.yaml",
            ".github/scripts/deps.py",
            "pkg",
            "control-plane",
            "worker-daemon",
            "smol-builder",
            ".sandbox",
            *GO_SHARED_PATHS,
        ],
    },
    "repo": {
        "check_name": "Licenses and specs",
        "paths": [
            "LICENSE",
            "pkg/workclass/LICENSE",
            "pkg/httpx/LICENSE",
            "pkg/secret/LICENSE",
            "acp-broker/LICENSE",
            "control-plane/LICENSE",
            "pkg/openspec/LICENSE",
            "smol-builder/LICENSE",
            "workbench/LICENSE",
            "worker-daemon/LICENSE",
            "org-context/LICENSE",
            "tools/archlint/LICENSE",
            "specs",
            "versions.yaml",
            "control-plane/images",
            "smol-builder/layers",
            "deploy/kind/manifests",
            "deploy/kind/fixtures",
            "deploy/live-proof-pack",
            "deploy/pack",
            ".github/workflows",
            "Makefile",
            ".nvmrc",
            ".github/scripts",
            *SHARED_CI_PATHS,
        ],
    },
    "control-plane-live": {
        "check_name": "Control plane (lean images, pins, live integration)",
        "paths": [
            "control-plane",
            "pkg",
            "workbench/frontend",
            "org-context",
            "worker-daemon",
            "acp-broker",
            "deploy/test-egress-live.sh",
            "versions.yaml",
            ".github/scripts/deps.py",
            "Makefile",
            "LICENSE",
            ".dockerignore",
            ".nvmrc",
            *GO_SHARED_PATHS,
        ],
    },
}

E2E_KIND_PATHS: list[str] = [
    "Makefile",
    "go.work",
    "go.work.sum",
    "pkg",
    "control-plane",
    "worker-daemon",
    "acp-broker",
    "workbench",
    "org-context",
    "deploy/kind",
    "deploy/envfile",
    "deploy/workflow",
    "versions.yaml",
    ".github/scripts/deps.py",
    "deploy/test-egress-live.sh",
    "e2e",
    ".github/workflows/e2e-kind.yml",
    ".github/scripts/ci-changes.py",
]

CHECK_NAME_TO_KEY = {
    spec["check_name"]: key for key, spec in JOB_SPECS.items()
}


def e2e_kind_matched_paths(changed_files: list[str]) -> list[str]:
    """Return changed files that trigger the Portable E2E (kind) workflow."""
    return [f for f in changed_files if path_matches(f, E2E_KIND_PATHS)]


def build_e2e_kind_decision(
    *,
    repo_dir: str,
    event_name: str,
    base_sha: str = "",
    head_sha: str = "HEAD",
) -> tuple[bool, list[str], str]:
    """Compute whether Portable E2E (kind) should run for the given event/diff."""
    if event_name != "pull_request":
        return True, [], f"Non-PR event ({event_name}): running Portable E2E (kind)."

    changed_files = pr_changed_files(repo_dir, base_sha, head_sha)
    if changed_files is None:
        return True, [], "Diff unavailable; running Portable E2E (kind)."

    matched = e2e_kind_matched_paths(changed_files)
    if matched:
        return True, matched, "Runtime paths changed — running Portable E2E (kind):"
    return False, [], "Zero runtime paths changed — skipping heavy kind boot."


def path_matches(changed_file: str, dep_paths: list[str]) -> bool:
    """Return True when changed_file matches or lives under any path in dep_paths."""
    clean = changed_file.strip("/")
    for dep in dep_paths:
        target = dep.strip("/")
        if clean == target or clean.startswith(target + "/"):
            return True
    return False


def _run(cmd: list[str], cwd: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(cmd, cwd=cwd, capture_output=True, check=False)


def _git_lines_nul(cmd: list[str], cwd: str) -> list[str] | None:
    res = _run(cmd, cwd)
    if res.returncode != 0:
        return None
    raw = res.stdout.decode("utf-8", errors="replace")
    return [item for item in raw.split("\0") if item]


def _target_branch_tip(repo_dir: str, base_sha: str, head_sha: str) -> str | None:
    """Return the target branch commit SHA (HEAD^1 for GitHub PR merge commits, else base_sha)."""
    head2 = _run(["git", "rev-parse", "--verify", "--quiet", "HEAD^2"], repo_dir)
    if head2.returncode == 0:
        head2_sha = head2.stdout.decode("utf-8", errors="replace").strip()
        if not head_sha or head2_sha == head_sha:
            if _run(["git", "rev-parse", "--verify", "--quiet", "HEAD^1"], repo_dir).returncode == 0:
                return "HEAD^1"
    return base_sha or None


def pr_changed_files(repo_dir: str, base_sha: str, head_sha: str) -> list[str] | None:
    """Return repo-relative paths modified by the PR, or None if diff cannot be determined."""
    target = _target_branch_tip(repo_dir, base_sha, head_sha)
    if target == "HEAD^1":
        files = _git_lines_nul(["git", "diff", "--name-only", "-z", "HEAD^1", "HEAD"], repo_dir)
        if files is not None:
            return files
    if base_sha and head_sha:
        files = _git_lines_nul(["git", "diff", "--name-only", "-z", f"{base_sha}...{head_sha}"], repo_dir)
        if files is not None:
            return files
        return _git_lines_nul(["git", "diff", "--name-only", "-z", f"{base_sha}..{head_sha}"], repo_dir)
    return None


def compute_tree_hash(repo_dir: str, commit_sha: str, dep_paths: list[str]) -> str | None:
    """Compute a deterministic SHA-256 hash of git tree entries for dep_paths at commit_sha."""
    res = _run(["git", "ls-tree", "-z", commit_sha, "--", *dep_paths], repo_dir)
    if res.returncode != 0:
        return None
    entries = sorted(e for e in res.stdout.decode("utf-8", errors="replace").split("\0") if e)
    return hashlib.sha256("\n".join(entries).encode("utf-8")).hexdigest()[:16]


def main_touched_since(repo_dir: str, created_at_iso: str, dep_paths: list[str], target_ref: str | None) -> bool:
    """Return True if target branch may have touched dep_paths after created_at_iso."""
    if not created_at_iso or not target_ref:
        return True
    if _run(["git", "rev-parse", "--verify", "--quiet", target_ref], repo_dir).returncode != 0:
        return True
    try:
        ts = dt.datetime.fromisoformat(created_at_iso.replace("Z", "+00:00"))
    except ValueError:
        return True
    since_iso = (ts - dt.timedelta(seconds=300)).strftime("%Y-%m-%dT%H:%M:%SZ")
    res = _run(
        ["git", "log", f"--since={since_iso}", "--name-only", "-z", "--format=", target_ref],
        repo_dir,
    )
    if res.returncode != 0:
        return True
    files = [item for item in res.stdout.decode("utf-8", errors="replace").split("\0") if item]
    return any(path_matches(f, dep_paths) for f in files)


def _gh_api_json(path: str, cwd: str) -> dict:
    res = _run(["gh", "api", path], cwd)
    if res.returncode != 0:
        raise RuntimeError(res.stderr.decode("utf-8", errors="replace").strip() or "gh api failed")
    return json.loads(res.stdout.decode("utf-8"))


def _ensure_commit(sha: str, cwd: str) -> bool:
    if _run(["git", "cat-file", "-e", f"{sha}^{{commit}}"], cwd).returncode == 0:
        return True
    return _run(["git", "fetch", "--no-tags", "--depth=1", "origin", sha], cwd).returncode == 0


def find_passing_runs(
    *,
    repo_dir: str,
    repo: str,
    current_run_id: str,
    pr_number: int | None,
    base_sha: str,
    head_sha: str,
    head_ref: str,
    current_hashes: dict[str, str | None],
    candidate_keys: set[str],
    gh_api_fn: Callable[[str], dict] | None = None,
    ensure_commit_fn: Callable[[str], bool] | None = None,
    max_runs_to_inspect: int = 8,
) -> dict[str, int]:
    """Find newest prior passing run ID on the same PR whose job inputs match current_hashes."""
    if not candidate_keys or not repo or not head_ref or not head_sha:
        return {}
    api = gh_api_fn or (lambda p: _gh_api_json(p, repo_dir))
    has_commit = ensure_commit_fn or (lambda sha: _ensure_commit(sha, repo_dir))
    target_ref = _target_branch_tip(repo_dir, base_sha, head_sha)

    encoded_branch = urllib.parse.quote(head_ref, safe="")
    try:
        runs_payload = api(
            f"repos/{repo}/actions/workflows/ci.yml/runs?event=pull_request&branch={encoded_branch}&per_page=20"
        )
    except Exception as exc:
        print(f"ci-changes: skipping prior-run hash lookup ({exc})", file=sys.stderr)
        return {}

    matching_runs = []
    for r in runs_payload.get("workflow_runs", []):
        if str(r.get("id", "")) == str(current_run_id):
            continue
        r_sha = r.get("head_sha") or ""
        if not r_sha or r_sha == head_sha:
            continue
        head_repo = (r.get("head_repository") or {}).get("full_name", repo)
        if head_repo != repo:
            continue
        prs = r.get("pull_requests") or []
        if pr_number is not None and prs and not any(pr.get("number") == pr_number for pr in prs):
            continue
        matching_runs.append(r)

    matching_runs.sort(key=lambda r: r.get("created_at", ""), reverse=True)
    matched: dict[str, int] = {}
    remaining = set(candidate_keys)

    for run in matching_runs[:max_runs_to_inspect]:
        if not remaining:
            break
        r_sha = run["head_sha"]
        r_id = int(run["id"])
        if not has_commit(r_sha):
            continue
        try:
            jobs_payload = api(f"repos/{repo}/actions/runs/{r_id}/jobs?per_page=50")
        except Exception as exc:
            print(f"ci-changes: could not read jobs for run {r_id} ({exc})", file=sys.stderr)
            continue

        for job in jobs_payload.get("jobs", []):
            key = CHECK_NAME_TO_KEY.get(job.get("name", ""))
            if key not in remaining:
                continue
            if job.get("status") != "completed" or job.get("conclusion") != "success":
                continue
            cur_hash = current_hashes.get(key)
            if not cur_hash:
                continue
            prior_hash = compute_tree_hash(repo_dir, r_sha, JOB_SPECS[key]["paths"])  # type: ignore[arg-type]
            if prior_hash != cur_hash:
                continue
            if main_touched_since(repo_dir, run.get("created_at", ""), JOB_SPECS[key]["paths"], target_ref):  # type: ignore[arg-type]
                continue
            matched[key] = r_id
            remaining.remove(key)

    return matched


def build_plan(
    *,
    repo_dir: str,
    event_name: str,
    repo: str = "",
    current_run_id: str = "",
    pr_number: int | None = None,
    base_sha: str = "",
    head_sha: str = "",
    head_ref: str = "",
    head_repo: str = "",
    gh_api_fn: Callable[[str], dict] | None = None,
    ensure_commit_fn: Callable[[str], bool] | None = None,
) -> dict[str, dict[str, object]]:
    """Build the execution plan across all CI jobs."""
    if event_name != "pull_request":
        reason = f"full run ({event_name})"
        return {key: {"run": True, "reason": reason, "hash": ""} for key in JOB_SPECS}

    changed_files = pr_changed_files(repo_dir, base_sha, head_sha)
    if changed_files is None:
        return {
            key: {"run": True, "reason": "diff unavailable; running full check", "hash": ""}
            for key in JOB_SPECS
        }

    current_hashes: dict[str, str | None] = {}
    changed_keys: set[str] = set()
    for key, spec in JOB_SPECS.items():
        paths = spec["paths"]  # type: ignore[assignment]
        current_hashes[key] = compute_tree_hash(repo_dir, head_sha, paths) if head_sha else None
        if any(path_matches(f, paths) for f in changed_files):
            changed_keys.add(key)

    reused_runs: dict[str, int] = {}
    if changed_keys and (not head_repo or head_repo == repo):
        reused_runs = find_passing_runs(
            repo_dir=repo_dir,
            repo=repo,
            current_run_id=current_run_id,
            pr_number=pr_number,
            base_sha=base_sha,
            head_sha=head_sha,
            head_ref=head_ref,
            current_hashes=current_hashes,
            candidate_keys=changed_keys,
            gh_api_fn=gh_api_fn,
            ensure_commit_fn=ensure_commit_fn,
        )

    plan: dict[str, dict[str, object]] = {}
    for key in JOB_SPECS:
        tree_hash = current_hashes.get(key) or ""
        if key not in changed_keys:
            plan[key] = {
                "run": False,
                "reason": f"Skipped: no inputs changed for {key}",
                "hash": tree_hash,
            }
        elif key in reused_runs:
            plan[key] = {
                "run": False,
                "reason": f"Skipped: component inputs unchanged since passing run {reused_runs[key]}",
                "hash": tree_hash,
            }
        else:
            plan[key] = {
                "run": True,
                "reason": f"Running: inputs changed ({tree_hash or 'unknown'})",
                "hash": tree_hash,
            }
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compute path-gated CI execution plans.")
    parser.add_argument(
        "--e2e-kind",
        action="store_true",
        help="Evaluate Portable E2E (kind) runtime path triggers and emit run=true|false.",
    )
    parser.add_argument("--base", default="", help="Base commit SHA for PR diff (overrides PR_BASE_SHA).")
    parser.add_argument("--head", default="", help="Head commit SHA/ref for PR diff (overrides PR_HEAD_SHA).")
    parser.add_argument("--repo-dir", default="", help="Repository root directory (defaults to cwd).")
    args = parser.parse_args(argv)

    repo_dir = args.repo_dir or os.getcwd()
    event_name = os.environ.get("GITHUB_EVENT_NAME", "pull_request")
    base_sha = args.base or os.environ.get("PR_BASE_SHA", "")
    head_sha = args.head or os.environ.get("PR_HEAD_SHA", "")

    if args.e2e_kind:
        should_run, matched, reason = build_e2e_kind_decision(
            repo_dir=repo_dir,
            event_name=event_name,
            base_sha=base_sha,
            head_sha=head_sha or "HEAD",
        )
        run_val = "true" if should_run else "false"
        github_output = os.environ.get("GITHUB_OUTPUT")
        if github_output:
            with open(github_output, "a", encoding="utf-8") as fh:
                fh.write(f"run={run_val}\n")
        else:
            print(f"run={run_val}")
        print(reason)
        for rel in matched:
            print(rel)
        return 0

    pr_num_raw = os.environ.get("PR_NUMBER", "").strip()
    pr_number = int(pr_num_raw) if pr_num_raw.isdigit() else None

    plan = build_plan(
        repo_dir=repo_dir,
        event_name=event_name,
        repo=os.environ.get("GITHUB_REPOSITORY", ""),
        current_run_id=os.environ.get("GITHUB_RUN_ID", ""),
        pr_number=pr_number,
        base_sha=base_sha,
        head_sha=head_sha,
        head_ref=os.environ.get("PR_HEAD_REF", ""),
        head_repo=os.environ.get("PR_HEAD_REPO", ""),
    )

    plan_json = json.dumps(plan, separators=(",", ":"))
    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        with open(github_output, "a", encoding="utf-8") as fh:
            fh.write(f"plan={plan_json}\n")
    else:
        print(plan_json)

    lines = ["| Job | Run | Hash | Reason |", "| --- | --- | --- | --- |"]
    for key, entry in plan.items():
        name = JOB_SPECS[key]["check_name"]
        lines.append(f"| {name} | {entry['run']} | `{entry['hash']}` | {entry['reason']} |")
    summary = "\n".join(lines) + "\n"
    print(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as fh:
            fh.write(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
