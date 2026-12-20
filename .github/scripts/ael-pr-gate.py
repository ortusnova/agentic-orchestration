#!/usr/bin/env python3
"""GitHub PR gate helpers for Architecture (AEL) CI workflow.

Provides two deterministic, zero-third-party-dependency subcommands:
  1. upsert-comment: Upserts a single sticky PR comment marked with an HTML
     comment marker (e.g. <!-- ael-diff-summary -->). Degrades cleanly on
     read-only fork PR tokens (HTTP 401/403) without failing the workflow.
  2. verify-breaking-label: Fail-closed verification that the PR currently has
     the breaking-change override label (default: arch-approved) AND
     that the most recent label event was applied by a human user
     (actor.type == "User", not a bot) with write/maintain/admin repository
     permission.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

DEFAULT_API_BASE = "https://api.github.com"
DEFAULT_MARKER = "<!-- ael-diff-summary -->"
DEFAULT_LABEL = "arch-approved"
ALLOWED_PERMISSIONS = {"admin", "write"}
DISALLOWED_ROLES = {"read", "triage", "none"}


class GitHubAPIError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"GitHub API HTTP {status}: {message}")
        self.status = status
        self.message = message


def _make_request(
    url: str,
    token: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
) -> tuple[Any, dict[str, str]]:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "agentic-orchestration-ael-gate",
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
        try:
            err_body = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise GitHubAPIError(exc.code, err_body or exc.reason) from exc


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
    request_fn: Callable[..., tuple[Any, dict[str, str]]] = _make_request,
    max_pages: int = 20,
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    url: str | None = initial_url
    pages = 0
    while url and pages < max_pages:
        body, headers = request_fn(url, token, method="GET", payload=None)
        if not isinstance(body, list):
            raise GitHubAPIError(500, f"expected JSON list from {url}")
        items.extend(body)
        url = _next_link(headers)
        pages += 1
    return items


def render_approval_footer(breaking: bool, label: str = DEFAULT_LABEL) -> str:
    """Render the standard CODEOWNERS + label approval callout for AEL comments."""
    if breaking:
        return (
            "---\n"
            f"> **Approval required:** Breaking architecture changes detected in `.ael/`. "
            f"Requires `CODEOWNERS` review and `{label}` label to approve."
        )
    return (
        "---\n"
        f"> **Approval required:** Architecture changes in `.ael/` require `CODEOWNERS` review "
        f"(or solo-maintainer `{label}` label) to approve."
    )


def upsert_pr_comment(
    repo: str,
    pr_number: int,
    body_text: str,
    token: str,
    marker: str = DEFAULT_MARKER,
    api_base: str = DEFAULT_API_BASE,
    request_fn: Callable[..., tuple[Any, dict[str, str]]] = _make_request,
    breaking: bool = False,
    approval_label: str | None = None,
) -> tuple[bool, str]:
    """Create or update a sticky PR comment. Returns (ok, message)."""
    if not token:
        return True, "skipping PR comment upsert: GITHUB_TOKEN not set"

    trimmed = body_text.strip()
    if not trimmed:
        return True, "skipping PR comment upsert: empty diff body"

    footer = (
        f"\n\n{render_approval_footer(breaking=breaking, label=approval_label)}"
        if approval_label
        else ""
    )
    full_body = f"{marker}\n{trimmed}{footer}\n"
    comments_url = f"{api_base}/repos/{repo}/issues/{pr_number}/comments?per_page=100"
    try:
        comments = _paginate(comments_url, token, request_fn=request_fn)
    except GitHubAPIError as exc:
        if exc.status in (401, 403, 404):
            return (
                True,
                f"skipping PR comment upsert (HTTP {exc.status}; read-only or fork token)",
            )
        return False, str(exc)

    existing_id: int | None = None
    for comment in comments:
        if marker in (comment.get("body") or ""):
            existing_id = comment.get("id")
            break

    try:
        if existing_id is not None:
            patch_url = f"{api_base}/repos/{repo}/issues/comments/{existing_id}"
            request_fn(patch_url, token, method="PATCH", payload={"body": full_body})
            return True, f"updated sticky PR comment #{existing_id}"
        post_url = f"{api_base}/repos/{repo}/issues/{pr_number}/comments"
        request_fn(post_url, token, method="POST", payload={"body": full_body})
        return True, "created sticky PR comment"
    except GitHubAPIError as exc:
        if exc.status in (401, 403):
            return (
                True,
                f"skipping PR comment upsert (HTTP {exc.status}; read-only or fork token)",
            )
        return False, str(exc)


def verify_breaking_label_override(
    repo: str,
    pr_number: int,
    token: str,
    label: str = DEFAULT_LABEL,
    api_base: str = DEFAULT_API_BASE,
    request_fn: Callable[..., tuple[Any, dict[str, str]]] = _make_request,
) -> tuple[bool, str]:
    """Fail-closed check that a human maintainer currently holds `label` on PR."""
    if not token:
        return False, "fail closed: GITHUB_TOKEN is required to verify breaking-change label"

    issue_url = f"{api_base}/repos/{repo}/issues/{pr_number}"
    try:
        issue, _ = request_fn(issue_url, token, method="GET", payload=None)
    except GitHubAPIError as exc:
        return False, f"fail closed: unable to query PR #{pr_number}: {exc}"

    if not isinstance(issue, dict):
        return False, "fail closed: unexpected PR issue response"

    current_labels = {
        lbl.get("name")
        for lbl in (issue.get("labels") or [])
        if isinstance(lbl, dict) and lbl.get("name")
    }
    if label not in current_labels:
        return (
            False,
            f"breaking architecture change is NOT approved: PR #{pr_number} does not have label '{label}'",
        )

    events_url = f"{api_base}/repos/{repo}/issues/{pr_number}/events?per_page=100"
    try:
        events = _paginate(events_url, token, request_fn=request_fn)
    except GitHubAPIError as exc:
        return False, f"fail closed: unable to query PR #{pr_number} events: {exc}"

    last_event: dict[str, Any] | None = None
    for ev in events:
        if not isinstance(ev, dict):
            continue
        ev_type = ev.get("event")
        ev_label = (ev.get("label") or {}).get("name")
        if ev_type in ("labeled", "unlabeled") and ev_label == label:
            last_event = ev

    if last_event is None or last_event.get("event") != "labeled":
        return (
            False,
            f"fail closed: could not verify an active 'labeled' audit event for '{label}' on PR #{pr_number}",
        )

    actor = last_event.get("actor") or {}
    actor_type = actor.get("type") or ""
    login = actor.get("login") or ""
    if actor_type != "User" or not login or login.lower().endswith("[bot]"):
        return (
            False,
            f"fail closed: label '{label}' was applied by non-human actor '{login or '<unknown>'}' (type={actor_type!r}); a human maintainer must apply it",
        )

    encoded_login = urllib.parse.quote(login, safe="")
    perm_url = f"{api_base}/repos/{repo}/collaborators/{encoded_login}/permission"
    try:
        perm_resp, _ = request_fn(perm_url, token, method="GET", payload=None)
    except GitHubAPIError as exc:
        return (
            False,
            f"fail closed: unable to verify repository permission for '{login}': {exc}",
        )

    if not isinstance(perm_resp, dict):
        return False, f"fail closed: unexpected collaborator permission response for '{login}'"

    permission = (perm_resp.get("permission") or "").lower()
    role_name = (perm_resp.get("role_name") or "").lower()
    if permission not in ALLOWED_PERMISSIONS or role_name in DISALLOWED_ROLES:
        return (
            False,
            f"fail closed: user '{login}' lacks write/maintain/admin permission (permission={permission!r}, role={role_name!r})",
        )

    return (
        True,
        f"verified human maintainer '{login}' (permission={permission}, role={role_name or permission}) applied '{label}'",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="AEL PR CI gate GitHub helpers.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_comment = sub.add_parser("upsert-comment", help="Upsert sticky AEL diff PR comment.")
    p_comment.add_argument("--repo", required=True, help="owner/repo")
    p_comment.add_argument("--pr", required=True, type=int, help="PR number")
    p_comment.add_argument("--body-file", required=True, help="Markdown file path")
    p_comment.add_argument("--marker", default=DEFAULT_MARKER)
    p_comment.add_argument(
        "--approval-label",
        default=DEFAULT_LABEL,
        help="PR approval label named in the sticky comment footer (pass empty string to omit).",
    )
    p_comment.add_argument(
        "--breaking",
        action="store_true",
        help="Mark the sticky comment footer as requiring breaking-change approval.",
    )

    p_label = sub.add_parser(
        "verify-breaking-label",
        help="Verify human maintainer applied arch-approved label.",
    )
    p_label.add_argument("--repo", required=True, help="owner/repo")
    p_label.add_argument("--pr", required=True, type=int, help="PR number")
    p_label.add_argument("--label", default=DEFAULT_LABEL)

    args = parser.parse_args(argv)
    token = os.environ.get("GITHUB_TOKEN", "")
    api_base = os.environ.get("GITHUB_API_URL", DEFAULT_API_BASE).rstrip("/")

    if args.cmd == "upsert-comment":
        with open(args.body_file, encoding="utf-8") as fh:
            body_text = fh.read()
        ok, msg = upsert_pr_comment(
            repo=args.repo,
            pr_number=args.pr,
            body_text=body_text,
            token=token,
            marker=args.marker,
            api_base=api_base,
            breaking=args.breaking,
            approval_label=args.approval_label or None,
        )
        print(f"ael-pr-gate: {msg}")
        if not ok:
            print(f"ael-pr-gate: warning: {msg}", file=sys.stderr)
        return 0

    ok, msg = verify_breaking_label_override(
        repo=args.repo,
        pr_number=args.pr,
        token=token,
        label=args.label,
        api_base=api_base,
    )
    if ok:
        print(f"ael-pr-gate: {msg}")
        return 0
    print(f"ael-pr-gate: ERROR: {msg}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
