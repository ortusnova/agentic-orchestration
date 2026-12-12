"""``planlib decide``: write a person's decision records and sign them in one
commit (spec store ``plan-decisions-in-git``, design D3).

It runs at the tip of the store's default branch only, so the digest it
signs is the digest of the text on that branch, and the ``previous`` it
writes is the story's last counted record there. It never pushes: the
person pushes the commit, or opens a pull request with it.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import yaml

from .approval import resolved, story_digest
from .decisions import DECISIONS_DIR, _breakdown_change, _breakdown_digests
from .forge import identifier
from .gitlog import Git
from .requirements import openspec_show
from .state import APPROVED, CANCELLED, DELIVERED, NEEDS_REVISION
from .validate import ValidationResult, validate


class DecideError(Exception):
    """The decision cannot be made; nothing was written."""


@dataclass
class Decided:
    commit: str
    paths: list[str]


@dataclass
class ApprovedPR:
    commit: str
    ref: str
    stories: list[str]
    dry_run: bool = False


def _git(root: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    proc = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise DecideError(f"git {' '.join(args)}: {proc.stderr.strip()}")
    return proc


def check_at_tip(root: Path, remote: str = "origin", fetch: bool = True) -> None:
    """Refuse unless the checkout is at the tip of the remote's default branch."""
    if fetch:
        _git(root, "fetch", "--quiet", remote)
    head = _git(root, "symbolic-ref", "--quiet", "--short", f"refs/remotes/{remote}/HEAD", check=False).stdout.strip()
    if not head:
        raise DecideError(f"{remote} names no default branch; run git remote set-head {remote} --auto")
    tip = _git(root, "rev-parse", head).stdout.strip()
    here = _git(root, "rev-parse", "HEAD").stdout.strip()
    if tip != here:
        raise DecideError(f"the checkout is at {here[:12]}, not at the tip of {head} ({tip[:12]}): "
                          "check out the tip, so the digest you sign is the text on the default branch")
    if _git(root, "status", "--porcelain", "--", "openspec").stdout.strip():
        raise DecideError("openspec/ has uncommitted changes: the digest would not be the committed text")


# What a person is told before the signed commit: git's own output is
# captured, so a hardware key's request for a touch would not be seen.
SIGNING_NOTICE = ("signing the commit: enter the key's passphrase if it asks, then touch your security key "
                  "when it blinks; nothing more is printed while it waits")


def decide(result: ValidationResult, decision: str, keys: list[str], *, by: str, reason: str | None,
           sign: bool = True, now: datetime | None = None, notify: Callable[[str], None] | None = None) -> Decided:
    """Write one record per story and commit them, signed. ``notify`` is
    told, just before the commit, that the key may wait for a touch."""
    if result.errors or result.states is None:
        raise DecideError("the plan is invalid, or the store keeps no signed decisions: run planlib validate")
    if decision in ("withdraw", "cancel") and not reason:
        raise DecideError(f"a {decision} needs --reason")
    if len(set(keys)) != len(keys):
        raise DecideError("a story is named twice: one commit holds one record per story")
    root = result.store.root
    log = result.decisions
    if log is None or not log.checked:
        raise DecideError("no root key was given, so the store's decisions cannot be read: pass --root-key")
    if log.keys is None or by not in log.keys.people or "approver" not in log.keys.people[by].get("roles", []):
        raise DecideError(f"{by} holds no approver role in keys.yaml")
    covers = {f"{c}/{d['id']}": d for c, bd in result.store.breakdowns.items() for d in bd.doc["deliverables"]}
    problems = []
    for key in keys:
        s = result.states.get(key)
        d = covers.get(key)
        if s is None or d is None:
            problems.append(f"{key}: no such story")
        elif decision == "approve":
            if not d["covers"]:
                problems.append(f"{key}: it covers no requirement: give it a spec first")
            elif d.get("review") == "ui" and not d.get("prototype"):
                problems.append(f"{key}: a ui story needs its prototype pin before it is approved")
            elif s.state == APPROVED:
                problems.append(f"{key}: it is already approved")
            elif not s.approvable:
                problems.append(f"{key}: {s.why_not}")
        elif s.state in (DELIVERED, "cancelled", "retired"):
            problems.append(f"{key}: it is {s.state}")
        elif decision == "withdraw" and s.state != APPROVED:
            problems.append(f"{key}: it is not approved, so there is nothing to withdraw")
    if problems:
        raise DecideError("; ".join(problems))

    now = now or datetime.now(timezone.utc)
    stamp, at = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ")
    paths = []
    for key in keys:
        s = result.states[key]
        rel = f"{DECISIONS_DIR}/{stamp}-{decision}-{identifier(key)}.yaml"
        doc = {"schema_version": 1, "decision": decision, "story": key, "digest": s.digest,
               "previous": s.previous, "by": by, "at": at, **({"reason": reason} if reason else {})}
        path = root / rel
        if path.exists():
            raise DecideError(f"{rel} exists already")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(doc, sort_keys=False))
        paths.append(rel)
    _git(root, "add", "--", *paths)
    message = f"decide: {decision} {', '.join(keys)}" + (f"\n\n{reason}" if reason else "")
    args = ["commit", "--quiet", "-m", message, "--", *paths]
    if sign:
        args.insert(1, "-S")
        if notify is not None:
            notify(SIGNING_NOTICE)
    proc = _git(root, *args, check=False)
    if proc.returncode != 0:
        _git(root, "reset", "--quiet", "--", *paths, check=False)
        for rel in paths:
            (root / rel).unlink(missing_ok=True)
        raise DecideError(f"the signed commit failed, and nothing was kept: {proc.stderr.strip()}")
    return Decided(commit=_git(root, "rev-parse", "HEAD").stdout.strip(), paths=paths)


def _resolve_pr_ref(root: Path, ref: str, *, remote: str, fetch: bool) -> tuple[str, str]:
    """Resolve a branch name, commit SHA, or GitHub PR number (``123`` / ``#123``)
    to ``(commit_sha, human_label)``."""
    stripped = ref.strip()
    pr_num = stripped[1:] if stripped.startswith("#") else stripped
    if pr_num.isdigit() and int(pr_num) > 0:
        if fetch:
            _git(root, "fetch", "--quiet", remote, f"pull/{pr_num}/head")
        sha = _git(root, "rev-parse", "--verify", "FETCH_HEAD^{commit}").stdout.strip()
        return sha, f"PR #{pr_num}"
    for candidate in (stripped, f"{remote}/{stripped}"):
        proc = _git(root, "rev-parse", "--verify", "--quiet", f"{candidate}^{{commit}}", check=False)
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip(), stripped
    raise DecideError(f"cannot resolve {ref!r} (pass a local branch, {remote}/<branch>, commit, or PR number)")


def _pending_merge_stories(root: Path, base_head: str, result: ValidationResult) -> list[str]:
    """Stories in ``result`` whose breakdown digest is new or changed against
    ``base_head`` and eligible for signed-merge approval."""
    git = Git(root)
    stories: list[str] = []
    states = result.states or {}
    for change, bd in sorted(result.store.breakdowns.items()):
        path = f"openspec/changes/{change}/breakdown.yaml"
        if _breakdown_change(path) is None:
            continue
        _, old_digests = _breakdown_digests(git, base_head, path)
        for d in bd.doc.get("deliverables") or []:
            did = d["id"]
            key = f"{change}/{did}"
            digest = story_digest(resolved(bd.doc, d))
            if old_digests.get(did) == digest:
                continue
            if not d.get("covers"):
                continue
            if d.get("review") == "ui" and not d.get("prototype"):
                continue
            if d.get("delivered_by"):
                continue
            st = states.get(key)
            if st is not None:
                if st.state in (DELIVERED, CANCELLED, "retired"):
                    continue
                if st.state == NEEDS_REVISION and st.digest == digest and not st.approvable:
                    continue
                if st.state == APPROVED:
                    continue
            stories.append(key)
    return stories


def approve_pr(
    root: Path,
    ref: str,
    *,
    root_key: str | None,
    remote: str = "origin",
    fetch: bool = True,
    sign: bool = True,
    dry_run: bool = False,
    show=openspec_show,
    key_types: tuple[str, ...] | None = None,
    notify: Callable[[str], None] | None = None,
) -> ApprovedPR:
    """Validate and merge ``ref`` onto the default branch with a signed merge
    commit, approving all new/revised covered stories in one step."""
    root = Path(root).expanduser().resolve()
    if not root_key:
        raise DecideError("no root key was given: pass --root-key or set PLANLIB_ROOT_KEY")
    check_at_tip(root, remote=remote, fetch=fetch)
    if _git(root, "status", "--porcelain").stdout.strip():
        raise DecideError("the checkout has uncommitted changes: commit or stash them first")
    base_head = _git(root, "rev-parse", "HEAD").stdout.strip()
    target_sha, label = _resolve_pr_ref(root, ref, remote=remote, fetch=fetch)
    is_anc = _git(root, "merge-base", "--is-ancestor", target_sha, base_head, check=False)
    if is_anc.returncode == 0:
        raise DecideError(f"nothing to merge: {label} ({target_sha[:12]}) is already on the default branch")

    merge_proc = _git(root, "merge", "--quiet", "--no-ff", "--no-commit", target_sha, check=False)
    if merge_proc.returncode != 0:
        _git(root, "merge", "--abort", check=False)
        raise DecideError(f"merge of {label} failed: {(merge_proc.stderr or merge_proc.stdout).strip()}")

    try:
        result = validate(root, show=show, root_key=root_key,
                          **({"key_types": key_types} if key_types else {}))
        if result.errors:
            details = "; ".join(f"{e.code}: {e.message}" for e in result.errors[:5])
            raise DecideError(f"merged store failed validation: {details}")
        stories = _pending_merge_stories(root, base_head, result)
        if dry_run:
            _git(root, "merge", "--abort", check=False)
            return ApprovedPR(commit="", ref=label, stories=stories, dry_run=True)

        summary = f"Merge {label}: approve {', '.join(stories)}" if stories else f"Merge {label}"
        args = ["commit", "--quiet", "-m", summary]
        if sign:
            args.insert(1, "-S")
            if notify is not None:
                notify(SIGNING_NOTICE)
        commit_proc = _git(root, *args, check=False)
        if commit_proc.returncode != 0:
            raise DecideError(f"the signed merge commit failed, and nothing was kept: {commit_proc.stderr.strip()}")
        commit_sha = _git(root, "rev-parse", "HEAD").stdout.strip()
        return ApprovedPR(commit=commit_sha, ref=label, stories=stories, dry_run=False)
    except Exception:
        _git(root, "merge", "--abort", check=False)
        raise
