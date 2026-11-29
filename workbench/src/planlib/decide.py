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

from .decisions import DECISIONS_DIR
from .forge import identifier
from .state import APPROVED, DELIVERED
from .validate import ValidationResult


class DecideError(Exception):
    """The decision cannot be made; nothing was written."""


@dataclass
class Decided:
    commit: str
    paths: list[str]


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
