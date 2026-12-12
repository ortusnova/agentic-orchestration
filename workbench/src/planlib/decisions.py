"""People's decisions about stories, read from signed records in the store.

A decision is either:
- one file under ``openspec/decisions/`` (spec store ``plan-decisions-in-git``,
  design D1), counting only when the commit that added it is signed by a key
  that ``openspec/decisions/keys.yaml`` registers for the role that may make it
  (D2, D3); or
- a first-parent merge commit on the default branch signed by an ``approver``
  key in ``openspec/decisions/keys.yaml`` (in force before that merge), which
  approves every new or revised covered story in any
  ``openspec/changes/<change>/breakdown.yaml`` introduced or modified by that
  merge (unless the merge commit message carries ``Planlib-Approve: none``).

Both are read from the default branch's first-parent history, never from a
commit's time: the signer sets that.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import re
from typing import Any

import yaml

from .approval import resolved, story_digest
from .errors import PlanError
from .gitlog import Git, GitError
from .schemas import Schemas

DECISIONS_DIR = "openspec/decisions"
KEYS_FILE = f"{DECISIONS_DIR}/keys.yaml"
LEGACY_FILE = f"{DECISIONS_DIR}/started-legacy.yaml"
_BREAKDOWN_RE = re.compile(r"^openspec/changes/([^/]+)/breakdown\.yaml$")
_NO_APPROVE_RE = re.compile(r"(?im)^\s*planlib-approve\s*:\s*none\s*$")

# Keys that need a person present to sign (design D2).
PRESENCE_KEY_TYPES = ("sk-ssh-ed25519@openssh.com", "sk-ecdsa-sha2-nistp256@openssh.com")

ROLE_OF = {"approve": "approver", "withdraw": "approver", "cancel": "approver"}


@dataclass
class KeysVersion:
    """One version of keys.yaml that counts: who holds which role, and the
    keys that count for it (those it has not retired)."""

    commit: str
    people: dict[str, dict[str, Any]]

    def allowed_signers(self, role: str) -> str:
        lines = []
        for person, p in sorted(self.people.items()):
            if role not in p.get("roles", []):
                continue
            for k in p["keys"]:
                if not k.get("retired"):
                    lines.append(f'{person} namespaces="git" {_key_body(k["key"])}')
        return "\n".join(lines) + ("\n" if lines else "")


@dataclass
class Record:
    path: str
    doc: dict[str, Any] | None
    commit: str | None           # the commit that added it
    arrival: tuple[int, int, str]  # first-parent index, topological index, file name
    counts: bool = False
    why: str = ""                # why it does not count
    from_signed_merge: bool = False

    @property
    def story(self) -> str | None:
        return (self.doc or {}).get("story")

    @property
    def decision(self) -> str | None:
        return (self.doc or {}).get("decision")


@dataclass
class DecisionLog:
    """Every record in arrival order, and what counted."""

    tip: str | None
    records: list[Record] = field(default_factory=list)
    errors: list[PlanError] = field(default_factory=list)
    keys: KeysVersion | None = None   # the version in force at the tip
    checked: bool = False             # False: no root key, nothing was checked
    warnings: list[str] = field(default_factory=list)

    def counted(self, story: str) -> list[Record]:
        return [r for r in self.records if r.counts and r.story == story]

    def not_counted(self) -> list[Record]:
        return [r for r in self.records if not r.counts]


def _key_body(line: str) -> str:
    """Type and base64 of a key line, without its comment."""
    return " ".join(line.split()[:2])


def _key_type(line: str) -> str:
    return line.split()[0] if line.split() else ""


def read_decisions(root: Path, schemas: Schemas, *, root_key: str | None, stories: set[str],
                   key_types: tuple[str, ...] = PRESENCE_KEY_TYPES, tip: str = "HEAD") -> DecisionLog:
    """Read and check every decision record up to ``tip``.

    ``root_key`` is the pinned fingerprint of the first keys.yaml's signer.
    Without it nothing is checked and no record counts. ``stories`` holds
    the plan keys of the store at ``tip``."""
    git = Git(root)
    root_dir = Path(root)
    has_dir = (root_dir / DECISIONS_DIR).is_dir()
    if not git.is_repo():
        if has_dir:
            return DecisionLog(tip=None, errors=[PlanError(
                "decisions_unreadable", "the store has decision records but is not a git checkout", file=DECISIONS_DIR)])
        return DecisionLog(tip=None)
    try:
        tip_commit = git.resolve(tip)
    except GitError:
        return DecisionLog(tip=None)
    log = DecisionLog(tip=tip_commit, checked=root_key is not None)
    try:
        _walk(git, schemas, log, root_key=root_key, stories=stories, key_types=key_types)
    except GitError as exc:
        log.errors.append(PlanError("decisions_unreadable", str(exc), file=DECISIONS_DIR))
    return log


def _breakdown_change(path: str) -> str | None:
    m = _BREAKDOWN_RE.match(path)
    if not m or m.group(1) == "archive":
        return None
    return m.group(1)


def _breakdown_digests(git: Git, commit: str | None, path: str) -> tuple[dict[str, Any] | None, dict[str, str]]:
    """Parse ``path`` at ``commit`` and map deliverable ids to canonical digests."""
    if commit is None or git.blob(commit, path) is None:
        return None, {}
    try:
        doc = yaml.safe_load(git.show(commit, path))
    except (yaml.YAMLError, GitError):
        return None, {}
    if not isinstance(doc, dict) or not isinstance(doc.get("deliverables"), list):
        return None, {}
    digests: dict[str, str] = {}
    for d in doc["deliverables"]:
        if isinstance(d, dict) and isinstance(d.get("id"), str) and d["id"]:
            try:
                digests[d["id"]] = story_digest(resolved(doc, d))
            except (KeyError, TypeError, ValueError):
                continue
    return doc, digests


def _collect_merge_approvals(
    git: Git,
    pending_merges: list[tuple[int, str, str, int, KeysVersion, set[str]]],
) -> list[Record]:
    """Batch-verify signatures of merge commits per ``KeysVersion``, then
    synthesize approval records only for merge commits with a good ``approver``
    signature."""
    if not pending_merges:
        return []
    groups: dict[int, tuple[KeysVersion, list[tuple[int, str, str, int, KeysVersion, set[str]]]]] = {}
    for item in pending_merges:
        keys = item[4]
        groups.setdefault(id(keys), (keys, []))[1].append(item)
    out: list[Record] = []
    for keys, items in groups.values():
        sigs = git.signatures(sorted({c for _, _, c, _, _, _ in items}), keys.allowed_signers("approver"))
        signed_items = [
            (item, sigs[item[2]])
            for item in items
            if (item[2] in sigs and sigs[item[2]].status == "G")
        ]
        if not signed_items:
            continue
        meta_by_commit = git.commit_metadata(sorted({item[2] for item, _ in signed_items}))
        for (index, parent, commit, order_offset, _keys, explicit_stories), sig in signed_items:
            at, message = meta_by_commit.get(commit, ("1970-01-01T00:00:00Z", ""))
            if _NO_APPROVE_RE.search(message):
                continue
            bd_changes = sorted(
                (path for status, path in git.changes(parent, commit, "openspec/changes")
                 if status in ("A", "M") and _breakdown_change(path) is not None)
            )
            if not bd_changes:
                continue
            for path in bd_changes:
                change = _breakdown_change(path)
                assert change is not None
                new_doc, new_digests = _breakdown_digests(git, commit, path)
                if new_doc is None:
                    continue
                _, old_digests = _breakdown_digests(git, parent, path)
                for d in new_doc.get("deliverables") or []:
                    if not isinstance(d, dict) or not isinstance(d.get("id"), str):
                        continue
                    did = d["id"]
                    story_key = f"{change}/{did}"
                    if story_key in explicit_stories:
                        continue
                    digest = new_digests.get(did)
                    if not digest or old_digests.get(did) == digest:
                        continue
                    if not d.get("covers"):
                        continue
                    if d.get("review") == "ui" and not d.get("prototype"):
                        continue
                    if d.get("delivered_by"):
                        continue
                    out.append(Record(
                        path=f"commit:{commit}",
                        doc={
                            "schema_version": 1,
                            "decision": "approve",
                            "story": story_key,
                            "digest": digest,
                            "previous": "none",
                            "by": sig.signer,
                            "at": at,
                        },
                        commit=commit,
                        arrival=(index, order_offset, story_key),
                        from_signed_merge=True,
                    ))
    return out


def _walk(git: Git, schemas: Schemas, log: DecisionLog, *, root_key: str | None, stories: set[str],
          key_types: tuple[str, ...]) -> None:
    keys: KeysVersion | None = None
    keys_broken = False
    added: dict[str, tuple[str, str]] = {}    # record path -> (adding commit, blob)
    pending: list[tuple[Record, str, KeysVersion | None]] = []   # record, adding commit, keys in force
    pending_merges: list[tuple[int, str, str, int, KeysVersion, set[str]]] = []

    decision_commits = set(git.first_parent(log.tip, DECISIONS_DIR))
    merge_bd_commits = set(git.first_parent_merges(log.tip, ":(glob)openspec/changes/*/breakdown.yaml")) if log.checked else set()
    relevant = decision_commits | merge_bd_commits
    if not relevant:
        return
    ordered = [
        (commit, parents)
        for commit, parents in git.first_parent_with_parents(log.tip)
        if commit in relevant
    ]

    for index, (commit, parents) in enumerate(ordered):
        parent = parents[0] if parents else None
        is_merge = parent is not None and len(parents) > 1
        changes = git.changes(parent, commit, DECISIONS_DIR) if commit in decision_commits else []
        in_force = keys   # the version before this first-parent commit
        order = {c: i for i, c in enumerate(git.brought_in(parent, commit))} if is_merge and changes else {}
        adders = git.adding_commits(parent, commit, DECISIONS_DIR) if is_merge and changes else {}
        explicit_stories: set[str] = set()

        for status, path in changes:
            if path == KEYS_FILE:
                if keys_broken or not log.checked:
                    # Without a root key nothing is checked: no decision
                    # counts, and that is no fault of the store.
                    continue
                if status == "D":
                    keys_broken = True
                    log.errors.append(PlanError("keys_untrusted", f"{KEYS_FILE} is deleted at {commit[:12]}",
                                                file=KEYS_FILE))
                    keys = None
                    continue
                version, problem = _keys_version(git, schemas, parent, commit, parents, in_force,
                                                 root_key=root_key, key_types=key_types)
                if version is None:
                    keys_broken = True
                    keys = None
                    log.errors.append(PlanError("keys_untrusted", f"the version of {KEYS_FILE} at {commit[:12]} "
                                                f"does not count: {problem}; no decision counts from then on",
                                                file=KEYS_FILE))
                else:
                    keys = version
                continue
            if path == LEGACY_FILE or not path.endswith(".yaml") or "/" in path[len(DECISIONS_DIR) + 1:]:
                continue
            if status in ("M", "D"):
                if path in added:
                    word = "changed" if status == "M" else "deleted"
                    log.errors.append(PlanError("decision_changed", f"the record is {word} at {commit[:12]}; "
                                                "a record is never changed or deleted", file=path))
                continue
            adder = commit if len(parents) <= 1 else adders.get(path)
            blob = git.blob(commit, path) or ""
            record = Record(path=path, doc=None, commit=adder,
                            arrival=(index, order.get(adder or "", len(order)), Path(path).name))
            added[path] = (adder or "", blob)
            if adder is None:
                record.why = "it was added in a merge commit, which no role signs"
            elif keys_broken or in_force is None:
                record.why = "no version of keys.yaml counts for it"
            record.doc, problem = _parse_record(git, schemas, commit, path)
            if problem and not record.why:
                record.why = problem
            if record.story:
                explicit_stories.add(record.story)
            log.records.append(record)
            pending.append((record, adder or "", in_force))

        if is_merge and commit in merge_bd_commits and log.checked and not keys_broken and in_force is not None:
            pending_merges.append((index, parent, commit, len(order) + 1, in_force, explicit_stories))

    if pending_merges:
        log.records.extend(_collect_merge_approvals(git, pending_merges))
        log.records.sort(key=lambda r: r.arrival)

    log.keys = keys
    if keys is not None:
        admins = {_key_body(k["key"]) for p in keys.people.values() if "admin" in p.get("roles", [])
                  for k in p["keys"] if not k.get("retired")}
        if len(admins) < 2:
            # The operator accepted one admin key until a second device
            # arrives (2026-11-28): losing it locks the keys until the
            # pinned root key is changed.
            log.warnings.append(f"{KEYS_FILE} has {len(admins)} admin key(s); register a second one on another "
                                "device, or a lost key means no key can change until the root key is re-pinned")
    if not log.checked:
        for r in log.records:
            r.why = r.why or "no root key was given, so no signature is checked"
        _check_unchanged(git, log, added)
        return
    _check_signatures(git, pending)
    _check_unchanged(git, log, added)
    _count(log, stories)


def _parse_record(git: Git, schemas: Schemas, commit: str, path: str) -> tuple[dict | None, str]:
    try:
        doc = yaml.safe_load(git.show(commit, path))
    except (yaml.YAMLError, GitError) as exc:
        return None, f"not valid YAML: {exc}"
    if not schemas.has("decision"):
        return None, "the store has no decision schema"
    errs = schemas.check("decision", doc, file=path)
    if errs:
        return None, "; ".join(e.message for e in errs)
    return doc, ""


def _keys_version(git: Git, schemas: Schemas, parent: str | None, commit: str, parents: list[str],
                  before: KeysVersion | None, *, root_key: str | None,
                  key_types: tuple[str, ...]) -> tuple[KeysVersion | None, str]:
    """The version of keys.yaml that ``commit`` brings in, when it counts."""
    blob = git.blob(commit, KEYS_FILE)
    try:
        doc = yaml.safe_load(git.show(commit, KEYS_FILE))
    except (yaml.YAMLError, GitError) as exc:
        return None, f"not valid YAML: {exc}"
    if not schemas.has("keys"):
        return None, "the store has no keys schema"
    errs = schemas.check("keys", doc, file=KEYS_FILE)
    if errs:
        return None, "; ".join(e.message for e in errs)
    for person, p in doc["people"].items():
        for k in p["keys"]:
            if _key_type(k["key"]) not in key_types:
                return None, f"{person}'s key {_key_type(k['key'])} does not need a person present to sign"
    if before is not None:
        for person, p in before.people.items():
            old = {_key_body(k["key"]) for k in p["keys"]}
            new = {_key_body(k["key"]) for k in doc["people"].get(person, {}).get("keys", [])}
            if not old <= new:
                return None, f"it deletes a key of {person}; retire it instead"
    version = KeysVersion(commit=commit, people=doc["people"])
    if before is None:
        if root_key is None:
            return None, "no root key was given"
        signers = version
    else:
        signers = before
    if len(parents) <= 1:
        candidates = [commit]
    else:
        candidates = [c for c in git.commits_touching(parent, commit, KEYS_FILE) if git.blob(c, KEYS_FILE) == blob]
    if not candidates:
        return None, "no signed commit made this content; a merge commit changed it"
    sigs = git.signatures(candidates, signers.allowed_signers("admin"))
    for c in candidates:
        s = sigs.get(c)
        if s and s.status == "G":
            if before is None and s.fingerprint != root_key:
                return None, f"it is signed by {s.fingerprint}, not by the pinned root key {root_key}"
            return version, ""
    return None, "no admin key of the version before it signed it"


def _check_signatures(git: Git, pending: list[tuple[Record, str, KeysVersion | None]]) -> None:
    groups: dict[int, tuple[KeysVersion, list[Record]]] = {}
    for record, adder, keys in pending:
        if record.why or keys is None or record.doc is None:
            continue
        groups.setdefault(id(keys), (keys, []))[1].append(record)
    for keys, records in groups.values():
        role = "approver"
        sigs = git.signatures(sorted({r.commit for r in records if r.commit}), keys.allowed_signers(role))
        for r in records:
            s = sigs.get(r.commit or "")
            if not s or s.status != "G":
                r.why = f"its commit {(r.commit or '')[:12]} is not signed by a key of the {ROLE_OF[r.decision]} role"
            elif s.signer != r.doc["by"]:
                r.why = f"it names {r.doc['by']}, but {s.signer} signed it"


def _check_unchanged(git: Git, log: DecisionLog, added: dict[str, tuple[str, str]]) -> None:
    for path, (_, blob) in added.items():
        now = git.blob(log.tip, path)
        if now is None and not any(e.file == path for e in log.errors):
            log.errors.append(PlanError("decision_changed", "the record is deleted; a record is never deleted", file=path))
        elif now is not None and now != blob and not any(e.file == path for e in log.errors):
            log.errors.append(PlanError("decision_changed", "the record is changed; a record is never changed", file=path))


def _count(log: DecisionLog, stories: set[str]) -> None:
    """Apply D3's rules in arrival order: the chain of ``previous``, a final
    cancel, and no approval of a withdrawn text."""
    last: dict[str, Record] = {}
    per_commit: dict[tuple[str, str], int] = {}
    for r in log.records:
        if r.doc is not None and r.commit:
            per_commit[(r.commit, r.story)] = per_commit.get((r.commit, r.story), 0) + 1
    for r in sorted(log.records, key=lambda r: r.arrival):
        if r.why or r.doc is None:
            continue
        story = r.story
        prev = last.get(story)
        if story not in stories:
            r.why = f"no story {story} is in the store"
        elif per_commit[(r.commit, story)] > 1:
            r.why = "its commit holds another record about the same story"
        elif not r.from_signed_merge and r.doc["previous"] != (prev.path if prev else "none"):
            r.why = (f"it is stale: it names {r.doc['previous']} as the story's last decision, "
                     f"but that is {prev.path if prev else 'none'}; decide again")
        elif prev and prev.decision == "cancel":
            r.why = "the story is cancelled, and a cancel is final"
        elif (r.decision == "approve" and prev and prev.decision == "withdraw"
              and prev.doc["digest"] == r.doc["digest"]):
            r.why = "it approves the text that was withdrawn; revise the story first"
        else:
            if r.from_signed_merge:
                r.doc["previous"] = prev.path if prev else "none"
            r.counts = True
            last[story] = r
