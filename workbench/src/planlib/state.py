"""The one function that derives each story's state from the store
(spec store ``plan-decisions-in-git``, "A story's state is derived from the
store", design D5). planlib, the workbench and Sortie all read its result
from the graph; none of them derives a state of its own."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .approval import resolved, story_digest
from .checks import replacements
from .decisions import DecisionLog
from .store import LoadedStore

DELIVERED, CANCELLED, RETIRED, NEEDS_REVISION, APPROVED, DRAFT = (
    "delivered", "cancelled", "retired", "needs_revision", "approved", "draft")


@dataclass(frozen=True)
class Facts:
    """What the forge says (design D6, D10). ``None`` means unknown: the
    forge was not read."""

    started: frozenset[str] | None = None
    delivered: frozenset[str] | None = None


@dataclass
class StoryState:
    state: str
    reason: str = ""
    lineage: list[str] = field(default_factory=list)
    decisions: list[dict[str, Any]] = field(default_factory=list)
    digest: str = ""
    previous: str = "none"          # the last counted record, for the next one
    approvable: bool = True
    why_not: str = ""               # why a new approval would not count


def chain_of(replaced_by: dict[str, str], key: str) -> list[str]:
    """Every story of ``key``'s lineage, from the first to the last."""
    replaces = {new: old for old, new in replaced_by.items()}
    first, seen = key, {key}
    while first in replaces and replaces[first] not in seen:
        first = replaces[first]
        seen.add(first)
    chain, seen = [first], {first}
    while chain[-1] in replaced_by and replaced_by[chain[-1]] not in seen:
        chain.append(replaced_by[chain[-1]])
        seen.add(chain[-1])
    return chain


def story_states(store: LoadedStore, log: DecisionLog, facts: Facts = Facts()) -> dict[str, StoryState]:
    replaced_by = replacements(store)
    digests: dict[str, str] = {}
    delivered_by: dict[str, list[str]] = {}
    for change, bd in store.breakdowns.items():
        for d in bd.doc["deliverables"]:
            key = f"{change}/{d['id']}"
            digests[key] = story_digest(resolved(bd.doc, d))
            delivered_by[key] = list(d.get("delivered_by") or [])

    counted = {key: log.counted(key) for key in digests}
    ever_approved = {key for key, rs in counted.items() if any(r.decision == "approve" for r in rs)}

    def is_delivered(key: str) -> bool:
        # Unknown to the forge, a declared delivery counts: it can only keep
        # a story from running again.
        if facts.delivered is None:
            return bool(delivered_by[key])
        return key in facts.delivered

    out: dict[str, StoryState] = {}
    for key, digest in digests.items():
        records = counted[key]
        last = records[-1] if records else None
        chain = chain_of(replaced_by, key)
        later = chain[chain.index(key) + 1:]
        s = StoryState(state=DRAFT, digest=digest, lineage=chain,
                       previous=last.path if last else "none",
                       decisions=[{"path": r.path, "decision": r.decision, "by": r.doc["by"], "commit": r.commit,
                                   "digest": r.doc["digest"], **({"reason": r.doc["reason"]} if r.doc.get("reason") else {})}
                                  for r in records])
        started = facts.started is not None and key in facts.started
        approvals = [r for r in records if r.decision == "approve"]
        edited_after_start = started and bool(approvals) and approvals[0].doc["digest"] != digest
        retired_by = next((k for k in later if k in ever_approved or is_delivered(k)), None)

        if is_delivered(key):
            s.state, s.reason = DELIVERED, ", ".join(delivered_by[key]) or "a merged pull request from its branch"
        elif last and last.decision == "cancel":
            s.state, s.reason = CANCELLED, last.doc["reason"]
        elif retired_by:
            s.state, s.reason = RETIRED, f"replaced by {retired_by}"
        elif last and last.decision == "withdraw":
            s.state, s.reason = NEEDS_REVISION, last.doc["reason"]
        elif edited_after_start:
            s.state, s.reason = DRAFT, "edited after it started: replace it with a new story"
        elif last and last.decision == "approve" and last.doc["digest"] == digest:
            s.state = APPROVED
        elif last and last.decision == "approve":
            s.state, s.reason = DRAFT, "its approval covers an earlier text"

        if s.state in (DELIVERED, CANCELLED, RETIRED):
            s.approvable, s.why_not = False, f"it is {s.state}"
        elif edited_after_start:
            s.approvable, s.why_not = False, s.reason
        elif last and last.decision == "withdraw" and last.doc["digest"] == digest:
            s.approvable, s.why_not = False, "its text is the one that was withdrawn: revise it first"
        out[key] = s
    return out

