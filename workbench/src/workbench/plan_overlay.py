"""Each story's plan status, from the workbench's approvals and Sortie's view.

A story is, in order of precedence:

- ``delivered``: it names the pull requests that delivered it, and every one
  is merged. It is done, wherever and however the work was done;
- ``delivery_unconfirmed``: it names pull requests, and some is open, closed
  without merging, or cannot be looked up. It is not done;
- ``needs_rereview``: a person must look again (a cancelled blocker, or an
  unverified no-change claim);
- ``frozen``: an agent started it, so its content can no longer change;
- ``building``, ``in_review``, ``click_proofs`` and ``merging``: a started
  ``review: ui`` story, while agents build it, while its review runs, once
  its review passed and Sortie waits for the click-proofs on its preview,
  and once they are recorded and Sortie merges it (see :func:`ui_status`);
- ``needs_spec``: no approval matches, it covers no requirement, and it is
  not delivered: it cannot be approved until it has a spec;
- ``draft``: no approval matches its current content;
- ``released``: approved and in the tracker's release state;
- ``ready``: approved, and every story it directly depends on is approved
  or delivered;
- ``held``: approved, but some direct blocker is neither.

A story that names its pull requests is never the agents' work: no sync
creates or releases it.

A ``review: ui`` story that covers a requirement needs no approval here: the
operator approved its design prototype before it was written, and Sortie
merges its pull request once its review, CI and click-proofs pass. It reads
as approved stories do (``ready``, ``held``, ``released``) until it starts.
No one approves it, so it never reads ``draft``.
"""

from __future__ import annotations

import re
from typing import Any

from .delivery import pending, pull_url

_PR_URL_SUFFIX = re.compile(r"/(?:pull|pulls)/\d+/?$")


def delivery_commit_url(
    pr_url: str | None,
    repository: str | None,
    merge_commit_sha: str | None,
    forge_kind: str = "github",
) -> str | None:
    """Derive a commit attribution link for a CNPG delivery record."""
    sha = (merge_commit_sha or "").strip()
    if not sha:
        return None
    url = (pr_url or "").strip()
    if url and _PR_URL_SUFFIX.search(url):
        return _PR_URL_SUFFIX.sub(f"/commit/{sha}", url)
    repo = (repository or "").strip().strip("/")
    if repo and forge_kind == "github":
        return f"https://github.com/{repo}/commit/{sha}"
    return None


def cnpg_delivery_overlay(rows: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    """Convert CNPG ``deliveries`` rows for one story into a ``delivery`` overlay."""
    if not rows:
        return None
    pulls = []
    for row in rows:
        ref = row.get("pr_ref") or f"{row.get('repository', '')}#{row.get('pr_number', '')}"
        pr_url = row.get("pr_url") or pull_url(ref) or ""
        sha = (row.get("merge_commit_sha") or "").strip() or None
        forge_kind = row.get("forge_kind") or "github"
        pulls.append({
            "ref": ref,
            "state": "merged",
            "url": pr_url,
            "merge_commit": sha,
            "merge_commit_url": delivery_commit_url(pr_url, row.get("repository"), sha, forge_kind),
            "merged_at": row.get("merged_at") or None,
            "reason": None,
            "attribution": row.get("attribution") or None,
            "source": row.get("source") or None,
            "forge_kind": forge_kind,
            "head_branch": row.get("head_branch") or None,
            "pr_title": row.get("pr_title") or None,
        })
    return {"state": "delivered", "pulls": pulls}


def tracker_by_key(tracker: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    return {n["plan_key"]: n for n in (tracker or {}).get("nodes") or [] if n.get("plan_key")}


def is_started(t: dict[str, Any] | None, plan_states: dict[str, str] | None) -> bool:
    """Whether Sortie's view shows that agents started the story."""
    if not t:
        return False
    if t.get("runtime") or t.get("satisfaction"):
        return True
    state = (t.get("state") or "").lower()
    if plan_states:
        return state not in {(plan_states.get("backlog") or "").lower(), (plan_states.get("release") or "").lower()}
    return bool(t.get("terminal"))


def is_delivered(t: dict[str, Any] | None, plan_states: dict[str, str] | None) -> bool:
    """Whether the story's tracker issue is done, not cancelled."""
    if not t:
        return False
    state = (t.get("state") or "").lower()
    done = ((plan_states or {}).get("done") or "").lower()
    cancel = ((plan_states or {}).get("cancel") or "").lower()
    if done:
        return state == done
    return bool(t.get("terminal")) and not (cancel and state == cancel)


def needs_spec(node: dict[str, Any], t: dict[str, Any] | None, plan_states: dict[str, str] | None) -> bool:
    """Whether a deliverable cannot be approved for want of a spec: it
    covers no requirement and is not delivered. A person approves a spec,
    so an enabler needs one too."""
    return node.get("kind") == "story" and not node.get("covers") and not is_delivered(t, plan_states)


def frozen_set(stories: dict[str, dict], approvals: dict[str, dict], tracker: dict[str, Any] | None) -> dict[str, str]:
    """The started stories, with the digests their content must keep: the
    approved digest, or the current one for a story started without one."""
    by_key = tracker_by_key(tracker)
    plan_states = (tracker or {}).get("plan_states")
    out = {}
    for key, meta in stories.items():
        if is_started(by_key.get(key), plan_states):
            out[key] = approvals[key]["digest"] if key in approvals else meta["digest"]
    for key, row in approvals.items():  # a started story the store no longer holds
        if key not in out and is_started(by_key.get(key), plan_states):
            out[key] = row["digest"]
    return out


def built_unapproved(node: dict[str, Any], review: str | None) -> bool:
    """Whether a story is built before it is approved: a ``review: ui``
    story that covers a requirement. A sync releases it with no approver."""
    return node.get("kind") == "story" and review == "ui" and bool(node.get("covers"))


def ui_status(t: dict[str, Any] | None, phase: str | None, preview: dict[str, Any] | None, merge_waits: bool) -> str:
    """Where a started ui story is on its way to Sortie's merge. ``phase`` is
    that of its run, when one runs or waits to run again; ``merge_waits``
    whether Sortie's merge watch holds its pull request, which it does once
    the review passed. Nothing in it waits on a person:

    - ``building``: its build runs;
    - ``in_review``: its review runs, a fix run of the review rule runs, or
      the build is over and the review is next;
    - ``click_proofs``: the review passed, and Sortie's merge waits for the
      click-proofs on its preview, recorded for its head;
    - ``merging``: the record names its head, and Sortie merges it.
    """
    if (t or {}).get("runtime"):
        return "in_review" if phase in ("review", "fix") else "building"
    if preview and preview.get("click_proofs"):
        return "merging"
    if merge_waits or preview:
        return "click_proofs"
    return "in_review"


def delivery(refs: list[str] | None, pulls: dict[str, dict[str, Any]] | None) -> dict[str, Any] | None:
    """Whether the pull requests a story names delivered it, and each one's state."""
    if not refs:
        return None
    items = [(pulls or {}).get(ref) or pending(ref) for ref in refs]
    done = all(p["state"] == "merged" for p in items)
    return {"state": "delivered" if done else "unconfirmed", "pulls": items}


def overlay(graph: dict[str, Any] | None, stories: dict[str, dict], approvals: dict[str, dict],
            rereviews: dict[str, dict], tracker: dict[str, Any] | None,
            pulls: dict[str, dict[str, Any]] | None = None,
            previews: dict[str, dict[str, Any]] | None = None, phases: dict[str, str] | None = None,
            merge_waits: set[str] | None = None,
            cnpg_deliveries: dict[str, list[dict[str, Any]]] | None = None) -> dict[str, dict[str, Any]]:
    """The plan fields of each story node, by plan key. ``pulls`` holds what
    GitHub reported of each pull request a story names, ``previews`` the
    preview of each ``review: ui`` story's pull request, ``phases`` the
    phase of each story's run in Sortie's state, ``merge_waits`` the
    stories whose pull request Sortie's merge watch holds, all by tracker
    identifier, and ``cnpg_deliveries`` holds automatic merged PR deliveries
    recorded in CNPG by plan key."""
    if not graph:
        return {}
    by_key = tracker_by_key(tracker)
    plan_states = (tracker or {}).get("plan_states")
    release = (plan_states or {}).get("release", "").lower()
    story_keys = {n["plan_key"] for n in graph["nodes"] if n["kind"] == "story"}
    nodes = {n["plan_key"]: n for n in graph["nodes"]}
    approved = {n["plan_key"] for n in graph["nodes"] if n["kind"] == "story" and n["approval"] == "approved"}
    ui = {key for key in story_keys if built_unapproved(nodes[key], (stories.get(key) or {}).get("review"))}
    deliveries: dict[str, dict[str, Any] | None] = {}
    for key in story_keys:
        declared = delivery((stories.get(key) or {}).get("delivered_by"), pulls)
        cnpg_del = cnpg_delivery_overlay((cnpg_deliveries or {}).get(key))
        if declared and declared["state"] == "delivered":
            deliveries[key] = declared
        elif cnpg_del is not None:
            deliveries[key] = cnpg_del
        else:
            deliveries[key] = declared
    delivered = {key for key, d in deliveries.items() if d and d["state"] == "delivered"}
    # What lets a dependent go: approved, built before its approval, or
    # delivered. A story whose pull requests do not confirm its delivery is
    # not done, approved or not.
    passes = (approved | ui | delivered) - {key for key, d in deliveries.items() if d and key not in delivered}
    blockers: dict[str, list[str]] = {}
    for b in graph["blocks"]:
        if b["blocker"] in story_keys and b["blocked"] in story_keys:
            blockers.setdefault(b["blocked"], []).append(b["blocker"])

    out = {}
    for key in story_keys:
        t = by_key.get(key)
        row = approvals.get(key) if key in approved else None
        fields: dict[str, Any] = {
            "plan_status": None, "held_by": [], "rereview": None, "frozen": is_started(t, plan_states),
            "approved_by": {"name": row["approver_name"], "id": row["approver_id"]} if row else None,
            "approved_at": row["approved_at"] if row else None,
            "review": (stories.get(key) or {}).get("review", "human"),
            "supersedes": (stories.get(key) or {}).get("supersedes"),
            "stale_release": False,
            "delivery": deliveries[key],
            "preview": None,
        }
        ident = (t or {}).get("identifier")
        if key in ui and ident and (previews or {}).get(ident) and not is_delivered(t, plan_states) \
                and not (t or {}).get("terminal"):
            fields["preview"] = previews[ident]
        if key in delivered:
            fields["plan_status"] = "delivered"
        elif deliveries[key]:
            fields["plan_status"] = "delivery_unconfirmed"
        elif key in rereviews:
            fields["plan_status"] = "needs_rereview"
            fields["rereview"] = {"reason": rereviews[key]["reason"], "ref": rereviews[key]["ref"]}
        elif t and t.get("satisfaction") == "unverified_no_change":
            fields["plan_status"] = "needs_rereview"
            fields["rereview"] = {"reason": "unverified_no_change", "ref": t.get("unverified_reason") or ""}
        elif fields["frozen"] and key in ui and not (t or {}).get("terminal"):
            fields["plan_status"] = ui_status(t, (phases or {}).get(ident or ""), fields["preview"],
                                              bool(ident) and ident in (merge_waits or set()))
        elif fields["frozen"]:
            fields["plan_status"] = "frozen"
        elif key not in approved and key not in ui:
            fields["plan_status"] = "draft"
            # Released before, edited since: it must come back before an agent takes it.
            fields["stale_release"] = bool(t and release and (t.get("state") or "").lower() == release and key in approvals)
        elif t and release and (t.get("state") or "").lower() == release:
            fields["plan_status"] = "released"
        else:
            missing = [b for b in blockers.get(key, []) if b not in passes]
            fields["plan_status"] = "held" if missing else "ready"
            fields["held_by"] = missing
        # Only a story without an approval reads so: one approved before a
        # spec was required keeps its approval.
        if fields["plan_status"] in ("draft", "needs_rereview") and key not in approved \
                and needs_spec(nodes[key], t, plan_states):
            fields["plan_status"] = "needs_spec"
        out[key] = fields
    return out


def sync_graph(graph: dict[str, Any], fields: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """The graph a sync sends: version 2, with each story's release, review
    gate, and approver. A ui story that covers a requirement goes as the
    plan reads it, a draft, and Sortie syncs and releases it all the same.

    A story that names its pull requests goes as a draft, so the sync
    neither creates nor releases it, and a delivered one blocks nothing:
    Sortie holds no merge record for work done outside it. An epic left
    with no approved story goes as a draft too."""
    named = {k for k, f in fields.items() if f.get("delivery")}
    delivered = {k for k, f in fields.items() if f.get("plan_status") == "delivered"}
    nodes = []
    for n in graph["nodes"]:
        n = dict(n)
        f = fields.get(n["plan_key"])
        if n["kind"] == "story" and n["plan_key"] in named:
            n["approval"] = "draft"
            n["release"] = False
            n["review"] = f["review"]
        elif n["kind"] == "story" and f is not None:
            n["release"] = f["plan_status"] in ("ready", "released")
            n["review"] = f["review"]
            # A ui story carries no approver: its approval is its design prototype's.
            if n["approval"] == "approved" and f["approved_by"] and f["review"] != "ui":
                n["approved_by"] = f["approved_by"]
                n["approved_at"] = _rfc3339(f["approved_at"])
        nodes.append(n)
    blocks = graph["blocks"]
    if named:
        approved_epics = {n["change"] for n in nodes if n["kind"] == "story" and n["approval"] == "approved"}
        for n in nodes:
            if n["kind"] == "epic" and n["approval"] == "approved" and n["plan_key"] not in approved_epics:
                n["approval"] = "draft"
        blocks = [b for b in blocks if b["blocker"] not in delivered]
    return {**graph, "schema_version": 2, "nodes": nodes, "blocks": blocks}


def _rfc3339(ts: int | None) -> str:
    import datetime

    return datetime.datetime.fromtimestamp(ts or 0, datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def decide_command(action: str, key: str, reason: bool = False) -> str:
    """The command a person runs on their own machine to make a decision."""
    return f"planlib decide {action} {key} --by <you>" + (' --reason "..."' if reason else "")


def signed_overlay(graph: dict[str, Any] | None, stories: dict[str, dict], tracker: dict[str, Any] | None,
                   previews: dict[str, dict[str, Any]] | None = None, phases: dict[str, str] | None = None,
                   merge_waits: set[str] | None = None,
                   cnpg_deliveries: dict[str, list[dict[str, Any]]] | None = None) -> dict[str, dict[str, Any]]:
    """The plan fields of each story of a store with signed decisions (spec
    store ``plan-decisions-in-git``). The validator derives each story's
    state from the signed records; the workbench only shows it, and shows
    the ``planlib decide`` command for each decision a person can make,
    because the workbench never signs one.

    A story reads ``delivered``, ``cancelled``, ``retired``,
    ``needs_revision``, ``needs_spec`` or ``draft`` from its state; an
    approved one ``frozen`` (or its ui phase) once it started, else
    ``ready`` or ``held`` by its blockers."""
    if not graph:
        return {}
    by_key = tracker_by_key(tracker)
    plan_states = (tracker or {}).get("plan_states")
    story_keys = {n["plan_key"] for n in graph["nodes"] if n["kind"] == "story"}
    nodes = {n["plan_key"]: n for n in graph["nodes"]}
    state = {k: (stories.get(k) or {}).get("state") or {"state": "draft", "reason": "", "lineage": [k],
                                                        "approvable": True, "why_not": ""} for k in story_keys}
    cnpg_map = {k: cnpg_delivery_overlay((cnpg_deliveries or {}).get(k)) for k in story_keys}
    passes = {k for k in story_keys if state[k]["state"] in ("approved", "delivered") or cnpg_map[k] is not None}
    blockers: dict[str, list[str]] = {}
    for b in graph["blocks"]:
        if b["blocker"] in story_keys and b["blocked"] in story_keys:
            blockers.setdefault(b["blocked"], []).append(b["blocker"])
    out = {}
    for key in story_keys:
        s = state[key]
        t = by_key.get(key)
        review = (stories.get(key) or {}).get("review", "human")
        started = is_started(t, plan_states)
        cnpg_del = cnpg_map[key]
        effective_state = "delivered" if cnpg_del is not None else s["state"]
        fields: dict[str, Any] = {
            "plan_status": None, "held_by": [], "rereview": None, "frozen": started,
            "approved_by": None, "approved_at": None, "review": review,
            "supersedes": (stories.get(key) or {}).get("supersedes"),
            "stale_release": False, "delivery": cnpg_del, "preview": None,
            "state": effective_state, "state_reason": s.get("reason", ""), "lineage": s.get("lineage", [key]),
            "decide": [],
        }
        if effective_state in ("delivered", "cancelled", "retired", "needs_revision"):
            fields["plan_status"] = effective_state
        elif effective_state == "approved":
            ident = (t or {}).get("identifier")
            if started and review == "ui" and not (t or {}).get("terminal"):
                fields["preview"] = (previews or {}).get(ident or "")
                fields["plan_status"] = ui_status(t, (phases or {}).get(ident or ""), fields["preview"],
                                                  bool(ident) and ident in (merge_waits or set()))
            elif started:
                fields["plan_status"] = "frozen"
            else:
                missing = [b for b in blockers.get(key, []) if b not in passes]
                fields["plan_status"] = "held" if missing else "ready"
                fields["held_by"] = missing
        elif not nodes[key].get("covers"):
            fields["plan_status"] = "needs_spec"
        else:
            fields["plan_status"] = "draft"
        if effective_state == "approved":
            fields["decide"] = [{"action": "withdraw", "command": decide_command("withdraw", key, reason=True)}]
        elif s.get("approvable") and fields["plan_status"] == "draft":
            fields["decide"] = [{"action": "approve", "command": decide_command("approve", key)}]
        elif not s.get("approvable") and s.get("why_not"):
            fields["decide_blocked"] = s["why_not"]
        if effective_state not in ("delivered", "cancelled", "retired"):
            fields["decide"].append({"action": "cancel", "command": decide_command("cancel", key, reason=True)})
        out[key] = fields
    return out
