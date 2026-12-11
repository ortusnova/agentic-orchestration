"""Project canonical ``planlib next`` backlog state into CNPG ``attention_items``.

Surfaces:
- ``needs_breakdown`` active changes
- unblocked ``draft`` story approval batches (strictly ``decision_mode="signed_git"``
  with read-only ``planlib decide`` / ``approve-stories`` handoff)
- unblocked ``[operator]`` and ``[metal]`` tasks
- unattached active changes (``milestones=[]``)
- ``goals.yaml`` <-> ``changes`` drift alerts

Merges CNPG ``deliveries`` directly into ``planlib`` facts so newly merged PRs
advance the live backlog and reconcile ``attention_items`` without modifying
any Git YAML files.
"""

from __future__ import annotations

import logging
from typing import Any

from planlib.backlog import build_backlog
from planlib.state import DELIVERED, Facts

from .execution_store import ExecutionStore
from .projects import ProjectManager, ProjectRuntime

log = logging.getLogger(__name__)


def empty_backlog(*, project: str = "") -> dict[str, Any]:
    return {
        "project": project,
        "source_digest": "",
        "offline": True,
        "goal": None,
        "next_milestone": None,
        "critical_path": [],
        "milestones": [],
        "ready": [],
        "needs_breakdown": [],
        "operator_tasks": [],
        "metal_tasks": [],
        "unattached_changes": [],
        "goals_drift": {
            "present": False,
            "path": None,
            "has_drift": False,
            "missing_linked_changes": [],
            "done_goal_active_changes": [],
            "unlinked_changes": [],
        },
        "deliveries_recorded": [],
    }


def compute_project_backlog(rt: ProjectRuntime, store: ExecutionStore) -> dict[str, Any]:
    """Compute canonical ``planlib next`` backlog for ``rt`` merged with CNPG ``deliveries``."""
    cnpg_delivered = store.delivered_plan_keys(project=rt.slug)
    result = rt.plan.last_result

    if result is None or result.graph is None or rt.plan.stale():
        rt.plan.refresh()
        result = rt.plan.last_result

    # For signed stores, ensure any newly recorded CNPG deliveries are reflected
    # in validated story states without modifying Git YAML files.
    if result is not None and result.states is not None:
        needs_reval = any(
            k in result.states and result.states[k].state != DELIVERED
            for k in cnpg_delivered
        )
        if needs_reval:
            rt.plan.refresh()
            result = rt.plan.last_result

    if result is None or result.graph is None:
        doc = empty_backlog(project=rt.slug)
        doc["errors"] = list(rt.plan.errors)
        return doc

    if result.states is not None:
        facts = rt.signed_facts.last_facts
        offline = facts is None and not cnpg_delivered
        doc = build_backlog(result, facts=facts, offline=offline)
    else:
        delivered_by_done = {k for k, meta in result.stories.items() if meta.get("delivered_by")}
        combined = frozenset(delivered_by_done | cnpg_delivered)
        facts = Facts(started=combined, delivered=combined)
        doc = build_backlog(result, facts=facts, offline=not bool(cnpg_delivered))

    return {
        "project": rt.slug,
        **doc,
        "deliveries_recorded": sorted(cnpg_delivered & set(result.stories)),
    }


def project_backlog_to_attention_items(project: str, backlog: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert one project's ``planlib next`` document into ``attention_items`` payloads."""
    items: list[dict[str, Any]] = []
    next_mid = backlog.get("next_milestone")
    critical = set(backlog.get("critical_path") or [])

    # 1. goals.yaml <-> changes drift alerts
    drift = backlog.get("goals_drift") or {}
    if drift.get("present") and drift.get("has_drift"):
        parts: list[str] = []
        if drift.get("error"):
            parts.append(f"parse error: {drift['error']}")
        missing = drift.get("missing_linked_changes") or []
        done_active = drift.get("done_goal_active_changes") or []
        unlinked = drift.get("unlinked_changes") or []
        if missing:
            parts.append(f"{len(missing)} missing linked change(s)")
        if done_active:
            parts.append(f"{len(done_active)} done goal(s) with active change(s)")
        if unlinked:
            parts.append(f"{len(unlinked)} unlinked active change(s): {', '.join(unlinked[:5])}")
        sev = "high" if (drift.get("error") or missing or done_active) else "medium"
        path_label = drift.get("path") or "goals.yaml"
        items.append({
            "id": f"backlog:{project}:goals-drift",
            "kind": "goals_drift",
            "category": "backlog",
            "source": "planlib",
            "severity": sev,
            "title": f"Goals drift detected in {path_label}",
            "summary": "; ".join(parts) or "goals.yaml does not match active changes",
            "decision_mode": "informational",
            "decision_command": "",
            "project": project,
            "metadata": dict(drift),
        })

    # 2. Unblocked draft story approval batches (strictly read-only signed_git handoff)
    draft_by_change: dict[str, list[dict[str, Any]]] = {}
    for story in backlog.get("ready") or []:
        st = str(story.get("state") or story.get("approval") or "").lower()
        if st == "draft":
            draft_by_change.setdefault(story["change"], []).append(story)

    for change, group in draft_by_change.items():
        keys = [s["plan_key"] for s in group]
        milestones = sorted({m for s in group for m in (s.get("milestones") or [])})
        urgent = any(k in critical for k in keys) or (next_mid is not None and next_mid in milestones)
        cmd = f"planlib decide approve {' '.join(keys)} --by <you>"
        item_id = f"backlog:{project}:draft-batch:{change}"
        items.append({
            "id": item_id,
            "gate_id": item_id,
            "kind": "draft_approval_batch",
            "category": "backlog",
            "source": "planlib",
            "severity": "high" if urgent else "medium",
            "title": f"Approve {len(group)} unblocked draft story(s) in {change}",
            "summary": "; ".join(f"{s['plan_key']}: {s['title']}" for s in group),
            "decision_mode": "signed_git",
            "decision_command": cmd,
            "project": project,
            "metadata": {
                "change": change,
                "stories": keys,
                "story_titles": {s["plan_key"]: s["title"] for s in group},
                "milestones": milestones,
                "handoff_tools": ["planlib decide", "approve-stories"],
                "approve_stories_command": f"approve-stories {change}",
            },
        })

    # 3. needs_breakdown changes
    for nb in backlog.get("needs_breakdown") or []:
        change = nb["change"]
        mids = list(nb.get("milestones") or [])
        urgent = bool(nb.get("planned")) or (next_mid is not None and next_mid in mids)
        ms_label = ", ".join(mids) if mids else "unattached"
        items.append({
            "id": f"backlog:{project}:needs-breakdown:{change}",
            "kind": "needs_breakdown",
            "category": "backlog",
            "source": "planlib",
            "severity": "high" if urgent else "medium",
            "title": f"Break down change {change} ({nb['unchecked_tasks']} unchecked task(s))",
            "summary": f"Zero stories defined; milestones: {ms_label}",
            "decision_mode": "informational",
            "decision_command": "",
            "project": project,
            "metadata": dict(nb),
        })

    # 4. Unblocked [operator] tasks
    for task in backlog.get("operator_tasks") or []:
        mids = list(task.get("milestones") or [])
        urgent = next_mid is not None and next_mid in mids
        items.append({
            "id": f"backlog:{project}:operator-task:{task['id']}",
            "kind": "operator_task",
            "category": "backlog",
            "source": "planlib",
            "severity": "high" if urgent else "medium",
            "title": f"[operator] {task['id']}: {task['text']}",
            "summary": f"Change {task['change']} (tasks.md line {task['line']})",
            "decision_mode": "informational",
            "decision_command": "",
            "project": project,
            "metadata": dict(task),
        })

    # 5. Unblocked [metal] tasks
    for task in backlog.get("metal_tasks") or []:
        mids = list(task.get("milestones") or [])
        urgent = next_mid is not None and next_mid in mids
        items.append({
            "id": f"backlog:{project}:metal-task:{task['id']}",
            "kind": "metal_task",
            "category": "backlog",
            "source": "planlib",
            "severity": "high" if urgent else "medium",
            "title": f"[metal] {task['id']}: {task['text']}",
            "summary": f"Change {task['change']} (tasks.md line {task['line']})",
            "decision_mode": "informational",
            "decision_command": "",
            "project": project,
            "metadata": dict(task),
        })

    # 6. Unattached changes (milestones == [])
    for entry in backlog.get("unattached_changes") or []:
        change = entry["change"]
        items.append({
            "id": f"backlog:{project}:unattached:{change}",
            "kind": "unattached_change",
            "category": "backlog",
            "source": "planlib",
            "severity": "low",
            "title": f"Attach change {change} to a milestone",
            "summary": f"Active change {change} has milestones=[]",
            "decision_mode": "informational",
            "decision_command": "",
            "project": project,
            "metadata": dict(entry),
        })

    return items


def sync_backlog_attention(
    projects: ProjectManager,
    store: ExecutionStore,
    *,
    project: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Compute ``planlib next`` and reconcile ``attention_items`` for one or all projects."""
    if project:
        runtimes = [projects.get(project)]
    else:
        runtimes = list(projects.runtimes.values())

    backlogs: dict[str, dict[str, Any]] = {}
    for rt in runtimes:
        try:
            doc = compute_project_backlog(rt, store)
            backlogs[rt.slug] = doc
            projected = project_backlog_to_attention_items(rt.slug, doc)
            store.reconcile_backlog_items(rt.slug, projected)
        except Exception:
            log.exception("failed to project backlog attention items for project %s", rt.slug)
    return backlogs
