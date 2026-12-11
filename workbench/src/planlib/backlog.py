"""Canonical backlog projection for ``planlib next``.

Computes unblocked (``ready``) stories, ``needs_breakdown`` active changes,
unblocked ``[operator]`` and ``[metal]`` tasks, unattached active changes
(``milestones == []``, excluding ``archive/``), milestone progress, and
``goals.yaml`` <-> ``changes`` drift — without altering the ``schema_version: 3``
``planlib graph`` contract consumed by Sortie.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import networkx as nx
import yaml

from . import milestones as ms
from .state import CANCELLED, DELIVERED, RETIRED, Facts
from .validate import ValidationResult

GOALS_CANDIDATES = (Path("goals.yaml"), Path("openspec") / "goals.yaml")


def detect_goals_drift(root: Path, active_changes: list[str]) -> dict[str, Any]:
    """Compare ``goals.yaml`` (or ``openspec/goals.yaml``) against active changes.

    Reports:
    - ``missing_linked_changes``: non-``done`` goals linking changes not present
      in active ``openspec/changes/``
    - ``done_goal_active_changes``: ``done`` goals still linking active changes
      that have not been archived
    - ``unlinked_changes``: active changes (excluding ``archive/``) not linked
      by any goal in ``goals.yaml``
    """
    root = Path(root)
    chosen: Path | None = None
    for rel in GOALS_CANDIDATES:
        candidate = root / rel
        if candidate.is_file():
            chosen = rel
            break
    if chosen is None:
        return {
            "present": False,
            "path": None,
            "has_drift": False,
            "missing_linked_changes": [],
            "done_goal_active_changes": [],
            "unlinked_changes": [],
        }

    try:
        doc = yaml.safe_load((root / chosen).read_text())
    except yaml.YAMLError as exc:
        return {
            "present": True,
            "path": str(chosen),
            "has_drift": True,
            "error": f"not valid YAML: {exc}",
            "missing_linked_changes": [],
            "done_goal_active_changes": [],
            "unlinked_changes": [],
        }

    if not isinstance(doc, dict):
        return {
            "present": True,
            "path": str(chosen),
            "has_drift": True,
            "error": "goals file must hold a mapping",
            "missing_linked_changes": [],
            "done_goal_active_changes": [],
            "unlinked_changes": [],
        }

    active = {c for c in active_changes if ms._is_active_change_name(c)}
    missing_linked: list[dict[str, str]] = []
    done_active: list[dict[str, str]] = []
    linked_all: set[str] = set()

    for g in doc.get("goals") or []:
        if not isinstance(g, dict):
            continue
        gid = str(g.get("id") or "")
        status = str(g.get("status") or "").strip().lower()
        raw_linked = g.get("linked_changes") if "linked_changes" in g else g.get("changes")
        linked = [c for c in (raw_linked or []) if isinstance(c, str)]
        for change in linked:
            linked_all.add(change)
            if status == "done":
                if change in active:
                    done_active.append({"goal": gid, "status": status, "change": change})
            else:
                if change not in active:
                    missing_linked.append({"goal": gid, "status": status, "change": change})

    unlinked = sorted(c for c in active if c not in linked_all)
    return {
        "present": True,
        "path": str(chosen),
        "has_drift": bool(missing_linked or done_active or unlinked),
        "missing_linked_changes": missing_linked,
        "done_goal_active_changes": done_active,
        "unlinked_changes": unlinked,
    }


def _milestones_before(mid: str, by_id: dict[str, dict[str, Any]]) -> list[str]:
    out: list[str] = []
    todo = list(by_id[mid]["depends_on"]) if mid in by_id else []
    while todo:
        dep = todo.pop()
        if dep in out or dep not in by_id:
            continue
        out.append(dep)
        todo += by_id[dep]["depends_on"]
    return out


def build_backlog(result: ValidationResult, *, facts: Facts | None = None, offline: bool = False) -> dict[str, Any]:
    """Build the canonical ``planlib next`` backlog projection from a validated store."""
    assert result.graph is not None
    graph = result.graph
    store = result.store
    nodes = graph.get("nodes") or []

    if result.states is not None:
        done = {k for k, s in result.states.items() if s.state == DELIVERED}
        dropped = {k for k, s in result.states.items() if s.state in (CANCELLED, RETIRED)}
    else:
        if facts is not None and facts.delivered is not None:
            done = set(facts.delivered)
        else:
            done = {k for k, meta in result.stories.items() if meta.get("delivered_by")}
        dropped = set()

    prog = ms.progress(result.milestones, graph, result.tasks, done=done, dropped=dropped)
    by_mid = {m["id"]: m for m in prog["milestones"]}
    settled = done | {s for m in prog["milestones"] if m.get("declared_done") for s in m["stories"]}

    attached = ms.change_milestones(result.milestones, store.changes)
    unattached_names = ms.unattached_changes(result.milestones, store.changes)

    by_change_all = {
        c: [f"{c}/{d['id']}" for d in bd.doc["deliverables"]]
        for c, bd in store.breakdowns.items()
    }
    nb_names = ms.needs_breakdown_changes(store.changes, by_change_all, result.tasks)
    nb_set = set(nb_names)
    planned_order = [e["name"] for e in (store.plan or {}).get("changes", [])]
    planned_set = set(planned_order)

    # Dependency graphs over epics and stories.
    epic_graph = nx.DiGraph()
    story_graph = nx.DiGraph()
    for n in nodes:
        if n["kind"] == "epic":
            epic_graph.add_node(n["plan_key"])
        else:
            story_graph.add_node(n["plan_key"])
    for b in graph.get("blocks") or []:
        a, c = b["blocker"], b["blocked"]
        if a in epic_graph and c in epic_graph:
            epic_graph.add_edge(a, c)
    story_graph.add_edges_from(ms.story_blocks(graph))

    open_stories = {
        n["plan_key"]
        for n in nodes
        if n["kind"] == "story" and n["plan_key"] not in settled and n["plan_key"] not in dropped
    }

    story_milestones: dict[str, list[str]] = {}
    task_milestones: dict[str, list[str]] = {}
    for m in prog["milestones"]:
        for key in m["stories"]:
            story_milestones.setdefault(key, []).append(m["id"])
        for t in m["tasks"]:
            task_milestones.setdefault(t["id"], []).append(m["id"])

    def _change_unfinished(dep: str) -> bool:
        return dep in nb_set or any(s in open_stories for s in by_change_all.get(dep, []))

    ready: list[dict[str, Any]] = []
    for n in nodes:
        if n["kind"] != "story":
            continue
        key = n["plan_key"]
        if key not in open_stories:
            continue
        if any(b in open_stories for b in story_graph.predecessors(key)):
            continue
        change = n["change"]
        if change in epic_graph and any(_change_unfinished(dep) for dep in nx.ancestors(epic_graph, change)):
            continue
        entry: dict[str, Any] = {
            "plan_key": key,
            "change": change,
            "id": key.split("/", 1)[1],
            "title": n["title"],
            "kind": n["deliverable_kind"],
            "approval": n["approval"],
            "has_spec": n["has_spec"],
            "milestones": list(story_milestones.get(key) or attached.get(change, [])),
        }
        if "state" in n:
            entry["state"] = n["state"]
        if "review" in n:
            entry["review"] = n["review"]
        if "repository" in n:
            entry["repository"] = n["repository"]
        ready.append(entry)

    ordered_changes = list(dict.fromkeys(planned_order + list(store.changes)))
    operator_tasks: list[dict[str, Any]] = []
    metal_tasks: list[dict[str, Any]] = []
    for change in ordered_changes:
        if change in epic_graph and any(_change_unfinished(dep) for dep in nx.ancestors(epic_graph, change)):
            continue
        for t in result.tasks.get(change, []):
            if t["done"] or t["kind"] not in ms.PERSON_KINDS:
                continue
            mids = task_milestones.get(t["id"]) or []
            if mids and all(
                by_mid[mid].get("declared_done")
                or any(not by_mid[b]["done"] for b in _milestones_before(mid, by_mid))
                for mid in mids
            ):
                continue
            item = {
                "id": t["id"],
                "change": t["change"],
                "number": t["number"],
                "text": t["text"],
                "kind": t["kind"],
                "line": t["line"],
                "milestones": list(mids or attached.get(change, [])),
            }
            if t["kind"] == "operator":
                operator_tasks.append(item)
            else:
                metal_tasks.append(item)

    needs_breakdown = []
    for change in nb_names:
        tasks = result.tasks.get(change, [])
        unchecked = [t for t in tasks if not t["done"]]
        needs_breakdown.append({
            "change": change,
            "planned": change in planned_set,
            "milestones": list(attached.get(change, [])),
            "has_breakdown": change in store.breakdowns,
            "unchecked_tasks": len(unchecked),
            "total_tasks": len(tasks),
            "task_counts": ms.task_counts(tasks),
        })

    unattached = [
        {
            "change": c,
            "planned": c in planned_set,
            "milestones": [],
            "needs_breakdown": c in nb_set,
        }
        for c in unattached_names
    ]

    goals_drift = detect_goals_drift(store.root, store.changes)

    milestones_summary = [
        {
            "id": m["id"],
            "title": m["title"],
            "done": m["done"],
            "goal": m["id"] == prog["goal"],
            "depends_on": list(m["depends_on"]),
            "gate": m.get("gate"),
            "changes": list(m["changes"]),
            "needs_breakdown": list(m["needs_breakdown"]),
            "progress": m["progress"],
        }
        for m in prog["milestones"]
    ]

    return {
        "source_digest": graph["source_digest"],
        "offline": offline,
        "goal": prog["goal"],
        "next_milestone": prog["next"],
        "critical_path": list(prog["critical_path"]),
        "milestones": milestones_summary,
        "ready": ready,
        "needs_breakdown": needs_breakdown,
        "operator_tasks": operator_tasks,
        "metal_tasks": metal_tasks,
        "unattached_changes": unattached,
        "goals_drift": goals_drift,
    }


def format_backlog(doc: dict[str, Any]) -> str:
    """Human-readable text rendering of a ``planlib next`` projection."""
    lines: list[str] = []
    lines.append("Milestones:")
    for m in doc["milestones"]:
        p = m["progress"]
        status = "done" if m["done"] else "open"
        nb = f", {len(m['needs_breakdown'])} needs_breakdown" if m["needs_breakdown"] else ""
        lines.append(
            f"  - {m['id']} ({status}): stories {p['stories']['done']}/{p['stories']['total']}, "
            f"agent {p['agent_tasks']['done']}/{p['agent_tasks']['total']}, "
            f"operator {p['operator_tasks']['done']}/{p['operator_tasks']['total']}, "
            f"metal {p['metal_tasks']['done']}/{p['metal_tasks']['total']}{nb}"
        )

    lines.append(f"Ready stories ({len(doc['ready'])}):")
    for s in doc["ready"]:
        state = s.get("state") or s["approval"]
        repo = f" [{s['repository']}]" if s.get("repository") else ""
        lines.append(f"  - {s['plan_key']} ({state}){repo}: {s['title']}")

    lines.append(f"Needs breakdown ({len(doc['needs_breakdown'])}):")
    for nb in doc["needs_breakdown"]:
        ms_label = ",".join(nb["milestones"]) if nb["milestones"] else "unattached"
        lines.append(f"  - {nb['change']} ({nb['unchecked_tasks']} unchecked task(s), milestones: {ms_label})")

    lines.append(f"Operator tasks ({len(doc['operator_tasks'])}):")
    for t in doc["operator_tasks"]:
        lines.append(f"  - {t['id']}: {t['text']}")

    lines.append(f"Metal tasks ({len(doc['metal_tasks'])}):")
    for t in doc["metal_tasks"]:
        lines.append(f"  - {t['id']}: {t['text']}")

    lines.append(f"Unattached changes ({len(doc['unattached_changes'])}):")
    for u in doc["unattached_changes"]:
        lines.append(f"  - {u['change']}")

    drift = doc["goals_drift"]
    if drift["present"]:
        lines.append(f"Goals drift ({drift['path']}): {'drift detected' if drift['has_drift'] else 'clean'}")
        if drift.get("error"):
            lines.append(f"  - error: {drift['error']}")
        for item in drift["missing_linked_changes"]:
            lines.append(f"  - missing linked change: goal {item['goal']} ({item['status']}) -> {item['change']}")
        for item in drift["done_goal_active_changes"]:
            lines.append(f"  - done goal still active: goal {item['goal']} -> {item['change']}")
        for change in drift["unlinked_changes"]:
            lines.append(f"  - unlinked active change: {change}")

    return "\n".join(lines) + "\n"
