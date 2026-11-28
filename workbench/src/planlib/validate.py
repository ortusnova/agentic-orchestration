"""The validator's entry point: schema check, then graph checks, then the graph document."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .checks import check_frozen, check_graph, make_names_for
from .decisions import DecisionLog, read_decisions
from .graph import build_graph
from .errors import PlanError
from .milestones import check_milestones, implicit, normalize, read_tasks
from .requirements import openspec_show
from .schemas import Schemas
from .state import Facts, StoryState, story_states
from .store import LoadedStore, load_store


@dataclass
class ValidationResult:
    errors: list[PlanError]
    store: LoadedStore
    graph: dict[str, Any] | None = None
    names: dict[str, dict[str, set[str]]] = field(default_factory=dict)
    # Each story's digest, review gate, superseded story, and the pull
    # requests that delivered it, by plan key.
    stories: dict[str, dict[str, Any]] = field(default_factory=dict)
    # The store's milestones with defaults filled in (one implicit milestone
    # without a milestones file), and each planned change's tasks.md items.
    milestones: list[dict[str, Any]] = field(default_factory=list)
    milestones_declared: bool = False
    tasks: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    # With signed decisions: what the records say, and each story's state.
    decisions: DecisionLog | None = None
    states: dict[str, StoryState] | None = None

    @property
    def ok(self) -> bool:
        return not self.errors


def validate(root: str | Path, *, show=openspec_show, schemas: Schemas | None = None,
             approvals: dict[str, str] | None = None, frozen: dict[str, str] | None = None,
             root_key: str | None = None, facts: Facts | None = None,
             key_types: tuple[str, ...] | None = None) -> ValidationResult:
    """Validate the store at ``root``. Collects every problem; never stops at the first.

    ``approvals`` maps plan keys to the digests their approvals cover.
    ``frozen`` maps the plan keys of stories agents have started to their
    approved digests: such a story may not change or disappear.

    A store with a decision schema keeps signed decisions: ``root_key`` is
    the pinned fingerprint that anchors its keys, ``facts`` what the forge
    says, and each story's state comes from them instead of
    ``approvals``."""
    root = Path(root).expanduser().resolve()
    schemas = schemas or Schemas.load(root)
    store = load_store(root, schemas)
    names_for = make_names_for(store, show=show)
    errors = (list(store.errors) + check_graph(store, names_for) + check_frozen(store, frozen or {})
              + check_milestones(store))
    log = states = None
    if schemas.has("decision"):
        keys = {f"{c}/{d['id']}" for c, bd in store.breakdowns.items() for d in bd.doc["deliverables"]}
        log = read_decisions(root, schemas, root_key=root_key, stories=keys,
                             **({"key_types": key_types} if key_types else {}))
        errors += log.errors
    if errors or store.plan is None:
        return ValidationResult(errors=errors, store=store, decisions=log)
    if log is not None:
        states = story_states(store, log, facts or Facts())
    stories: dict[str, dict[str, Any]] = {}
    graph, errors = build_graph(store, names_for, schemas, approvals, stories, states)
    declared = store.milestones is not None
    return ValidationResult(
        errors=errors, store=store, graph=graph, stories=stories,
        milestones=normalize(store.milestones) if declared else implicit(store.plan),
        milestones_declared=declared,
        tasks={e["name"]: read_tasks(root, e["name"]) for e in store.plan["changes"]},
        decisions=log, states=states,
    )
