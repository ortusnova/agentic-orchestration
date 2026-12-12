"""The store's plan as the validator reads it, kept current by a file watcher."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, Callable

from watchfiles import awatch

import planlib
from planlib import PlanLoadError

log = logging.getLogger(__name__)

Validator = Callable[[Path], planlib.ValidationResult]


class PlanState:
    """The last valid plan graph and the current validation errors.

    An invalid store keeps the last valid graph and reports the errors, so
    the graph never disappears while someone fixes a file.
    """

    def __init__(self, store: Path, validate: Validator = planlib.validate,
                 inputs: Callable[[], tuple[dict[str, str], dict[str, str]]] | None = None,
                 signed: Callable[[], dict[str, Any]] | None = None):
        self.store = store
        self._validate = validate
        # For a store with signed decisions: the root key and the forge's
        # facts to validate with (``root_key``, ``facts``).
        self._signed = signed or (lambda *, allow_network=True: {"root_key": None, "facts": None})
        self._signed_accepts_allow_network = "allow_network" in inspect.signature(self._signed).parameters
        # Whether the store keeps signed decisions, from the last refresh.
        self.signed = False
        # Approved digests and the frozen set, read at every validation.
        self._inputs = inputs or (lambda: ({}, {}))
        # Planning schemas by kind, read in place of the store's own: the
        # workbench's, while the upgrade that brings them waits to merge.
        self.replaced_schemas: dict[str, str] = {}
        self.graph: dict[str, Any] | None = None
        self.last_result: planlib.ValidationResult | None = None
        self.stories: dict[str, dict[str, Any]] = {}
        # The milestones and each change's tasks.md items, from the last valid read.
        self.planning: dict[str, Any] = {"milestones": [], "declared": False, "tasks": {}}
        self.errors: list[dict[str, Any]] = []
        self.version = 0
        self.validated_at = 0.0
        self._listeners: list[Callable[[], None]] = []
        # The watcher, the poller and the stale check all refresh, each from
        # its own thread. One refresh at a time, so a slow one that read the
        # files before an edit cannot finish last and undo a newer one.
        self._lock = threading.RLock()
        # The files under openspec/ as the last refresh saw them.
        self._seen: tuple | None = None

    def on_change(self, listener: Callable[[], None]) -> None:
        self._listeners.append(listener)

    def fingerprint(self) -> tuple:
        """The path, modification time and size of every file under openspec/
        plus root ``goals.yaml`` when present."""
        root = self.store / "openspec"
        out = []
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames.sort()
            for name in sorted(filenames):
                path = os.path.join(dirpath, name)
                try:
                    st = os.stat(path)
                except FileNotFoundError:
                    continue
                out.append((os.path.relpath(path, root), st.st_mtime_ns, st.st_size))
        goals = self.store / "goals.yaml"
        try:
            st = os.stat(goals)
        except FileNotFoundError:
            pass
        else:
            out.append(("../goals.yaml", st.st_mtime_ns, st.st_size))
        return tuple(out)

    def stale(self) -> bool:
        """Whether a file changed since the last refresh read the store.

        The watcher can miss events: a file written into a directory just
        created lands before the watch on that directory exists."""
        return self.fingerprint() != self._seen

    def refresh(self, *, allow_network: bool = True) -> None:
        """Validate the store now and keep the result."""
        with self._lock:
            self._refresh(allow_network=allow_network)

    def _refresh(self, *, allow_network: bool = True) -> None:
        # Taken before reading: an edit made while validating shows as stale.
        self._seen = self.fingerprint()
        try:
            approvals, frozen = self._inputs()
            schemas = planlib.Schemas.load(self.store, self.replaced_schemas)
            kw: dict[str, Any] = {"schemas": schemas} if self.replaced_schemas else {}
            self.signed = schemas.has("decision")
            if self.signed:
                # Approvals come from the store's signed records, never from
                # the workbench's database.
                approvals, frozen = {}, {}
                signed_kw = (
                    self._signed(allow_network=allow_network)
                    if self._signed_accepts_allow_network
                    else self._signed()
                )
                kw.update(signed_kw)
            result = self._validate(self.store, approvals=approvals, frozen=frozen, **kw)
            errors = [e.to_dict() for e in result.errors]
            graph = result.graph
            if graph is not None:
                self.last_result = result
                self.stories = result.stories
                for key, st in (getattr(result, "states", None) or {}).items():
                    if key in self.stories:
                        self.stories[key]["state"] = {
                            "state": st.state, "reason": st.reason, "lineage": list(st.lineage),
                            "approvable": st.approvable, "why_not": st.why_not, "digest": st.digest}
                self.planning = {"milestones": getattr(result, "milestones", []),
                                 "declared": getattr(result, "milestones_declared", False),
                                 "tasks": getattr(result, "tasks", {})}
        except PlanLoadError as exc:
            errors = [{"code": "store", "message": str(exc), "file": None, "change": None, "deliverable": None, "members": []}]
            graph = None
        except Exception as exc:  # a validator crash must not stop the watcher
            log.exception("plan validation failed")
            errors = [{"code": "internal", "message": str(exc), "file": None, "change": None, "deliverable": None, "members": []}]
            graph = None
        if graph is not None:
            self.graph = graph
        self.errors = errors
        self.version += 1
        self.validated_at = time.time()
        for listener in list(self._listeners):
            listener()

    def snapshot(self) -> dict[str, Any]:
        return {"version": self.version, "valid": not self.errors, "errors": self.errors, "graph": self.graph}


async def watch(state: PlanState, debounce_ms: int, stop: asyncio.Event) -> None:
    """Re-validate whenever a file under the store's openspec/ changes."""
    root = state.store / "openspec"
    while not stop.is_set() and not root.is_dir():
        try:
            await asyncio.wait_for(stop.wait(), timeout=2.0)
        except TimeoutError:
            pass
    if stop.is_set():
        return
    if state.stale():
        await asyncio.to_thread(state.refresh)
    async for _changes in awatch(root, debounce=debounce_ms, step=50, stop_event=stop, recursive=True):
        await asyncio.to_thread(state.refresh)
