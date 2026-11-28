"""What an approver does to stories: approve, pull back, cancel, supersede."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from .auth import APPROVER, Identity
from .faults import fault_of
from .plan_overlay import decide_command
from .projects import ProjectManager, ProjectRuntime
from .sortie import SortieError

log = logging.getLogger(__name__)


class ApproveBody(BaseModel):
    keys: list[str] = []
    epic: str | None = None


class StoryBody(BaseModel):
    key: str


class AnswerBody(BaseModel):
    key: str
    text: str


class FaultBody(BaseModel):
    id: str


class SessionsBody(BaseModel):
    key: str
    sessions: int = 4

# The most sessions one grant gives a story.
MAX_GRANT = 32


def story_router(projects: ProjectManager, require_role) -> APIRouter:
    router = APIRouter(prefix="/api/projects/{slug}")
    approver = require_role(APPROVER)

    def node(rt: ProjectRuntime, key: str) -> dict[str, Any] | None:
        return next((n for n in (rt.hub.doc.get("nodes") or []) if n.get("plan_key") == key), None)

    def writable(rt: ProjectRuntime) -> None:
        if not rt.config.sync_enabled:
            raise HTTPException(status_code=409, detail={"code": "sync_disabled",
                                                         "message": "this workbench does not write to the tracker (WORKBENCH_SYNC=0)"})

    def sortie_failure(exc: SortieError) -> HTTPException:
        return HTTPException(status_code=exc.status if exc.status >= 400 else 502, detail={"code": exc.code, "message": exc.message})

    def refuse(action: str, keys: list[str]) -> HTTPException:
        """A person's decision is a signed record in the store: the
        workbench never signs one, and never records one in its database
        (spec store plan-decisions-in-git, design D11)."""
        reason = action in ("withdraw", "cancel")
        return HTTPException(status_code=409, detail={
            "code": "signed_decisions",
            "message": "decisions are signed records in the store: run the command on your own machine, with your key",
            "command": decide_command(action, " ".join(keys) or "<change>/<story>", reason=reason)})

    @router.post("/approve")
    async def approve(slug: str, body: ApproveBody, who: Identity = Depends(approver)) -> dict:
        projects.get(slug)
        raise refuse("approve", list(body.keys or []))

    @router.post("/stories/pull-back")
    async def pull_back(slug: str, body: StoryBody, who: Identity = Depends(approver)) -> dict:
        projects.get(slug)
        raise refuse("withdraw", [body.key])

    @router.post("/stories/cancel")
    async def cancel(slug: str, body: StoryBody, who: Identity = Depends(approver)) -> dict:
        projects.get(slug)
        raise refuse("cancel", [body.key])

    @router.post("/stories/supersede")
    async def supersede(slug: str, body: StoryBody, who: Identity = Depends(approver)) -> dict:
        """A replacement retires the story it replaces once its signed
        approval counts (design D9): there is nothing to confirm here."""
        projects.get(slug)
        raise refuse("approve", [body.key])

    @router.post("/stories/answer")
    async def answer(slug: str, body: AnswerBody, who: Identity = Depends(approver)) -> dict:
        """Answer the question a parked story's agent asked, through Sortie's
        answer API: Sortie posts it on the issue, in the person's name, and
        releases the park. The workbench writes nothing to the tracker."""
        rt = projects.get(slug)
        text = body.text.strip()
        if not text:
            raise HTTPException(status_code=400, detail={"code": "empty_answer", "message": "write an answer first"})
        n = node(rt, body.key)
        ident = ((n or {}).get("tracker") or {}).get("identifier")
        if not n or n.get("kind") != "story" or not ident:
            raise HTTPException(status_code=404, detail={"code": "unknown_story", "message": f"no synced story {body.key}"})
        writable(rt)
        try:
            # The Sortie that holds the park takes the answer: p1's or another's.
            await rt.hub.sortie_for(ident).answer(ident, text, who.name or who.email or who.key)
        except SortieError as exc:
            if exc.status == 409:
                await rt.hub.poll_once()
                raise HTTPException(status_code=409, detail={"code": exc.code or "not_parked",
                                                             "message": f"{body.key} no longer waits on an answer"}) from exc
            raise sortie_failure(exc) from exc
        if rt.registry is not None:
            await asyncio.to_thread(rt.registry.record_command, rt.project.id, ident, None, "answer", text, who.key, who.name)
        log.info("project %s: %s answered %s (%s)", slug, who.key, body.key, ident)
        # The park is released: the question leaves the list now, not at the next poll.
        await rt.hub.poll_once()
        return {"answered": body.key, "identifier": ident, "by": who.public(), "node": node(rt, body.key)}

    @router.post("/faults/done")
    async def fault_done(slug: str, body: FaultBody, who: Identity = Depends(approver)) -> dict:
        """Say that the person action of a platform fault is done: the Sortie
        that holds the fault checks it again at once, and releases the
        stories it holds when the check passes."""
        rt = projects.get(slug)
        fault = next((f for f in rt.hub.faults if f["id"] == body.id), None)
        sortie = rt.hub.sortie_named(fault["sortie"]) if fault else None
        if fault is None or sortie is None:
            raise HTTPException(status_code=404, detail={"code": "platform_fault_not_found",
                                                         "message": f"no open platform fault {body.id} holds this project's stories"})
        writable(rt)
        author = who.name or who.email or who.key
        try:
            result = await sortie.platform_fault_done(fault["id"], author)
        except SortieError as exc:
            if exc.status == 404:
                await rt.hub.poll_once()
                raise HTTPException(status_code=404, detail={"code": exc.code or "platform_fault_not_found",
                                                             "message": "the fault is no longer open: Sortie cleared it"}) from exc
            raise sortie_failure(exc) from exc
        resolved = bool(result.get("resolved"))
        if rt.registry is not None:
            for ident in [s["identifier"] for s in fault["stories"] if s["key"]]:
                await asyncio.to_thread(rt.registry.record_command, rt.project.id, ident, None, "fault_done",
                                        fault["action"], who.key, who.name)
        log.info("project %s: %s marked platform fault %s done on %s; resolved: %s", slug, who.key, fault["id"],
                 sortie.name, resolved)
        # A passing check released the stories: the fault leaves the list now.
        await rt.hub.poll_once()
        after = fault_of(sortie.name, result.get("platform_fault") or {})
        return {"done": fault["id"], "resolved": resolved, "sortie": sortie.name, "by": who.public(),
                "released": fault["keys"] if resolved else [],
                "last_check_error": (after or {}).get("last_check_error"),
                "fault": next((f for f in rt.hub.faults if f["id"] == fault["id"]), None)}

    @router.post("/stories/sessions")
    async def sessions(slug: str, body: SessionsBody, who: Identity = Depends(approver)) -> dict:
        """Give a story whose session budget is used more sessions, through
        the Sortie that holds it, which runs the story again with no change
        to its workflow."""
        rt = projects.get(slug)
        if not 1 <= body.sessions <= MAX_GRANT:
            raise HTTPException(status_code=400, detail={"code": "invalid_sessions", "message": f"grant between 1 and {MAX_GRANT} sessions"})
        n = node(rt, body.key)
        ident = ((n or {}).get("tracker") or {}).get("identifier")
        if not n or n.get("kind") != "story" or not ident:
            raise HTTPException(status_code=404, detail={"code": "unknown_story", "message": f"no synced story {body.key}"})
        writable(rt)
        not_held = HTTPException(status_code=409, detail={"code": "not_budget_held",
                                                          "message": f"{body.key} is not held by its session budget"})
        # Sortie grants sessions to any issue it holds; the workbench offers
        # them only to a story its session budget holds.
        if not any(s["identifier"] == ident and s["kind"] == "budget" and (s.get("budget") or {}).get("session_budget")
                   for w in rt.hub.fleet.get("workers") or [] for s in w.get("stuck") or []):
            raise not_held
        sortie = rt.hub.sortie_for(ident)
        try:
            result = await sortie.grant_sessions(ident, body.sessions, who.name or who.email or who.key)
        except SortieError as exc:
            if exc.status == 409 or (exc.status == 404 and exc.code == "issue_not_found"):
                await rt.hub.poll_once()
                raise not_held from exc
            if exc.status in (404, 405):
                raise HTTPException(status_code=501, detail={"code": "grant_unsupported",
                                                             "message": f"{sortie.name}'s Sortie cannot grant sessions per issue yet"}) from exc
            raise sortie_failure(exc) from exc
        if rt.registry is not None:
            await asyncio.to_thread(rt.registry.record_command, rt.project.id, ident, None, "sessions", str(body.sessions), who.key, who.name)
        log.info("project %s: %s granted %s %d more sessions on %s", slug, who.key, body.key, body.sessions, sortie.name)
        await rt.hub.poll_once()
        return {"granted": body.sessions, "key": body.key, "identifier": ident, "sortie": sortie.name, "result": result,
                "node": node(rt, body.key)}

    return router
