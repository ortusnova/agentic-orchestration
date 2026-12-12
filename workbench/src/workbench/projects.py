"""Each registered project at run time: its plan, its merged graph, its session, its syncs."""

from __future__ import annotations

import asyncio
import logging
import shutil
import time
from pathlib import Path
from typing import Any, Callable

from fastapi import HTTPException

from .alerts import Alerts
from .autosync import SyncLoop, sync_project
from .backlog_projection import (
    build_project_backlog_from_result,
    list_project_attention_items,
    list_project_deliveries,
    project_backlog_to_attention_items,
)
from .config import Config
from .delivery import DeliveryWatch, GitHubClient, GitHubError
from .execution_store import ExecutionStore
from .hub import Hub
from .plan_state import PlanState, watch
from .preview import read_previews
from .registry import Project, Registry, RegistryError, check_new, suggest_slug
from .scaffold import (UPGRADE_MESSAGE, SchemaUpgrade, ScaffoldError, push_upgrade, scaffold_store, shipped_changes,
                       upgrade_schemas)
from .sessions import SessionManager, runtime_base
from .sortie import SortieClient, SortieError
from .timeline import RunHistory, RunWorkers
from .workers import WorkerRelay

log = logging.getLogger(__name__)

# Builds a project's session manager: (project, store, runtime directory).
SessionFactory = Callable[[Project, Path, Path], SessionManager]


class SignedFacts:
    """What validating a store with signed decisions needs: the pinned root
    key, and the forge's facts (which stories started, which were
    delivered), read again at most once per ``ttl`` seconds. When the forge
    cannot be read, the facts are unknown: the workbench then shows the
    states for a person to read, as ``planlib graph --offline`` does."""

    def __init__(self, store: Path, config: Config, ttl: float = 120.0, read=None,
                 delivered_keys: Callable[[], set[str]] | None = None):
        self.store = store
        self.config = config
        self.ttl = ttl
        self._read = read
        self._delivered_keys = delivered_keys
        self._facts = None
        self.last_facts = None
        self._at = 0.0
        self.error = ""

    def has_forge_source(self) -> bool:
        return bool(self.config.plan_repositories or self.config.plan_default_repository)

    def invalidate(self) -> None:
        """Clear cached forge facts so the next refresh reads updated deliveries."""
        self._facts = None
        self._at = 0.0

    def inputs(self, *, allow_network: bool = True) -> dict[str, Any]:
        return {
            "root_key": self.config.plan_root_key or None,
            "facts": self.facts(allow_network=allow_network),
        }

    def _declared_delivered(self) -> set[str]:
        from planlib.store import load_store

        try:
            loaded = load_store(self.store)
        except Exception:
            return set()
        return {
            f"{change}/{d['id']}"
            for change, bd in loaded.breakdowns.items()
            for d in bd.doc["deliverables"]
            if d.get("delivered_by")
        }

    def _offline_facts(self, cnpg_delivered: set[str]):
        from planlib.state import Facts

        if cnpg_delivered:
            delivered = frozenset(cnpg_delivered | self._declared_delivered())
            merged = Facts(started=frozenset(cnpg_delivered), delivered=delivered)
            self.last_facts = merged
            return merged
        self.last_facts = None
        return None

    def facts(self, *, allow_network: bool = True):
        from planlib.forge import ForgeError, read_facts
        from planlib.state import Facts
        from planlib.store import load_store

        cnpg_delivered: set[str] = set()
        if self._delivered_keys is not None:
            try:
                cnpg_delivered = set(self._delivered_keys())
            except Exception:
                log.exception("could not read delivered plan keys from execution store")

        if not self.has_forge_source():
            self.error = "no WORKBENCH_PLAN_REPOSITORIES: which stories started and were delivered is unknown"
            return self._offline_facts(cnpg_delivered)
        if self._facts is None or time.monotonic() - self._at >= self.ttl:
            if not allow_network:
                if self._facts is None:
                    return self._offline_facts(cnpg_delivered)
            else:
                read = self._read or read_facts
                try:
                    self._facts = read(load_store(self.store), self.config.plan_repositories,
                                       self.config.plan_default_repository or None)
                    self._at, self.error = time.monotonic(), ""
                except ForgeError as exc:
                    log.warning("the forge's facts are unknown: %s", exc)
                    self.error = str(exc)
                    self._facts = None
        if self._facts is None:
            return self._offline_facts(cnpg_delivered)
        if cnpg_delivered:
            merged = Facts(
                started=self._facts.started | cnpg_delivered,
                delivered=(self._facts.delivered or frozenset()) | cnpg_delivered,
            )
            self.last_facts = merged
            return merged
        self.last_facts = self._facts
        return self._facts


class ProjectRuntime:
    """One project's live state. Started when the project opens, stopped when
    it closes; its planning session runs apart and survives both."""

    def __init__(self, project: Project, store: Path, config: Config, sortie: SortieClient,
                 sessions: SessionManager, validate=None, registry: Registry | None = None, broker_transport=None,
                 github: GitHubClient | None = None, peers: dict[str, SortieClient] | None = None,
                 alerts: Alerts | None = None, clock: Callable[[], float] = time.time,
                 delivered_keys: Callable[[], set[str]] | None = None,
                 execution_store: ExecutionStore | None = None):
        self.project = project
        self.store = store
        self.config = config
        self.registry = registry
        self.execution_store = execution_store
        if delivered_keys is None and execution_store is not None:
            delivered_keys = lambda: execution_store.delivered_plan_keys(project=project.slug)
        self.signed_facts = SignedFacts(store, config, delivered_keys=delivered_keys)
        self.plan = PlanState(store, inputs=self.plan_inputs, signed=self.signed_facts.inputs,
                              **({"validate": validate} if validate else {}))
        # The pull requests the stories name in delivered_by, looked up on GitHub.
        self.deliveries = DeliveryWatch(github or GitHubClient(config.github_api_url, config.github_token),
                                        self.delivered_by, registry=registry, recheck=config.delivery_recheck_seconds)
        own = sortie.bind(project.huly_project, config.sortie_name)
        self.hub = Hub(self.plan, own, records=self.records, pulls=self.deliveries.pulls,
                       peers=[p.bind(project.huly_project, name) for name, p in (peers or {}).items()],
                       previews=lambda: read_previews(config.previews_file),
                       alerts=(lambda qs: alerts.observe(project.slug, qs)) if alerts is not None else None,
                       history=RunHistory(RunWorkers(config.home / "run-workers" / f"{project.slug}.json")),
                       notifications=registry.notifications if registry is not None else None, clock=clock,
                       cnpg_deliveries=self._cnpg_deliveries if execution_store is not None else None,
                       attention_items=self._attention_items if execution_store is not None else None,
                       backlog_provider=self._project_backlog if execution_store is not None else None)
        self.deliveries.on_change = self.hub.rebuild
        self._own_github = github is None
        self.sessions = sessions
        # The brokers of the workers Sortie runs for this project's stories.
        self.workers = WorkerRelay(own, transport=broker_transport, sortie_for=self.hub.sortie_for,
                                   proxies=dict(config.peer_proxies))
        # The approved plan syncs to the tracker on its own.
        self.sync = SyncLoop(lambda: sync_project(self.hub), debounce=config.debounce_ms / 1000,
                             first_backoff=config.sync_backoff_first, max_backoff=config.sync_backoff_max)
        self.sync.on_status(self.hub.publish_sync)
        self.hub.sync_status = self.sync.status()
        if config.sync_enabled:
            self.hub.on_approved_change = lambda: self.sync.trigger("graph")
        else:
            self.hub.read_only = True
            self.hub.sync_status = {**self.hub.sync_status, "state": "disabled"}
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    @property
    def slug(self) -> str:
        return self.project.slug

    def _cnpg_deliveries(self) -> list[dict[str, Any]]:
        if self.execution_store is None:
            return []
        return list_project_deliveries(
            self.execution_store,
            self.slug,
            story_keys=(self.plan.stories or {}).keys(),
        )

    def _project_backlog(self, result: Any) -> dict[str, Any] | None:
        if self.execution_store is None:
            return None
        delivered = self.execution_store.delivered_plan_keys(project=self.slug)
        doc = build_project_backlog_from_result(
            self.slug,
            result,
            delivered,
            signed_facts=self.signed_facts.last_facts,
        )
        if doc is not None:
            projected = project_backlog_to_attention_items(self.slug, doc)
            self.execution_store.reconcile_backlog_items(self.slug, projected)
        return doc

    def _attention_items(self) -> list[dict[str, Any]]:
        if self.execution_store is None:
            return []
        return list_project_attention_items(self.execution_store, self.slug)

    def records(self) -> tuple[dict[str, dict], dict[str, dict]]:
        """The approvals and re-reviews the workbench holds: none. A
        person's decision is a signed record in the store, which the graph
        reads (spec store plan-decisions-in-git, design D11)."""
        return {}, {}

    def delivered_by(self) -> set[str]:
        """Every pull request a story of the plan names."""
        return {ref for meta in self.plan.stories.values() for ref in meta.get("delivered_by") or []}

    def plan_inputs(self) -> tuple[dict[str, str], dict[str, str]]:
        """What the validator needs: approved digests and the frozen set."""
        approvals, _ = self.records()
        return {k: r["digest"] for k, r in approvals.items()}, dict(self.hub.frozen)

    def upgrade_schemas(self) -> SchemaUpgrade | None:
        """Bring the store's planning schemas up to the ones the workbench
        ships: in the store itself, or, when its branch tracks an upstream,
        on a pushed branch. Until that branch merges the plan is validated
        against the shipped schemas. A read-only workbench, such as a ui
        story's preview against the live store, writes and pushes nothing:
        it only validates against the shipped schemas."""
        if not self.config.sync_enabled:
            try:
                self.plan.replaced_schemas = SchemaUpgrade(shipped_changes(self.store)).replaced()
            except OSError as exc:
                log.warning("project %s: could not read its planning schemas: %s", self.slug, exc)
            return None
        try:
            up = upgrade_schemas(self.store)
        except (OSError, ScaffoldError) as exc:
            log.warning("project %s: could not update its planning schemas: %s", self.slug, exc)
            return None
        if up.written:
            log.info("project %s: updated its planning schemas: %s", self.slug, ", ".join(up.paths))
            return up
        self.plan.replaced_schemas = up.replaced()
        try:
            push_upgrade(self.store, up)
        except (OSError, ScaffoldError) as exc:
            log.warning("project %s: could not push its planning schema upgrade: %s", self.slug, exc)
            return None
        if up.pushed:
            log.info("project %s: pushed its planning schema upgrade to %s on %s: %s", self.slug, up.branch,
                     up.upstream.remote, ", ".join(up.paths))
        return up

    async def propose_schemas(self, up: SchemaUpgrade | None) -> None:
        """Open the pull request for the pushed schema upgrade, unless GitHub has one."""
        if up is None or up.upstream is None or up.branch is None:
            return
        repo = up.upstream.github_repo()
        if repo is None:
            log.warning("project %s: %s is not on GitHub; merge %s into %s by hand", self.slug,
                        up.upstream.remote, up.branch, up.upstream.base)
            return
        body = ("The plan workbench ships newer planning schemas than this store has. "
                "It validates the plan against them until this merges.\n\n"
                + "".join(f"- `{p}`\n" for p in up.paths))
        try:
            pull = await self.deliveries.github.ensure_pull(*repo, head=up.branch, base=up.upstream.base,
                                                            title=UPGRADE_MESSAGE, body=body)
        except GitHubError as exc:
            log.warning("project %s: could not open the pull request for %s: %s", self.slug, up.branch, exc)
            return
        if pull["created"]:
            log.info("project %s: opened %s for its planning schemas", self.slug, pull["url"])

    async def start(self) -> None:
        self.hub.bind(asyncio.get_running_loop())
        self.sync.bind(asyncio.get_running_loop())
        await self.propose_schemas(await asyncio.to_thread(self.upgrade_schemas))
        # Validate locally (plus CNPG deliveries) without blocking server startup
        # on external forge API calls; live forge facts hydrate asynchronously.
        await asyncio.to_thread(self.plan.refresh, allow_network=False)
        if not (self.store / "openspec").is_dir():
            log.warning("project %s: store %s has no openspec/ directory yet; waiting before watching it", self.slug, self.store)
        self._tasks.append(asyncio.create_task(watch(self.plan, self.config.debounce_ms, self._stop)))
        self._tasks.append(asyncio.create_task(self.hub.poll_loop(self.config.poll_seconds, self._stop)))
        self._tasks.append(asyncio.create_task(self.deliveries.run(self._stop, self.config.poll_seconds)))
        if self.config.sync_enabled:
            self._tasks.append(asyncio.create_task(self.sync.run(self._stop)))

    def start_forge_hydration(self) -> None:
        """Schedule asynchronous hydration of live forge facts after startup."""
        if self.signed_facts.has_forge_source():
            self._tasks.append(asyncio.create_task(self._hydrate_forge_facts()))

    async def _hydrate_forge_facts(self) -> None:
        """Fetch live forge facts in the background so port binding never blocks."""
        while not self._stop.is_set():
            try:
                await asyncio.to_thread(self.plan.refresh)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("project %s: forge facts refresh failed", self.slug)
            if not self.plan.signed or not self.signed_facts.error:
                return
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=max(5.0, float(self.signed_facts.ttl)))
            except TimeoutError:
                pass

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        await self.sessions.aclose()
        await self.workers.aclose()
        if self._own_github:
            await self.deliveries.github.aclose()

    def summary(self) -> dict[str, Any]:
        doc = self.hub.doc or {}
        nodes = doc.get("nodes") or []
        snap = self.plan.snapshot()
        sortie = doc.get("sortie") or {}
        return {
            **self.project.to_dict(),
            "store_path": str(self.store),
            "valid": snap["valid"],
            "errors": len(snap["errors"]),
            "epics": sum(1 for n in nodes if n.get("kind") == "epic"),
            "stories": sum(1 for n in nodes if n.get("kind") == "story"),
            "session_active": bool(self.sessions.status().get("active")),
            "sortie": {"reachable": bool(sortie.get("reachable")), "dispatched": bool(sortie.get("dispatched"))},
        }


class ProjectManager:
    """The registry plus a runtime for every registered project."""

    def __init__(self, config: Config, registry: Registry, sortie: SortieClient,
                 session_factory: SessionFactory | None = None, validate=None, broker_transport=None,
                 github: GitHubClient | None = None, peers: dict[str, SortieClient] | None = None,
                 alerts: Alerts | None = None, clock: Callable[[], float] = time.time,
                 delivered_keys: Callable[[str], set[str]] | None = None,
                 execution_store: ExecutionStore | None = None):
        self.config = config
        self.clock = clock
        self.github = github
        self.peers = peers or {}
        self.alerts = alerts
        self.broker_transport = broker_transport
        self.registry = registry
        self.sortie = sortie
        self.validate = validate
        self._delivered_keys = delivered_keys
        self.execution_store = execution_store
        self.session_factory = session_factory or self._default_sessions
        self.runtimes: dict[str, ProjectRuntime] = {}
        self._lock = asyncio.Lock()

    def rebuild_hubs(self, project: str = "") -> None:
        """Rebuild and fan out SSE updates for one project or all open projects."""
        slug = (project or "").strip()
        if slug:
            rt = self.runtimes.get(slug)
            if rt is not None:
                rt.hub.rebuild()
            return
        for rt in list(self.runtimes.values()):
            rt.hub.rebuild()

    def _default_sessions(self, project: Project, store: Path, runtime_dir: Path) -> SessionManager:
        c = self.config
        return SessionManager(store, c.broker_command, c.agent_command, c.prompt_file,
                              runtime_dir=runtime_dir, agent_model=c.agent_model)

    def runtime_dir(self, project: Project) -> Path:
        return (self.config.runtime_dir or runtime_base()) / project.slug

    def get(self, slug: str) -> ProjectRuntime:
        rt = self.runtimes.get(slug)
        if rt is None:
            raise HTTPException(status_code=404, detail={"code": "project_not_found", "message": f"no project {slug}"})
        return rt

    def start_forge_hydration(self) -> None:
        for rt in list(self.runtimes.values()):
            rt.start_forge_hydration()

    async def start(self) -> None:
        if self.config.store is not None:
            self.import_store(self.config.store, self.config.huly_project)
        for project in self.registry.list():
            await self._open(project)

    def import_store(self, store: Path, huly_project: str) -> None:
        """Register an existing store as a project, once."""
        if self.registry.by_store(str(store)) is not None:
            return
        name = store.name
        try:
            slug, name, key = check_new(suggest_slug(name) or "project", name, huly_project)
            with self.registry.reserve(slug, name, key, str(store)):
                pass
        except RegistryError as exc:
            log.error("could not register WORKBENCH_STORE %s as a project: %s", store, exc.message)
            return
        log.info("registered %s as project %s, syncing into %s", store, slug, key)

    async def _open(self, project: Project) -> ProjectRuntime:
        store = project.store(self.config.home)
        sessions = self.session_factory(project, store, self.runtime_dir(project))
        dk = (lambda slug=project.slug: self._delivered_keys(slug)) if self._delivered_keys is not None else None
        rt = ProjectRuntime(project, store, self.config, self.sortie, sessions, self.validate, self.registry,
                            broker_transport=self.broker_transport, github=self.github, peers=self.peers, alerts=self.alerts,
                            clock=self.clock, delivered_keys=dk, execution_store=self.execution_store)
        self.runtimes[project.slug] = rt
        await rt.start()
        return rt

    async def stop(self) -> None:
        for rt in list(self.runtimes.values()):
            await rt.stop()
        self.runtimes.clear()

    async def create(self, slug: str, name: str, huly_project: str) -> tuple[ProjectRuntime, dict[str, Any]]:
        """Reserve the project, make sure its tracker project exists, create
        its store, and only then commit it. Any failure leaves no row and no
        store; a tracker project that was created stays, and is reused by a
        retry."""
        slug, name, huly_project = check_new(slug, name, huly_project)
        rel = Path("projects") / slug
        store = self.config.home / rel
        if store.exists():
            raise RegistryError(409, "store_exists", f"{store} already exists; choose another slug", "slug")
        async with self._lock:
            with self.registry.reserve(slug, name, huly_project, str(rel)) as project:
                try:
                    tracker = await self.sortie.ensure_project(huly_project, name)
                except SortieError as exc:
                    raise RegistryError(502 if exc.status in (0, 502, 503) else 422, "tracker_" + exc.code,
                                        f"Huly project {huly_project}: {exc.message}", "huly_project") from exc
                try:
                    await asyncio.to_thread(scaffold_store, store, name)
                except ScaffoldError as exc:
                    raise RegistryError(500, "store_failed", str(exc)) from exc
            try:
                rt = await self._open(self.registry.get(slug) or project)
                rt.start_forge_hydration()
            except BaseException:
                log.exception("project %s was created but could not be opened", slug)
                raise
        return rt, tracker

    async def delete(self, slug: str) -> dict[str, Any]:
        """End the project's session and forget the project. Its store and its
        tracker project are kept."""
        rt = self.get(slug)
        async with self._lock:
            await rt.sessions.stop()
            await rt.stop()
            self.runtimes.pop(slug, None)
            self.registry.delete(slug)
            shutil.rmtree(self.runtime_dir(rt.project), ignore_errors=True)
        return {"deleted": slug, "store_path": str(rt.store), "huly_project": rt.project.huly_project}

    def rename(self, slug: str, name: str) -> ProjectRuntime:
        rt = self.get(slug)
        rt.project = self.registry.rename(slug, name)
        return rt

