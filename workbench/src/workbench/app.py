"""The FastAPI application: sign-in, projects, and each project's plan graph, sync, approval, and planning session."""

from __future__ import annotations

import asyncio
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from planlib.requirements import requirement_details

from .alerts import Alerts, Channel
from .ao_routes import ao_router
from .ao_store import AoStore
from .auth import PLANNER, Sessions
from .auth_routes import auth_router, make_checks
from .backlog_projection import sync_backlog_attention
from .config import Config
from .delivery import GitHubClient
from .egress import ACPGatewayClient, EgressClient
from .egress_routes import egress_router
from .escalations import EscalationEmitter, build_backend
from .execution_store import ExecutionStore
from .files_policy import FilesPolicyConfig, FilesPolicyEngine
from .forge_sync import ForgeSyncService
from .hub import sse
from .interactive_routes import interactive_router
from .interactive_sessions import (
    HTTPHatchetLeaseClient,
    InteractiveSessionManager,
    OTLPInteractiveExporter,
)
from .mcp_remote import RemoteMCPConfig, RemoteSubagentService
from .notification_routes import notification_router
from .notifications import HostTokens, redact_access_log
from .oidc import OIDCClient
from .project_routes import project_router
from .projects import ProjectManager
from .registry import Registry, RegistryError
from .remote_mcp_routes import remote_mcp_router
from .session_profiles import SessionProfileEngine
from .sortie import SortieClient
from .session_routes import session_router
from .story_routes import story_router
from .supervisor_routes import supervisor_router
from .sync import sync_router
from .v1_routes import v1_router
from .worker_routes import worker_router

# A change name, as the planning schemas define it; it also keeps the path inside the store.
CHANGE_NAME = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")


_CODES = {401: "unauthorized", 403: "forbidden", 404: "not_found"}


def create_app(config: Config, **services) -> FastAPI:
    """Build the app. ``services`` lets tests inject collaborators:
    ``validate`` replaces planlib.validate, ``sortie`` the Sortie client, and
    ``sessions`` builds each project's session manager from
    ``(project, store, runtime_dir)``, and ``broker_transport`` carries the
    requests to workers' brokers, and ``github`` the GitHub client that looks up
    the pull requests stories name, and ``peers`` the clients of the other
    Sorties by name, ``channel`` the operator's channel and ``clock`` the
    time its pushes, and the repeats of the notifications, are counted in."""
    sortie = services.get("sortie") or SortieClient(config.sortie_url, config.sortie_token)
    # The other Sorties whose workers the workbench shows, by name.
    peers = services.get("peers")
    if peers is None:
        peers = {name: SortieClient(url, token) for name, url, token in config.peer_sorties}
    github = services.get("github") or GitHubClient(config.github_api_url, config.github_token)
    egress = services.get("egress")
    if egress is None and config.egress_url:
        egress = EgressClient(config.egress_url, config.egress_token or config.sortie_token)
    acp_gateway = services.get("acp_gateway")
    if acp_gateway is None and config.acp_gateway_url:
        acp_gateway = ACPGatewayClient(
            config.acp_gateway_url,
            config.acp_gateway_token or config.egress_token or config.sortie_token,
        )
    channel = services.get("channel")
    if channel is None and config.notify_kind:
        channel = Channel(config.notify_kind, config.notify_secret, config.notify_chat_id)
    clock = services.get("clock") or time.time
    alerts = Alerts(channel, config.public_url, config.home / "alerts.json", clock=clock) if channel else None
    execution_store = services.get("execution_store") or ExecutionStore(
        config.database_url,
        fallback_path=config.home / "execution.db",
        clock=clock,
    )
    remote_mcp = services.get("remote_mcp")
    if remote_mcp is None:
        remote_mcp_cfg = services.get("remote_mcp_config") or RemoteMCPConfig.from_env()
        remote_mcp = RemoteSubagentService(
            execution_store=execution_store,
            config=remote_mcp_cfg,
            clock=clock,
        )
    if config.operator_token:
        remote_mcp.redactor.add(config.operator_token)
    files_policy = services.get("files_policy")
    if files_policy is None:
        policy_cfg = (
            FilesPolicyConfig.from_file(config.files_policy_file)
            if config.files_policy_file is not None
            else FilesPolicyConfig()
        )
        files_policy = FilesPolicyEngine(policy_cfg, config.secret_key, clock=clock)
    session_profiles = services.get("session_profiles")
    if session_profiles is None:
        session_profiles = SessionProfileEngine.from_files(
            config.secret_key,
            workclasses_file=config.workclasses_file,
            session_profiles_file=config.session_profiles_file,
            files_policy=files_policy,
            clock=clock,
        )
    hatchet_client = services.get("hatchet")
    if hatchet_client is None and config.hatchet_url:
        hatchet_client = HTTPHatchetLeaseClient(
            config.hatchet_url,
            config.hatchet_token,
            deploy_env=config.deploy_env,
        )
    otlp_exporter = services.get("otlp")
    if otlp_exporter is None and config.otlp_endpoint:
        otlp_exporter = OTLPInteractiveExporter(config.otlp_endpoint, clock=clock)
    interactive_sessions = services.get("interactive_sessions")
    if interactive_sessions is None:
        interactive_sessions = InteractiveSessionManager(
            execution_store,
            session_profiles,
            hatchet=hatchet_client,
            acp_gateway=acp_gateway,
            otlp=otlp_exporter,
            prompt_runner=services.get("interactive_prompt_runner"),
            broker_transport=services.get("broker_transport"),
            default_model=config.agent_model or "anthropic/claude-sonnet-4-5",
            clock=clock,
        )
    ao_store = services.get("ao_store") or AoStore(execution_store=execution_store, clock=clock)
    escalation_emitter = services.get("escalation_emitter")
    if escalation_emitter is None and config.escalation_kind:
        backend = build_backend(
            config.escalation_kind,
            url=config.escalation_url,
            token=config.escalation_token,
            user=config.escalation_user,
        )
        escalation_emitter = EscalationEmitter(
            backend,
            max_retries=config.escalation_max_retries,
            dedup_ttl_seconds=config.escalation_dedup_seconds,
            dedup_path=config.home / "escalations.json",
            clock=clock,
        )
    registry = Registry(config.home / "workbench.db")
    projects = ProjectManager(
        config,
        registry,
        sortie,
        services.get("sessions"),
        services.get("validate"),
        broker_transport=services.get("broker_transport"),
        github=github,
        peers=peers,
        alerts=alerts,
        clock=clock,
        delivered_keys=lambda slug: execution_store.delivered_plan_keys(project=slug),
        execution_store=execution_store,
    )

    def _delivered_by_map() -> dict[str, set[str]]:
        out: dict[str, set[str]] = {}
        for rt in list(projects.runtimes.values()):
            for key, meta in (rt.plan.stories or {}).items():
                for ref in meta.get("delivered_by") or []:
                    out.setdefault(ref, set()).add(key)
        return out

    def _project_for_plan_key(plan_key: str, _repository: str) -> str:
        for slug, rt in list(projects.runtimes.items()):
            if plan_key in (rt.plan.stories or {}):
                return slug
        return ""

    def _on_deliveries_changed(_keys: set[str]) -> None:
        for rt in list(projects.runtimes.values()):
            rt.signed_facts.invalidate()
            rt.plan.refresh()
        sync_backlog_attention(projects, execution_store)
        projects.rebuild_hubs()

    forge_sync = services.get("forge_sync") or ForgeSyncService(
        execution_store,
        config=config,
        forge=services.get("forge"),
        delivered_by_provider=_delivered_by_map,
        project_for_plan_key=_project_for_plan_key,
        on_deliveries_changed=_on_deliveries_changed,
        clock=clock,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await projects.start()
        await asyncio.to_thread(sync_backlog_attention, projects, execution_store, allow_network=False)
        projects.rebuild_hubs()
        projects.start_forge_hydration()
        forge_stop = asyncio.Event()
        forge_task: asyncio.Task | None = None
        should_poll_forge = (
            config.forge_poll_seconds > 0
            and bool(forge_sync.configured_repositories())
            and (
                services.get("forge") is not None
                or bool(config.forge_url or config.forge_token or config.github_token)
            )
        )
        if should_poll_forge:
            forge_task = asyncio.create_task(forge_sync.poll_loop(config.forge_poll_seconds, forge_stop))
        reap_stop = asyncio.Event()
        reap_task: asyncio.Task | None = None
        if config.interactive_reap_seconds > 0:
            async def _reap_loop() -> None:
                while not reap_stop.is_set():
                    try:
                        await asyncio.wait_for(reap_stop.wait(), timeout=config.interactive_reap_seconds)
                        break
                    except asyncio.TimeoutError:
                        pass
                    try:
                        await interactive_sessions.reap_idle_sessions()
                    except Exception:
                        log.debug("interactive idle-session reap cycle failed", exc_info=True)

            reap_task = asyncio.create_task(_reap_loop())
        try:
            yield
        finally:
            if reap_task is not None:
                reap_stop.set()
                reap_task.cancel()
                await asyncio.gather(reap_task, return_exceptions=True)
            if forge_task is not None:
                forge_stop.set()
                forge_task.cancel()
                await asyncio.gather(forge_task, return_exceptions=True)
            await projects.stop()
            await sortie.aclose()
            for peer in peers.values():
                await peer.aclose()
            if channel is not None:
                await channel.aclose()
            if egress is not None:
                await egress.aclose()
            if acp_gateway is not None:
                await acp_gateway.aclose()
            if escalation_emitter is not None:
                await escalation_emitter.aclose()
            await github.aclose()
            if app.state.oidc is not None:
                await app.state.oidc.aclose()
            await interactive_sessions.aclose()
            await remote_mcp.aclose()
            ao_store.close()
            execution_store.close()
            registry.close()

    app = FastAPI(title="plan workbench", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.state.projects = projects
    app.state.sortie = sortie
    app.state.egress = egress
    app.state.acp_gateway = acp_gateway
    app.state.execution_store = execution_store
    app.state.remote_mcp = remote_mcp
    app.state.files_policy = files_policy
    app.state.session_profiles = session_profiles
    app.state.interactive_sessions = interactive_sessions
    app.state.forge_sync = forge_sync
    app.state.ao_store = ao_store
    app.state.escalation_emitter = escalation_emitter
    sessions = Sessions(config.secret_key, config.session_max_age)
    app.state.config = config
    app.state.sessions = sessions
    app.state.services = services

    oidc = services.get("oidc")
    if oidc is None and config.oidc:
        oidc = OIDCClient(config.oidc_issuer, config.oidc_client_id, config.oidc_client_secret, config.oidc_redirect_url,
                          scopes=config.oidc_scopes)
    app.state.oidc = oidc
    current_identity, require_role = make_checks(sessions, config.review_key, config=config, oidc=oidc)
    # Every signed-in person holds at least the planner role.
    require_operator = require_role(PLANNER)
    app.state.require_operator = require_operator
    app.state.require_role = require_role
    app.state.current_identity = current_identity

    app.include_router(auth_router(config, sessions, oidc, current_identity))

    app.include_router(project_router(projects, require_operator))

    @app.get("/api/projects/{slug}/validation", dependencies=[Depends(require_operator)])
    def validation(slug: str) -> dict:
        snap = projects.get(slug).plan.snapshot()
        return {"version": snap["version"], "valid": snap["valid"], "errors": snap["errors"], "has_graph": snap["graph"] is not None}

    @app.get("/api/projects/{slug}/graph", dependencies=[Depends(require_operator)])
    def graph(slug: str) -> dict:
        return projects.get(slug).hub.doc

    @app.get("/api/projects/{slug}/home", dependencies=[Depends(require_operator)])
    def home(slug: str) -> dict:
        return projects.get(slug).hub.home

    @app.get("/api/projects/{slug}/workers", dependencies=[Depends(require_operator)])
    def workers(slug: str) -> dict:
        """What each worker host does and what waits on it."""
        return projects.get(slug).hub.fleet

    @app.get("/api/projects/{slug}/changes/{change}/requirements", dependencies=[Depends(require_operator)])
    def requirements(slug: str, change: str) -> dict:
        rt = projects.get(slug)
        if not CHANGE_NAME.fullmatch(change) or change == "archive" or not (rt.store / "openspec" / "changes" / change).is_dir():
            raise HTTPException(status_code=404, detail={"code": "unknown_change", "message": f"no change {change!r} in the store"})
        return {"change": change, "capabilities": requirement_details(rt.store, change)}

    @app.get("/api/projects/{slug}/events", dependencies=[Depends(require_operator)])
    async def events(slug: str, request: Request) -> StreamingResponse:
        hub = projects.get(slug).hub
        queue = hub.subscribe()

        async def stream():
            try:
                yield sse("graph", hub.doc)
                idle = 0.0
                while not await request.is_disconnected():
                    if projects.runtimes.get(slug) is None:
                        yield sse("deleted", {"slug": slug})
                        return
                    try:
                        doc = await asyncio.wait_for(queue.get(), timeout=1)
                    except TimeoutError:
                        idle += 1
                        if idle >= 15:
                            idle = 0
                            yield ": keepalive\n\n"
                        continue
                    idle = 0
                    yield sse("graph", doc)
            finally:
                hub.unsubscribe(queue)

        return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-store"})

    app.include_router(sync_router(projects, require_operator))
    app.include_router(story_router(projects, require_role))
    app.include_router(supervisor_router(projects, require_role))
    app.include_router(session_router(projects, require_operator))
    app.include_router(worker_router(projects, require_role))
    app.include_router(egress_router(projects, egress, require_role, acp_gateway=acp_gateway))
    app.include_router(ao_router(projects, ao_store, require_role, escalation_emitter=escalation_emitter))
    app.include_router(
        v1_router(
            projects,
            execution_store,
            forge_sync,
            require_role,
            escalation_emitter=escalation_emitter,
            github=github,
            files_policy=files_policy,
            internal_token=config.sortie_token,
            current_identity=current_identity,
        )
    )
    app.include_router(interactive_router(interactive_sessions, require_role, current_identity))
    app.include_router(remote_mcp_router(remote_mcp, require_role, current_identity))
    # Each Sortie's notifications, by its webhook backend; the token is in the path.
    redact_access_log()
    app.include_router(notification_router(projects, registry, HostTokens(config.notify_tokens_dir), require_operator, clock))

    @app.exception_handler(RegistryError)
    async def registry_error(_request: Request, exc: RegistryError) -> JSONResponse:
        detail = {"code": exc.code, "message": exc.message, **({"field": exc.field} if exc.field else {})}
        return JSONResponse({"error": detail}, status_code=exc.status)

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, exc: HTTPException) -> JSONResponse:
        detail = exc.detail if isinstance(exc.detail, dict) else {"code": _CODES.get(exc.status_code, "error"), "message": str(exc.detail)}
        return JSONResponse({"error": detail}, status_code=exc.status_code)

    _mount_frontend(app, config.frontend_dir)
    return app


def create_app_from_env() -> FastAPI:
    """The app for ``uvicorn --factory``, configured from the environment."""
    return create_app(Config.from_env())


def _mount_frontend(app: FastAPI, dist: Path | None) -> None:
    if dist is None or not (dist / "index.html").is_file():
        return
    assets = dist / "assets"
    if assets.is_dir():
        app.mount("/assets", StaticFiles(directory=assets), name="assets")

    @app.get("/{path:path}", include_in_schema=False)
    def spa(path: str) -> FileResponse:
        if path.startswith("api/"):
            raise HTTPException(status_code=404, detail="not found")
        candidate = (dist / path).resolve()
        if path and candidate.is_file() and dist.resolve() in candidate.parents and candidate.name != "index.html":
            return FileResponse(candidate)
        # index.html names the hashed bundles of this build, so the browser
        # must ask for it every time; otherwise it keeps running an old build.
        return FileResponse(dist / "index.html", headers={"Cache-Control": "no-cache"})
