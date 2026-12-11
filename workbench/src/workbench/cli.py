"""workbench command line: serve the app, or hash the operator password."""

from __future__ import annotations

import argparse
import getpass
import sys


def is_loopback(host: str) -> bool:
    import ipaddress

    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="workbench")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve", help="run the workbench server")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8790)
    serve.add_argument("--reload", action="store_true", help="restart when the backend's Python code changes (development)")
    sub.add_parser("hash-password", help="read a password and print its hash for WORKBENCH_PASSWORD_HASH")
    pv = sub.add_parser("preview-sync", help="deploy, follow and remove the previews of the review: ui stories' pull requests, once")
    pv.add_argument("--repo", required=True, help="owner/repo of the pull requests to preview")
    pv.add_argument("--record", required=True, help="the previews' record, which the live workbench reads as WORKBENCH_PREVIEWS")
    pv.add_argument("--deploy", required=True,
                    help="the command that runs `up IDENTIFIER BRANCH SHA PORT ADDRESS [PUBLIC]` and `down IDENTIFIER`")
    pv.add_argument("--front-url", required=True,
                    help="the control plane's front, Pomerium's public URL: each preview's address is a name under its host")
    pv.add_argument("--front-cert", required=True, help="the client certificate the answer check dials the front with")
    pv.add_argument("--front-key", required=True, help="its key")
    pv.add_argument("--front-ca", required=True, help="the CA that signs the front's certificate")
    pv.add_argument("--live-url", default="", help="the live workbench's TLS name; each preview gets a name for people beside it")
    pv.add_argument("--first-port", type=int, default=8800)
    pv.add_argument("--handoff-state", default="In Review", help="the state a story waits in once its review passed")
    pv.add_argument("--branch-prefix", default="sortie/")
    rt = sub.add_parser("resource-telemetry",
                        help="aggregate admission deferrals and calibrate {min, max} resource bounds from run telemetry")
    rt.add_argument("--sortie-state", action="append", default=[], metavar="PATH",
                    help="a Sortie state file (its workers' pressure and deferral labels, and any run telemetry); repeatable")
    rt.add_argument("--openobserve", action="append", default=[], metavar="PATH",
                    help="an OpenObserve answer or NDJSON export holding attempt_resources records; repeatable")
    rt.add_argument("--log", action="append", default=[], metavar="PATH",
                    help="worker-daemon structured logs (JSON or key=value), for deferrals and peaks; repeatable")
    rt.add_argument("--json", action="store_true", help="print the report as JSON")
    mt = sub.add_parser("metrics", help="print a factory throughput and bottleneck scorecard")
    mt.add_argument("--since", default="24h",
                    help="time window start as duration (e.g. 12h, 24h, 7d) or RFC3339 timestamp (default: 24h)")
    mt.add_argument("--sortie-url", default="", help="Sortie base URL (defaults to WORKBENCH_SORTIE_URL)")
    mt.add_argument("--sortie-token", default="", help="Sortie bearer token (defaults to WORKBENCH_SORTIE_TOKEN)")
    mt.add_argument("--repo", default="", help="GitHub repository owner/repo for PR and CI timings")
    mt.add_argument("--github-token", default="", help="GitHub API token (defaults to WORKBENCH_GITHUB_TOKEN)")
    mt.add_argument("--github-api-url", default="",
                    help="GitHub REST API base URL (defaults to WORKBENCH_GITHUB_API_URL or https://api.github.com)")
    mt.add_argument("--store", default="", metavar="PATH",
                    help="optional spec-store root path for queue depth via planlib (defaults to WORKBENCH_STORE)")
    mt.add_argument("--plan-root-key", default="",
                    help="optional root key fingerprint for signed spec stores (defaults to WORKBENCH_PLAN_ROOT_KEY)")
    mt.add_argument("--openobserve-url", default="",
                    help="optional OpenObserve base URL for telemetry summary (defaults to WORKBENCH_OPENOBSERVE_URL)")
    mt.add_argument("--openobserve-org", default="",
                    help="OpenObserve organization (defaults to WORKBENCH_OPENOBSERVE_ORG or default)")
    mt.add_argument("--openobserve-stream", default="",
                    help="OpenObserve stream name (defaults to WORKBENCH_OPENOBSERVE_STREAM or default)")
    mt.add_argument("--openobserve-user", default="",
                    help="OpenObserve basic-auth user (defaults to WORKBENCH_OPENOBSERVE_USER)")
    mt.add_argument("--openobserve-password", default="",
                    help="OpenObserve basic-auth password (defaults to WORKBENCH_OPENOBSERVE_PASSWORD)")
    mt.add_argument("--openobserve-token", default="",
                    help="OpenObserve bearer token (defaults to WORKBENCH_OPENOBSERVE_TOKEN)")
    mt.add_argument("--egress-url", default="",
                    help="optional cp-egress base URL for billing_mode and subscription quota telemetry (defaults to WORKBENCH_EGRESS_URL)")
    mt.add_argument("--egress-token", default="",
                    help="cp-egress bearer token (defaults to WORKBENCH_EGRESS_TOKEN or WORKBENCH_SORTIE_TOKEN)")
    mt.add_argument("--acp-gateway-url", default="",
                    help="optional acp-gateway base URL for subscription quota calibration and breaker state (defaults to WORKBENCH_ACP_GATEWAY_URL)")
    mt.add_argument("--acp-gateway-token", default="",
                    help="acp-gateway bearer token (defaults to WORKBENCH_ACP_GATEWAY_TOKEN or WORKBENCH_EGRESS_TOKEN)")
    mt.add_argument("--branch-prefix", default="sortie/",
                    help="branch prefix used to correlate PRs to stories (default: sortie/)")
    mt.add_argument("--run-limit", type=int, default=500,
                    help="maximum finished runs to fetch from Sortie (default: 500)")
    mt.add_argument("--top", type=int, default=5, help="maximum choke points to display (default: 5)")
    mt.add_argument("--json", action="store_true", help="emit the scorecard as JSON")
    ms = sub.add_parser(
        "mcp-serve",
        help="run the remote subagent MCP server over stdio or Streamable HTTP",
    )
    ms.add_argument(
        "--transport",
        choices=("stdio", "http"),
        default="stdio",
        help="MCP transport mode: stdio (default) or http (Streamable HTTP + REST API)",
    )
    ms.add_argument("--host", default="127.0.0.1", help="HTTP listen host (for --transport http)")
    ms.add_argument("--port", type=int, default=8791, help="HTTP listen port (for --transport http)")
    ms.add_argument(
        "--workclasses",
        default="",
        metavar="PATH",
        help="path to workclasses.json policy file (defaults to WORKBENCH_WORKCLASSES_PATH)",
    )
    ms.add_argument("--hatchet-url", default="", help="Hatchet v1 API base URL (defaults to WORKBENCH_HATCHET_URL)")
    ms.add_argument("--hatchet-tenant", default="", help="Hatchet tenant ID (defaults to WORKBENCH_HATCHET_TENANT)")
    ms.add_argument("--hatchet-token", default="", help="Hatchet bearer token (defaults to WORKBENCH_HATCHET_TOKEN)")
    ms.add_argument("--hatchet-token-file", default="", metavar="PATH", help="file holding the Hatchet bearer token")
    ms.add_argument(
        "--control-plane-mcp-url",
        default="",
        help="optional control-plane spawn_workstream MCP URL (defaults to WORKBENCH_CONTROL_PLANE_MCP_URL)",
    )
    ms.add_argument("--control-plane-mcp-token", default="", help="optional control-plane MCP bearer token")
    ms.add_argument("--control-plane-mcp-token-file", default="", metavar="PATH", help="file holding the control-plane MCP token")
    ms.add_argument("--broker-url", default="", help="optional default acp-broker HTTP URL (defaults to WORKBENCH_ACP_BROKER_URL)")
    ms.add_argument("--broker-token", default="", help="optional acp-broker viewer token (defaults to WORKBENCH_ACP_BROKER_TOKEN)")
    ms.add_argument("--broker-token-file", default="", metavar="PATH", help="file holding the acp-broker viewer token")
    ms.add_argument(
        "--transcript-url",
        default="",
        help="optional acp-broker canonical transcript store URL (defaults to WORKBENCH_ACP_TRANSCRIPT_URL)",
    )
    ms.add_argument("--transcript-token", default="", help="optional transcript store bearer token")
    ms.add_argument("--transcript-token-file", default="", metavar="PATH", help="file holding the transcript store token")
    ms.add_argument("--database-url", default="", help="CNPG Postgres or SQLite URL (defaults to WORKBENCH_DATABASE_URL)")
    ms.add_argument("--home", default="", metavar="DIR", help="state directory for SQLite fallback (defaults to WORKBENCH_HOME)")
    ms.add_argument("--deploy-env", default="", help="target deploy_env label (defaults to WORKBENCH_DEPLOY_ENV or prod)")
    ms.add_argument("--otlp-endpoint", default="", help="optional OpenObserve OTLP/HTTP trace endpoint")
    ms.add_argument("--otlp-token", default="", help="optional OpenObserve OTLP bearer token")
    ms.add_argument("--otlp-token-file", default="", metavar="PATH", help="file holding the OpenObserve OTLP token")
    ms.add_argument(
        "--workbench-url",
        default="",
        help="optional remote workbench URL: in --transport stdio mode, bridges stdio JSON-RPC to POST {url}/mcp/remote",
    )
    ms.add_argument("--token", default="", help="operator bearer token (defaults to WORKBENCH_OPERATOR_TOKEN)")
    ms.add_argument("--token-file", default="", metavar="PATH", help="file holding the operator bearer token")
    ms.add_argument(
        "--require-auth",
        action="store_true",
        help="require bearer token authentication in stdio _meta.authorization",
    )
    args = parser.parse_args(argv)

    if args.command == "mcp-serve":
        return mcp_serve_command(args)

    if args.command == "metrics":
        return metrics_command(args)

    if args.command == "resource-telemetry":
        return resource_telemetry(args)

    if args.command == "preview-sync":
        return preview_sync(args)

    if args.command == "hash-password":
        from .auth import hash_password

        password = getpass.getpass("operator password: ") if sys.stdin.isatty() else sys.stdin.readline().rstrip("\n")
        if not password:
            print("workbench: empty password", file=sys.stderr)
            return 1
        print(hash_password(password))
        return 0

    import logging

    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    from pathlib import Path

    from .config import Config, ConfigError

    try:
        config = Config.from_env()  # fail here, once, rather than in every reloaded worker
    except ConfigError as exc:
        print(f"workbench: {exc}", file=sys.stderr)
        return 2
    if not config.oidc and not config.proxy_auth and not is_loopback(args.host) and not config.allow_local_mode:
        print(f"workbench: local mode (one shared password) on {args.host}, which is not a loopback address: "
              "set WORKBENCH_OIDC_ISSUER, WORKBENCH_AUTH_MODE=proxy, or WORKBENCH_ALLOW_LOCAL_MODE=1 to accept it",
              file=sys.stderr)
        return 2
    src = Path(__file__).resolve().parents[1]
    uvicorn.run(
        "workbench.app:create_app_from_env",
        factory=True,
        host=args.host,
        port=args.port,
        log_level="info",
        reload=args.reload,
        # Event streams never end by themselves, and uvicorn otherwise waits
        # for every open response before it stops: a --reload would leave the
        # old worker waiting forever, accepting nothing.
        timeout_graceful_shutdown=3,
        reload_dirs=[str(src / "workbench"), str(src / "planlib")] if args.reload else None,
    )
    return 0


def preview_sync(args) -> int:
    """One pass of the previews. Sortie and GitHub are read with the
    workbench's own settings: WORKBENCH_SORTIE_URL, WORKBENCH_SORTIE_TOKEN,
    WORKBENCH_HULY_PROJECT, WORKBENCH_GITHUB_TOKEN, WORKBENCH_GITHUB_API_URL."""
    import asyncio
    import logging
    import os
    import shlex
    from pathlib import Path

    from .delivery import GitHubClient
    from .preview import CommandDeployer, FrontChecker, PreviewError, Settings, sync_once
    from .sortie import SortieClient

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    env = os.environ
    url, project = env.get("WORKBENCH_SORTIE_URL", "").strip(), env.get("WORKBENCH_HULY_PROJECT", "").strip()
    if not url or not project or "/" not in args.repo:
        print("workbench: preview-sync needs WORKBENCH_SORTIE_URL, WORKBENCH_HULY_PROJECT and --repo owner/repo",
              file=sys.stderr)
        return 2
    try:
        checker = FrontChecker(args.front_url, args.front_cert, args.front_key, args.front_ca,
                               env.get("WORKBENCH_SORTIE_TOKEN", ""))
    except PreviewError as exc:
        print(f"workbench: preview-sync: {exc}", file=sys.stderr)
        return 2
    settings = Settings(repo=args.repo, record=Path(args.record).expanduser(), front_url=args.front_url,
                        live_url=args.live_url,
                        first_port=args.first_port, handoff_state=args.handoff_state, branch_prefix=args.branch_prefix)

    async def run() -> int:
        sortie = SortieClient(url.rstrip("/"), env.get("WORKBENCH_SORTIE_TOKEN", ""))
        github = GitHubClient((env.get("WORKBENCH_GITHUB_API_URL", "").strip() or "https://api.github.com").rstrip("/"),
                              env.get("WORKBENCH_GITHUB_TOKEN", "").strip())
        try:
            return await sync_once(settings, sortie.bind(project), github, CommandDeployer(shlex.split(args.deploy)),
                                   checker)
        finally:
            await sortie.aclose()
            await github.aclose()

    return asyncio.run(run())


def resource_telemetry(args) -> int:
    """Aggregate admission-deferral counts by typed reason and calibrate
    {min, max} resource bounds from closed-loop run telemetry
    (adaptive-resource-allocation). It reads the sources named, and writes
    nothing."""
    import json

    from .resource_telemetry import analyze, read_documents, read_logs

    try:
        documents = read_documents([*args.sortie_state, *args.openobserve])
        logs = [read_logs(path) for path in args.log]
    except OSError as exc:
        print(f"workbench: resource-telemetry: {exc}", file=sys.stderr)
        return 2
    report = analyze(documents, logs)
    if args.json:
        print(json.dumps(report.as_dict(), indent=2))
    else:
        print(report.terminal())
    return 0


def metrics_command(args) -> int:
    """Aggregate Sortie state/runs, GitHub PR/CI timings, optional spec-store
    queue depth, and optional OpenObserve summary into a bottleneck scorecard."""
    import asyncio
    import json
    import os

    from .metrics import MetricsConfig, collect_metrics, parse_since

    if args.top < 1:
        print("workbench: metrics: --top must be >= 1", file=sys.stderr)
        return 2
    if args.run_limit < 1:
        print("workbench: metrics: --run-limit must be >= 1", file=sys.stderr)
        return 2
    try:
        parse_since(args.since)
    except ValueError as exc:
        print(f"workbench: metrics: {exc}", file=sys.stderr)
        return 2

    env = os.environ
    config = MetricsConfig(
        since=args.since,
        sortie_url=(args.sortie_url or env.get("WORKBENCH_SORTIE_URL", "")).strip(),
        sortie_token=(args.sortie_token or env.get("WORKBENCH_SORTIE_TOKEN", "")).strip(),
        repo=(args.repo or env.get("WORKBENCH_GITHUB_REPO", "")).strip(),
        github_token=(args.github_token or env.get("WORKBENCH_GITHUB_TOKEN", "")).strip(),
        github_api_url=(args.github_api_url or env.get("WORKBENCH_GITHUB_API_URL", "") or "https://api.github.com").strip(),
        store_path=(args.store or env.get("WORKBENCH_STORE", "")).strip(),
        plan_root_key=(args.plan_root_key or env.get("WORKBENCH_PLAN_ROOT_KEY", "") or env.get("PLANLIB_ROOT_KEY", "")).strip(),
        openobserve_url=(args.openobserve_url or env.get("WORKBENCH_OPENOBSERVE_URL", "")).strip(),
        openobserve_org=(args.openobserve_org or env.get("WORKBENCH_OPENOBSERVE_ORG", "") or "default").strip(),
        openobserve_stream=(args.openobserve_stream or env.get("WORKBENCH_OPENOBSERVE_STREAM", "") or "default").strip(),
        openobserve_user=(args.openobserve_user or env.get("WORKBENCH_OPENOBSERVE_USER", "")).strip(),
        openobserve_password=(args.openobserve_password or env.get("WORKBENCH_OPENOBSERVE_PASSWORD", "")).strip(),
        openobserve_token=(args.openobserve_token or env.get("WORKBENCH_OPENOBSERVE_TOKEN", "")).strip(),
        egress_url=(args.egress_url or env.get("WORKBENCH_EGRESS_URL", "")).strip(),
        egress_token=(args.egress_token or env.get("WORKBENCH_EGRESS_TOKEN", "") or env.get("WORKBENCH_SORTIE_TOKEN", "")).strip(),
        acp_gateway_url=(args.acp_gateway_url or env.get("WORKBENCH_ACP_GATEWAY_URL", "")).strip(),
        acp_gateway_token=(
            args.acp_gateway_token
            or env.get("WORKBENCH_ACP_GATEWAY_TOKEN", "")
            or env.get("WORKBENCH_EGRESS_TOKEN", "")
            or env.get("WORKBENCH_SORTIE_TOKEN", "")
        ).strip(),
        branch_prefix=args.branch_prefix,
        run_limit=args.run_limit,
        top=args.top,
    )
    scorecard = asyncio.run(collect_metrics(config))
    if args.json:
        print(json.dumps(scorecard.as_dict(), indent=2, allow_nan=False))
    else:
        print(scorecard.render_terminal())
    return 0


def _resolve_cli_secret(inline: str, file_path: str, fallback: str) -> str:
    if inline.strip():
        return inline.strip()
    if file_path.strip():
        from pathlib import Path

        content = Path(file_path.strip()).expanduser().read_text(encoding="utf-8").strip()
        if not content:
            raise ValueError(f"secret file {file_path} is empty")
        return content
    return fallback.strip()


def mcp_serve_command(args) -> int:
    """Serve the thin remote subagent MCP server over stdio or Streamable HTTP."""
    import asyncio
    import os
    from pathlib import Path

    from .execution_store import ExecutionStore
    from .mcp_remote import (
        RemoteMCPConfig,
        RemoteMCPServer,
        RemoteSubagentService,
        WorkClassPolicyError,
        serve_stdio_http_bridge,
    )
    from .remote_mcp_routes import create_remote_mcp_app

    env = os.environ
    try:
        base_cfg = RemoteMCPConfig.from_env(dict(env))
        operator_token = _resolve_cli_secret(args.token, args.token_file, base_cfg.operator_token)
        hatchet_token = _resolve_cli_secret(args.hatchet_token, args.hatchet_token_file, base_cfg.hatchet_token)
        cp_token = _resolve_cli_secret(
            args.control_plane_mcp_token, args.control_plane_mcp_token_file, base_cfg.control_plane_mcp_token
        )
        broker_token = _resolve_cli_secret(args.broker_token, args.broker_token_file, base_cfg.acp_broker_token)
        transcript_token = _resolve_cli_secret(
            args.transcript_token, args.transcript_token_file, base_cfg.acp_transcript_token
        )
        otlp_token = _resolve_cli_secret(args.otlp_token, args.otlp_token_file, base_cfg.otlp_token)
    except (OSError, ValueError, WorkClassPolicyError) as exc:
        print(f"workbench: mcp-serve: {exc}", file=sys.stderr)
        return 2

    workbench_url = (args.workbench_url or env.get("WORKBENCH_URL", "")).strip()
    if args.transport == "stdio" and workbench_url:
        return asyncio.run(
            serve_stdio_http_bridge(
                workbench_url=workbench_url,
                token=operator_token,
            )
        )

    cfg = RemoteMCPConfig(
        hatchet_url=(args.hatchet_url or base_cfg.hatchet_url).strip().rstrip("/"),
        hatchet_tenant=(args.hatchet_tenant or base_cfg.hatchet_tenant).strip(),
        hatchet_token=hatchet_token,
        control_plane_mcp_url=(args.control_plane_mcp_url or base_cfg.control_plane_mcp_url).strip().rstrip("/"),
        control_plane_mcp_token=cp_token,
        control_plane_worker_identity=base_cfg.control_plane_worker_identity,
        workclasses_path=(args.workclasses or base_cfg.workclasses_path).strip(),
        acp_broker_url=(args.broker_url or base_cfg.acp_broker_url).strip().rstrip("/"),
        acp_broker_token=broker_token,
        acp_transcript_url=(args.transcript_url or base_cfg.acp_transcript_url).strip().rstrip("/"),
        acp_transcript_token=transcript_token,
        deploy_env=(args.deploy_env or base_cfg.deploy_env or "prod").strip(),
        otlp_endpoint=(args.otlp_endpoint or base_cfg.otlp_endpoint).strip().rstrip("/"),
        otlp_token=otlp_token,
        operator_token=operator_token,
    )

    if cfg.workclasses_path:
        from .mcp_remote import WorkClassCatalog

        try:
            catalog = WorkClassCatalog.from_file(cfg.workclasses_path)
        except WorkClassPolicyError as exc:
            print(f"workbench: mcp-serve: {exc}", file=sys.stderr)
            return 2
    else:
        catalog = None

    default_home = Path(env.get("XDG_DATA_HOME") or Path.home() / ".local" / "share") / "plan-workbench"
    home = Path(args.home or env.get("WORKBENCH_HOME") or default_home).expanduser().resolve()
    database_url = (args.database_url or env.get("WORKBENCH_DATABASE_URL", "")).strip()
    store = ExecutionStore(database_url, fallback_path=home / "execution.db")
    service = RemoteSubagentService(execution_store=store, config=cfg, catalog=catalog)
    server = RemoteMCPServer(
        service,
        require_stdio_auth=bool(args.require_auth),
        stdio_auth_token=operator_token,
    )

    if args.transport == "stdio":
        async def _run_stdio() -> int:
            try:
                return await server.serve_stdio()
            finally:
                await service.aclose()
                store.close()

        return asyncio.run(_run_stdio())

    if not operator_token:
        store.close()
        print(
            "workbench: mcp-serve --transport http requires --token, --token-file, or WORKBENCH_OPERATOR_TOKEN",
            file=sys.stderr,
        )
        return 2

    import logging

    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    app = create_remote_mcp_app(service, operator_token=operator_token, mcp_server=server)
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        log_level="info",
        timeout_graceful_shutdown=3,
    )
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
