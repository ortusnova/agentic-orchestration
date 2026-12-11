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
    args = parser.parse_args(argv)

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


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
