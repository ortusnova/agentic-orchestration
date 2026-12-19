"""Command-line entrypoints for org-context: migrate, index, and serve."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .acl import DEFAULT_NAMESPACE, SCOPE_PUBLIC
from .embeddings import (
    ENV_EMBED_DIM,
    CpEgressEmbedder,
    Embedder,
    EmbeddingConfig,
    EmbeddingConfigError,
    assert_no_upstream_provider_keys,
)
from .indexer import (
    DEFAULT_WORKDIR,
    ENV_SOURCES_CONFIG,
    ENV_WORKDIR,
    GitIndexer,
    GitSourceConfig,
    IndexerConfigError,
    IndexerError,
    load_sources_config,
)
from .mcp_server import (
    DEFAULT_ALLOWED_FLOWS,
    DEFAULT_IDENTITY_HEADER,
    DEFAULT_MAX_REQUEST_BYTES,
    DEFAULT_MAX_RESPONSE_BYTES,
    DEFAULT_ROUTE_PATH,
    ENV_ALLOWED_FLOWS,
    ENV_IDENTITY_HEADER,
    ENV_OPERATOR_GROUPS,
    ENV_OPERATOR_GROUPS_HEADER,
    ENV_OPERATOR_PROXY_SECRET,
    ENV_OPERATOR_PROXY_SECRET_FILE,
    ENV_OPERATOR_TOKEN,
    ENV_OPERATOR_TOKEN_FILE,
    ENV_OPERATOR_USER_HEADER,
    ENV_SORTIE_CONTROL_TOKEN,
    ENV_SORTIE_CONTROL_TOKEN_FILE,
    ENV_SORTIE_URL,
    ENV_TRUST_OPERATOR_PROXY,
    ENV_TRUST_USER_PROXY,
    MCPServerConfig,
    OrgContextAuthenticator,
    OrgContextMCPServer,
    authenticator_config_from_env,
    create_http_server,
)
from .migrations import DEFAULT_EMBEDDING_DIMENSION
from .search import HybridSearcher
from .store import (
    ENV_DATABASE_URL,
    ENV_SQLITE_PATH,
    ContextStore,
    open_store,
)
from .webdav_indexer import (
    ENV_WEBDAV_SPACES_CONFIG,
    WebDAVSpaceConfig,
    WebDAVSpaceIndexer,
    load_webdav_spaces_config,
)

logger = logging.getLogger("org_context.cli")


def _parse_embed_dim(raw: str | None) -> int:
    if raw is None or not str(raw).strip():
        return DEFAULT_EMBEDDING_DIMENSION
    return int(str(raw).strip())


def _build_env_overrides(
    args: argparse.Namespace,
    base_env: Mapping[str, str],
) -> dict[str, str]:
    env = dict(base_env)
    if getattr(args, "egress_url", ""):
        env["ORG_CONTEXT_EGRESS_URL"] = args.egress_url
    if getattr(args, "embed_model", ""):
        env["ORG_CONTEXT_EMBED_MODEL"] = args.embed_model
    if getattr(args, "embed_dim", None) is not None:
        env[ENV_EMBED_DIM] = str(args.embed_dim)
    if getattr(args, "embed_batch_size", None) is not None:
        env["ORG_CONTEXT_EMBED_BATCH_SIZE"] = str(args.embed_batch_size)
    if getattr(args, "embed_timeout", None) is not None:
        env["ORG_CONTEXT_EMBED_TIMEOUT"] = str(args.embed_timeout)
    if getattr(args, "egress_token_file", ""):
        env["ORG_CONTEXT_EGRESS_TOKEN"] = (
            Path(args.egress_token_file).read_text(encoding="utf-8").strip()
        )
        env.pop("ORG_CONTEXT_EGRESS_TOKEN_FILE", None)
    elif getattr(args, "egress_token", ""):
        env["ORG_CONTEXT_EGRESS_TOKEN"] = args.egress_token
        env.pop("ORG_CONTEXT_EGRESS_TOKEN_FILE", None)
    return env


def _parse_cli_sources(args: argparse.Namespace) -> list[GitSourceConfig]:
    sources: list[GitSourceConfig] = []
    config_path = getattr(args, "config", "") or getattr(args, "index_config", "")
    if config_path:
        sources.extend(load_sources_config(config_path))
    for spec in getattr(args, "source", []) or []:
        if "=" not in spec:
            raise IndexerConfigError(
                f"Invalid --source {spec!r}: expected ID=REPO_URL"
            )
        src_id, repo_url = spec.split("=", 1)
        sources.append(
            GitSourceConfig(
                id=src_id.strip(),
                repo_url=repo_url.strip(),
                branch=args.branch,
                source_type=args.source_type,
                acl_scope=args.acl_scope,
                namespace=args.namespace,
            )
        )
    return sources


def _open_configured_store(
    args: argparse.Namespace,
    env: Mapping[str, str],
    *,
    embed_dim: int,
) -> ContextStore:
    db_url = getattr(args, "database_url", "") or env.get(ENV_DATABASE_URL, "")
    sqlite_path = getattr(args, "sqlite_path", "") or env.get(ENV_SQLITE_PATH, "")
    return open_store(
        database_url=db_url or None,
        sqlite_path=sqlite_path or None,
        embedding_dimension=embed_dim,
        auto_migrate=True,
        env=env,
    )


def _run_migrate(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    dim = _parse_embed_dim(
        str(args.embed_dim) if args.embed_dim is not None else env.get(ENV_EMBED_DIM)
    )
    with _open_configured_store(args, env, embed_dim=dim) as store:
        applied = store.migrate()
        versions = store.applied_migrations()
        payload = {
            "backend": store.backend_name,
            "newly_applied": applied,
            "applied_migrations": versions,
        }
    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        print(
            f"org-context migrate ({payload['backend']}): "
            f"applied={payload['newly_applied']} total={payload['applied_migrations']}"
        )
    return 0


def _run_index(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    merged_env = _build_env_overrides(args, env)
    assert_no_upstream_provider_keys(merged_env)

    sources = _parse_cli_sources(args)
    webdav_spaces: list[WebDAVSpaceConfig] = []
    webdav_cfg_path = getattr(args, "webdav_config", "")
    if webdav_cfg_path:
        webdav_spaces = load_webdav_spaces_config(webdav_cfg_path)
    if not sources and not webdav_spaces:
        raise IndexerConfigError(
            f"No sources configured; pass --config, --webdav-config, --source ID=URL, "
            f"or set {ENV_SOURCES_CONFIG} / {ENV_WEBDAV_SPACES_CONFIG}"
        )

    dim = _parse_embed_dim(merged_env.get(ENV_EMBED_DIM))
    embedder: Embedder | None = None
    if not args.no_embed:
        emb_cfg = EmbeddingConfig.from_env(merged_env)
        dim = emb_cfg.dimension or dim
        embedder = CpEgressEmbedder(emb_cfg)

    workdir = Path(
        args.workdir or merged_env.get(ENV_WORKDIR, str(DEFAULT_WORKDIR))
    )

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    prev_int = signal.signal(signal.SIGINT, _on_signal)
    prev_term = signal.signal(signal.SIGTERM, _on_signal)
    try:
        with _open_configured_store(args, merged_env, embed_dim=dim) as store:
            git_indexer = (
                GitIndexer(store, embedder=embedder, workdir=workdir, env=merged_env)
                if sources
                else None
            )
            webdav_indexer = (
                WebDAVSpaceIndexer(store, embedder=embedder, env=merged_env)
                if webdav_spaces
                else None
            )
            try:
                while True:
                    payload: dict[str, Any] = {}
                    if git_indexer is not None:
                        git_report = git_indexer.index_all(sources)
                        payload.update(git_report.as_dict())
                    if webdav_indexer is not None:
                        dav_report = webdav_indexer.index_all(webdav_spaces)
                        if not payload:
                            payload = dav_report.as_dict()
                        else:
                            payload["webdav"] = dav_report.as_dict()
                    if args.json:
                        print(json.dumps(payload, indent=2), flush=True)
                    else:
                        totals = payload.get("totals", {})
                        print(
                            f"org-context index: "
                            f"indexed={totals.get('documents_indexed', 0)} "
                            f"skipped={totals.get('documents_skipped', 0)} "
                            f"deleted={totals.get('documents_deleted', 0)} "
                            f"embedded={totals.get('chunks_embedded', 0)} "
                            f"reused={totals.get('chunks_reused', 0)}",
                            flush=True,
                        )
                    if not args.watch or stop_event.wait(max(1.0, args.interval)):
                        break
            finally:
                if webdav_indexer is not None:
                    webdav_indexer.close()
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)
        if isinstance(embedder, CpEgressEmbedder):
            embedder.close()
    return 0


def _serve_env_overrides(
    args: argparse.Namespace,
    base_env: Mapping[str, str],
) -> dict[str, str]:
    env = _build_env_overrides(args, base_env)
    if args.sortie_url:
        env[ENV_SORTIE_URL] = args.sortie_url
    if args.sortie_control_token_file:
        env[ENV_SORTIE_CONTROL_TOKEN_FILE] = args.sortie_control_token_file
        env.pop(ENV_SORTIE_CONTROL_TOKEN, None)
    elif args.sortie_control_token:
        env[ENV_SORTIE_CONTROL_TOKEN] = args.sortie_control_token
        env.pop(ENV_SORTIE_CONTROL_TOKEN_FILE, None)
    if args.identity_header:
        env[ENV_IDENTITY_HEADER] = args.identity_header
    if args.allowed_flows:
        env[ENV_ALLOWED_FLOWS] = args.allowed_flows
    if args.operator_token_file:
        env[ENV_OPERATOR_TOKEN_FILE] = args.operator_token_file
    elif args.operator_token:
        env[ENV_OPERATOR_TOKEN] = args.operator_token
    if args.trust_operator_proxy:
        env[ENV_TRUST_OPERATOR_PROXY] = "1"
    if args.trust_user_proxy:
        env[ENV_TRUST_USER_PROXY] = "1"
    if args.operator_proxy_user_header:
        env[ENV_OPERATOR_USER_HEADER] = args.operator_proxy_user_header
    if args.operator_proxy_groups_header:
        env[ENV_OPERATOR_GROUPS_HEADER] = args.operator_proxy_groups_header
    if args.operator_proxy_groups:
        env[ENV_OPERATOR_GROUPS] = args.operator_proxy_groups
    if args.operator_proxy_secret_file:
        env[ENV_OPERATOR_PROXY_SECRET_FILE] = args.operator_proxy_secret_file
    elif args.operator_proxy_secret:
        env[ENV_OPERATOR_PROXY_SECRET] = args.operator_proxy_secret
    return env


def _run_serve(args: argparse.Namespace, env: Mapping[str, str]) -> int:
    merged_env = _serve_env_overrides(args, env)
    assert_no_upstream_provider_keys(merged_env)

    dim = _parse_embed_dim(merged_env.get(ENV_EMBED_DIM))
    embedder: Embedder | None = None
    if not args.no_embed:
        emb_cfg = EmbeddingConfig.from_env(merged_env)
        dim = emb_cfg.dimension or dim
        embedder = CpEgressEmbedder(emb_cfg)

    auth_cfg = authenticator_config_from_env(merged_env)
    authenticator = OrgContextAuthenticator(auth_cfg)
    if (
        auth_cfg.introspector is None
        and not auth_cfg.operator_tokens
        and not auth_cfg.trust_operator_proxy
    ):
        logger.warning(
            "no Sortie introspection or operator auth configured; "
            "MCP endpoints will fail closed with 401"
        )

    stop_event = threading.Event()

    def _on_signal(_signum: int, _frame: Any) -> None:
        stop_event.set()

    prev_int = signal.signal(signal.SIGINT, _on_signal)
    prev_term = signal.signal(signal.SIGTERM, _on_signal)

    index_sources: list[GitSourceConfig] = []
    if args.index_config:
        index_sources = load_sources_config(args.index_config)
    workdir = Path(
        args.workdir or merged_env.get(ENV_WORKDIR, str(DEFAULT_WORKDIR))
    )

    try:
        with _open_configured_store(args, merged_env, embed_dim=dim) as store:
            searcher = HybridSearcher(store, embedder=embedder)
            mcp_app = OrgContextMCPServer(
                store,
                searcher,
                authenticator=authenticator,
                config=MCPServerConfig(
                    route_path=args.route_path,
                    max_request_bytes=args.max_request_bytes,
                    max_response_bytes=args.max_response_bytes,
                ),
            )

            bg_thread: threading.Thread | None = None
            indexer: GitIndexer | None = None
            if index_sources:
                indexer = GitIndexer(
                    store,
                    embedder=embedder,
                    workdir=workdir,
                    env=merged_env,
                )
                if args.index_interval <= 0:
                    # One-shot serve mode (--index-interval=0): complete initial
                    # index before binding HTTP so callers searching immediately
                    # after /readyz see indexed documents.
                    try:
                        initial_report = indexer.index_all(index_sources)
                        logger.info(
                            "initial git index completed: %s",
                            json.dumps(initial_report.as_dict()["totals"]),
                        )
                    except IndexerError as exc:
                        logger.error(
                            "initial git index failed (continuing to serve): %s",
                            mcp_app.redactor.scrub_text(str(exc)),
                        )

            httpd = create_http_server(mcp_app, host=args.host, port=args.port)
            logger.info(
                "org-context MCP server listening on http://%s:%d%s (backend=%s)",
                args.host,
                args.port,
                mcp_app.route_path,
                store.backend_name,
            )
            if indexer is not None and args.index_interval > 0:
                def _loop() -> None:
                    # Periodic daemon mode: run the initial index asynchronously
                    # after :port binds so /healthz and /readyz stay responsive
                    # during cold-start or embedding-dimension full re-indexes.
                    first_pass = True
                    while first_pass or not stop_event.wait(args.index_interval):
                        label = "initial" if first_pass else "periodic"
                        first_pass = False
                        try:
                            rep = indexer.index_all(index_sources)
                            logger.info(
                                "%s git index completed: %s",
                                label,
                                json.dumps(rep.as_dict()["totals"]),
                            )
                        except Exception as exc:
                            logger.error(
                                "%s git index failed: %s",
                                label,
                                mcp_app.redactor.scrub_text(str(exc)),
                            )

                bg_thread = threading.Thread(target=_loop, daemon=True)
                bg_thread.start()
            watcher = threading.Thread(
                target=_shutdown_on_stop,
                args=(httpd, stop_event),
                daemon=True,
            )
            watcher.start()
            try:
                httpd.serve_forever()
            finally:
                stop_event.set()
                httpd.server_close()
                if bg_thread is not None:
                    bg_thread.join(timeout=2.0)
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)
        if auth_cfg.introspector is not None:
            auth_cfg.introspector.close()
        if isinstance(embedder, CpEgressEmbedder):
            embedder.close()
    return 0


def _shutdown_on_stop(httpd: Any, stop_event: threading.Event) -> None:
    stop_event.wait()
    httpd.shutdown()


def build_parser(env: Mapping[str, str] | None = None) -> argparse.ArgumentParser:
    """Build the ``org-context`` CLI argument parser."""
    env_map = os.environ if env is None else env
    parser = argparse.ArgumentParser(prog="org-context")
    parser.add_argument(
        "--log-level",
        default=env_map.get("ORG_CONTEXT_LOG_LEVEL", "INFO"),
        help="Logging verbosity (DEBUG, INFO, WARNING, ERROR)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # migrate
    mig = sub.add_parser("migrate", help="Apply org-context database schema migrations")
    mig.add_argument("--database-url", default="")
    mig.add_argument("--sqlite-path", default="")
    mig.add_argument("--embed-dim", type=int, default=None)
    mig.add_argument("--json", action="store_true")

    # index
    idx = sub.add_parser("index", help="Synchronize and incrementally index Git repositories")
    idx.add_argument(
        "--config",
        default=env_map.get(ENV_SOURCES_CONFIG, ""),
        help=f"JSON sources config path (defaults to {ENV_SOURCES_CONFIG})",
    )
    idx.add_argument(
        "--webdav-config",
        default=env_map.get(ENV_WEBDAV_SPACES_CONFIG, ""),
        help=f"JSON WebDAV/OpenCloud spaces config path (defaults to {ENV_WEBDAV_SPACES_CONFIG})",
    )
    idx.add_argument(
        "--source",
        action="append",
        default=[],
        metavar="ID=URL",
        help="Inline Git source specification (repeatable)",
    )
    idx.add_argument("--branch", default="", help="Default branch for --source")
    idx.add_argument("--acl-scope", default=SCOPE_PUBLIC, help="Default ACL scope for --source")
    idx.add_argument(
        "--namespace",
        default=DEFAULT_NAMESPACE,
        help="Default namespace for --source",
    )
    idx.add_argument("--source-type", default="git", help="Default source_type for --source")
    idx.add_argument(
        "--workdir",
        default=env_map.get(ENV_WORKDIR, str(DEFAULT_WORKDIR)),
        help=f"Git checkout cache directory (defaults to {ENV_WORKDIR} or {DEFAULT_WORKDIR})",
    )
    idx.add_argument("--database-url", default="")
    idx.add_argument("--sqlite-path", default="")
    idx.add_argument("--egress-url", default="")
    idx.add_argument("--embed-model", default="")
    idx.add_argument("--embed-dim", type=int, default=None)
    idx.add_argument("--embed-batch-size", type=int, default=None)
    idx.add_argument("--embed-timeout", type=float, default=None)
    idx.add_argument("--egress-token", default="")
    idx.add_argument("--egress-token-file", default="")
    idx.add_argument(
        "--no-embed",
        action="store_true",
        help="Index full-text and metadata without calling cp-egress embeddings",
    )
    idx.add_argument("--watch", action="store_true", help="Poll and re-index periodically")
    idx.add_argument("--interval", type=float, default=300.0, help="Watch interval in seconds")
    idx.add_argument("--json", action="store_true")

    # serve
    srv = sub.add_parser("serve", help="Run the permission-scoped org-context MCP HTTP server")
    srv.add_argument("--host", default=env_map.get("ORG_CONTEXT_HOST", "127.0.0.1"))
    srv.add_argument("--port", type=int, default=int(env_map.get("ORG_CONTEXT_PORT", "8090")))
    srv.add_argument(
        "--route-path",
        default=env_map.get("ORG_CONTEXT_MCP_ROUTE", DEFAULT_ROUTE_PATH),
    )
    srv.add_argument("--database-url", default="")
    srv.add_argument("--sqlite-path", default="")
    srv.add_argument("--egress-url", default="")
    srv.add_argument("--embed-model", default="")
    srv.add_argument("--embed-dim", type=int, default=None)
    srv.add_argument("--embed-batch-size", type=int, default=None)
    srv.add_argument("--embed-timeout", type=float, default=None)
    srv.add_argument("--egress-token", default="")
    srv.add_argument("--egress-token-file", default="")
    srv.add_argument("--no-embed", action="store_true")
    srv.add_argument("--sortie-url", default="")
    srv.add_argument("--sortie-control-token", default="")
    srv.add_argument("--sortie-control-token-file", default="")
    srv.add_argument("--identity-header", default=DEFAULT_IDENTITY_HEADER)
    srv.add_argument("--allowed-flows", default=",".join(DEFAULT_ALLOWED_FLOWS))
    srv.add_argument("--operator-token", default="")
    srv.add_argument("--operator-token-file", default="")
    srv.add_argument("--trust-operator-proxy", action="store_true")
    srv.add_argument("--trust-user-proxy", action="store_true")
    srv.add_argument("--operator-proxy-user-header", default="")
    srv.add_argument("--operator-proxy-groups-header", default="")
    srv.add_argument("--operator-proxy-groups", default="")
    srv.add_argument("--operator-proxy-secret", default="")
    srv.add_argument("--operator-proxy-secret-file", default="")
    srv.add_argument("--max-request-bytes", type=int, default=DEFAULT_MAX_REQUEST_BYTES)
    srv.add_argument("--max-response-bytes", type=int, default=DEFAULT_MAX_RESPONSE_BYTES)
    srv.add_argument("--index-config", default="")
    srv.add_argument("--index-interval", type=float, default=300.0)
    srv.add_argument("--workdir", default=env_map.get(ENV_WORKDIR, str(DEFAULT_WORKDIR)))

    return parser


def main(argv: list[str] | None = None, *, env: Mapping[str, str] | None = None) -> int:
    """CLI entrypoint for ``org-context``."""
    env_map = os.environ if env is None else env
    parser = build_parser(env_map)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    try:
        if args.command == "migrate":
            return _run_migrate(args, env_map)
        if args.command == "index":
            return _run_index(args, env_map)
        if args.command == "serve":
            return _run_serve(args, env_map)
    except (IndexerConfigError, EmbeddingConfigError, ValueError) as exc:
        print(f"org-context: {exc}", file=sys.stderr)
        return 2
    except (IndexerError, OSError) as exc:
        print(f"org-context: {exc}", file=sys.stderr)
        return 1
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
