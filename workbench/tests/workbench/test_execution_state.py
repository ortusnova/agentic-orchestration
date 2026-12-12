"""Comprehensive tests for the CNPG Postgres execution & delivery store,
forge webhook/poll merge sync, backlog projection into ``attention_items``,
``/api/v1/{backlog/next,inbox,deliveries}``, and ``ao inbox``.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient
from planlib.forge import ForgeError

from tests.conftest import StoreBuilder, breakdown, deliverable
from tests.workbench.conftest import make_config, settle, sign_in
from tests.workbench.fake_sortie import FakeSortie
from tests.workbench.test_watch import validate_offline
from workbench.ao_cli import EXIT_OK, run_async
from workbench.app import create_app
from workbench.config import Config, ConfigError
from workbench.execution_store import (
    REQUIRED_TABLES,
    ExecutionStore,
    ExecutionStoreError,
    load_migrations,
    parse_database_url,
    split_sql_statements,
)
from workbench.forge_sync import (
    ForgeSyncService,
    IncrementalForgejo,
    IncrementalGitHub,
    sign_forgejo_webhook,
    sign_github_webhook,
)

WEBHOOK_SECRET = "forge-webhook-hmac-secret-test"
OPERATOR_TOKEN = "ao-v1-operator-token-test"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _extract_table_columns(sql: str) -> dict[str, list[str]]:
    """Parse ``CREATE TABLE IF NOT EXISTS <name> (...)`` blocks into ordered column lists."""
    tables: dict[str, list[str]] = {}
    for stmt in split_sql_statements(sql):
        m = re.match(r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z_][a-z0-9_]*)\s*\((.*)\)\s*$", stmt, re.I | re.S)
        if not m:
            continue
        name = m.group(1).lower()
        body = m.group(2)
        cols: list[str] = []
        depth = 0
        buf: list[str] = []
        parts: list[str] = []
        for ch in body:
            if ch == "(":
                depth += 1
                buf.append(ch)
            elif ch == ")":
                depth -= 1
                buf.append(ch)
            elif ch == "," and depth == 0:
                parts.append("".join(buf).strip())
                buf = []
            else:
                buf.append(ch)
        if buf:
            parts.append("".join(buf).strip())
        for part in parts:
            if not part:
                continue
            head = part.split()[0].upper()
            if head in ("PRIMARY", "UNIQUE", "CONSTRAINT", "CHECK", "FOREIGN"):
                continue
            cols.append(part.split()[0].lower())
        tables[name] = cols
    return tables


def _snapshot_tree(root: Path) -> dict[str, str]:
    """Hash every file under ``openspec/`` to prove zero Git YAML edits occur."""
    openspec = root / "openspec"
    out: dict[str, str] = {}
    for path in sorted(openspec.rglob("*")):
        if path.is_file():
            rel = str(path.relative_to(root))
            out[rel] = hashlib.sha256(path.read_bytes()).hexdigest()
    return out


def _seed_rich_store(store: StoreBuilder) -> None:
    """Build a store exercising every ``planlib next`` backlog category."""
    store.plan([
        ("alpha", []),
        ("beta", ["alpha"]),
        ("gamma-nb", []),
    ])
    store.change(
        "alpha",
        breakdown(
            deliverable("s1", covers=["alpha#Deliver s1"]),
            deliverable("s2", ["s1"], covers=["alpha#Deliver s2"]),
        ),
    )
    (store.root / "openspec" / "changes" / "alpha" / "tasks.md").write_text(
        "- [ ] 1.1 [operator] Rotate staging TLS certificate\n"
        "- [ ] 1.2 [metal] Provision NVMe scratch volume on worker-01\n",
        encoding="utf-8",
    )
    store.change(
        "beta",
        breakdown(
            deliverable("b1", covers=["beta#Deliver b1"]),
        ),
    )
    # Active change with zero stories and unchecked tasks -> needs_breakdown
    gamma_dir = store.root / "openspec" / "changes" / "gamma-nb"
    gamma_dir.mkdir(parents=True, exist_ok=True)
    (gamma_dir / "tasks.md").write_text(
        "- [ ] 1.1 Draft execution plan for gamma\n"
        "- [ ] 1.2 Break gamma into deliverables\n",
        encoding="utf-8",
    )
    # Active change not attached to any milestone -> unattached_changes (milestones=[])
    orphan_dir = store.root / "openspec" / "changes" / "orphan-change"
    orphan_dir.mkdir(parents=True, exist_ok=True)
    (orphan_dir / "proposal.md").write_text("# Orphan change\n", encoding="utf-8")

    # Explicit milestones.yaml attaching alpha, beta, gamma-nb (leaving orphan-change unattached)
    (store.root / "openspec" / "milestones.yaml").write_text(
        yaml.safe_dump({
            "schema_version": 1,
            "milestones": [
                {
                    "id": "m1",
                    "title": "Foundation",
                    "depends_on": [],
                    "includes": [{"change": "alpha"}, {"change": "gamma-nb"}],
                },
                {
                    "id": "m2",
                    "title": "Follow-on",
                    "depends_on": ["m1"],
                    "goal": True,
                    "includes": [{"change": "beta"}],
                },
            ],
        }),
        encoding="utf-8",
    )

    # goals.yaml with drift (missing linked change, done goal with active change, unlinked active change)
    (store.root / "goals.yaml").write_text(
        yaml.safe_dump({
            "goals": [
                {"id": "g-active", "status": "active", "linked_changes": ["alpha", "vanished-change"]},
                {"id": "g-done", "status": "done", "linked_changes": ["beta"]},
            ]
        }),
        encoding="utf-8",
    )


class _FakePsycopgCursor:
    """In-memory fake cursor capturing Postgres SQL statements and parameters."""

    def __init__(self, conn: "_FakePsycopgConnection"):
        self._conn = conn
        self._rows: list[dict[str, Any]] = []
        self.rowcount = 0

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self._conn.executed.append((sql.strip(), params))
        if self._conn.fail_on and self._conn.fail_on in sql:
            raise RuntimeError(f"simulated postgres error on {self._conn.fail_on}")
        low = " ".join(sql.strip().lower().split())
        if low.startswith("select version from schema_migrations"):
            self._rows = [{"version": v} for v in sorted(self._conn.applied_versions)]
        elif low.startswith("select version, name, applied_at from schema_migrations"):
            self._rows = [
                {"version": v, "name": n, "applied_at": ts}
                for v, (n, ts) in sorted(self._conn.applied_versions.items())
            ]
        elif low.startswith("insert into schema_migrations"):
            self._conn.applied_versions[int(params[0])] = (str(params[1]), float(params[2]))
            self.rowcount = 1
        elif low.startswith("select * from workstreams where id = %s"):
            row = self._conn.workstreams.get(str(params[0]))
            self._rows = [row] if row is not None else []
        elif low.startswith("insert into workstreams"):
            self._conn.workstreams[str(params[0])] = {
                "id": params[0],
                "project": params[1],
                "plan_key": params[2],
                "kind": params[3],
                "status": params[4],
                "repository": params[5],
                "branch": params[6],
                "pr_ref": params[7],
                "worker_host": params[8],
                "session_id": params[9],
                # Simulate psycopg dict_row decoding JSONB directly to dict
                "metadata_json": json.loads(params[10]),
                "created_at": params[11],
                "updated_at": params[12],
                "completed_at": params[13],
            }
            self.rowcount = 1
        else:
            self._rows = []
            self.rowcount = 0

    def fetchone(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def close(self) -> None:
        pass


class _FakePsycopgConnection:
    def __init__(self, dsn: str, *, fail_on: str = ""):
        self.dsn = dsn
        self.fail_on = fail_on
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.applied_versions: dict[int, tuple[str, float]] = {}
        self.workstreams: dict[str, dict[str, Any]] = {}
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _FakePsycopgCursor:
        return _FakePsycopgCursor(self)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. Config & Migrations (SQLite fallback + Postgres SQL validation)
# ---------------------------------------------------------------------------


def test_config_parses_database_url_and_forge_settings(tmp_path):
    base = {"WORKBENCH_SORTIE_URL": "http://sortie.test", "WORKBENCH_SECRET_KEY": "k", "WORKBENCH_AUTH_MODE": "proxy"}
    dsn_file = tmp_path / "db.dsn"
    dsn_file.write_text("postgresql://workbench:secret@cnpg-rw:5432/workbench?sslmode=require\n", encoding="utf-8")
    dsn_file.chmod(0o600)

    cfg = Config.from_env({
        **base,
        "WORKBENCH_DATABASE_URL_FILE": str(dsn_file),
        "WORKBENCH_FORGE_WEBHOOK_SECRET": WEBHOOK_SECRET,
        "WORKBENCH_FORGE_KIND": "forgejo",
        "WORKBENCH_FORGE_URL": "https://git.example.test",
        "WORKBENCH_FORGE_TOKEN": "fj-tok",
        "WORKBENCH_FORGE_POLL_SECONDS": "30",
    })
    assert cfg.database_url.startswith("postgresql://workbench:")
    assert cfg.forge_webhook_secret == WEBHOOK_SECRET
    assert cfg.forge_kind == "forgejo"
    assert cfg.forge_url == "https://git.example.test"
    assert cfg.forge_token == "fj-tok"
    assert cfg.forge_poll_seconds == 30.0

    with pytest.raises(ConfigError, match="WORKBENCH_DATABASE_URL"):
        Config.from_env({**base, "WORKBENCH_DATABASE_URL": "mysql://bad/db"})
    with pytest.raises(ConfigError, match="WORKBENCH_FORGE_KIND"):
        Config.from_env({**base, "WORKBENCH_FORGE_KIND": "bitbucket"})
    with pytest.raises(ConfigError, match="WORKBENCH_FORGE_POLL_SECONDS"):
        Config.from_env({**base, "WORKBENCH_FORGE_POLL_SECONDS": "-5"})


def test_postgres_and_sqlite_sql_migrations_are_valid_and_aligned():
    pg_migs = load_migrations("postgres")
    sq_migs = load_migrations("sqlite")
    assert pg_migs and sq_migs
    assert [(m.version, m.name) for m in pg_migs] == [(m.version, m.name) for m in sq_migs]

    pg_all = "\n".join(m.sql for m in pg_migs)
    sq_all = "\n".join(m.sql for m in sq_migs)

    # Postgres SQL must never contain SQLite-only keywords
    for forbidden in ("AUTOINCREMENT", "PRAGMA", " GLOB "):
        assert forbidden not in pg_all.upper(), f"Postgres migration must not contain {forbidden}"

    # Balanced parentheses and valid top-level statements in Postgres SQL
    for mig in pg_migs:
        stmts = split_sql_statements(mig.sql)
        assert stmts
        for stmt in stmts:
            assert stmt.count("(") == stmt.count(")"), f"unbalanced parens in: {stmt[:80]}"
            assert re.match(r"^(CREATE\s+TABLE|CREATE\s+INDEX|ALTER\s+TABLE)\b", stmt, re.I), stmt[:80]

    pg_tables = _extract_table_columns(pg_all)
    sq_tables = _extract_table_columns(sq_all)

    # All required tables exist with exact column parity between Postgres and SQLite
    for req in REQUIRED_TABLES:
        assert req in pg_tables, f"missing required table {req} in postgres migration"
        assert req in sq_tables, f"missing required table {req} in sqlite migration"
    assert pg_tables == sq_tables

    # Critical constraints present in Postgres DDL
    assert "UNIQUE (plan_key, repository, pr_number)" in pg_all
    assert "PRIMARY KEY (forge_kind, repository)" in pg_all
    assert "attention_signed_git_readonly" in pg_all
    assert "JSONB" in pg_all and "BIGSERIAL" in pg_all


def test_sqlite_migrations_persistence_workstreams_and_signed_git_check_constraint(tmp_path):
    db_path = tmp_path / "exec.db"
    now = [1000.0]

    with ExecutionStore(f"sqlite:///{db_path}", clock=lambda: now[0]) as store:
        assert store.dialect == "sqlite"
        applied = store.ensure_migrated()
        assert [m["version"] for m in applied] == [1, 2]

        # Re-opening is idempotent and preserves all tables
        ws = store.upsert_workstream(
            workstream_id="ws-1",
            project="store",
            plan_key="alpha/s1",
            kind="engineering",
            status="running",
            repository="org/repo",
            branch="sortie/alpha--s1",
            worker_host="worker-01",
            metadata={"attempt": 1},
        )
        assert ws["status"] == "running" and ws["completed_at"] is None
        now[0] += 30.0
        ws_done = store.upsert_workstream(workstream_id="ws-1", status="completed", pr_ref="org/repo#12")
        assert ws_done["status"] == "completed" and ws_done["completed_at"] == 1030.0
        assert ws_done["pr_ref"] == "org/repo#12" and ws_done["metadata"] == {"attempt": 1}

        # Signed-git attention item cannot be forged to approved/rejected even via raw SQL
        store.create_attention_item(
            item_id="batch-1",
            kind="draft_approval_batch",
            category="backlog",
            title="Approve alpha/s1",
            decision_mode="signed_git",
            decision_command="planlib decide approve alpha/s1 --by <you>",
        )
        with pytest.raises(ExecutionStoreError) as exc_info:
            store.resolve_gate("batch-1", "approve", actor_key="op", actor_name="Operator")
        assert exc_info.value.status == 409 and exc_info.value.code == "signed_decisions"
        assert "planlib decide approve alpha/s1" in exc_info.value.extra["command"]
        assert exc_info.value.extra["handoff"] == "approve-stories"

        with pytest.raises(sqlite3.IntegrityError):
            store._open().execute("UPDATE attention_items SET status = 'approved' WHERE id = 'batch-1'")

    # Re-open from disk: migrations stay applied and workstream persists
    with ExecutionStore(f"sqlite:///{db_path}", clock=lambda: now[0]) as reopened:
        assert [m["version"] for m in reopened.ensure_migrated()] == [1, 2]
        assert reopened.get_workstream("ws-1")["status"] == "completed"
        assert len(reopened.list_workstreams(project="store", status="completed")) == 1


def test_postgres_dsn_backend_runs_migrations_converts_placeholders_and_rolls_back():
    dsn = "postgresql://wb:pass@cnpg-rw.prod.svc:5432/workbench"
    assert parse_database_url(dsn) == ("postgres", dsn)

    fake_conn = _FakePsycopgConnection(dsn)
    with ExecutionStore(dsn, clock=lambda: 2000.0, pg_connect=lambda url: fake_conn) as store:
        assert store.dialect == "postgres"
        migs = store.ensure_migrated()
        assert [m["version"] for m in migs] == [1, 2]
        assert fake_conn.commits >= 2
        # Verify Postgres migration DDL ran (BIGSERIAL / JSONB)
        assert any("BIGSERIAL" in sql and "deliveries" in sql for sql, _ in fake_conn.executed)

        ws = store.upsert_workstream(
            workstream_id="ws-pg-1",
            project="core",
            plan_key="alpha/s1",
            status="running",
            metadata={"backend": "cnpg"},
        )
        assert ws["id"] == "ws-pg-1" and ws["metadata"] == {"backend": "cnpg"}
        # Placeholders were converted from ? to %s
        assert any("WHERE id = %s" in sql for sql, _ in fake_conn.executed)
        assert not any("?" in sql for sql, _ in fake_conn.executed)
    assert fake_conn.closed

    # Migration error triggers rollback cleanly
    failing_conn = _FakePsycopgConnection(dsn, fail_on="forge_sync_state")
    store_fail = ExecutionStore(dsn, clock=lambda: 2000.0, pg_connect=lambda url: failing_conn)
    with pytest.raises(RuntimeError, match="forge_sync_state"):
        store_fail.ensure_migrated()
    assert failing_conn.rollbacks == 1
    store_fail.close()


# ---------------------------------------------------------------------------
# 2. Webhook HMAC Verification, Idempotency & Branch/Trailer Attribution
# ---------------------------------------------------------------------------


def test_webhook_hmac_verification_and_idempotent_replay_github_and_forgejo(store):
    _seed_rich_store(store)
    before_tree = _snapshot_tree(store.root)

    cfg = make_config(
        store.root,
        operator_token=OPERATOR_TOKEN,
        forge_webhook_secret=WEBHOOK_SECRET,
    )
    app = create_app(cfg, validate=validate_offline, sortie=FakeSortie().client())

    with TestClient(app) as client:
        sign_in(client)
        settle(client)
        auth_headers = {"Authorization": f"Bearer {OPERATOR_TOKEN}"}

        # Before merge: alpha/s1 is in ready (unblocked draft), alpha/s2 is blocked by alpha/s1
        bn_before = client.get("/api/v1/backlog/next", headers=auth_headers).json()
        assert [s["plan_key"] for s in bn_before["ready"]] == ["alpha/s1"]

        # Missing signature -> 401
        payload = {
            "action": "closed",
            "repository": {"full_name": "ortusnova/agentic-orchestration"},
            "pull_request": {
                "number": 301,
                "title": "Implement alpha s1",
                "html_url": "https://github.com/ortusnova/agentic-orchestration/pull/301",
                "merged": True,
                "merged_at": "2026-12-10T12:00:00Z",
                "updated_at": "2026-12-10T12:00:00Z",
                "head": {"ref": "sortie/alpha--s1"},
                "merge_commit_sha": "aaa111",
                "body": "Automated branch PR",
            },
        }
        raw = json.dumps(payload).encode("utf-8")
        assert client.post("/api/v1/webhooks/forge", content=raw).status_code == 401

        # Wrong HMAC -> 401
        assert client.post(
            "/api/v1/webhooks/forge",
            content=raw,
            headers={"X-Hub-Signature-256": "sha256=" + "0" * 64, "X-GitHub-Event": "pull_request"},
        ).status_code == 401

        # Missing sha256= prefix on X-Hub-Signature-256 -> 401
        raw_hex = sign_forgejo_webhook(WEBHOOK_SECRET, raw)
        assert client.post(
            "/api/v1/webhooks/forge",
            content=raw,
            headers={"X-Hub-Signature-256": raw_hex, "X-GitHub-Event": "pull_request"},
        ).status_code == 401

        # Valid GitHub webhook with branch attribution (`sortie/alpha--s1`) -> 202
        gh_headers = {
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": "gh-delivery-001",
            "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, raw),
        }
        r1 = client.post("/api/v1/webhooks/forge", content=raw, headers=gh_headers)
        assert r1.status_code == 202, r1.text
        body1 = r1.json()
        assert body1["status"] == "recorded" and body1["created_count"] == 1 and body1["replayed"] is False
        assert body1["recorded"][0]["plan_key"] == "alpha/s1"
        assert body1["recorded"][0]["attribution"] == "branch"
        assert body1["recorded"][0]["source"] == "webhook"

        # Exact replay of the same X-GitHub-Delivery -> 200 duplicate, no duplicate row
        r1_dup = client.post("/api/v1/webhooks/forge", content=raw, headers=gh_headers)
        assert r1_dup.status_code == 200
        assert r1_dup.json()["status"] == "duplicate" and r1_dup.json()["replayed"] is True

        # Replay with a NEW delivery ID for the same PR -> idempotent on deliveries UNIQUE constraint
        r1_redeliv = client.post(
            "/api/v1/webhooks/forge",
            content=raw,
            headers={**gh_headers, "X-GitHub-Delivery": "gh-delivery-001-retry"},
        )
        assert r1_redeliv.status_code == 200
        assert r1_redeliv.json()["created_count"] == 0

        # Live backlog immediately unblocked alpha/s2 WITHOUT modifying any Git YAML files!
        bn_after_s1 = client.get("/api/v1/backlog/next", headers=auth_headers).json()
        assert [s["plan_key"] for s in bn_after_s1["ready"]] == ["alpha/s2"]
        assert "alpha/s1" in bn_after_s1["deliveries_recorded"]
        assert _snapshot_tree(store.root) == before_tree

        # Valid Forgejo webhook with `Story:` trailer attribution (and inline merge commit message)
        fj_payload = {
            "action": "closed",
            "repository": {"full_name": "ortusnova/infra"},
            "pull_request": {
                "number": 44,
                "title": "Finish alpha s2 via trailer",
                "html_url": "https://git.example.test/ortusnova/infra/pulls/44",
                "merged": True,
                "merged_at": "2026-12-10T13:00:00Z",
                "updated_at": "2026-12-10T13:00:00Z",
                "head": {"ref": "feat/manual-fix"},
                "merge_commit_sha": "bbb222",
                "body": "Manual PR\n\nStory: alpha/s2\n",
            },
        }
        fj_raw = json.dumps(fj_payload).encode("utf-8")
        fj_headers = {
            "X-Forgejo-Event": "pull_request",
            "X-Forgejo-Delivery": "fj-delivery-044",
            "X-Forgejo-Signature": sign_forgejo_webhook(WEBHOOK_SECRET, fj_raw),
        }
        r2 = client.post("/api/v1/webhooks/forgejo", content=fj_raw, headers=fj_headers)
        assert r2.status_code == 202, r2.text
        body2 = r2.json()
        assert body2["forge"] == "forgejo" and body2["created_count"] == 1
        assert body2["recorded"][0]["plan_key"] == "alpha/s2"
        assert body2["recorded"][0]["attribution"] == "trailer"

        # Non-merged PR event is ignored cleanly
        open_payload = {
            "action": "opened",
            "repository": {"full_name": "ortusnova/infra"},
            "pull_request": {"number": 45, "merged": False, "head": {"ref": "sortie/beta--b1"}},
        }
        open_raw = json.dumps(open_payload).encode("utf-8")
        r_open = client.post(
            "/api/v1/webhooks/forgejo",
            content=open_raw,
            headers={
                "X-Forgejo-Event": "pull_request",
                "X-Forgejo-Delivery": "fj-delivery-045",
                "X-Forgejo-Signature": sign_forgejo_webhook(WEBHOOK_SECRET, open_raw),
            },
        )
        assert r_open.status_code == 200 and r_open.json()["status"] == "ignored"

        # Now alpha is completely delivered, so beta/b1 is unblocked in live backlog!
        # Still ZERO edits to openspec/ YAML files.
        bn_after_s2 = client.get("/api/v1/backlog/next", headers=auth_headers).json()
        assert [s["plan_key"] for s in bn_after_s2["ready"]] == ["beta/b1"]
        assert _snapshot_tree(store.root) == before_tree

        # /api/v1/deliveries surfaces both deliveries and forge_sync_state entries
        deliv_resp = client.get("/api/v1/deliveries", headers=auth_headers)
        assert deliv_resp.status_code == 200
        deliv_data = deliv_resp.json()
        assert deliv_data["total"] == 2
        assert {d["plan_key"] for d in deliv_data["deliveries"]} == {"alpha/s1", "alpha/s2"}
        assert {(s["forge_kind"], s["repository"]) for s in deliv_data["sync_state"]} == {
            ("github", "ortusnova/agentic-orchestration"),
            ("forgejo", "ortusnova/infra"),
        }

        # Filter /api/v1/deliveries by plan_key and repository
        only_s2 = client.get("/api/v1/deliveries", params={"plan_key": "alpha/s2"}, headers=auth_headers).json()
        assert only_s2["total"] == 1 and only_s2["deliveries"][0]["attribution"] == "trailer"


# ---------------------------------------------------------------------------
# 3. Incremental Cursor-Backed Poll Sync & Recovery (GitHub & Forgejo)
# ---------------------------------------------------------------------------


def test_incremental_poll_sync_recovers_missed_merges_and_persists_cursor(tmp_path):
    now = [5000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'exec.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb")

    # Simulate GitHub REST API with 2 pages; page 2 has an older PR that cursor stops before fetching.
    gh_calls: list[tuple[str, dict[str, str]]] = []
    commit_fail = {"fail_sha": "sha-fail-once"}

    gh_pulls_page1 = [
        {
            "number": 20,
            "title": "Story trailer in merge commit",
            "html_url": "https://github.com/org/app/pull/20",
            "merged_at": "2026-12-10T11:00:00Z",
            "updated_at": "2026-12-10T11:00:00Z",
            "head": {"ref": "feat/trailer-commit"},
            "merge_commit_sha": "sha-fail-once",
            "body": "No trailer in body",
        },
        {
            "number": 19,
            "title": "Branch delivery",
            "html_url": "https://github.com/org/app/pull/19",
            "merged_at": "2026-12-10T10:00:00Z",
            "updated_at": "2026-12-10T10:00:00Z",
            "head": {"ref": "sortie/alpha--s1"},
            "merge_commit_sha": "sha-19",
            "body": "",
        },
    ]

    def gh_handler(request: httpx.Request) -> httpx.Response:
        gh_calls.append((request.url.path, dict(request.url.params)))
        if request.url.path == "/repos/org/app/pulls":
            page = int(request.url.params.get("page", "1"))
            if page == 1:
                return httpx.Response(
                    200,
                    json=gh_pulls_page1,
                    headers={"Link": '<https://api.github.com/repos/org/app/pulls?page=2>; rel="next"'},
                )
            return httpx.Response(200, json=[])
        if request.url.path == "/repos/org/app/commits/sha-19":
            return httpx.Response(200, json={"commit": {"message": "Merge pull request #19"}})
        if request.url.path == "/repos/org/app/commits/sha-fail-once":
            if commit_fail["fail_sha"]:
                commit_fail["fail_sha"] = ""
                return httpx.Response(503, json={"message": "temporary outage"})
            return httpx.Response(200, json={"commit": {"message": "Merge #20\n\nStory: alpha/s2\nStory: beta/b1"}})
        return httpx.Response(404)

    gh_client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(gh_handler))
    refreshed: list[set[str]] = []
    svc = ForgeSyncService(
        exec_store,
        config=cfg,
        forge=gh_client,
        on_deliveries_changed=lambda keys: refreshed.append(set(keys)),
        clock=lambda: now[0],
    )

    # First poll: PR #19 succeeds, PR #20 fails commit lookup with 503.
    # Cursor advances to PR #19 (NOT past PR #20!) and records last_error.
    with pytest.raises(ForgeError, match="503"):
        svc.poll_repository("org/app")

    state1 = exec_store.get_sync_state("github", "org/app")
    assert state1 is not None
    assert state1["cursor_updated_at"] == "2026-12-10T10:00:00Z"
    assert state1["last_pr_number"] == 19
    assert "503" in state1["last_error"]
    assert exec_store.delivered_plan_keys() == {"alpha/s1"}
    assert refreshed == [{"alpha/s1"}]

    # Second poll recovers PR #20, extracts BOTH Story: trailers from merge commit, clears last_error.
    now[0] += 60.0
    res2 = svc.poll_repository("org/app")
    assert res2["created_count"] == 2
    assert exec_store.delivered_plan_keys() == {"alpha/s1", "alpha/s2", "beta/b1"}
    state2 = exec_store.get_sync_state("github", "org/app")
    assert state2["cursor_updated_at"] == "2026-12-10T11:00:00Z"
    assert state2["last_pr_number"] == 20
    assert state2["last_error"] == ""
    assert state2["synced_count"] == 3

    # Third poll sees cursor already at 2026-12-10T11:00:00Z and stops before page 2 (0 new deliveries).
    gh_calls.clear()
    now[0] += 60.0
    res3 = svc.poll_repository("org/app")
    assert res3["created_count"] == 0 and res3["checked_pulls"] == 0
    # Stopped before fetching page 2 because PR #19 had updated_at < cursor_updated_at!
    assert all(params.get("page") != "2" for _, params in gh_calls)

    # Now verify Forgejo incremental poll as well
    fj_pulls = [
        {
            "number": 7,
            "title": "Forgejo merged PR",
            "html_url": "https://git.example.test/org/fj/pulls/7",
            "merged": True,
            "merged_at": "2026-12-10T15:00:00Z",
            "updated_at": "2026-12-10T15:00:00Z",
            "head": {"ref": "sortie/ops--fix-dns"},
            "merge_commit_sha": "fj-sha-7",
            "body": "Story: ops/fix-dns",
        }
    ]

    def fj_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v1/repos/org/fj/pulls":
            return httpx.Response(200, json=fj_pulls)
        if request.url.path == "/api/v1/repos/org/fj/git/commits/fj-sha-7":
            return httpx.Response(200, json={"commit": {"message": "Merge #7"}})
        return httpx.Response(404)

    fj_client = IncrementalForgejo(api_url="https://git.example.test", token="fj-tok", transport=httpx.MockTransport(fj_handler))
    res_fj = svc.poll_repository("org/fj", forge=fj_client, forge_kind="forgejo")
    assert res_fj["forge"] == "forgejo" and res_fj["created_count"] == 1
    assert "ops/fix-dns" in exec_store.delivered_plan_keys()
    assert exec_store.get_sync_state("forgejo", "org/fj")["last_pr_number"] == 7
    exec_store.close()


# ---------------------------------------------------------------------------
# 4. Backlog Projection into attention_items, /api/v1/* APIs & ao inbox CLI
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_v1_backlog_inbox_deliveries_and_ao_inbox_unified_ranking(store):
    _seed_rich_store(store)
    before_tree = _snapshot_tree(store.root)
    now = [10000.0]

    cfg = make_config(
        store.root,
        operator_token=OPERATOR_TOKEN,
        forge_webhook_secret=WEBHOOK_SECRET,
    )
    app = create_app(cfg, validate=validate_offline, sortie=FakeSortie().client(), clock=lambda: now[0])

    with TestClient(app) as client:
        # Unauthenticated requests to all v1 operator endpoints MUST return 401
        for path in ("/api/v1/backlog/next", "/api/v1/inbox", "/api/v1/deliveries", "/api/v1/workstreams"):
            assert client.get(path).status_code == 401
        assert client.post("/api/v1/forge/sync").status_code == 401

        auth = {"Authorization": f"Bearer {OPERATOR_TOKEN}"}

        # Seed runtime attention items (Hatchet HITL gate, ops-triage Incident Brief, release-steward promotion)
        for offset, payload in enumerate([
            {
                "id": "inc-p1",
                "kind": "incident_brief",
                "source": "ops-triage",
                "severity": "critical",
                "title": "CNPG primary failover stalled",
                "gate_id": "gate-inc-p1",
                "workstream_id": "ws-ops-1",
            },
            {
                "id": "hitl-1",
                "kind": "hitl_gate",
                "source": "hatchet",
                "severity": "high",
                "title": "Approve destructive migration step",
                "gate_id": "gate-hitl-1",
                "workstream_id": "ws-mig-1",
            },
            {
                "id": "promo-1",
                "kind": "release_promotion",
                "source": "release-steward",
                "severity": "high",
                "title": "Promote workbench v1.2.0 to prod",
                "environment": "prod",
                "gate_id": "gate-promo-1",
            },
        ]):
            now[0] = 10000.0 + offset
            r = client.post("/api/v1/inbox", headers=auth, json=payload)
            assert r.status_code == 201, r.text

        # GET /api/v1/backlog/next exposes every planlib next category
        bn_resp = client.get("/api/v1/backlog/next", headers=auth)
        assert bn_resp.status_code == 200
        bn = bn_resp.json()
        assert [s["plan_key"] for s in bn["ready"]] == ["alpha/s1"]
        assert [nb["change"] for nb in bn["needs_breakdown"]] == ["gamma-nb"]
        assert [t["id"] for t in bn["operator_tasks"]] == ["alpha#1.1"]
        assert [t["id"] for t in bn["metal_tasks"]] == ["alpha#1.2"]
        assert [u["change"] for u in bn["unattached_changes"]] == ["orphan-change"]
        assert bn["goals_drift"]["present"] is True and bn["goals_drift"]["has_drift"] is True

        # GET /api/v1/inbox surfaces unified ranked runtime + backlog attention items
        inbox_resp = client.get("/api/v1/inbox", headers=auth)
        assert inbox_resp.status_code == 200
        inbox = inbox_resp.json()
        items = inbox["items"]
        kinds = [i["kind"] for i in items]

        # Deterministic ranking order:
        # 1. critical incident_brief
        # 2. high hitl_gate
        # 3. high release_promotion
        # 4. high goals_drift
        # 5. high draft_approval_batch (alpha/s1 in next milestone m1)
        # 6. high needs_breakdown (gamma-nb in m1)
        # 7. high operator_task (alpha#1.1 in m1)
        # 8. high metal_task (alpha#1.2 in m1)
        # 9. low unattached_change (orphan-change)
        assert kinds == [
            "incident_brief",
            "hitl_gate",
            "release_promotion",
            "goals_drift",
            "draft_approval_batch",
            "needs_breakdown",
            "operator_task",
            "metal_task",
            "unattached_change",
        ]
        assert inbox["counts"]["by_category"] == {"runtime": 3, "backlog": 6}

        # Verify signed_git read-only handoff on draft_approval_batch
        draft_batch = next(i for i in items if i["kind"] == "draft_approval_batch")
        assert draft_batch["decision_mode"] == "signed_git"
        assert "planlib decide approve alpha/s1 --by <you>" == draft_batch["decision_command"]
        assert "approve-stories" in draft_batch["metadata"]["handoff_tools"]

        # Attempting to approve draft_approval_batch via gate API returns 409 signed_decisions handoff
        r_refuse = client.post(
            f"/api/ao/gates/{draft_batch['gate_id']}/decision",
            headers=auth,
            json={"decision": "approve"},
        )
        assert r_refuse.status_code == 409
        err_detail = r_refuse.json()["error"]
        assert err_detail["code"] == "signed_decisions"
        assert err_detail["command"] == "planlib decide approve alpha/s1 --by <you>"
        assert err_detail["handoff"] == "approve-stories"
        # Status in store remains pending (never forged)
        assert app.state.execution_store.get_attention_item(draft_batch["id"])["status"] == "pending"

        # Drive `ao inbox` and `ao inbox --json` via ASGI transport
        asgi_transport = httpx.ASGITransport(app=app)
        cli_env = {"AO_CONTROL_PLANE_URL": "http://testserver", "AO_API_TOKEN": OPERATOR_TOKEN}

        out, err = io.StringIO(), io.StringIO()
        rc = await run_async(["inbox", "--json"], env=cli_env, transport=asgi_transport, stdout=out, stderr=err)
        assert rc == EXIT_OK and err.getvalue() == ""
        cli_data = json.loads(out.getvalue())
        assert [i["kind"] for i in cli_data["items"]] == kinds

        out_tbl, err_tbl = io.StringIO(), io.StringIO()
        rc = await run_async(["inbox"], env=cli_env, transport=asgi_transport, stdout=out_tbl, stderr=err_tbl)
        assert rc == EXIT_OK and err_tbl.getvalue() == ""
        table_text = out_tbl.getvalue()
        assert "planlib decide approve alpha/s1 --by <you>" in table_text
        assert "CNPG primary failover stalled" in table_text
        assert "gamma-nb" in table_text
        assert "[operator] alpha#1.1" in table_text
        assert "[metal] alpha#1.2" in table_text
        assert "Goals drift" in table_text

        # `ao approve <draft-batch-gate-id> --json` hands off cleanly without mutating DB
        out_ho, err_ho = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["approve", draft_batch["gate_id"], "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out_ho,
            stderr=err_ho,
        )
        assert rc == EXIT_OK and err_ho.getvalue() == ""
        ho = json.loads(out_ho.getvalue())
        assert ho["status"] == "handoff_required"
        assert ho["command"] == "planlib decide approve alpha/s1 --by <you>"

        # `ao inbox --kind needs_breakdown --json` filters projected backlog items
        out_nb, _ = io.StringIO(), io.StringIO()
        rc = await run_async(
            ["inbox", "--kind", "needs_breakdown", "--json"],
            env=cli_env,
            transport=asgi_transport,
            stdout=out_nb,
            stderr=io.StringIO(),
        )
        assert rc == EXIT_OK
        assert [i["id"] for i in json.loads(out_nb.getvalue())["items"]] == ["backlog:store:needs-breakdown:gamma-nb"]

        # When a merged PR webhook delivers alpha/s1, attention_items reconciles automatically:
        # draft_approval_batch for alpha now points to alpha/s2 (no manual YAML edits!)
        merge_raw = json.dumps({
            "action": "closed",
            "repository": {"full_name": "ortusnova/agentic-orchestration"},
            "pull_request": {
                "number": 500,
                "title": "Deliver alpha/s1",
                "merged": True,
                "merged_at": "2026-12-10T16:00:00Z",
                "updated_at": "2026-12-10T16:00:00Z",
                "head": {"ref": "sortie/alpha--s1"},
                "merge_commit_sha": "deadbeef",
            },
        }).encode("utf-8")
        r_wh = client.post(
            "/api/v1/webhooks/forge",
            content=merge_raw,
            headers={
                "X-GitHub-Event": "pull_request",
                "X-GitHub-Delivery": "gh-500",
                "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, merge_raw),
            },
        )
        assert r_wh.status_code == 202
        inbox_after = client.get("/api/v1/inbox", headers=auth).json()
        draft_after = next(i for i in inbox_after["items"] if i["kind"] == "draft_approval_batch")
        assert draft_after["decision_command"] == "planlib decide approve alpha/s2 --by <you>"
        assert _snapshot_tree(store.root) == before_tree


@pytest.mark.anyio
async def test_ao_inbox_falls_back_to_legacy_ao_endpoint_on_404():
    seen_paths: list[str] = []

    def legacy_handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path == "/api/v1/inbox":
            return httpx.Response(404, json={"error": {"code": "not_found", "message": "not found"}})
        if request.url.path == "/api/ao/inbox":
            return httpx.Response(200, json={"items": [{"id": "leg-1", "kind": "hitl_gate", "severity": "high", "title": "Legacy gate", "status": "pending"}], "counts": {"total": 1}})
        return httpx.Response(404)

    out, err = io.StringIO(), io.StringIO()
    rc = await run_async(
        ["inbox", "--json"],
        env={"AO_CONTROL_PLANE_URL": "https://cp.legacy.test", "AO_API_TOKEN": OPERATOR_TOKEN},
        transport=httpx.MockTransport(legacy_handler),
        stdout=out,
        stderr=err,
    )
    assert rc == EXIT_OK and err.getvalue() == ""
    assert seen_paths == ["/api/v1/inbox", "/api/ao/inbox"]
    assert [i["id"] for i in json.loads(out.getvalue())["items"]] == ["leg-1"]


def test_v1_forge_sync_endpoint_role_checks_and_webhook_edge_cases(store):
    _seed_rich_store(store)
    before_tree = _snapshot_tree(store.root)

    class _FakeForge:
        def pulls(self, repo: str) -> list[dict[str, Any]]:
            return [
                {
                    "number": 77,
                    "title": "Poll recovery PR",
                    "html_url": f"https://github.com/{repo}/pull/77",
                    "merged": True,
                    "merged_at": "2026-12-10T18:00:00Z",
                    "updated_at": "2026-12-10T18:00:00Z",
                    "head": {"ref": "sortie/alpha--s1"},
                    "merge_commit_sha": "c0ffee77",
                    "body": "",
                }
            ]

    cfg = make_config(
        store.root,
        auth_mode="proxy",
        proxy_auth_user_header="X-authentik-username",
        proxy_auth_approver_group="approvers",
        forge_webhook_secret=WEBHOOK_SECRET,
        plan_repositories={"main": "ortusnova/agentic-orchestration"},
        forge_poll_seconds=0.0,  # disable background timer so test controls poll explicitly
    )
    app = create_app(cfg, validate=validate_offline, sortie=FakeSortie().client(), forge=_FakeForge())

    with TestClient(app) as client:
        planner_hdrs = {"X-authentik-username": "alice", "X-authentik-groups": "planners"}
        approver_hdrs = {"X-authentik-username": "bob", "X-authentik-groups": "approvers"}

        # Planner can read v1 endpoints, but gets 403 on approver mutations
        assert client.get("/api/v1/backlog/next", headers=planner_hdrs).status_code == 200
        assert client.get("/api/v1/inbox", headers=planner_hdrs).status_code == 200
        assert client.get("/api/v1/deliveries", headers=planner_hdrs).status_code == 200
        assert client.post("/api/v1/forge/sync", headers=planner_hdrs).status_code == 403
        assert client.post(
            "/api/v1/inbox",
            headers=planner_hdrs,
            json={"kind": "hitl_gate", "title": "Not allowed"},
        ).status_code == 403

        # Approver triggers incremental poll sync -> records alpha/s1 delivery & refreshes backlog
        r_sync = client.post("/api/v1/forge/sync", headers=approver_hdrs)
        assert r_sync.status_code == 200, r_sync.text
        sync_body = r_sync.json()
        assert sync_body["results"][0]["created_count"] == 1
        assert sync_body["sync_state"][0]["last_pr_number"] == 77

        bn = client.get("/api/v1/backlog/next", headers=planner_hdrs).json()
        assert [s["plan_key"] for s in bn["ready"]] == ["alpha/s2"]
        assert _snapshot_tree(store.root) == before_tree

        # Webhook for the SAME PR (#77) after poll sync is idempotent (0 new deliveries)
        wh_raw = json.dumps({
            "action": "closed",
            "repository": {"full_name": "ortusnova/agentic-orchestration"},
            "pull_request": {
                "number": 77,
                "merged": True,
                "merged_at": "2026-12-10T18:00:00Z",
                "updated_at": "2026-12-10T18:00:00Z",
                "head": {"ref": "sortie/alpha--s1"},
            },
        }).encode("utf-8")
        # Dual-header Forgejo webhook: both valid -> 200 (already recorded by poll)
        r_dual = client.post(
            "/api/v1/webhooks/forgejo",
            content=wh_raw,
            headers={
                "X-Forgejo-Event": "pull_request",
                "X-Forgejo-Delivery": "fj-dual-77",
                "X-Forgejo-Signature": sign_forgejo_webhook(WEBHOOK_SECRET, wh_raw),
                "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, wh_raw),
            },
        )
        assert r_dual.status_code == 200 and r_dual.json()["created_count"] == 0
        assert client.get("/api/v1/deliveries", headers=planner_hdrs).json()["total"] == 1

        # Dual-header with one forged signature -> 401
        r_forged = client.post(
            "/api/v1/webhooks/forgejo",
            content=wh_raw,
            headers={
                "X-Forgejo-Event": "pull_request",
                "X-Forgejo-Delivery": "fj-forged-77",
                "X-Forgejo-Signature": sign_forgejo_webhook(WEBHOOK_SECRET, wh_raw),
                "X-Hub-Signature-256": "sha256=" + "f" * 64,
            },
        )
        assert r_forged.status_code == 401

        # Invalid JSON with valid HMAC -> 400
        bad_raw = b"{not-json"
        r_bad = client.post(
            "/api/v1/webhooks/forge",
            content=bad_raw,
            headers={"X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, bad_raw)},
        )
        assert r_bad.status_code == 400

        # Unknown named forge -> 404
        assert client.post("/api/v1/webhooks/gitlab", content=wh_raw).status_code == 404

    # App with unconfigured webhook secret refuses webhooks with 401
    cfg_nosecret = make_config(store.root, forge_webhook_secret="")
    app_nosecret = create_app(cfg_nosecret, validate=validate_offline, sortie=FakeSortie().client())
    with TestClient(app_nosecret) as c2:
        r_no = c2.post("/api/v1/webhooks/forge", content=b"{}", headers={"X-Hub-Signature-256": "sha256=" + "a" * 64})
        assert r_no.status_code == 401 and r_no.json()["error"]["code"] == "webhook_not_configured"


def test_missed_webhook_recovered_by_poll_after_newer_webhook_and_same_second_watermark(tmp_path):
    now = [6000.0]
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'exec.db'}", clock=lambda: now[0])
    cfg = make_config(None, home=tmp_path / "wb", forge_webhook_secret=WEBHOOK_SECRET)

    # PR #10 merged at 10:00 (webhook missed!), PR #11 merged at 10:05 (webhook arrived!).
    pulls_state = {
        "items": [
            {
                "number": 11,
                "title": "PR 11 newer webhook",
                "merged": True,
                "merged_at": "2026-12-10T10:05:00Z",
                "updated_at": "2026-12-10T10:05:00Z",
                "head": {"ref": "sortie/alpha--s2"},
                "merge_commit_sha": "sha-11",
                "body": "",
            },
            {
                "number": 10,
                "title": "PR 10 missed webhook",
                "merged": True,
                "merged_at": "2026-12-10T10:00:00Z",
                "updated_at": "2026-12-10T10:00:00Z",
                "head": {"ref": "sortie/alpha--s1"},
                "merge_commit_sha": "sha-10",
                "body": "",
            },
        ]
    }

    def gh_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/org/app/pulls":
            return httpx.Response(200, json=pulls_state["items"])
        if request.url.path.startswith("/repos/org/app/commits/"):
            return httpx.Response(200, json={"commit": {"message": "merge commit"}})
        return httpx.Response(404)

    gh_client = IncrementalGitHub(token="tok", transport=httpx.MockTransport(gh_handler))
    svc = ForgeSyncService(exec_store, config=cfg, forge=gh_client, clock=lambda: now[0])

    # 1. Newer PR #11 webhook arrives first; PR #10 webhook was missed.
    wh11_raw = json.dumps({
        "action": "closed",
        "repository": {"full_name": "org/app"},
        "pull_request": pulls_state["items"][0],
    }).encode("utf-8")
    res_wh = svc.handle_webhook(
        wh11_raw,
        {
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": "gh-11",
            "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, wh11_raw),
        },
    )
    assert res_wh["created_count"] == 1
    assert exec_store.delivered_plan_keys() == {"alpha/s2"}
    # Webhook recorded sync state activity WITHOUT advancing poll cursor past missed PR #10.
    st_wh = exec_store.get_sync_state("github", "org/app")
    assert st_wh is not None
    assert st_wh["last_delivery_id"] == "gh-11"
    assert st_wh["last_webhook_at"] == 6000.0
    assert st_wh["cursor_updated_at"] == ""
    assert st_wh["last_pr_number"] == 0

    # 2. Poll fallback recovers missed PR #10 and deduplicates PR #11 cleanly.
    now[0] += 30.0
    res_poll1 = svc.poll_repository("org/app")
    assert res_poll1["created_count"] == 1
    assert exec_store.delivered_plan_keys() == {"alpha/s1", "alpha/s2"}
    st_p1 = exec_store.get_sync_state("github", "org/app")
    assert st_p1["cursor_updated_at"] == "2026-12-10T10:05:00Z"
    assert st_p1["last_pr_number"] == 11

    # 3. Older PR number #3 merges at a newer timestamp 11:00:00Z -> watermark becomes (11:00:00Z, 3).
    pulls_state["items"].insert(0, {
        "number": 3,
        "title": "Long-lived PR 3",
        "merged": True,
        "merged_at": "2026-12-10T11:00:00Z",
        "updated_at": "2026-12-10T11:00:00Z",
        "head": {"ref": "sortie/beta--b1"},
        "merge_commit_sha": "sha-3",
        "body": "",
    })
    now[0] += 60.0
    res_poll2 = svc.poll_repository("org/app")
    assert res_poll2["created_count"] == 1
    st_p2 = exec_store.get_sync_state("github", "org/app")
    assert st_p2["cursor_updated_at"] == "2026-12-10T11:00:00Z"
    assert st_p2["last_pr_number"] == 3

    # 4. PR #7 merges in the SAME second (11:00:00Z); since last_pr_number reset to 3, #7 is NOT skipped!
    pulls_state["items"].insert(0, {
        "number": 7,
        "title": "Same-second PR 7",
        "merged": True,
        "merged_at": "2026-12-10T11:00:00Z",
        "updated_at": "2026-12-10T11:00:00Z",
        "head": {"ref": "feat/manual"},
        "merge_commit_sha": "sha-7",
        "body": "Story: beta/b2",
    })
    now[0] += 60.0
    res_poll3 = svc.poll_repository("org/app")
    assert res_poll3["created_count"] == 1
    assert exec_store.delivered_plan_keys() == {"alpha/s1", "alpha/s2", "beta/b1", "beta/b2"}
    assert exec_store.get_sync_state("github", "org/app")["last_pr_number"] == 7
    exec_store.close()


def test_webhook_reads_merge_commit_trailer_and_store_enforces_invariants(tmp_path):
    store_root = tmp_path / "spec"
    sb = StoreBuilder(store_root)
    sb.plan([("alpha", [])])
    sb.change(
        "alpha",
        breakdown(
            deliverable("s1", covers=["alpha#Deliver s1"], delivered_by=["org/app#1"]),
            deliverable("s2", ["s1"], covers=["alpha#Deliver s2"]),
        ),
    )

    # SignedFacts preserves legacy delivered_by alongside CNPG deliveries when forge is offline.
    from workbench.projects import SignedFacts

    sf = SignedFacts(store_root, make_config(store_root), delivered_keys=lambda: {"alpha/s2"})
    facts = sf.facts()
    assert facts is not None
    assert facts.delivered == frozenset({"alpha/s1", "alpha/s2"})

    # ExecutionStore auto-categorizes backlog kinds & forbids non-signed_git draft_approval_batch.
    exec_store = ExecutionStore(f"sqlite:///{tmp_path / 'inv.db'}", clock=lambda: 7000.0)
    nb_item, created = exec_store.create_attention_item(
        kind="needs_breakdown",
        title="Break down gamma",
        decision_mode="informational",
    )
    assert created is True and nb_item["category"] == "backlog"

    with pytest.raises(ExecutionStoreError) as exc_info:
        exec_store.create_attention_item(
            kind="draft_approval_batch",
            title="Attempted forged batch",
            decision_mode="runtime_hitl",
        )
    assert exc_info.value.status == 400 and exc_info.value.code == "invalid_decision_mode"

    with pytest.raises(ExecutionStoreError) as exc_info2:
        exec_store.reconcile_backlog_items(
            "proj",
            [{"id": "bad-batch", "kind": "draft_approval_batch", "title": "Bad", "decision_mode": "runtime_hitl"}],
        )
    assert exc_info2.value.status == 400 and exc_info2.value.code == "invalid_decision_mode"

    # Webhook fetches merge commit message trailer via forge client when not in PR body/branch.
    class _CommitForge:
        def commit_message(self, repo: str, sha: str) -> str:
            assert repo == "org/app" and sha == "merge-sha-99"
            return "Merge pull request #99\n\nStory: alpha/s2\n"

    cfg = make_config(store_root, forge_webhook_secret=WEBHOOK_SECRET)
    svc = ForgeSyncService(exec_store, config=cfg, forge=_CommitForge(), clock=lambda: 7000.0)
    raw = json.dumps({
        "action": "closed",
        "repository": {"full_name": "org/app"},
        "pull_request": {
            "number": 99,
            "title": "Commit-only trailer",
            "merged": True,
            "merged_at": "2026-12-10T19:00:00Z",
            "updated_at": "2026-12-10T19:00:00Z",
            "head": {"ref": "feat/no-branch-prefix"},
            "merge_commit_sha": "merge-sha-99",
            "body": "No trailer in body",
        },
    }).encode("utf-8")
    res = svc.handle_webhook(
        raw,
        {
            "X-GitHub-Event": "pull_request",
            "X-GitHub-Delivery": "gh-99",
            "X-Hub-Signature-256": sign_github_webhook(WEBHOOK_SECRET, raw),
        },
    )
    assert res["created_count"] == 1
    assert res["recorded"][0]["plan_key"] == "alpha/s2"
    assert res["recorded"][0]["attribution"] == "trailer"
    exec_store.close()

    # Postgres query error rolls back cleanly in _exec.
    failing_pg = _FakePsycopgConnection("postgresql://wb:pw@cnpg:5432/wb", fail_on="SELECT * FROM workstreams")
    pg_store = ExecutionStore("postgresql://wb:pw@cnpg:5432/wb", pg_connect=lambda _dsn: failing_pg)
    pg_store.ensure_migrated()
    with pytest.raises(RuntimeError, match="SELECT \\* FROM workstreams"):
        pg_store.get_workstream("ws-err")
    assert failing_pg.rollbacks == 1
    pg_store.close()

