#!/usr/bin/env python3
"""Real-binary and real-.ael/ tests for AEL CI gates (`ortusnova/ael@ortusnova` +
`check-ael-diff-coverage.py`)."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = Path(__file__).resolve().parent / "check-ael-diff-coverage.py"
PR_GATE_PATH = Path(__file__).resolve().parent / "ael-pr-gate.py"
AEL_BIN = os.environ.get("AEL_BIN", shutil.which("ael") or "ael")


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


MOD = load_module("check_ael_diff_coverage", SCRIPT_PATH)
PR_GATE = load_module("ael_pr_gate", PR_GATE_PATH)


def git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        text=True,
        capture_output=True,
        check=True,
    )
    return proc.stdout.strip()


def init_ael_fixture_repo(root: Path) -> str:
    """Create a real git repo with a real `.ael/` workspace using `[ael] track_assets`."""
    git(root, "init", "-b", "main")
    git(root, "config", "user.email", "ci@example.com")
    git(root, "config", "user.name", "CI Test")

    (root / ".ael").mkdir(parents=True)
    (root / ".ael" / "kcl.mod").write_text(
        """[package]
name = "fixture"
edition = "v0.13.3"
version = "0.1.0"

[dependencies]
ael = { path = ".gen/ael" }

[ael]
track_assets = ["**/*.sql", "**/*.svelte", "**/Dockerfile", "**/*.Dockerfile"]
""",
        encoding="utf-8",
    )
    (root / ".ael" / "system.k").write_text(
        """import ael
import ael.impl
import ael.ref

ael.Component("cnpg") {
    external = True
    title = "PostgreSQL"
    statement = "Database driver."
}
impl.Bind(ref.component("cnpg")) {
    packages = ["github.com/jackc/pgx/v5"]
}

ael.Component("api") {
    title = "API"
    statement = "Core Go API."
}
impl.Bind(ref.component("api")) {
    owns = [
        impl.glob("api/*.go"),
        impl.glob("api/migrations/*.sql"),
    ]
}
""",
        encoding="utf-8",
    )
    (root / "api" / "migrations").mkdir(parents=True)
    (root / "api" / "go.mod").write_text(
        "module example.com/fixture/api\n\ngo 1.24\n\nrequire (\n\tgithub.com/jackc/pgx/v5 v5.7.0\n)\n",
        encoding="utf-8",
    )
    (root / "api" / "server.go").write_text("package api\n\nfunc Run() {}\n", encoding="utf-8")
    (root / "api" / "migrations" / "001_init.sql").write_text("CREATE TABLE t(id INT);\n", encoding="utf-8")
    (root / "web").mkdir(parents=True)
    (root / "web" / "package.json").write_text('{"name":"web","dependencies":{}}\n', encoding="utf-8")
    (root / "py").mkdir(parents=True)
    (root / "py" / "pyproject.toml").write_text('[project]\nname = "py"\ndependencies = []\n', encoding="utf-8")

    subprocess.run([AEL_BIN, "--no-daemon", "pin"], cwd=str(root), check=True, capture_output=True, text=True)
    git(root, "add", ".")
    git(root, "commit", "-m", "initial")
    return git(root, "rev-parse", "HEAD")


class RealRepoAelGatesTests(unittest.TestCase):
    def test_real_repository_passes_vet_fail_on_all_and_diff_coverage(self) -> None:
        vet = subprocess.run(
            [AEL_BIN, "--no-daemon", "vet", "--git-window", "0", "--limit", "0", "--fail-on", "all"],
            cwd=str(REPO_ROOT),
            text=True,
            capture_output=True,
        )
        self.assertEqual(vet.returncode, 0, f"ael vet --fail-on all failed:\n{vet.stdout}\n{vet.stderr}")

        owned_pairs, external_pkgs = MOD.load_ael_model(REPO_ROOT, AEL_BIN)
        self.assertGreater(len(owned_pairs), 20)
        self.assertIn("github.com/jackc/pgx/v5", external_pkgs)
        self.assertIn("github.com/hatchet-dev/hatchet", external_pkgs)

    def test_native_track_assets_fails_closed_on_unowned_dockerfile_and_svelte(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_ael_fixture_repo(root)

            # Baseline passes both `ael check --strict` and `ael vet --fail-on all`.
            ok_check = subprocess.run(
                [AEL_BIN, "--no-daemon", "check", "--strict"],
                cwd=str(root),
                text=True,
                capture_output=True,
            )
            self.assertEqual(ok_check.returncode, 0, ok_check.stdout + ok_check.stderr)

            # Adding an unowned tracked asset fails both `ael check --strict` and `ael vet --fail-on all`.
            (root / "web" / "Unowned.svelte").write_text("<script>export let x = 1;</script>\n", encoding="utf-8")
            (root / "images").mkdir()
            (root / "images" / "app.Dockerfile").write_text("FROM scratch\n", encoding="utf-8")

            bad_check = subprocess.run(
                [AEL_BIN, "--no-daemon", "check", "--strict"],
                cwd=str(root),
                text=True,
                capture_output=True,
            )
            self.assertNotEqual(bad_check.returncode, 0)
            self.assertIn("web/Unowned.svelte", bad_check.stdout + bad_check.stderr)
            self.assertIn("images/app.Dockerfile", bad_check.stdout + bad_check.stderr)

            bad_vet = subprocess.run(
                [AEL_BIN, "--no-daemon", "vet", "--git-window", "0", "--limit", "0", "--fail-on", "unowned"],
                cwd=str(root),
                text=True,
                capture_output=True,
            )
            self.assertEqual(bad_vet.returncode, 1, bad_vet.stdout + bad_vet.stderr)

    def test_diff_coverage_blocks_unmodeled_manifest_deps_even_when_ael_changes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = init_ael_fixture_repo(root)

            # Add direct deps across go.mod, package.json, and pyproject.toml, PLUS touch `.ael/system.k`
            # (verifying there is NO blanket bypass when `.ael/` is modified).
            (root / "api" / "go.mod").write_text(
                "module example.com/fixture/api\n\ngo 1.24\n\nrequire (\n"
                "\tgithub.com/jackc/pgx/v5 v5.7.0\n"
                "\tgithub.com/unvetted/http-client v1.0.0\n"
                "\tgithub.com/indirect/dep v0.1.0 // indirect\n"
                ")\n",
                encoding="utf-8",
            )
            (root / "web" / "package.json").write_text(
                '{"name":"web","dependencies":{"evil-pkg":"^1.0.0"}}\n',
                encoding="utf-8",
            )
            (root / "py" / "pyproject.toml").write_text(
                '[project]\nname = "py"\ndependencies = ["requests>=2.32"]\n',
                encoding="utf-8",
            )
            # Touch .ael/system.k with an unrelated comment.
            sys_k = (root / ".ael" / "system.k").read_text(encoding="utf-8")
            (root / ".ael" / "system.k").write_text(sys_k + "\n# unrelated edit\n", encoding="utf-8")
            git(root, "add", ".")
            git(root, "commit", "-m", "add unmodeled deps")

            violations = MOD.check_diff_coverage(root, base, include_worktree=False, ael_bin=AEL_BIN)
            joined = "\n".join(violations)
            self.assertEqual(len(violations), 3, joined)
            self.assertIn("github.com/unvetted/http-client", joined)
            self.assertIn("evil-pkg", joined)
            self.assertIn("requests", joined)
            self.assertNotIn("github.com/indirect/dep", joined)

            # Adding them to `.ael/external-deps-allowlist.txt` clears all 3 violations.
            (root / ".ael" / "external-deps-allowlist.txt").write_text(
                "github.com/unvetted/http-client\nevil-pkg\nrequests\n",
                encoding="utf-8",
            )
            cleared = MOD.check_diff_coverage(root, base, include_worktree=True, ael_bin=AEL_BIN)
            self.assertEqual(cleared, [])

    def test_diff_coverage_catches_untracked_new_go_package_and_migration_in_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = init_ael_fixture_repo(root)

            (root / "orphan_pkg").mkdir()
            (root / "orphan_pkg" / "new.go").write_text("package orphan_pkg\n\nfunc X() {}\n", encoding="utf-8")
            (root / "other" / "migrations").mkdir(parents=True)
            (root / "other" / "migrations" / "001_rogue.sql").write_text("SELECT 1;\n", encoding="utf-8")

            violations = MOD.check_diff_coverage(root, base, include_worktree=True, ael_bin=AEL_BIN)
            joined = "\n".join(violations)
            self.assertEqual(len(violations), 2, joined)
            self.assertIn("orphan_pkg", joined)
            self.assertIn("other/migrations/001_rogue.sql", joined)

    def test_diff_coverage_forbids_recursive_source_globs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = init_ael_fixture_repo(root)

            sys_k = (root / ".ael" / "system.k").read_text(encoding="utf-8")
            (root / ".ael" / "system.k").write_text(
                sys_k.replace('impl.glob("api/*.go")', 'impl.glob("api/**")'),
                encoding="utf-8",
            )
            violations = MOD.check_diff_coverage(root, base, include_worktree=True, ael_bin=AEL_BIN)
            joined = "\n".join(violations)
            self.assertEqual(len(violations), 1, joined)
            self.assertIn("api/**", joined)
            self.assertIn("recursive `**`", joined)

    def test_security_pack_taint_and_verifier_drift_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            git(root, "init", "-b", "main")
            git(root, "config", "user.email", "ci@example.com")
            git(root, "config", "user.name", "CI Test")

            (root / ".ael").mkdir(parents=True)
            (root / ".ael" / "kcl.mod").write_text(
                """[package]
name = "sec_fixture"
edition = "v0.13.3"
version = "0.1.0"

[dependencies]
ael = { path = ".gen/ael" }
packs = { path = ".gen/packs" }

[ael]
packs = ["security"]
""",
                encoding="utf-8",
            )
            base_spec = """import ael
import ael.impl
import ael.ref
import packs.security as security

ael.Interface("control_api") {
    title = "Control API"
    statement = "Untrusted HTTP ingress."
    mechanism = "api"
}
security.Label(ref.interface("control_api")) { integrity = "untrusted" }

ael.Invariant("rbac_auth") {
    title = "RBAC Authoritative"
    statement = "Requests must be authenticated before touching trusted ledger."
    category = "security"
    scope = [ref.component("api_http"), ref.component("api_store")]
}
impl.Bind(ref.invariant("rbac_auth")) {
    verified_by = [impl.symbol("TestAuth")]
}

ael.Component("api_http") {
    title = "HTTP Layer"
    statement = "HTTP ingress and auth."
    implements = [ref.interface("control_api")]
    uses = [ael.Use(ref.component("api_store")) { purpose = "Persist records." }]
}
security.Label(ref.component("api_http")) { privilege = "internal" }
impl.Bind(ref.component("api_http")) {
    owns = [impl.glob("http/*.go")]
}

ael.Component("api_store") {
    title = "Store"
    statement = "Authoritative ledger."
}
security.Label(ref.component("api_store")) { privilege = "privileged" }
impl.Bind(ref.component("api_store")) {
    owns = [impl.glob("store/*.go")]
}

ael.State(ref.component("api_store"), "ledger") {
    title = "Ledger"
    statement = "Trusted approval ledger."
    form = "store"
    persistence = "replicated"
    access = "owner_only"
}
security.Label(ref.component("api_store").state("ledger")) { integrity = "trusted" }

ael.Operation(ref.component("api_store"), "write_ledger") {
    title = "Write Ledger"
    statement = "Writes approval record."
    writes = [ref.component("api_store").state("ledger")]
    preserves = [ref.invariant("rbac_auth")]
}

ael.Operation(ref.component("api_http"), "auth_ingress") {
    title = "Auth Ingress"
    statement = "Authenticates HTTP requests."
    interface = ref.interface("control_api")
    calls = [ref.component("api_store").operation("write_ledger")]
    preserves = [ref.invariant("rbac_auth")]
}
impl.Bind(ref.component("api_http").operation("auth_ingress")) {
    code = [impl.symbol("Auth", file="http/auth.go")]
    verified_by = [impl.symbol("TestAuth")]
}
"""
            sanitizer_block = """
security.Label(ref.component("api_http").operation("auth_ingress")) {
    sanitizes = [ref.invariant("rbac_auth")]
}
"""
            (root / ".ael" / "system.k").write_text(base_spec + sanitizer_block, encoding="utf-8")
            (root / "http").mkdir()
            (root / "http" / "auth.go").write_text("package httpapi\n\nfunc Auth() error { return nil }\n", encoding="utf-8")
            (root / "http" / "auth_test.go").write_text(
                'package httpapi\n\nimport "testing"\n\nfunc TestAuth(t *testing.T) { if Auth() != nil { t.Fatal("fail") } }\n',
                encoding="utf-8",
            )
            (root / "store").mkdir()
            (root / "store" / "store.go").write_text("package store\n\nfunc Write() {}\n", encoding="utf-8")

            subprocess.run([AEL_BIN, "--no-daemon", "pin"], cwd=str(root), check=True, capture_output=True, text=True)
            git(root, "add", ".")
            git(root, "commit", "-m", "initial")

            # 1. Baseline passes cleanly.
            ok = subprocess.run([AEL_BIN, "--no-daemon", "check", "--strict"], cwd=str(root), text=True, capture_output=True)
            self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)

            # 2. Mutating a pinned verifier body without repinning fails closed with drift/verifier-modified.
            (root / "http" / "auth_test.go").write_text(
                'package httpapi\n\nimport "testing"\n\nfunc TestAuth(t *testing.T) { _ = t }\n',
                encoding="utf-8",
            )
            drift = subprocess.run([AEL_BIN, "--no-daemon", "check", "--strict"], cwd=str(root), text=True, capture_output=True)
            self.assertNotEqual(drift.returncode, 0)
            self.assertIn("drift/verifier-modified", drift.stdout + drift.stderr)

            # Restore verifier test.
            git(root, "checkout", "--", "http/auth_test.go")

            # 3. Removing the sanitizer label causes security/taint to fail closed.
            (root / ".ael" / "system.k").write_text(base_spec, encoding="utf-8")
            taint = subprocess.run(
                [AEL_BIN, "--no-daemon", "check", "--allow-spec-edit", "--strict"],
                cwd=str(root),
                text=True,
                capture_output=True,
            )
            self.assertNotEqual(taint.returncode, 0)
            self.assertIn("security/taint", taint.stdout + taint.stderr)


class AelPrGateTests(unittest.TestCase):
    def test_approval_label_contract_matches_ratchet_guard_and_workflow(self) -> None:
        ratchet_guard = load_module(
            "ratchet_guard", Path(__file__).resolve().parent / "ratchet-guard.py"
        )
        self.assertEqual(PR_GATE.DEFAULT_LABEL, "arch-approved")
        self.assertEqual(PR_GATE.DEFAULT_LABEL, ratchet_guard.DEFAULT_ARCH_APPROVAL_LABEL)

        workflow_text = (REPO_ROOT / ".github" / "workflows" / "architecture.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("--label arch-approved", workflow_text)
        self.assertIn("--approval-label arch-approved", workflow_text)
        self.assertIn("python3 .github/scripts/test_ael_gates.py", workflow_text)
        self.assertNotIn("ael-breaking-approved", workflow_text)

        dependabot_wf = (
            REPO_ROOT / ".github" / "workflows" / "dependabot-auto-merge.yml"
        ).read_text(encoding="utf-8")
        self.assertIn('"E2E (kind)"', dependabot_wf)
        self.assertIn("--auto", dependabot_wf)

    def test_verify_breaking_label_accepts_human_maintainer(self) -> None:
        def fake_req(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/issues/42"):
                return {"labels": [{"name": "arch-approved"}]}, {}
            if "/issues/42/events" in url:
                return [
                    {"event": "labeled", "label": {"name": "arch-approved"}, "actor": {"type": "Bot", "login": "ci-bot[bot]"}},
                    {"event": "unlabeled", "label": {"name": "arch-approved"}, "actor": {"type": "User", "login": "alice"}},
                    {"event": "labeled", "label": {"name": "arch-approved"}, "actor": {"type": "User", "login": "alice"}},
                ], {}
            if url.endswith("/collaborators/alice/permission"):
                return {"permission": "admin", "role_name": "admin"}, {}
            raise AssertionError(f"unexpected URL {url}")

        ok, msg = PR_GATE.verify_breaking_label_override(
            repo="org/repo", pr_number=42, token="tok", request_fn=fake_req
        )
        self.assertTrue(ok, msg)
        self.assertIn("alice", msg)

    def test_verify_breaking_label_rejects_bot_triage_and_unlabeled(self) -> None:
        # Bot actor rejected even if label is present
        def bot_req(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/issues/7"):
                return {"labels": [{"name": "arch-approved"}]}, {}
            if "/issues/7/events" in url:
                return [
                    {"event": "labeled", "label": {"name": "arch-approved"}, "actor": {"type": "Bot", "login": "github-actions[bot]"}},
                ], {}
            raise AssertionError(f"should not query collaborator for bot: {url}")

        ok, msg = PR_GATE.verify_breaking_label_override(
            repo="org/repo", pr_number=7, token="tok", request_fn=bot_req
        )
        self.assertFalse(ok)
        self.assertIn("non-human actor", msg)

        # Human with triage/read permission rejected
        def triage_req(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/issues/8"):
                return {"labels": [{"name": "arch-approved"}]}, {}
            if "/issues/8/events" in url:
                return [
                    {"event": "labeled", "label": {"name": "arch-approved"}, "actor": {"type": "User", "login": "triager"}},
                ], {}
            if url.endswith("/collaborators/triager/permission"):
                return {"permission": "read", "role_name": "triage"}, {}
            raise AssertionError(f"unexpected URL {url}")

        ok, msg = PR_GATE.verify_breaking_label_override(
            repo="org/repo", pr_number=8, token="tok", request_fn=triage_req
        )
        self.assertFalse(ok)
        self.assertIn("lacks write/maintain/admin", msg)

        # Missing label rejected fail-closed
        def no_label_req(url: str, token: str, method: str = "GET", payload=None):
            return {"labels": [{"name": "bug"}]}, {}

        ok, msg = PR_GATE.verify_breaking_label_override(
            repo="org/repo", pr_number=9, token="tok", request_fn=no_label_req
        )
        self.assertFalse(ok)
        self.assertIn("does not have label", msg)

    def test_upsert_comment_creates_updates_and_degrades_on_fork_403(self) -> None:
        calls: list[tuple[str, str, dict | None]] = []

        def create_req(url: str, token: str, method: str = "GET", payload=None):
            calls.append((method, url, payload))
            if method == "GET":
                return [], {}
            return {"id": 99}, {}

        ok, msg = PR_GATE.upsert_pr_comment(
            repo="org/repo",
            pr_number=10,
            body_text="## Diff",
            token="tok",
            request_fn=create_req,
            breaking=True,
            approval_label="arch-approved",
        )
        self.assertTrue(ok, msg)
        self.assertEqual(calls[-1][0], "POST")
        body = calls[-1][2]["body"]
        self.assertIn("<!-- ael-diff-summary -->", body)
        self.assertIn("Requires `CODEOWNERS` review and `arch-approved` label to approve.", body)

        # Update existing sticky comment (non-breaking)
        calls.clear()

        def update_req(url: str, token: str, method: str = "GET", payload=None):
            calls.append((method, url, payload))
            if method == "GET":
                return [{"id": 555, "body": "<!-- ael-diff-summary -->\nold"}], {}
            return {"id": 555}, {}

        ok, msg = PR_GATE.upsert_pr_comment(
            repo="org/repo",
            pr_number=10,
            body_text="## New Diff",
            token="tok",
            request_fn=update_req,
            breaking=False,
            approval_label="arch-approved",
        )
        self.assertTrue(ok, msg)
        self.assertEqual(calls[-1][0], "PATCH")
        self.assertTrue(calls[-1][1].endswith("/issues/comments/555"))
        self.assertIn("`CODEOWNERS` review (or solo-maintainer `arch-approved` label)", calls[-1][2]["body"])

        # Degrade gracefully on 403 (read-only fork PR token)
        def fork_403(url: str, token: str, method: str = "GET", payload=None):
            if method == "GET":
                return [], {}
            raise PR_GATE.GitHubAPIError(403, "Resource not accessible by integration")

        ok, msg = PR_GATE.upsert_pr_comment(
            repo="org/repo", pr_number=10, body_text="## Diff", token="tok", request_fn=fork_403
        )
        self.assertTrue(ok, msg)
        self.assertIn("403", msg)


if __name__ == "__main__":
    unittest.main()
