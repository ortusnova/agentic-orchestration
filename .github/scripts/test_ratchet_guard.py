#!/usr/bin/env python3
"""Deterministic unit tests for .github/scripts/ratchet-guard.py."""

from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent / "ratchet-guard.py"
REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_module():
    spec = importlib.util.spec_from_file_location("ratchet_guard", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


RG = _load_module()

HEAD_SHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
OLD_SHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

SAMPLE_CODEOWNERS = """# Protected governance and ratchet paths
/.ael/ @alice @bob
/pkg/workclass/ @alice
/.github/CODEOWNERS @alice
/.github/workflows/architecture.yml @alice
/.github/scripts/ @alice
/e2e/e2e-flows.yaml @alice
/perf/rehearsal-budgets.json @alice
"""

BASE_BUDGETS_JSON = json.dumps(
    {
        "schema_version": 1,
        "direction": "max",
        "profiles": {
            "pr": {
                "max_total_s": 600,
                "max_cpu_seconds": 6000,
                "min_coverage_pct": 85.0,
            }
        },
    }
)

BASE_FLOWS_YAML = """schema_version: 1

profiles:
  default:
    capabilities:
      - oidc
      - k8s-sandbox

ratchet:
  default: 90.0
  local: 100.0

ratchet_floor_pct: 80.0

flows:
  - id: flow.auth.login
    tier: behavioral_e2e
    environments: [vm, metal]
  - id: flow.workstream.dispatch
    tier: uncovered
    environments: [metal]
"""


def make_fake_git(
    *,
    changed_files: list[str],
    base_files: dict[str, str],
    head_files: dict[str, str],
    head_sha: str = HEAD_SHA,
):
    """Build an injectable run_git fake backed by in-memory base/head trees."""

    def fake_git(args: list[str], cwd: Path) -> tuple[int, str, str]:
        if args[:1] == ["rev-parse"]:
            return 0, head_sha + "\n", ""
        if args[:2] == ["diff", "--name-only"]:
            return 0, "\n".join(changed_files) + ("\n" if changed_files else ""), ""
        if args[:1] == ["show"] and len(args) == 2:
            spec = args[1]
            ref, rel = spec.split(":", 1)
            tree = base_files if ref == "base_sha" else head_files
            if rel in tree:
                return 0, tree[rel], ""
            return 128, "", f"fatal: path '{rel}' does not exist in '{ref}'"
        raise AssertionError(f"unexpected git args: {args}")

    return fake_git


def no_api_calls(url: str, token: str, method: str = "GET", payload=None):
    raise AssertionError(f"unexpected GitHub API call for auto-PASS scenario: {method} {url}")


class CodeownersParsingTests(unittest.TestCase):
    def test_parse_and_match_last_rule_wins(self) -> None:
        rules = RG.parse_codeowners(
            """
# comment
* @default-owner
/.ael/ @alice # inline comment
/.github/scripts/ @bob @org/platform
/.github/scripts/ratchet-guard.py @carol
"""
        )
        self.assertEqual(RG.owners_for_path(rules, "README.md"), ("@default-owner",))
        self.assertEqual(RG.owners_for_path(rules, ".ael/system.k"), ("@alice",))
        self.assertEqual(
            RG.owners_for_path(rules, ".github/scripts/ael-pr-gate.py"),
            ("@bob", "@org/platform"),
        )
        self.assertEqual(
            RG.owners_for_path(rules, ".github/scripts/ratchet-guard.py"),
            ("@carol",),
        )

    def test_real_repo_e2e_flows_yaml_parses_cleanly(self) -> None:
        flows_path = REPO_ROOT / "e2e" / "flows.yaml"
        self.assertTrue(flows_path.is_file(), f"expected {flows_path}")
        parsed = RG.parse_ratchet_yaml(flows_path.read_text(encoding="utf-8"))
        self.assertIn("ratchet.default", parsed.ratchets)
        self.assertIn("ratchet.local", parsed.ratchets)
        self.assertGreaterEqual(parsed.ratchets["ratchet.default"], 80.0)
        self.assertGreater(len(parsed.flows), 0)

    def test_real_repo_codeowners_protects_workflows_and_guards(self) -> None:
        co_path = REPO_ROOT / ".github" / "CODEOWNERS"
        self.assertTrue(co_path.is_file())
        rules = RG.parse_codeowners(co_path.read_text(encoding="utf-8"))
        for protected in (
            ".ael/system.k",
            "PRODUCT.md",
            "AGENTS.md",
            "Makefile",
            "docs/REVIEW_BASELINE.md",
            "docs/architecture-review-and-cleanup-plan.md",
            "acp-broker/.golangci.yml",
            "control-plane/.golangci.yml",
            "deploy/envfile/.golangci.yml",
            "deploy/kind/fixtures/fake-git/.golangci.yml",
            "deploy/kind/fixtures/fake-llm/.golangci.yml",
            "deploy/workflow/.golangci.yml",
            "org-context/.golangci.yml",
            "pkg/httpx/.golangci.yml",
            "pkg/openspec/.golangci.yml",
            "pkg/secret/.golangci.yml",
            "pkg/workclass/.golangci.yml",
            "smol-builder/.golangci.yml",
            "worker-daemon/.golangci.yml",
            "control-plane/internal/archtest/arch_test.go",
            "control-plane/features/write_to_effect_catalog.feature",
            ".github/CODEOWNERS",
            ".github/workflows/architecture.yml",
            ".github/workflows/ci.yml",
            ".github/workflows/e2e-kind.yml",
            ".github/scripts/check-no-retired-names.py",
            ".github/scripts/test_no_retired_names.py",
            ".github/scripts/ratchet-guard.py",
            "pkg/workclass/policy.go",
            "control-plane/cmd/ao-control/multi_tenant_test.go",
            "control-plane/internal/admin/install_test.go",
            "control-plane/internal/aocli/config_test.go",
            "control-plane/internal/cirehearsal/cirehearsal_test.go",
            "control-plane/internal/egress/security_multitenant_test.go",
            "worker-daemon/internal/deliverable/cirehearsal/cirehearsal_test.go",
        ):
            self.assertTrue(
                RG.owners_for_path(rules, protected),
                f"expected CODEOWNERS protection for {protected}",
            )

    def test_default_protected_patterns_cover_repo_governance_and_drop_stale_paths(self) -> None:
        for stale in (
            "/scripts/vmhost/ratchet-guard.py",
            "/scripts/vmhost/check-rehearsal-budgets.py",
            "/scripts/vmhost/hatchet-ci-rehearsal.sh",
            "/tests/test_no_github_actions.py",
        ):
            self.assertNotIn(stale, RG.DEFAULT_PROTECTED_PATTERNS)

        for protected in (
            "Makefile",
            "AGENTS.md",
            "PRODUCT.md",
            "docs/REVIEW_BASELINE.md",
            "docs/architecture-review-and-cleanup-plan.md",
            "control-plane/internal/archtest/arch_test.go",
            "control-plane/features/write_to_effect_catalog.feature",
            "control-plane/.golangci.yml",
            "deploy/kind/fixtures/fake-git/.golangci.yml",
            "worker-daemon/.golangci.yml",
            ".github/scripts/check-no-retired-names.py",
            ".github/scripts/test_no_retired_names.py",
            ".ael/ontology.k",
        ):
            self.assertTrue(
                RG.is_default_protected_path(protected),
                f"expected DEFAULT_PROTECTED_PATTERNS to protect {protected}",
            )

        self.assertFalse(RG.is_default_protected_path("README.md"))
        self.assertFalse(RG.is_default_protected_path("control-plane/internal/api/http/foo.go"))


class RatchetGuardEvaluationTests(unittest.TestCase):
    def test_routine_pr_non_protected_files_passes_without_api(self) -> None:
        fake_git = make_fake_git(
            changed_files=["control-plane/internal/foo/bar.go", "README.md"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )
        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            run_git=fake_git,
            request_fn=no_api_calls,
        )
        self.assertTrue(res.ok, res.approval_message)
        self.assertFalse(res.approval_required)
        self.assertEqual(res.flagged_files, [])

    def test_tightening_json_ceiling_and_yaml_floor_auto_passes(self) -> None:
        tighter_json = json.dumps(
            {
                "schema_version": 1,
                "direction": "max",
                "profiles": {
                    "pr": {
                        "max_total_s": 540,  # lowered ceiling -> tighter
                        "max_cpu_seconds": 5500,  # lowered ceiling -> tighter
                        "min_coverage_pct": 90.0,  # raised floor -> tighter
                        "max_swap_mib": 1024,  # new budget metric -> tighter
                    }
                },
            }
        )
        tighter_yaml = BASE_FLOWS_YAML.replace("default: 90.0", "default: 95.0")
        tighter_yaml = tighter_yaml.replace("ratchet_floor_pct: 80.0", "ratchet_floor_pct: 85.0")
        tighter_yaml = tighter_yaml.replace("tier: uncovered", "tier: behavioral_e2e")

        fake_git = make_fake_git(
            changed_files=["perf/rehearsal-budgets.json", "e2e/e2e-flows.yaml"],
            base_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "perf/rehearsal-budgets.json": BASE_BUDGETS_JSON,
                "e2e/e2e-flows.yaml": BASE_FLOWS_YAML,
            },
            head_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "perf/rehearsal-budgets.json": tighter_json,
                "e2e/e2e-flows.yaml": tighter_yaml,
            },
        )
        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            run_git=fake_git,
            request_fn=no_api_calls,
        )
        self.assertTrue(res.ok, res.approval_message)
        self.assertFalse(res.approval_required)
        self.assertEqual(res.loosened, [])
        self.assertGreaterEqual(len(res.tightened), 6)

        summary = RG.format_markdown_summary(res)
        self.assertIn("Monotonic Ratchet Guard: PASS", summary)
        self.assertIn("max_total_s", summary)
        self.assertIn("ratchet_floor_pct", summary)

    def test_loosening_ceiling_floor_or_deleting_key_fails_without_approval(self) -> None:
        looser_json = json.dumps(
            {
                "schema_version": 1,
                "direction": "max",
                "profiles": {
                    "pr": {
                        "max_total_s": 650,  # raised ceiling -> LOOSENED
                        # deleted max_cpu_seconds -> LOOSENED
                        "min_coverage_pct": 80.0,  # lowered floor -> LOOSENED
                    }
                },
            }
        )
        looser_yaml = BASE_FLOWS_YAML.replace("default: 90.0", "default: 85.0")

        fake_git = make_fake_git(
            changed_files=["perf/rehearsal-budgets.json", "e2e/e2e-flows.yaml"],
            base_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "perf/rehearsal-budgets.json": BASE_BUDGETS_JSON,
                "e2e/e2e-flows.yaml": BASE_FLOWS_YAML,
            },
            head_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "perf/rehearsal-budgets.json": looser_json,
                "e2e/e2e-flows.yaml": looser_yaml,
            },
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/12"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/12/reviews" in url:
                return [], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=12,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)
        self.assertTrue(res.approval_required)
        self.assertEqual(len(res.loosened), 4)
        self.assertEqual(len(res.flagged_files), 2)

    def test_protected_governance_edits_fail_even_if_pr_weakens_codeowners(self) -> None:
        # PR attempts to wipe .github/CODEOWNERS AND edit .ael/ and ratchet-guard.py.
        # Base-branch authority MUST still enforce base CODEOWNERS.
        fake_git = make_fake_git(
            changed_files=[
                ".ael/system.k",
                ".github/scripts/ratchet-guard.py",
                ".github/CODEOWNERS",
            ],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": ""},  # PR tries to empty CODEOWNERS!
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/15"):
                return {"user": {"login": "agent[bot]", "type": "Bot"}, "labels": []}, {}
            if "/pulls/15/reviews" in url:
                return [], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=15,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)
        self.assertEqual(len(res.flagged_files), 3)
        self.assertEqual(res.flagged_files[0].owners, ("@alice", "@bob"))
        self.assertEqual(res.flagged_files[1].owners, ("@alice",))
        self.assertEqual(res.flagged_files[2].owners, ("@alice",))

    def test_stale_approval_on_old_commit_fails(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".ael/system.k"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/20"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/20/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": OLD_SHA,
                        "user": {"login": "alice", "type": "User"},
                    }
                ], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=20,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)
        self.assertIn("stale approval", res.approval_message)

    def test_bot_approval_is_rejected(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".ael/system.k"],
            base_files={".github/CODEOWNERS": "/.ael/ @alice @review-bot[bot]\n"},
            head_files={".github/CODEOWNERS": "/.ael/ @alice @review-bot[bot]\n"},
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/21"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/21/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "review-bot[bot]", "type": "Bot"},
                    },
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "sneaky-bot[bot]", "type": "User"},
                    },
                ], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=21,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)
        self.assertIn("non-human review", res.approval_message)

    def test_bot_authored_pr_with_ratchet_approved_label_still_fails(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".github/scripts/ratchet-guard.py"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/22"):
                return {
                    "user": {"login": "auto-agent[bot]", "type": "Bot"},
                    "labels": [{"name": "ratchet-approved"}],
                }, {}
            if "/pulls/22/reviews" in url:
                return [], {}
            raise AssertionError(f"bot PR must never check label events: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=22,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)
        self.assertIn("bot-authored PRs always require", res.approval_message)

    def test_human_codeowner_approved_review_on_exact_head_passes(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".ael/system.k", ".github/scripts/ratchet-guard.py"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/25"):
                return {"user": {"login": "agent[bot]", "type": "Bot"}, "labels": []}, {}
            if "/pulls/25/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "alice", "type": "User"},
                    },
                    # Follow-up COMMENTED review must not clear APPROVED.
                    {
                        "state": "COMMENTED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "alice", "type": "User"},
                    },
                ], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=25,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertTrue(res.ok, res.approval_message)
        self.assertTrue(res.approval_granted)
        self.assertEqual(res.approval_method, "pr-review")
        self.assertIn("alice", res.approval_message)

    def test_dismissed_review_after_approve_fails(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".github/scripts/ratchet-guard.py"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )

        def fake_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/26"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/26/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "alice", "type": "User"},
                    },
                    {
                        "state": "DISMISSED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "alice", "type": "User"},
                    },
                ], {}
            raise AssertionError(f"unexpected URL: {url}")

        res = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=26,
            token="tok",
            run_git=fake_git,
            request_fn=fake_api,
        )
        self.assertFalse(res.ok)

    def test_solo_maintainer_bootstrap_label_policy(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".github/scripts/ratchet-guard.py"],
            base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
        )

        # Without label -> FAIL CLOSED asking for arch-approved (not ratchet-approved)
        def no_label_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/30"):
                return {"user": {"login": "alice", "type": "User"}, "labels": []}, {}
            if "/pulls/30/reviews" in url:
                return [], {}
            raise AssertionError(f"unexpected URL: {url}")

        res_fail = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=30,
            token="tok",
            run_git=fake_git,
            request_fn=no_label_api,
        )
        self.assertFalse(res_fail.ok)
        self.assertIn("arch-approved", res_fail.approval_message)
        self.assertNotIn("ratchet-approved", res_fail.approval_message)

        # Wrong label (`ratchet-approved` on architecture/governance edit) -> STILL FAIL CLOSED
        def wrong_label_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/30"):
                return {
                    "user": {"login": "alice", "type": "User"},
                    "labels": [{"name": "ratchet-approved"}],
                }, {}
            if "/pulls/30/reviews" in url:
                return [], {}
            raise AssertionError(f"unexpected URL: {url}")

        res_wrong = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=30,
            token="tok",
            run_git=fake_git,
            request_fn=wrong_label_api,
        )
        self.assertFalse(res_wrong.ok)
        self.assertIn("arch-approved", res_wrong.approval_message)

        # With human-applied `arch-approved` label by sole CODEOWNER alice -> PASS
        def labeled_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/30"):
                return {
                    "user": {"login": "alice", "type": "User"},
                    "labels": [{"name": "arch-approved"}],
                }, {}
            if "/pulls/30/reviews" in url:
                return [], {}
            if "/issues/30/events" in url:
                return [
                    {
                        "event": "labeled",
                        "label": {"name": "arch-approved"},
                        "actor": {"login": "alice", "type": "User"},
                    }
                ], {}
            if url.endswith("/collaborators/alice/permission"):
                return {"permission": "admin", "role_name": "admin"}, {}
            raise AssertionError(f"unexpected URL: {url}")

        res_ok = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=30,
            token="tok",
            run_git=fake_git,
            request_fn=labeled_api,
        )
        self.assertTrue(res_ok.ok, res_ok.approval_message)
        self.assertEqual(res_ok.approval_method, "solo-maintainer-label")

    def test_solo_maintainer_separates_ratchet_and_arch_labels(self) -> None:
        base_budget = json.dumps({"schema_version": 1, "profiles": {"pr": {"max_total_s": 300}}})
        head_budget = json.dumps({"schema_version": 1, "profiles": {"pr": {"max_total_s": 600}}})

        # 1. Pure numeric ratchet loosening requires `ratchet-approved`, NOT `arch-approved`.
        ratchet_git = make_fake_git(
            changed_files=["scripts/vmhost/rehearsal-budgets.json"],
            base_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "scripts/vmhost/rehearsal-budgets.json": base_budget,
            },
            head_files={
                ".github/CODEOWNERS": SAMPLE_CODEOWNERS,
                "scripts/vmhost/rehearsal-budgets.json": head_budget,
            },
        )

        def make_label_api(pr_num: int, labels: list[str]):
            def api(url: str, token: str, method: str = "GET", payload=None):
                if url.endswith(f"/pulls/{pr_num}"):
                    return {
                        "user": {"login": "alice", "type": "User"},
                        "labels": [{"name": lbl} for lbl in labels],
                    }, {}
                if f"/pulls/{pr_num}/reviews" in url:
                    return [], {}
                if f"/issues/{pr_num}/events" in url:
                    return [
                        {
                            "event": "labeled",
                            "label": {"name": lbl},
                            "actor": {"login": "alice", "type": "User"},
                        }
                        for lbl in labels
                    ], {}
                if url.endswith("/collaborators/alice/permission"):
                    return {"permission": "admin", "role_name": "admin"}, {}
                raise AssertionError(f"unexpected URL: {url}")

            return api

        res_arch_only = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=31,
            token="tok",
            run_git=ratchet_git,
            request_fn=make_label_api(31, ["arch-approved"]),
        )
        self.assertFalse(res_arch_only.ok)
        self.assertIn("ratchet-approved", res_arch_only.approval_message)

        res_ratchet_ok = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=31,
            token="tok",
            run_git=ratchet_git,
            request_fn=make_label_api(31, ["ratchet-approved"]),
        )
        self.assertTrue(res_ratchet_ok.ok, res_ratchet_ok.approval_message)

        # 2. Mixed PR (loosened ratchet + .ael/ edit) requires BOTH labels.
        solo_codeowners = "/.ael/ @alice\n/scripts/vmhost/rehearsal-budgets.json @alice\n"
        mixed_git = make_fake_git(
            changed_files=[".ael/system.k", "scripts/vmhost/rehearsal-budgets.json"],
            base_files={
                ".github/CODEOWNERS": solo_codeowners,
                "scripts/vmhost/rehearsal-budgets.json": base_budget,
            },
            head_files={
                ".github/CODEOWNERS": solo_codeowners,
                "scripts/vmhost/rehearsal-budgets.json": head_budget,
            },
        )
        res_mixed_missing_arch = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=32,
            token="tok",
            run_git=mixed_git,
            request_fn=make_label_api(32, ["ratchet-approved"]),
        )
        self.assertFalse(res_mixed_missing_arch.ok)
        self.assertIn("arch-approved", res_mixed_missing_arch.approval_message)

        res_mixed_both = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=32,
            token="tok",
            run_git=mixed_git,
            request_fn=make_label_api(32, ["ratchet-approved", "arch-approved"]),
        )
        self.assertTrue(res_mixed_both.ok, res_mixed_both.approval_message)

    def test_team_codeowner_checks_repo_permission(self) -> None:
        fake_git = make_fake_git(
            changed_files=[".ael/system.k"],
            base_files={".github/CODEOWNERS": "/.ael/ @org/architects\n"},
            head_files={".github/CODEOWNERS": "/.ael/ @org/architects\n"},
        )

        def write_perm_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/40"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/40/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "dana", "type": "User"},
                    }
                ], {}
            if url.endswith("/collaborators/dana/permission"):
                return {"permission": "write", "role_name": "maintain"}, {}
            raise AssertionError(f"unexpected URL: {url}")

        res_ok = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=40,
            token="tok",
            run_git=fake_git,
            request_fn=write_perm_api,
        )
        self.assertTrue(res_ok.ok, res_ok.approval_message)

        def triage_perm_api(url: str, token: str, method: str = "GET", payload=None):
            if url.endswith("/pulls/40"):
                return {"user": {"login": "contributor", "type": "User"}, "labels": []}, {}
            if "/pulls/40/reviews" in url:
                return [
                    {
                        "state": "APPROVED",
                        "commit_id": HEAD_SHA,
                        "user": {"login": "eve", "type": "User"},
                    }
                ], {}
            if url.endswith("/collaborators/eve/permission"):
                return {"permission": "read", "role_name": "triage"}, {}
            raise AssertionError(f"unexpected URL: {url}")

        res_fail = RG.evaluate_ratchet_guard(
            repo_root=Path("/tmp"),
            base_ref="base_sha",
            head_ref="HEAD",
            repo="org/repo",
            pr_number=40,
            token="tok",
            run_git=fake_git,
            request_fn=triage_perm_api,
        )
        self.assertFalse(res_fail.ok)

    def test_cli_writes_summary_and_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            summary_file = Path(tmp) / "summary.md"
            json_out = Path(tmp) / "result.json"
            fake_git = make_fake_git(
                changed_files=["README.md"],
                base_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
                head_files={".github/CODEOWNERS": SAMPLE_CODEOWNERS},
            )
            rc = RG.main(
                [
                    "--base",
                    "base_sha",
                    "--head",
                    "HEAD",
                    "--summary-file",
                    str(summary_file),
                    "--json-out",
                    str(json_out),
                ],
                run_git=fake_git,
                request_fn=no_api_calls,
            )
            self.assertEqual(rc, 0)
            self.assertIn("Monotonic Ratchet Guard: PASS", summary_file.read_text(encoding="utf-8"))
            data = json.loads(json_out.read_text(encoding="utf-8"))
            self.assertTrue(data["ok"])
            self.assertFalse(data["approval_required"])


if __name__ == "__main__":
    unittest.main()
