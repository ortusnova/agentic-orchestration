#!/usr/bin/env python3
"""Offline unit tests for .github/scripts/ci-changes.py."""

from __future__ import annotations

import datetime as dt
import importlib.util
import os
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().with_name("ci-changes.py")
SPEC = importlib.util.spec_from_file_location("ci_changes", SCRIPT_PATH)
assert SPEC and SPEC.loader
ci_changes = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci_changes)


def git(cwd: str, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin:/usr/local/bin"),
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
    )
    return res.stdout.strip()


def write(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


class TestCIChanges(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = pathlib.Path(self.tmp.name)
        git(str(self.repo), "init", "-b", "main")
        for d in ["pkg/workclass", "pkg/openspec", "acp-broker", "control-plane", "smol-builder", "worker-daemon", "workbench", "org-context", "deploy", "specs"]:
            write(self.repo / d / "README.md", f"{d}\n")
        write(self.repo / "LICENSE", "AGPL\n")
        write(self.repo / "Makefile", "all:\n")
        write(self.repo / "go.work", "go 1.27.3\n")
        write(self.repo / ".github" / "workflows" / "ci.yml", "name: CI\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "init")
        self.main_sha = git(str(self.repo), "rev-parse", "HEAD")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_push_runs_everything(self) -> None:
        plan = ci_changes.build_plan(repo_dir=str(self.repo), event_name="push")
        self.assertTrue(all(v["run"] is True for v in plan.values()))

    def test_worker_daemon_only_pr_skips_control_plane_and_siblings(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/wd")
        write(self.repo / "worker-daemon" / "internal" / "deliverable" / "x.go", "package d\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "wd change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(plan["worker-daemon"]["run"])
        self.assertTrue(plan["deploy"]["run"])  # deploy tests build worker-daemon
        self.assertTrue(plan["control-plane-live"]["run"])  # lean worker image includes all of worker-daemon
        self.assertFalse(plan["pkg/workclass"]["run"])
        self.assertFalse(plan["acp-broker"]["run"])
        self.assertFalse(plan["control-plane"]["run"])
        self.assertFalse(plan["pkg/openspec"]["run"])
        self.assertFalse(plan["smol-builder"]["run"])
        self.assertFalse(plan["workbench"]["run"])
        self.assertFalse(plan["org-context"]["run"])
        self.assertFalse(plan["repo"]["run"])

    def test_org_context_only_pr_runs_org_context_and_images_only(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/orgctx")
        write(self.repo / "org-context" / "src" / "org_context" / "indexer.py", "# indexer\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "org-context change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(plan["org-context"]["run"])
        self.assertTrue(plan["control-plane-live"]["run"])
        self.assertFalse(plan["pkg/workclass"]["run"])
        self.assertFalse(plan["acp-broker"]["run"])
        self.assertFalse(plan["control-plane"]["run"])
        self.assertFalse(plan["pkg/openspec"]["run"])
        self.assertFalse(plan["smol-builder"]["run"])
        self.assertFalse(plan["worker-daemon"]["run"])
        self.assertFalse(plan["workbench"]["run"])
        self.assertFalse(plan["deploy"]["run"])
        self.assertFalse(plan["repo"]["run"])

    def test_pkg_workclass_pr_triggers_dependents_and_live(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/pkg-wc")
        write(self.repo / "pkg" / "workclass" / "schema.go", "package workclass\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "pkg/workclass change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(plan["pkg/workclass"]["run"])
        self.assertFalse(plan["pkg/openspec"]["run"])
        self.assertTrue(plan["control-plane"]["run"])
        self.assertTrue(plan["worker-daemon"]["run"])
        self.assertTrue(plan["control-plane-live"]["run"])
        self.assertTrue(plan["deploy"]["run"])
        self.assertFalse(plan["acp-broker"]["run"])
        self.assertFalse(plan["smol-builder"]["run"])
        self.assertFalse(plan["workbench"]["run"])
        self.assertFalse(plan["org-context"]["run"])
        self.assertFalse(plan["repo"]["run"])

    def test_fix_push_reuses_passing_run_for_unchanged_components(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/fix")
        write(self.repo / "control-plane" / "Makefile", "all:\n")
        write(self.repo / "smol-builder" / "x.go", "package d // v1\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "c1")
        c1_sha = git(str(self.repo), "rev-parse", "HEAD")

        write(self.repo / "smol-builder" / "x.go", "package d // v2\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "c2 fix lint")
        c2_sha = git(str(self.repo), "rev-parse", "HEAD")

        created_at = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

        def fake_api(path: str) -> dict:
            if "workflows/ci.yml/runs" in path:
                return {
                    "workflow_runs": [
                        {
                            "id": 9001,
                            "head_sha": c1_sha,
                            "head_branch": "pr/fix",
                            "head_repository": {"full_name": "o/r"},
                            "pull_requests": [{"number": 42}],
                            "created_at": created_at,
                        }
                    ]
                }
            if "runs/9001/jobs" in path:
                return {
                    "jobs": [
                        {
                            "name": "Control plane (lean images, pins, live integration)",
                            "status": "completed",
                            "conclusion": "success",
                        },
                        {
                            "name": "Go (control-plane)",
                            "status": "completed",
                            "conclusion": "success",
                        },
                        {
                            "name": "Go (smol-builder)",
                            "status": "completed",
                            "conclusion": "failure",
                        },
                    ]
                }
            raise AssertionError(f"unexpected path: {path}")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            repo="o/r",
            current_run_id="9002",
            pr_number=42,
            base_sha=self.main_sha,
            head_sha=c2_sha,
            head_ref="pr/fix",
            head_repo="o/r",
            gh_api_fn=fake_api,
        )
        self.assertTrue(plan["smol-builder"]["run"])
        self.assertFalse(plan["control-plane-live"]["run"])
        self.assertIn("9001", str(plan["control-plane-live"]["reason"]))
        self.assertFalse(plan["control-plane"]["run"])
        self.assertIn("9001", str(plan["control-plane"]["reason"]))

    def test_acp_broker_only_pr_triggers_acp_broker_and_control_plane_live(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/acp-broker")
        write(self.repo / "acp-broker" / "cmd" / "acp-broker" / "main.go", "package main\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "acp-broker change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(plan["acp-broker"]["run"])
        self.assertTrue(plan["control-plane-live"]["run"])
        self.assertFalse(plan["control-plane"]["run"])
        self.assertFalse(plan["worker-daemon"]["run"])
        self.assertFalse(plan["smol-builder"]["run"])
        self.assertFalse(plan["org-context"]["run"])
        self.assertFalse(plan["workbench"]["run"])
        self.assertFalse(plan["deploy"]["run"])
        self.assertFalse(plan["repo"]["run"])

    def test_ci_workflow_edit_invalidates_all_jobs(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/ci")
        write(self.repo / ".github" / "workflows" / "ci.yml", "name: CI v2\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "ci change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(all(v["run"] is True for v in plan.values()))

    def test_merge_commit_and_main_advancing_safety(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/merge")
        write(self.repo / "control-plane" / "a.txt", "v1\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "pr c1")
        c1_sha = git(str(self.repo), "rev-parse", "HEAD")

        write(self.repo / "worker-daemon" / "b.txt", "v2\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "pr c2")
        c2_sha = git(str(self.repo), "rev-parse", "HEAD")

        # Advance main on control-plane AFTER the passing run timestamp -> must NOT skip control-plane.
        git(str(self.repo), "checkout", "main")
        write(self.repo / "control-plane" / "main.txt", "changed on main\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "main change")
        main_new_sha = git(str(self.repo), "rev-parse", "HEAD")

        # Simulate GitHub's refs/pull/N/merge commit (HEAD^1=main, HEAD^2=c2_sha).
        git(str(self.repo), "checkout", "-b", "merge-sim", main_new_sha)
        git(str(self.repo), "merge", "--no-ff", "-m", "merge pr", c2_sha)

        past_run_time = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ")

        def fake_api(path: str) -> dict:
            if "workflows/ci.yml/runs" in path:
                return {
                    "workflow_runs": [
                        {
                            "id": 777,
                            "head_sha": c1_sha,
                            "head_branch": "pr/merge",
                            "head_repository": {"full_name": "o/r"},
                            "pull_requests": [{"number": 99}],
                            "created_at": past_run_time,
                        }
                    ]
                }
            if "runs/777/jobs" in path:
                return {
                    "jobs": [
                        {
                            "name": "Control plane (lean images, pins, live integration)",
                            "status": "completed",
                            "conclusion": "success",
                        }
                    ]
                }
            raise AssertionError(path)

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            repo="o/r",
            current_run_id="778",
            pr_number=99,
            base_sha=self.main_sha,
            head_sha=c2_sha,
            head_ref="pr/merge",
            head_repo="o/r",
            gh_api_fn=fake_api,
        )
        self.assertTrue(plan["control-plane-live"]["run"])

    def test_pkg_openspec_pr_runs_pkg_openspec_and_consumers(self) -> None:
        git(str(self.repo), "checkout", "-b", "pr/openspec")
        write(self.repo / "pkg" / "openspec" / "validate.go", "package openspec\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "pkg/openspec change")
        head_sha = git(str(self.repo), "rev-parse", "HEAD")

        plan = ci_changes.build_plan(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=head_sha,
            gh_api_fn=lambda _: {"workflow_runs": []},
        )
        self.assertTrue(plan["pkg/openspec"]["run"])
        self.assertFalse(plan["pkg/workclass"]["run"])
        self.assertTrue(plan["control-plane"]["run"])
        self.assertTrue(plan["worker-daemon"]["run"])
        self.assertTrue(plan["control-plane-live"]["run"])
        self.assertFalse(plan["acp-broker"]["run"])
        self.assertFalse(plan["smol-builder"]["run"])
        self.assertFalse(plan["workbench"]["run"])
        self.assertFalse(plan["org-context"]["run"])
        self.assertFalse(plan["repo"]["run"])

    def test_egress_live_harness_edit_triggers_control_plane_live_and_deploy(self) -> None:
        for rel in ("deploy/test-egress-live.sh", "deploy/nono-version.sh"):
            with self.subTest(path=rel):
                branch = "pr/" + pathlib.Path(rel).stem
                git(str(self.repo), "checkout", "-b", branch, self.main_sha)
                write(self.repo / rel, "#!/usr/bin/env bash\n")
                git(str(self.repo), "add", "-A")
                git(str(self.repo), "commit", "-m", f"update {rel}")
                head_sha = git(str(self.repo), "rev-parse", "HEAD")

                plan = ci_changes.build_plan(
                    repo_dir=str(self.repo),
                    event_name="pull_request",
                    base_sha=self.main_sha,
                    head_sha=head_sha,
                    gh_api_fn=lambda _: {"workflow_runs": []},
                )
                self.assertTrue(plan["control-plane-live"]["run"])
                self.assertTrue(plan["deploy"]["run"])
                self.assertFalse(plan["control-plane"]["run"])
                self.assertFalse(plan["worker-daemon"]["run"])
                self.assertFalse(plan["org-context"]["run"])
                self.assertFalse(plan["workbench"]["run"])

    def test_e2e_kind_cli_and_workflow_single_source_of_truth(self) -> None:
        for idx, rel in enumerate(
            (
                "deploy/envfile/validate.go",
                "deploy/workflow/check.go",
                "deploy/nono-version.sh",
                "deploy/test-egress-live.sh",
                "acp-broker/cmd/acp-broker/main.go",
                "deploy/kind/dev.sh",
            )
        ):
            with self.subTest(path=rel):
                git(str(self.repo), "checkout", "-b", f"pr/e2e-{idx}", self.main_sha)
                write(self.repo / rel, "// changed\n")
                git(str(self.repo), "add", "-A")
                git(str(self.repo), "commit", "-m", f"change {rel}")
                head_sha = git(str(self.repo), "rev-parse", "HEAD")

                out_file = self.repo / f"gh_out_{idx}.txt"
                prev_out = os.environ.get("GITHUB_OUTPUT")
                prev_ev = os.environ.get("GITHUB_EVENT_NAME")
                try:
                    os.environ["GITHUB_OUTPUT"] = str(out_file)
                    os.environ["GITHUB_EVENT_NAME"] = "pull_request"
                    rc = ci_changes.main(
                        [
                            "--e2e-kind",
                            "--repo-dir",
                            str(self.repo),
                            "--base",
                            self.main_sha,
                            "--head",
                            head_sha,
                        ]
                    )
                finally:
                    if prev_out is None:
                        os.environ.pop("GITHUB_OUTPUT", None)
                    else:
                        os.environ["GITHUB_OUTPUT"] = prev_out
                    if prev_ev is None:
                        os.environ.pop("GITHUB_EVENT_NAME", None)
                    else:
                        os.environ["GITHUB_EVENT_NAME"] = prev_ev

                self.assertEqual(rc, 0)
                self.assertEqual(out_file.read_text(encoding="utf-8").strip(), "run=true")

        # Docs-only PR skips e2e-kind cleanly.
        git(str(self.repo), "checkout", "-b", "pr/e2e-docs-only", self.main_sha)
        write(self.repo / "docs" / "README.md", "# docs\n")
        git(str(self.repo), "add", "-A")
        git(str(self.repo), "commit", "-m", "docs only")
        docs_head = git(str(self.repo), "rev-parse", "HEAD")
        should_run, matched, _ = ci_changes.build_e2e_kind_decision(
            repo_dir=str(self.repo),
            event_name="pull_request",
            base_sha=self.main_sha,
            head_sha=docs_head,
        )
        self.assertFalse(should_run)
        self.assertEqual(matched, [])

        # Workflow delegates directly to ci-changes.py --e2e-kind (single source of truth).
        workflow_path = pathlib.Path(__file__).resolve().parents[1] / "workflows" / "e2e-kind.yml"
        workflow_text = workflow_path.read_text(encoding="utf-8")
        self.assertIn("python3 .github/scripts/ci-changes.py --e2e-kind", workflow_text)


class TestNoPersonalHostnames(unittest.TestCase):
    def test_checked_suffixes_and_prefixes_case_insensitive(self) -> None:
        script = pathlib.Path(__file__).resolve().with_name("check-no-personal-hostnames.py")
        spec = importlib.util.spec_from_file_location("check_no_personal_hostnames", script)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        for checked in (
            ".ael/ontology.k",
            "control-plane/features/ao_config.feature",
            ".ael/external-deps-allowlist.txt",
            "deploy/caddy.conf",
            "deploy/sample.env",
            "control-plane/images/ao-control.Dockerfile",
            "control-plane/images/ao-control.dockerfile",
            "deploy/kind/fixtures/fake-git/Dockerfile",
            "deploy/kind/fixtures/fake-git/dockerfile.dev",
            "Makefile",
            "control-plane/makefile",
            "docs/REVIEW_BASELINE.MD",
        ):
            self.assertTrue(mod._is_checked_file(checked), f"expected {checked} to be checked")

        for skipped in (
            ".github/CODEOWNERS",
            ".github/scripts/check-no-personal-hostnames.py",
            "specs/openspec/specs/foo.md",
            "assets/logo.png",
        ):
            self.assertFalse(mod._is_checked_file(skipped), f"expected {skipped} to be skipped")


if __name__ == "__main__":
    unittest.main()
