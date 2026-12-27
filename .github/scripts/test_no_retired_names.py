#!/usr/bin/env python3
"""Unit tests for .github/scripts/check-no-retired-names.py."""

from __future__ import annotations

import importlib.util
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent / "check-no-retired-names.py"
TEST_PATH = pathlib.Path(__file__).resolve()
REPO_ROOT = SCRIPT_PATH.parents[2]
BANNED = "sor" + "tie"


def _load_guard_module():
    spec = importlib.util.spec_from_file_location("check_no_retired_names", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


GUARD = _load_guard_module()


def _init_git_repo(root: pathlib.Path, files: dict[str, str]) -> None:
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    for rel, content in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "--", *files.keys()], check=True)


class CheckNoRetiredNamesTests(unittest.TestCase):
    def test_clean_repo_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            _init_git_repo(
                root,
                {
                    "README.md": "ao-control and worker-daemon run on Hatchet.\n",
                    "pkg/sample.go": "package sample\nconst EnvRule = \"AO_RULE\"\n",
                },
            )
            self.assertEqual(GUARD.scan_repo(root), [])
            self.assertEqual(GUARD.main(["--root", str(root)]), 0)

    def test_content_matches_case_insensitively_and_inside_identifiers(self) -> None:
        cases = [
            ("lowercase", f"retired {BANNED} reference\n"),
            ("titlecase", f"Legacy {BANNED.title()} worker\n"),
            ("env_var", f"export {BANNED.upper()}_RULE=build\n"),
            ("header", f"X-{BANNED.title()}-Worker-Identity\n"),
            ("dotdir", f"path := \".{BANNED}/status\"\n"),
        ]
        for label, body in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                root = pathlib.Path(tmp)
                _init_git_repo(root, {"a.txt": body})
                errors = GUARD.scan_repo(root)
                self.assertEqual(len(errors), 1, errors)
                self.assertIn("a.txt", errors[0])
                self.assertIn("lines [1]", errors[0])
                self.assertEqual(GUARD.main(["--root", str(root)]), 1)

    def test_filename_match_fails_closed_even_when_body_clean(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            bad_name = f"deploy/pack/git-credential-{BANNED}-github"
            _init_git_repo(root, {bad_name: "#!/bin/sh\necho ok\n"})
            errors = GUARD.scan_repo(root)
            self.assertEqual(len(errors), 1, errors)
            self.assertIn("file path contains retired orchestrator name", errors[0])

    def test_non_git_directory_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "clean.txt").write_text("clean\n", encoding="utf-8")
            with self.assertRaises(RuntimeError):
                GUARD.scan_repo(root)
            self.assertEqual(GUARD.main(["--root", str(root)]), 1)

    def test_guard_and_test_files_have_zero_literal_matches(self) -> None:
        script_rel = SCRIPT_PATH.relative_to(REPO_ROOT).as_posix()
        test_rel = TEST_PATH.relative_to(REPO_ROOT).as_posix()
        self.assertEqual(GUARD.scan_file(REPO_ROOT, script_rel), [])
        self.assertEqual(GUARD.scan_file(REPO_ROOT, test_rel), [])

    def test_real_repo_passes(self) -> None:
        self.assertEqual(GUARD.scan_repo(REPO_ROOT), [])
        self.assertEqual(GUARD.main(["--root", str(REPO_ROOT)]), 0)


if __name__ == "__main__":
    unittest.main()
