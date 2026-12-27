#!/usr/bin/env python3
"""Adversarial unit tests for .github/scripts/check-golangci-parity.py."""

from __future__ import annotations

import importlib.util
import pathlib
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().parent / "check-golangci-parity.py"
REPO_ROOT = SCRIPT_PATH.parents[2]


def _load_parity_module():
    spec = importlib.util.spec_from_file_location("check_golangci_parity", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


PARITY = _load_parity_module()


class CheckGolangciParityTests(unittest.TestCase):
    def _write_module_cfg(self, tmp: str, mod: str, content: str) -> pathlib.Path:
        root = pathlib.Path(tmp)
        cfg_dir = root / mod
        cfg_dir.mkdir(parents=True, exist_ok=True)
        (cfg_dir / ".golangci.yml").write_text(content, encoding="utf-8")
        return root

    def _real_cfg(self, mod: str) -> str:
        return (REPO_ROOT / mod / ".golangci.yml").read_text(encoding="utf-8")

    def test_real_repo_passes_parity(self) -> None:
        modules = PARITY.discover_go_modules(REPO_ROOT)
        self.assertEqual(len(modules), 13, f"unexpected modules: {modules}")
        for mod in modules:
            errors = PARITY.check_module_config(REPO_ROOT, mod)
            self.assertEqual(errors, [], f"{mod} failed parity: {errors}")

    def test_missing_golangci_yml_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "new-mod").mkdir()
            errors = PARITY.check_module_config(root, "new-mod")
            self.assertTrue(any("missing .golangci.yml" in e for e in errors), errors)

    def test_bypass_dropping_contextcheck_or_spancheck_rejected(self) -> None:
        base = self._real_cfg("org-context")
        for linter in ("contextcheck", "spancheck"):
            with self.subTest(linter=linter), tempfile.TemporaryDirectory() as tmp:
                mutated = base.replace(f"    - {linter}\n", "", 1)
                self.assertNotEqual(mutated, base)
                root = self._write_module_cfg(tmp, "org-context", mutated)
                errors = PARITY.check_module_config(root, "org-context")
                self.assertTrue(
                    any(linter in e for e in errors),
                    f"expected dropping {linter} to fail parity, got: {errors}",
                )

    def test_bypass_linters_disable_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "  default: standard\n",
            "  default: standard\n  disable:\n    - gosec\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("disallowed key(s): disable" in e for e in errors), errors)

    def test_bypass_top_level_run_tests_false_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base + "\nrun:\n  tests: false\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("top-level contains disallowed key(s): run" in e for e in errors), errors)

    def test_bypass_exclusions_paths_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "  exclusions:\n    rules:\n",
            "  exclusions:\n    paths:\n      - internal/.*\n    rules:\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("linters.exclusions contains disallowed key(s): paths" in e for e in errors), errors)

    def test_bypass_exclusions_presets_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "  exclusions:\n    rules:\n",
            "  exclusions:\n    presets:\n      - comments\n    rules:\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("linters.exclusions contains disallowed key(s): presets" in e for e in errors), errors)

    def test_bypass_exclusions_generated_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "  exclusions:\n    rules:\n",
            "  exclusions:\n    generated: lax\n    rules:\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(
                any("linters.exclusions contains disallowed key(s): generated" in e for e in errors), errors
            )

    def test_bypass_gosec_excludes_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "    govet:\n",
            "    gosec:\n      excludes:\n        - G204\n    govet:\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("linters.settings contains disallowed key(s): gosec" in e for e in errors), errors)

    def test_bypass_nolintlint_allow_no_explanation_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "      allow-unused: false\n",
            "      allow-unused: false\n      allow-no-explanation:\n        - gosec\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(
                any("linters.settings.nolintlint contains disallowed key(s): allow-no-explanation" in e for e in errors),
                errors,
            )

    def test_bypass_errcheck_ignore_or_exclude_functions_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "      check-type-assertions: true\n",
            "      check-type-assertions: true\n      exclude-functions:\n        - fmt.Fprintf\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(
                any("linters.settings.errcheck contains disallowed key(s): exclude-functions" in e for e in errors),
                errors,
            )

    def test_bypass_depguard_files_tampering_control_plane_rejected(self) -> None:
        base = self._real_cfg("control-plane")
        mutated = base.replace(
            '            - "!**/internal/api/store/*.go"\n            - "!$test"\n',
            '            - "!**/internal/api/store/*.go"\n            - "!**/internal/api/store/tenant/*.go"\n            - "!$test"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "control-plane", mutated)
            errors = PARITY.check_module_config(root, "control-plane")
            self.assertTrue(
                any("no-sql-drivers-outside-store-root.files drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_no_authtest_in_prod_tampering_rejected(self) -> None:
        base = self._real_cfg("control-plane")
        mutated = base.replace(
            '        no-authtest-in-prod:\n          files:\n            - "**/*.go"\n            - "!$test"\n',
            '        no-authtest-in-prod:\n          files:\n            - "**/*.go"\n            - "!**/internal/api/http/*.go"\n            - "!$test"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "control-plane", mutated)
            errors = PARITY.check_module_config(root, "control-plane")
            self.assertTrue(
                any("no-authtest-in-prod.files drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_http_no_direct_store_repos_tampering_rejected(self) -> None:
        base = self._real_cfg("control-plane")
        mutated = base.replace(
            '            - "**/internal/api/http/**/*.go"\n            - "!$test"\n',
            '            - "**/internal/api/http/**/*.go"\n            - "!**/internal/api/http/routes.go"\n            - "!$test"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "control-plane", mutated)
            errors = PARITY.check_module_config(root, "control-plane")
            self.assertTrue(
                any("http-no-direct-store-repos.files drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_domain_stdlib_only_tampering_rejected(self) -> None:
        base = self._real_cfg("control-plane")
        mutated = base.replace(
            '            - $gostd\n',
            '            - $gostd\n            - github.com/jackc/pgx/v5\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "control-plane", mutated)
            errors = PARITY.check_module_config(root, "control-plane")
            self.assertTrue(
                any("domain-stdlib-only.allow drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_files_tampering_worker_daemon_rejected(self) -> None:
        base = self._real_cfg("worker-daemon")
        mutated = base.replace(
            '            - "**/internal/machine/**/*.go"\n',
            '            - "**/internal/machine/**/*.go"\n            - "!**/internal/machine/smolvm.go"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "worker-daemon", mutated)
            errors = PARITY.check_module_config(root, "worker-daemon")
            self.assertTrue(any("machine-no-workclass.files drifted" in e for e in errors), errors)

    def test_bypass_depguard_hatchet_protocol_encapsulation_tampering_rejected(self) -> None:
        base = self._real_cfg("worker-daemon")
        mutated = base.replace(
            '            - "!**/internal/hatchetprotocol/**/*.go"\n',
            '            - "!**/internal/hatchetprotocol/**/*.go"\n            - "!**/internal/steward/*.go"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "worker-daemon", mutated)
            errors = PARITY.check_module_config(root, "worker-daemon")
            self.assertTrue(
                any("hatchet-protocol-encapsulation.files drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_hatchet_no_deliverable_tampering_rejected(self) -> None:
        base = self._real_cfg("worker-daemon")
        mutated = base.replace(
            '            - "**/internal/hatchet/**/*.go"\n            - "!$test"\n',
            '            - "**/internal/hatchet/**/*.go"\n            - "!**/internal/hatchet/actions.go"\n            - "!$test"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "worker-daemon", mutated)
            errors = PARITY.check_module_config(root, "worker-daemon")
            self.assertTrue(
                any("hatchet-no-deliverable.files drifted" in e for e in errors), errors
            )

    def test_bypass_depguard_files_tampering_pkg_workclass_rejected(self) -> None:
        base = self._real_cfg("pkg/workclass")
        mutated = base.replace(
            '            - "**/*.go"\n',
            '            - "**/*.go"\n            - "!**/overlay.go"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "pkg/workclass", mutated)
            errors = PARITY.check_module_config(root, "pkg/workclass")
            self.assertTrue(any("stdlib-only.files drifted" in e for e in errors), errors)

    def test_bypass_depguard_files_tampering_pkg_httpx_rejected(self) -> None:
        base = self._real_cfg("pkg/httpx")
        mutated = base.replace(
            '            - "**/*.go"\n',
            '            - "**/*.go"\n            - "!**/client.go"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "pkg/httpx", mutated)
            errors = PARITY.check_module_config(root, "pkg/httpx")
            self.assertTrue(any("stdlib-only.files drifted" in e for e in errors), errors)

    def test_bypass_depguard_files_tampering_pkg_secret_rejected(self) -> None:
        base = self._real_cfg("pkg/secret")
        mutated = base.replace(
            '            - "**/*.go"\n',
            '            - "**/*.go"\n            - "!**/redactor.go"\n',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "pkg/secret", mutated)
            errors = PARITY.check_module_config(root, "pkg/secret")
            self.assertTrue(any("stdlib-only.files drifted" in e for e in errors), errors)

    def test_bypass_duplicate_yaml_keys_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "      allow-unused: false\n",
            "      allow-unused: false\n      allow-unused: true\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("duplicate YAML key" in e for e in errors), errors)

    def test_bypass_flow_style_yaml_list_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base.replace(
            "    modernize:\n      disable:\n        # omitzero changes how struct-typed fields marshal to JSON.\n        - omitzero\n",
            "    modernize:\n      disable: [omitzero, any]\n",
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(any("flow-style YAML collections are forbidden" in e for e in errors), errors)

    def test_bypass_flow_style_yaml_map_rejected(self) -> None:
        base = self._real_cfg("org-context")
        mutated = base + "\nissues: {max-issues-per-linter: 99}\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = self._write_module_cfg(tmp, "org-context", mutated)
            errors = PARITY.check_module_config(root, "org-context")
            self.assertTrue(
                any(
                    "flow-style YAML collections are forbidden" in e or "duplicate YAML key" in e
                    for e in errors
                ),
                errors,
            )


if __name__ == "__main__":
    unittest.main()
