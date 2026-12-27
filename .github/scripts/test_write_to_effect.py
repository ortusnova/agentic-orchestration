#!/usr/bin/env python3
"""Unit and real-repository contract tests for check-write-to-effect.py."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = Path(__file__).resolve().parent / "check-write-to-effect.py"


def load_module():
    spec = importlib.util.spec_from_file_location("check_write_to_effect", SCRIPT_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["check_write_to_effect"] = mod
    spec.loader.exec_module(mod)
    return mod


MOD = load_module()


def write_fixture(
    root: Path,
    *,
    routes_go: str,
    ael_system_k: str,
    runtime_files: dict[str, str] | None = None,
) -> None:
    catalog_path = root / MOD.CATALOG_ROUTES_REL
    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    catalog_path.write_text(routes_go, encoding="utf-8")

    ael_path = root / MOD.AEL_SYSTEM_REL
    ael_path.parent.mkdir(parents=True, exist_ok=True)
    ael_path.write_text(ael_system_k, encoding="utf-8")

    for rel, content in (runtime_files or {}).items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


SAMPLE_ROUTES = """package apihttp

func RegisterCatalogRoutes(mux *http.ServeMux) {
    mux.Handle("GET /api/v1/catalog/widgets", protect(h.handleListWidgets, domain.RoleOperator, false, false, "catalog.widget.list"))
    mux.Handle("POST /api/v1/catalog/widgets", protect(h.handleCreateWidget, domain.RoleApprover, false, true, "catalog.widget.create"))
}

func (h *catalogHandler) handleListWidgets(w http.ResponseWriter, r *http.Request) {
    _, _ = repos.Catalog.ListWidgets(r.Context())
}

func (h *catalogHandler) handleCreateWidget(w http.ResponseWriter, r *http.Request) {
    _, _ = repos.Catalog.CreateWidget(r.Context())
}
"""


class WriteToEffectTests(unittest.TestCase):
    def test_real_repository_passes_and_tracks_provider_routes_gap(self) -> None:
        audits, errors = MOD.audit_repository(REPO_ROOT)
        self.assertEqual(errors, [])
        by_name = {a.resource: a for a in audits}
        # All wired resources must have live runtime consumers outside CRUD.
        for wired in ("flows", "projects", "repositories", "workclasses", "usage", "quotas"):
            self.assertIn(wired, by_name)
            self.assertTrue(
                by_name[wired].runtime_consumers,
                f"expected runtime consumers for {wired}",
            )
        # provider_routes is explicitly tracked as an AEL gap until Part 2 wires it.
        self.assertIn("provider_routes", by_name)
        self.assertEqual(by_name["provider_routes"].runtime_consumers, ())

    def test_dead_end_resource_without_ael_gap_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_fixture(
                root,
                routes_go=SAMPLE_ROUTES,
                ael_system_k='impl.Bind(ref.invariant("write_to_effect_control_plane_wiring")) {\n    verified_by = []\n}\n',
                # Store files, onboarding CRUD routes, and _test.go files MUST NOT count as runtime consumers.
                runtime_files={
                    "control-plane/internal/api/store/tenant/widgets.go": "package tenant\nfunc x() { repos.Catalog.ListWidgets(ctx) }\n",
                    "control-plane/internal/api/http/onboarding_routes.go": "package apihttp\nfunc x() { repos.Catalog.ListWidgets(ctx) }\n",
                    "control-plane/cmd/ao-control/widgets_test.go": "package main\nfunc TestX() { repos.Catalog.ListWidgets(ctx) }\n",
                },
            )
            _, errors = MOD.audit_repository(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("dead-end control-plane resource 'widgets'", errors[0])

    def test_wired_runtime_consumer_passes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_fixture(
                root,
                routes_go=SAMPLE_ROUTES,
                ael_system_k='impl.Bind(ref.invariant("write_to_effect_control_plane_wiring")) {\n    verified_by = []\n}\n',
                runtime_files={
                    "control-plane/cmd/ao-control/runtime.go": "package main\nfunc wire() { repos.Catalog.ListWidgets(ctx) }\n",
                },
            )
            audits, errors = MOD.audit_repository(root)
            self.assertEqual(errors, [])
            self.assertEqual(audits[0].runtime_consumers, ("control-plane/cmd/ao-control/runtime.go",))

    def test_stale_ael_gap_fails_closed_once_wired(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_fixture(
                root,
                routes_go=SAMPLE_ROUTES,
                ael_system_k=(
                    'impl.Bind(ref.invariant("write_to_effect_control_plane_wiring")) {\n'
                    '    unverified = [impl.Gap { reason = "widgets: pending runtime wiring" }]\n'
                    "}\n"
                ),
                runtime_files={
                    "control-plane/cmd/ao-control/runtime.go": "package main\nfunc wire() { repos.Catalog.ListWidgets(ctx) }\n",
                },
            )
            _, errors = MOD.audit_repository(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("stale AEL impl.Gap for 'widgets'", errors[0])

    def test_unknown_ael_gap_tag_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_fixture(
                root,
                routes_go=SAMPLE_ROUTES,
                ael_system_k=(
                    'impl.Bind(ref.invariant("write_to_effect_control_plane_wiring")) {\n'
                    '    unverified = [impl.Gap { reason = "ghost_table: nonexistent" }]\n'
                    "}\n"
                ),
                runtime_files={
                    "control-plane/cmd/ao-control/runtime.go": "package main\nfunc wire() { repos.Catalog.ListWidgets(ctx) }\n",
                },
            )
            _, errors = MOD.audit_repository(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("unknown AEL impl.Gap tag 'ghost_table'", errors[0])


if __name__ == "__main__":
    unittest.main()
