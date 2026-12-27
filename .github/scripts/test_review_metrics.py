#!/usr/bin/env python3
"""Unit tests for .github/scripts/review-metrics.py."""

from __future__ import annotations

import importlib.util
import pathlib
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().with_name("review-metrics.py")
SPEC = importlib.util.spec_from_file_location("review_metrics", SCRIPT_PATH)
assert SPEC and SPEC.loader
RM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RM)


class ReviewMetricsTests(unittest.TestCase):
    def test_parse_added_lines_tracks_file_and_line_numbers(self) -> None:
        diff = "\n".join(
            [
                "diff --git a/control-plane/internal/api/http/foo.go b/control-plane/internal/api/http/foo.go",
                "--- a/control-plane/internal/api/http/foo.go",
                "+++ b/control-plane/internal/api/http/foo.go",
                "@@ -10,0 +11,2 @@ func foo() {",
                "+//nolint:gosec // G204: example",
                "+_ = doSomething()",
            ]
        )
        added = RM.parse_added_lines(diff)
        self.assertEqual(len(added), 2)
        self.assertEqual(added[0]["file"], "control-plane/internal/api/http/foo.go")
        self.assertEqual(added[0]["line"], 11)
        self.assertEqual(added[1]["line"], 12)

    def test_scan_diff_anti_bypass_detects_violations_and_ignores_bounded_without_cancel(self) -> None:
        added = [
            {"file": "control-plane/internal/api/http/h.go", "line": 10, "text": "x := 1 //nolint:gosec"},
            {"file": "control-plane/internal/api/http/h.go", "line": 11, "text": "\t_ = w.Write(b)"},
            {"file": "control-plane/internal/api/http/h.go", "line": 12, "text": "\tctx := context.WithoutCancel(r.Context())"},
            {"file": "control-plane/internal/api/http/h.go", "line": 13, "text": "\tctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), time.Second)"},
            {"file": "control-plane/internal/api/http/h.go", "line": 14, "text": "\tif !cfg.MultiTenant {"},
            {"file": "control-plane/internal/api/http/h.go", "line": 15, "text": "\thttp.Error(w, err.Error(), http.StatusInternalServerError)"},
            {"file": "control-plane/internal/api/store/pg_test.go", "line": 20, "text": "\tt.Skip(\"no db\")"},
            {"file": "tools/archlint/analyzers/testdata/src/foo/foo.go", "line": 5, "text": "\t_ = err"},
        ]
        res = RM.scan_diff_anti_bypass(added)
        self.assertEqual(len(res["new_nolint"]), 1)
        self.assertEqual(len(res["new_blank_error_discards"]), 1)
        self.assertEqual(len(res["new_t_skip"]), 1)
        self.assertEqual(len(res["new_unbounded_without_cancel"]), 1)
        self.assertEqual(res["new_unbounded_without_cancel"][0]["line"], 12)
        self.assertEqual(len(res["new_legacy_multitenant_symbols"]), 1)
        self.assertEqual(len(res["new_raw_http_err_leaks"]), 1)

    def test_scan_governance_deltas(self) -> None:
        changed = [
            ".ael/system.k",
            "control-plane/.golangci.yml",
            "docs/go-architecture-conventions.md",
            "control-plane/internal/api/service/catalog_service.go",
            "control-plane/internal/archtest/arch_test.go",
        ]
        added = [
            {
                "file": "control-plane/internal/archtest/arch_test.go",
                "line": 55,
                "text": '\t"GET /api/new": "public", // explicitPublicOrCustomAuthRoutes',
            }
        ]
        deltas = RM.scan_governance_deltas(changed, added)
        self.assertEqual(
            deltas["touched_protected_paths"],
            [
                ".ael/system.k",
                "control-plane/.golangci.yml",
                "control-plane/internal/archtest/arch_test.go",
                "docs/go-architecture-conventions.md",
            ],
        )
        self.assertEqual(len(deltas["archtest_allowlist_edits"]), 1)

    def test_parse_archlint_json_stream_handles_multiple_objects(self) -> None:
        stream = (
            '{"pkg/a":{"outboundhttp":[{"posn":"a.go:10:2","message":"bad client"}]}}\n'
            '{"pkg/b":{"httperrleak":[{"posn":"b.go:22:5","message":"raw err"}]}}\n'
        )
        parsed = RM.parse_archlint_json_stream(stream)
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0]["analyzer"], "outboundhttp")
        self.assertEqual(parsed[1]["analyzer"], "httperrleak")

    def test_detect_newly_exported_zero_caller_internals(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            pkg_a = root / "control-plane" / "internal" / "foo"
            pkg_b = root / "control-plane" / "cmd" / "app"
            pkg_a.mkdir(parents=True)
            pkg_b.mkdir(parents=True)
            (pkg_a / "foo.go").write_text(
                "package foo\ntype DeadFacade struct{}\ntype LiveHelper struct{}\n",
                encoding="utf-8",
            )
            (pkg_b / "main.go").write_text(
                "package main\nfunc main() { _ = LiveHelper{} }\n",
                encoding="utf-8",
            )
            added = [
                {"file": "control-plane/internal/foo/foo.go", "line": 2, "text": "type DeadFacade struct{}"},
                {"file": "control-plane/internal/foo/foo.go", "line": 3, "text": "type LiveHelper struct{}"},
            ]
            dead = RM.detect_newly_exported_zero_caller_internals(root, added)
            self.assertEqual(len(dead), 1)
            self.assertEqual(dead[0]["symbol"], "DeadFacade")


if __name__ == "__main__":
    unittest.main()
