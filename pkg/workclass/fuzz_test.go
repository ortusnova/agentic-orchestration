package workclass

import (
	"slices"
	"strings"
	"testing"
)

func FuzzWorkClassOverlayJSON(f *testing.F) {
	seeds := [][]byte{
		[]byte(`{}`),
		[]byte(`{"version":"v1","protected_paths":["secrets/**"]}`),
		[]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"scope":{"add_protected_paths":["infra/**"]},"budget":{"max_usd":1.5}}}}`),
		[]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"scope":{"remove_protected_paths":["**/BOUNDARIES.md",".github/CODEOWNERS"]}}}}`),
		[]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"scope":{"protected_paths":[]}}}}`),
		[]byte(`{"version":"v1","workclasses":{"autonomous-feature":{"budget":{"max_usd":999999}}}}`),
		[]byte(`{"version":"v1","workclasses":{"arch-boundary":{"gates":{"pre_execute":"auto","ship":"auto-merge"}}}}`),
		[]byte(`{"version":"v1","workclasses":{"autonomous-feature":null}}`),
		[]byte(`{"version":"v2"}`),
		[]byte(`{"version":"v1","node":"bad/node"}`),
		[]byte(`{"version":"v1","planning_store":{"repo":"org/repo"}}`),
		[]byte(`{"version":"v1","protected_paths":["../escape/**"]}`),
		[]byte(`{"version":"v1","protected_paths":["a\\b"]}`),
		[]byte(`{"version":"v1","protected_paths":["foo/**bar"]}`),
		[]byte(`{"version":"v1","version":"v1"}`),
		[]byte(`{} trailing`),
		[]byte(`[]`),
		[]byte(`"string"`),
		[]byte(`null`),
		[]byte(`{"unknown_field":true}`),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	base, err := LoadPresets()
	if err != nil {
		f.Fatalf("LoadPresets: %v", err)
	}
	baseWithOverlay, err := ParseOverlay([]byte(`{
		"version": "v1",
		"protected_paths": ["deploy/prod/**"],
		"workclasses": {
			"autonomous-feature": {
				"budget": {"max_usd": 10.0}
			}
		}
	}`))
	if err != nil {
		f.Fatalf("ParseOverlay base: %v", err)
	}
	baseAuto, ok := baseWithOverlay.Get(PresetAutonomousFeature)
	if !ok {
		f.Fatalf("missing %s preset", PresetAutonomousFeature)
	}
	mandatory := MandatoryProtectedPaths()
	alwaysBlockedPaths := []string{
		".github/CODEOWNERS",
		".GITHUB/CODEOWNERS",
		".github/workflows/ci.yml",
		".GITHUB/WORKFLOWS/CI.YML",
		"workclasses.json",
		"signing/root.key",
		"secrets/prod.yaml",
		"SECRETS/PROD.YAML",
	}
	nonProposalBlockedPaths := []string{
		"docs/BOUNDARIES.md",
		"DOCS/boundaries.MD",
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		// Bound input length slightly above maxOverlayConfigBytes so oversize rejection is still exercised without OOM.
		if len(raw) > maxOverlayConfigBytes+64 {
			raw = raw[:maxOverlayConfigBytes+64]
		}

		if cat, parseErr := ParseOverlay(raw); parseErr == nil {
			if cat == nil {
				t.Fatalf("ParseOverlay returned nil catalog with nil error")
			}
			eval := NewPolicyEvaluator(cat)
			for _, id := range cat.IDs() {
				wc, exists := cat.Get(id)
				if !exists {
					t.Fatalf("catalog ID %q missing from Get", id)
				}
				for _, m := range mandatory {
					if !slices.Contains(wc.Scope.ProtectedPaths, m) {
						t.Fatalf("ParseOverlay workclass %q dropped mandatory protected path %q", id, m)
					}
				}
				for _, p := range alwaysBlockedPaths {
					dec := eval.CheckPaths(PathCheckRequest{
						WorkClassID: id,
						Entries:     []DiffEntry{{Operation: DiffModify, Path: p}},
					})
					if dec.Allowed {
						t.Fatalf("ParseOverlay workclass %q allowed non-proposable protected path %q", id, p)
					}
				}
				if wc.Gates.Ship.IsAutoMerge() || len(wc.Scope.ProposalPaths) == 0 {
					for _, p := range nonProposalBlockedPaths {
						dec := eval.CheckPaths(PathCheckRequest{
							WorkClassID: id,
							Entries:     []DiffEntry{{Operation: DiffModify, Path: p}},
						})
						if dec.Allowed {
							t.Fatalf("ParseOverlay workclass %q allowed mandatory protected path %q", id, p)
						}
					}
				}
			}
		}

		if merged, mergeErr := MergeOverlay(baseWithOverlay, raw); mergeErr == nil {
			if merged == nil {
				t.Fatalf("MergeOverlay returned nil catalog with nil error")
			}
			// Base budget ceiling on autonomous-feature must never be loosened.
			gotAuto, exists := merged.Get(PresetAutonomousFeature)
			if !exists {
				t.Fatalf("MergeOverlay dropped %s", PresetAutonomousFeature)
			}
			if gotAuto.Budget.MaxUSD > baseAuto.Budget.MaxUSD {
				t.Fatalf("MergeOverlay loosened budget max_usd: got %v > base %v", gotAuto.Budget.MaxUSD, baseAuto.Budget.MaxUSD)
			}
			// Base global protected path must remain blocked.
			eval := NewPolicyEvaluator(merged)
			dec := eval.CheckPaths(PathCheckRequest{
				WorkClassID: PresetAutonomousFeature,
				Entries:     []DiffEntry{{Operation: DiffModify, Path: "deploy/prod/values.yaml"}},
			})
			if dec.Allowed {
				t.Fatalf("MergeOverlay bypassed base global protected path deploy/prod/values.yaml")
			}
			// Base preset arch-boundary must still require signed approval.
			archWC, ok := merged.Get(PresetArchBoundary)
			if !ok {
				t.Fatalf("MergeOverlay dropped %s", PresetArchBoundary)
			}
			if archWC.Gates.PreExecute != GateSignedApproval || archWC.Gates.Ship != GateSignedApproval {
				t.Fatalf("MergeOverlay weakened arch-boundary gates: %+v", archWC.Gates)
			}
		}

		// Also exercise MergeOverlay against default base presets.
		if _, err := MergeOverlay(base, raw); err != nil {
			_ = err.Error()
		}
	})
}

func FuzzProtectedPathMatching(f *testing.F) {
	type seed struct {
		pattern string
		rawPath string
		oldPath string
	}
	seeds := []seed{
		{".github/workflows/**", ".github/workflows/ci.yml", "README.md"},
		{".github/workflows/**", ".GITHUB/Workflows/CI.YML", "docs/notes.md"},
		{".github/workflows/**", "./.github/workflows/ci.yml", "src/main.go"},
		{".github/workflows/**", "a/../.github/workflows/ci.yml", "src/main.go"},
		{".github/workflows/**", "../.github/workflows/ci.yml", ".github/CODEOWNERS"},
		{".github/CODEOWNERS", ".github/codeowners", "src/app.go"},
		{".github/CODEOWNERS", ".github\\CODEOWNERS", ""},
		{"**/secrets/**", "deploy/secrets/prod.yaml", "pkg/other/a.go"},
		{"**/secrets/**", "/deploy/secrets/prod.yaml", ""},
		{"**/secrets/**", "C:\\deploy\\secrets\\prod.yaml", ""},
		{"**/secrets/**", "deploy/secrets/prod.yaml/", ""},
		{"**/secrets/**", "deploy/secrets/\x00prod.yaml", ""},
		{"**/BOUNDARIES.md", "sub/dir/boundaries.md", "sub/dir/other.md"},
		{"**/*secret*", "a/b/MY_SECRET.yaml", ""},
		{"[invalid", "a/b.txt", ""},
		{"a/**b/c", "a/b/c", ""},
		{"", "", ""},
		{"a//b", "a/b", "."},
		{"a/./b", "a/./b", ".."},
		{"docs/*.md", "docs/foo.md", "cluster/prod/app.yaml"},
	}
	for _, s := range seeds {
		f.Add(s.pattern, s.rawPath, s.oldPath)
	}

	base, err := LoadPresets()
	if err != nil {
		f.Fatalf("LoadPresets: %v", err)
	}
	eval := NewPolicyEvaluator(base)

	f.Fuzz(func(t *testing.T, pattern, rawPath, oldPath string) {
		if len(pattern) > 2048 {
			pattern = pattern[:2048]
		}
		if len(rawPath) > 2048 {
			rawPath = rawPath[:2048]
		}
		if len(oldPath) > 2048 {
			oldPath = oldPath[:2048]
		}

		clean, canonErr := CanonicalizePath(rawPath)
		if canonErr == nil {
			if clean == "" || clean == "." || clean == ".." ||
				strings.HasPrefix(clean, "/") || strings.HasSuffix(clean, "/") ||
				strings.ContainsRune(clean, '\\') {
				t.Fatalf("CanonicalizePath(%q) returned unsafe clean path %q", rawPath, clean)
			}
			for seg := range strings.SplitSeq(clean, "/") {
				if seg == ".." {
					t.Fatalf("CanonicalizePath(%q) retained '..' segment in %q", rawPath, clean)
				}
			}
			// Idempotence check.
			clean2, err2 := CanonicalizePath(clean)
			if err2 != nil || clean2 != clean {
				t.Fatalf("CanonicalizePath not idempotent: %q -> %q -> (%q, %v)", rawPath, clean, clean2, err2)
			}
		} else {
			// Invalid/traversal path MUST fail closed across CheckSecurityBoundaries,
			// MatchAnyProtectedPath, and PolicyEvaluator.CheckPaths.
			blocked, rules := CheckSecurityBoundaries([]string{rawPath})
			if len(blocked) == 0 || len(rules) == 0 {
				t.Fatalf("CheckSecurityBoundaries failed open on invalid path %q (err=%v)", rawPath, canonErr)
			}
			if _, _, _, matchErr := MatchAnyProtectedPath(MandatoryProtectedPaths(), rawPath); matchErr == nil {
				t.Fatalf("MatchAnyProtectedPath failed open on invalid path %q", rawPath)
			}
			dec := eval.CheckPaths(PathCheckRequest{
				WorkClassID: PresetAutonomousFeature,
				Entries:     []DiffEntry{{Operation: DiffModify, Path: rawPath}},
			})
			if dec.Allowed {
				t.Fatalf("CheckPaths failed open on invalid path %q", rawPath)
			}
		}

		if err := ValidateGlob(pattern); err == nil && canonErr == nil {
			matched, matchErr := MatchGlob(pattern, rawPath)
			if matchErr != nil {
				t.Fatalf("MatchGlob(%q, %q) unexpected error after valid glob & path: %v", pattern, rawPath, matchErr)
			}
			if matched {
				// Case-insensitivity invariant: upper/lower case variants that remain
				// canonicalizable must still match so mixed-case renames cannot bypass rules.
				if up := strings.ToUpper(clean); func() bool { _, e := CanonicalizePath(up); return e == nil }() {
					if mUp, errUp := MatchGlob(pattern, up); errUp != nil || !mUp {
						t.Fatalf("case-insensitive bypass: MatchGlob(%q, %q)=true, but upper %q=(%v,%v)", pattern, clean, up, mUp, errUp)
					}
				}
				if lo := strings.ToLower(clean); func() bool { _, e := CanonicalizePath(lo); return e == nil }() {
					if mLo, errLo := MatchGlob(pattern, lo); errLo != nil || !mLo {
						t.Fatalf("case-insensitive bypass: MatchGlob(%q, %q)=true, but lower %q=(%v,%v)", pattern, clean, lo, mLo, errLo)
					}
				}
			}
		}

		// Rename/copy check: touching a mandatory protected path on EITHER side must never be allowed.
		renameDec := eval.CheckPaths(PathCheckRequest{
			WorkClassID: PresetAutonomousFeature,
			Entries: []DiffEntry{
				{Operation: DiffRename, OldPath: oldPath, NewPath: rawPath},
				{Operation: DiffRename, OldPath: "docs/BOUNDARIES.md", NewPath: rawPath},
				{Operation: DiffCopy, OldPath: oldPath, NewPath: ".github/CODEOWNERS"},
			},
		})
		if renameDec.Allowed {
			t.Fatalf("CheckPaths allowed rename/copy touching mandatory protected paths (old=%q, new=%q)", oldPath, rawPath)
		}

		_, _ = CheckSecurityBoundaries([]string{rawPath, oldPath})
	})
}
