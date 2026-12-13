package filespolicy

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const samplePolicyJSON = `{
	"max_token_ttl_seconds": 1800,
	"session_profiles": {
		"interactive-ro": {
			"workclass": "ops-triage",
			"allowed_modes": ["ro"],
			"allow_files_bindings": true,
			"max_workspace_mb": 128,
			"max_bindings": 2,
			"token_ttl_seconds": 600
		},
		"interactive-rw": {
			"workclass": "autonomous-feature",
			"allowed_modes": ["ro", "rw"],
			"allow_files_bindings": true,
			"max_workspace_mb": 256,
			"max_bindings": 4,
			"token_ttl_seconds": 900,
			"allowed_external_scopes": ["git:read", "git:push", "mcp:org-context"],
			"group_external_scopes": {
				"engineering": ["git:read", "git:push"],
				"eng-leads": ["git:read", "git:push", "mcp:org-context"]
			}
		},
		"personal-only": {
			"workclass": "autonomous-feature",
			"allowed_modes": ["ro", "rw"],
			"allow_files_bindings": true,
			"allowed_spaces": ["$self"],
			"max_workspace_mb": 64
		},
		"no-files": {
			"allowed_modes": [],
			"allow_files_bindings": false,
			"max_workspace_mb": 64
		},
		"ops-only": {
			"workclass": "ops-triage",
			"allowed_modes": ["ro", "rw"],
			"required_groups": ["operators"],
			"max_workspace_mb": 128
		}
	},
	"spaces": {
		"alice": {
			"owner_principal": "user:alice",
			"allowed_subpaths": ["project-alpha", "notes"]
		},
		"dave": {
			"owner_principal": "user:dave"
		},
		"team-eng": {
			"allowed_groups": ["engineering"],
			"write_groups": ["eng-leads"]
		},
		"team-ops": {
			"allowed_groups": ["operators"],
			"group_access": "rw"
		}
	}
}`

func newTestEngine(t *testing.T, now time.Time, cat *workclass.Catalog) (*Engine, *time.Time) {
	t.Helper()
	cfg, err := ParsePolicyJSON([]byte(samplePolicyJSON))
	if err != nil {
		t.Fatalf("ParsePolicyJSON: %v", err)
	}
	cur := now
	eng, err := NewEngine(EngineConfig{
		Policy:        cfg,
		Catalog:       cat,
		SigningSecret: "unit-test-hmac-signing-secret-v1",
		Clock:         func() time.Time { return cur },
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	return eng, &cur
}

func assertPolicyErr(t *testing.T, err error, wantStatus int, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected PolicyError(%d, %q), got nil", wantStatus, wantCode)
	}
	pe, ok := errors.AsType[*PolicyError](err)
	if !ok {
		t.Fatalf("expected *PolicyError, got %T: %v", err, err)
	}
	if pe.Status != wantStatus || pe.Code != wantCode {
		t.Fatalf("got PolicyError(%d, %q, %q), want (%d, %q)", pe.Status, pe.Code, pe.Message, wantStatus, wantCode)
	}
}

func TestParsePolicyJSONAndLoadFileFailClosed(t *testing.T) {
	dir := t.TempDir()
	secFile := filepath.Join(dir, "signing.key")
	if err := os.WriteFile(secFile, []byte("file-backed-signing-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	polFile := filepath.Join(dir, "files-policy.json")
	raw := `{"signing_secret_file":` + mustJSON(t, secFile) + `,"session_profiles":{"ro":{"allowed_modes":["ro"]}},"spaces":{"docs":{"allowed_groups":["readers"],"group_access":"ro"}}}`
	if err := os.WriteFile(polFile, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadPolicyFile(polFile)
	if err != nil {
		t.Fatalf("LoadPolicyFile: %v", err)
	}
	eng, err := NewEngine(EngineConfig{Policy: cfg})
	if err != nil {
		t.Fatalf("NewEngine from signing_secret_file: %v", err)
	}
	if _, ok := eng.Policy().Spaces["docs"]; !ok {
		t.Fatal("expected docs space in loaded policy")
	}

	// Missing signing secret fails closed.
	if _, err := NewEngine(EngineConfig{Policy: PolicyConfig{}}); err == nil {
		t.Fatal("expected missing signing secret to fail closed")
	}

	badConfigs := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"malformed_json", `{"spaces":`},
		{"unknown_field", `{"unknown_field": true}`},
		{"duplicate_keys", `{"spaces":{"a":{"owner_principal":"user:a"},"a":{"owner_principal":"user:b"}}}`},
		{"trailing_data", `{} {}`},
		{"traversal_subpath", `{"spaces":{"a":{"owner_principal":"user:a","allowed_subpaths":["../escape"]}}}`},
		{"encoded_traversal_subpath", `{"spaces":{"a":{"owner_principal":"user:a","allowed_subpaths":["%2e%2e/escape"]}}}`},
		{"space_without_acl", `{"spaces":{"a":{}}}`},
		{"invalid_protected_glob", `{"session_profiles":{"p":{"protected_paths":["/absolute/path"]}}}`},
		{"ttl_exceeds_global_cap", `{"max_token_ttl_seconds":300,"session_profiles":{"p":{"token_ttl_seconds":600}}}`},
		{"ttl_exceeds_hard_cap", `{"session_profiles":{"p":{"token_ttl_seconds":7200}}}`},
		{"invalid_mode", `{"session_profiles":{"p":{"allowed_modes":["admin"]}}}`},
		{"invalid_workspace_mb", `{"session_profiles":{"p":{"max_workspace_mb":99999}}}`},
	}
	for _, tc := range badConfigs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePolicyJSON([]byte(tc.raw)); err == nil {
				t.Fatalf("%s: expected ParsePolicyJSON to fail closed", tc.name)
			}
		})
	}
}

func TestParseFilesURIAndWorkspaceURIValidation(t *testing.T) {
	p, err := ParseFilesURI("files://alice/project-alpha/docs/")
	if err != nil {
		t.Fatalf("ParseFilesURI valid: %v", err)
	}
	if p.Space != "alice" || p.Subpath != "project-alpha/docs" || p.CanonicalURI() != "files://alice/project-alpha/docs" {
		t.Fatalf("unexpected parsed URI: %+v", p)
	}

	root, err := ParseFilesURI("files://team-eng")
	if err != nil {
		t.Fatalf("ParseFilesURI root: %v", err)
	}
	if root.Space != "team-eng" || root.Subpath != "" || root.CanonicalURI() != "files://team-eng" {
		t.Fatalf("unexpected root URI: %+v", root)
	}

	badURIs := []string{
		"",
		"https://alice/project-alpha",
		"files://user:pw@alice/project-alpha",
		"files://alice:8443/project-alpha",
		"files://alice/project-alpha?foo=1",
		"files://alice/project-alpha#frag",
		"files://../dave",
		"files://alice/../dave",
		"files://alice/project-alpha/../../dave",
		"files://alice/./project-alpha",
		"files://alice//project-alpha",
		"files://alice/%2e%2e/dave",
		"files://alice/a%2fb",
		`files://alice/a\b`,
		"files://alice/project-alpha/%252e%252e/dave",
		"files://alice/null\x00byte",
	}
	for _, raw := range badURIs {
		if _, err := ParseFilesURI(raw); err == nil {
			t.Fatalf("expected ParseFilesURI(%q) to fail closed", raw)
		}
	}

	// git:// and scratch:// validation.
	gitParsed, err := ValidateWorkspaceURI("git://github.example.invalid/org/demo.git@main")
	if err != nil {
		t.Fatalf("ValidateWorkspaceURI git: %v", err)
	}
	if gitParsed.Scheme != GitScheme || gitParsed.CanonicalURI != "git://github.example.invalid/org/demo@main" || gitParsed.RepoSlug != "org/demo" {
		t.Fatalf("unexpected git parsed: %+v", gitParsed)
	}
	scratchParsed, err := ValidateWorkspaceURI("scratch://spike-1")
	if err != nil {
		t.Fatalf("ValidateWorkspaceURI scratch: %v", err)
	}
	if scratchParsed.Scheme != ScratchScheme || scratchParsed.CanonicalURI != "scratch://spike-1" {
		t.Fatalf("unexpected scratch parsed: %+v", scratchParsed)
	}

	for _, badWS := range []string{
		"s3://bucket/key",
		"scratch://spike-1/subpath",
		"git://github.example.invalid/org/demo@-badref",
		"git://github.example.invalid/only-one-segment",
		"git://user:pass@github.example.invalid/org/demo",
	} {
		if _, err := ValidateWorkspaceURI(badWS); err == nil {
			t.Fatalf("expected ValidateWorkspaceURI(%q) to fail closed", badWS)
		}
	}
}

func TestResolveSessionProfilesWorkclassAndGroupIntersection(t *testing.T) {
	overlayJSON := `{
		"version": "v1",
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"repos": ["org/app", "org/infra"],
					"add_protected_paths": ["deploy/custom/**"]
				}
			}
		}
	}`
	cat, err := workclass.ParseOverlay([]byte(overlayJSON))
	if err != nil {
		t.Fatalf("LoadWithOverlayJSON: %v", err)
	}

	// Package-level ResolveSessionProfiles with default profiles.
	engProfiles := ResolveSessionProfiles(cat, []string{"eng"})
	if len(engProfiles) != 4 {
		t.Fatalf("default ResolveSessionProfiles len = %d, want 4", len(engProfiles))
	}
	var std ResolvedSessionProfile
	for _, p := range engProfiles {
		if p.Name == "standard" {
			std = p
		}
	}
	if std.WorkClass != workclass.PresetAutonomousFeature {
		t.Fatalf("standard workclass = %q, want %q", std.WorkClass, workclass.PresetAutonomousFeature)
	}
	if !slices.Equal(std.AllowedRepos, []string{"org/app", "org/infra"}) {
		t.Fatalf("standard allowed_repos = %v, want [org/app org/infra]", std.AllowedRepos)
	}
	if !slices.Contains(std.ProtectedPaths, "deploy/custom/**") || !slices.Contains(std.ProtectedPaths, ".github/workflows/**") {
		t.Fatalf("standard protected_paths missing overlay or mandatory paths: %v", std.ProtectedPaths)
	}
	if !slices.Equal(std.ExternalScopes, []string{"git:push", "git:read", "mcp:org-context"}) {
		t.Fatalf("eng external_scopes = %v", std.ExternalScopes)
	}

	// Unprivileged group gets zero group-scoped external scopes on default profiles.
	guestProfiles := ResolveSessionProfiles(cat, []string{"guests"})
	for _, p := range guestProfiles {
		if len(p.ExternalScopes) != 0 {
			t.Fatalf("guest profile %q unexpectedly received external scopes %v", p.Name, p.ExternalScopes)
		}
	}

	// Engine-level ResolveSessionProfiles enforces required_groups & group_external_scopes.
	eng, _ := newTestEngine(t, time.Unix(1_700_000_000, 0).UTC(), cat)

	engOnly := eng.ResolveSessionProfiles(cat, []string{"engineering"})
	names := make([]string, 0, len(engOnly))
	var rwProf ResolvedSessionProfile
	for _, p := range engOnly {
		names = append(names, p.Name)
		if p.Name == "interactive-rw" {
			rwProf = p
		}
	}
	if slices.Contains(names, "ops-only") {
		t.Fatalf("engineering caller should not see ops-only profile: %v", names)
	}
	if !slices.Equal(rwProf.ExternalScopes, []string{"git:push", "git:read"}) {
		t.Fatalf("engineering interactive-rw scopes = %v, want [git:push git:read]", rwProf.ExternalScopes)
	}

	opsAndLeads := eng.ResolveSessionProfiles(cat, []string{"operators", "eng-leads"})
	hasOps := false
	for _, p := range opsAndLeads {
		if p.Name == "ops-only" {
			hasOps = true
		}
		if p.Name == "interactive-rw" && !slices.Contains(p.ExternalScopes, "mcp:org-context") {
			t.Fatalf("eng-leads missing mcp:org-context scope: %v", p.ExternalScopes)
		}
	}
	if !hasOps {
		t.Fatal("operators caller should see ops-only profile")
	}
}

func TestValidateBindingsACLsProtectedPathsAndMultiScheme(t *testing.T) {
	overlayJSON := `{
		"version": "v1",
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"repos": ["org/demo"]
				}
			}
		}
	}`
	cat, err := workclass.ParseOverlay([]byte(overlayJSON))
	if err != nil {
		t.Fatalf("LoadWithOverlayJSON: %v", err)
	}

	eng, _ := newTestEngine(t, time.Unix(1_700_000_000, 0).UTC(), cat)

	alice := Caller{Principal: "user:alice", Username: "alice", Groups: []string{"engineering", "approvers"}}
	dave := Caller{Principal: "user:dave", Username: "dave", Groups: []string{"engineering", "approvers"}}
	carol := Caller{Principal: "user:carol", Username: "carol", Groups: []string{"engineering", "eng-leads"}}
	bob := Caller{Principal: "user:bob", Username: "bob", Groups: []string{"finance"}}

	// Owner can bind allowed subpath rw on personal space.
	res, err := eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    alice,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://alice/project-alpha", Mode: "rw"}},
		FilesOnly: true,
	})
	if err != nil {
		t.Fatalf("alice own space valid: %v", err)
	}
	if len(res.Bindings) != 1 || res.Bindings[0].URI != "files://alice/project-alpha" || res.Bindings[0].MaxWorkspaceMB != 256 {
		t.Fatalf("unexpected validated bindings: %+v", res.Bindings)
	}

	// Owner cannot bind outside Space allowed_subpaths.
	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    alice,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://alice/private-vault", Mode: "ro"}},
		FilesOnly: true,
	})
	assertPolicyErr(t, err, 403, "space_acl_denied")

	// Cross-user isolation: even an approver (dave) cannot bind alice's space.
	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    dave,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://alice/project-alpha", Mode: "ro"}},
		FilesOnly: true,
	})
	assertPolicyErr(t, err, 403, "space_acl_denied")

	// Group ACLs: dave (engineering) gets ro on team-eng, NOT rw; carol (eng-leads) gets rw.
	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    dave,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://team-eng/specs", Mode: "ro"}},
		FilesOnly: true,
	})
	if err != nil {
		t.Fatalf("dave team-eng ro should succeed: %v", err)
	}
	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    dave,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://team-eng/specs", Mode: "rw"}},
		FilesOnly: true,
	})
	assertPolicyErr(t, err, 403, "space_acl_denied")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:    carol,
		Profile:   "interactive-rw",
		Bindings:  []BindingRequest{{URI: "files://team-eng/specs", Mode: "rw"}},
		FilesOnly: true,
	})
	if err != nil {
		t.Fatalf("carol team-eng rw should succeed: %v", err)
	}

	// Unentitled group (bob) refused on team-eng and undeclared spaces.
	for _, uri := range []string{"files://team-eng", "files://undeclared/docs"} {
		_, err = eng.ValidateBindings(ValidateBindingsRequest{
			Caller:    bob,
			Profile:   "interactive-rw",
			Bindings:  []BindingRequest{{URI: uri, Mode: "ro"}},
			FilesOnly: true,
		})
		assertPolicyErr(t, err, 403, "space_acl_denied")
	}

	// pkg/workclass protected_paths refusal on files:// subpaths.
	for _, protURI := range []string{
		"files://team-eng/.github/workflows/ci.yml",
		"files://team-eng/pkg/workclass/schema.go",
		"files://team-eng/.ael/system.k",
		"files://team-eng/workclasses.json",
		"files://team-eng/deploy/environments/metal.yml",
	} {
		_, err = eng.ValidateBindings(ValidateBindingsRequest{
			Caller:    carol,
			Profile:   "interactive-rw",
			Bindings:  []BindingRequest{{URI: protURI, Mode: "rw"}},
			FilesOnly: true,
		})
		assertPolicyErr(t, err, 403, "protected_path_denied")
	}

	// Profile enforcement: unknown, no-files, ro-only, $self, required_groups, size cap, duplicate mounts.
	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "missing", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "ro"}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "unknown_session_profile")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "no-files", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "ro"}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "files_binding_disallowed")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "interactive-ro", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "rw"}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "mode_not_permitted")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "personal-only", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "rw"}}, FilesOnly: true})
	if err != nil {
		t.Fatalf("personal-only $self should allow alice: %v", err)
	}
	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "personal-only", Bindings: []BindingRequest{{URI: "files://team-eng", Mode: "ro"}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "profile_space_denied")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "ops-only", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "ro"}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "profile_group_denied")

	overMB := 512
	_, err = eng.ValidateBindings(ValidateBindingsRequest{Caller: alice, Profile: "interactive-ro", Bindings: []BindingRequest{{URI: "files://alice/project-alpha", Mode: "ro", MaxWorkspaceMB: &overMB}}, FilesOnly: true})
	assertPolicyErr(t, err, 403, "workspace_limit_exceeded")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:  alice,
		Profile: "interactive-rw",
		Bindings: []BindingRequest{
			{URI: "files://alice/project-alpha", Mode: "ro", MountPath: "/workspace"},
			{URI: "files://alice/notes", Mode: "ro", MountPath: "/workspace"},
		},
		FilesOnly: true,
	})
	assertPolicyErr(t, err, 400, "duplicate_mount_path")

	// Multi-scheme: git:// repo allowlist & scratch:// work cleanly; disallowed repo fails closed.
	multiRes, err := eng.ValidateBindings(ValidateBindingsRequest{
		Caller:  alice,
		Profile: "interactive-rw",
		Bindings: []BindingRequest{
			{URI: "git://github.example.invalid/org/demo@main", Mode: "rw", MountPath: "/workspace"},
			{URI: "scratch://tmp-notes", Mode: "rw", MountPath: "/scratch"},
		},
		RequestedScopes: []string{"git:read"},
	})
	if err != nil {
		t.Fatalf("multi-scheme git+scratch valid: %v", err)
	}
	if len(multiRes.Bindings) != 2 || multiRes.Bindings[0].Scheme != GitScheme || multiRes.Bindings[1].Scheme != ScratchScheme {
		t.Fatalf("unexpected multi-scheme result: %+v", multiRes.Bindings)
	}

	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:   alice,
		Profile:  "interactive-rw",
		Bindings: []BindingRequest{{URI: "git://github.example.invalid/other/forbidden-repo", Mode: "ro"}},
	})
	assertPolicyErr(t, err, 403, "repo_not_allowed")

	_, err = eng.ValidateBindings(ValidateBindingsRequest{
		Caller:          alice,
		Profile:         "interactive-rw",
		WorkspaceURI:    "scratch://tmp",
		RequestedScopes: []string{"mcp:org-context"}, // alice is engineering, not eng-leads
	})
	assertPolicyErr(t, err, 403, "external_scope_denied")
}

func TestCapabilityGrantMintVerifyExpiryAndTamperRejection(t *testing.T) {
	baseTime := time.Unix(1_700_000_000, 0).UTC()
	eng, curTime := newTestEngine(t, baseTime, nil)
	alice := Caller{Principal: "user:alice", Username: "alice", Groups: []string{"engineering", "approvers"}}

	grant, err := eng.MintCapabilityGrant(MintGrantRequest{
		Caller:    alice,
		Profile:   "interactive-rw",
		SessionID: "sess-alice-1",
		Bindings:  []BindingRequest{{URI: "files://alice/project-alpha", Mode: "rw"}},
		FilesOnly: true,
	})
	if err != nil {
		t.Fatalf("MintCapabilityGrant: %v", err)
	}
	if !strings.HasPrefix(grant.GrantID, "grant-") || grant.SessionID != "sess-alice-1" || grant.Principal != "user:alice" {
		t.Fatalf("unexpected grant metadata: %+v", grant)
	}
	if grant.IssuedAt != baseTime.Unix() || grant.ExpiresAt != baseTime.Unix()+900 {
		t.Fatalf("unexpected timestamps: iat=%d exp=%d", grant.IssuedAt, grant.ExpiresAt)
	}
	if strings.Contains(grant.GrantToken, "unit-test-hmac-signing-secret-v1") {
		t.Fatal("grant token leaked signing secret!")
	}

	// Valid verification at issue time.
	claims, err := eng.VerifyCapabilityGrant(grant.GrantToken)
	if err != nil {
		t.Fatalf("VerifyCapabilityGrant valid: %v", err)
	}
	if claims.GrantID != grant.GrantID || claims.Principal != "user:alice" || len(claims.Bindings) != 1 {
		t.Fatalf("unexpected verified claims: %+v", claims)
	}

	// Tampered payload rejected.
	parts := strings.Split(grant.GrantToken, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3-segment token, got %d", len(parts))
	}
	rawPayload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	tamperedPayload := bytes.ReplaceAll(rawPayload, []byte("user:alice"), []byte("user:admin"))
	tamperedTok := parts[0] + "." + base64.RawURLEncoding.EncodeToString(tamperedPayload) + "." + parts[2]
	_, err = eng.VerifyCapabilityGrant(tamperedTok)
	assertPolicyErr(t, err, 401, "invalid_capability_token")

	// Tampered signature rejected.
	sigBytes, _ := base64.RawURLEncoding.DecodeString(parts[2])
	sigBytes[0] ^= 0xff
	badSigTok := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString(sigBytes)
	_, err = eng.VerifyCapabilityGrant(badSigTok)
	assertPolicyErr(t, err, 401, "invalid_capability_token")

	// Wrong signing key rejected.
	cfg, _ := ParsePolicyJSON([]byte(samplePolicyJSON))
	otherEng, err := NewEngine(EngineConfig{
		Policy:        cfg,
		SigningSecret: "different-signing-secret-key",
		Clock:         func() time.Time { return *curTime },
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = otherEng.VerifyCapabilityGrant(grant.GrantToken)
	assertPolicyErr(t, err, 401, "invalid_capability_token")

	// Expired token rejected fail-closed.
	*curTime = baseTime.Add(901 * time.Second)
	_, err = eng.VerifyCapabilityGrant(grant.GrantToken)
	assertPolicyErr(t, err, 401, "capability_token_expired")
}

func TestEvaluateCapabilityActionProtectedPathsAndExplicitGrants(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	autoAllow := true
	claims := &CapabilityGrantClaims{
		GrantID:                 "grant-test",
		SessionID:               "sess-test",
		Profile:                 "standard",
		Principal:               "user:alice",
		AutoAllowWorkspaceTools: &autoAllow,
		AutoAllowPaths:          []string{"/workspace"},
		ProtectedPaths:          []string{"custom/protected/**"},
		ExternalScopes:          []string{"git:read"},
		IssuedAt:                now.Unix(),
		ExpiresAt:               now.Unix() + 900,
	}

	// Normal workspace path auto-allowed.
	if ok, msg := EvaluateCapabilityAction(claims, "write_file", "/workspace/src/app.go", "", nil, now); !ok {
		t.Fatalf("expected /workspace/src/app.go auto-allowed, got denied: %s", msg)
	}

	// Protected paths (including mixed-case security boundaries) fail closed.
	for _, p := range []string{
		"/workspace/.github/workflows/ci.yml",
		"/workspace/WorkClasses.JSON",
		"/workspace/BOUNDARIES.md",
		"/workspace/custom/protected/secret.txt",
		"/etc/passwd",
		"/workspace/../etc/passwd",
	} {
		if ok, _ := EvaluateCapabilityAction(claims, "write_file", p, "", nil, now); ok {
			t.Fatalf("expected %q to be denied fail-closed", p)
		}
	}

	// Unapproved external scope denied; approved scope allowed; active explicit grant overrides.
	if ok, _ := EvaluateCapabilityAction(claims, "git_push", "", "git:push", nil, now); ok {
		t.Fatal("expected unapproved git:push scope to fail closed")
	}
	if ok, msg := EvaluateCapabilityAction(claims, "git_fetch", "", "git:read", nil, now); !ok {
		t.Fatalf("expected git:read scope allowed, got denied: %s", msg)
	}
	grants := []ExplicitGrant{
		{GrantKind: "scope", Target: "git:push", ExpiresAt: now.Unix() + 300},
		{GrantKind: "path", Target: "custom/protected/**", ExpiresAt: now.Unix() + 300},
	}
	if ok, msg := EvaluateCapabilityAction(claims, "git_push", "", "git:push", grants, now); !ok {
		t.Fatalf("expected explicit git:push grant to allow action, got: %s", msg)
	}
	if ok, msg := EvaluateCapabilityAction(claims, "write_file", "/workspace/custom/protected/file.txt", "", grants, now); !ok {
		t.Fatalf("expected explicit path grant to allow action, got: %s", msg)
	}
	// Expired or revoked explicit grant is ignored.
	revokedAt := now.Unix() - 1
	expiredOrRevoked := []ExplicitGrant{
		{GrantKind: "scope", Target: "git:push", ExpiresAt: now.Unix() - 10},
		{GrantKind: "path", Target: "custom/protected/**", ExpiresAt: now.Unix() + 300, RevokedAt: &revokedAt},
	}
	if ok, _ := EvaluateCapabilityAction(claims, "git_push", "", "git:push", expiredOrRevoked, now); ok {
		t.Fatal("expired explicit scope grant should not allow action")
	}
	if ok, _ := EvaluateCapabilityAction(claims, "write_file", "/workspace/custom/protected/file.txt", "", expiredOrRevoked, now); ok {
		t.Fatal("revoked explicit path grant should not allow action")
	}
}

func TestHTTPRoutesWireParityAndFailClosed(t *testing.T) {
	eng, _ := newTestEngine(t, time.Unix(1_700_000_000, 0).UTC(), nil)

	extract := func(r *http.Request) (Caller, error) {
		user := strings.TrimSpace(r.Header.Get("X-authentik-username"))
		if user == "" {
			return Caller{}, newPolicyError(http.StatusUnauthorized, "unauthenticated", "authenticated identity is required")
		}
		var groups []string
		for g := range strings.SplitSeq(r.Header.Get("X-authentik-groups"), "|") {
			if trimmed := strings.TrimSpace(g); trimmed != "" {
				groups = append(groups, trimmed)
			}
		}
		return Caller{
			Principal: "user:" + user,
			Username:  user,
			Groups:    groups,
			AuthMode:  "proxy",
		}, nil
	}

	mux := http.NewServeMux()
	NewHTTPHandler(eng, extract, nil).RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Unauthenticated -> 401.
	resp, err := http.Post(srv.URL+PathCapabilityGrants, "application/json",
		strings.NewReader(`{"profile":"interactive-rw","bindings":[{"uri":"files://alice/project-alpha","mode":"rw"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", resp.StatusCode)
	}

	// 2. Authenticated alice mints capability grant -> 201 + exact wire JSON shape.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+PathCapabilityGrants,
		strings.NewReader(`{"profile":"interactive-rw","session_id":"sess-123","bindings":[{"uri":"files://alice/project-alpha","mode":"rw","max_workspace_mb":128}]}`))
	req.Header.Set("X-authentik-username", "alice")
	req.Header.Set("X-authentik-groups", "engineering|approvers")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("mint grant status = %d, want 201", resp.StatusCode)
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", resp.Header.Get("Cache-Control"))
	}
	var grantBody map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&grantBody); err != nil {
		t.Fatal(err)
	}
	if grantBody["principal"] != "user:alice" || grantBody["profile"] != "interactive-rw" || grantBody["session_id"] != "sess-123" {
		t.Fatalf("unexpected grant body: %+v", grantBody)
	}
	tokStr, _ := grantBody["grant_token"].(string)
	if _, err := eng.VerifyCapabilityGrant(tokStr); err != nil {
		t.Fatalf("VerifyCapabilityGrant from HTTP response failed: %v", err)
	}
	bindingsList, ok := grantBody["bindings"].([]any)
	if !ok || len(bindingsList) != 1 {
		t.Fatalf("unexpected bindings: %+v", grantBody["bindings"])
	}
	b0, _ := bindingsList[0].(map[string]any)
	if len(b0) != 6 || b0["uri"] != "files://alice/project-alpha" || b0["space"] != "alice" || b0["subpath"] != "project-alpha" || b0["mode"] != "rw" || b0["mount_path"] != "/workspace" || b0["max_workspace_mb"] != float64(128) {
		t.Fatalf("binding wire shape mismatch: %+v", b0)
	}

	// 3. Cross-user refusal -> 403 {"error":{"code":"space_acl_denied",...}}.
	crossReq, _ := http.NewRequest(http.MethodPost, srv.URL+PathCapabilityGrants,
		strings.NewReader(`{"profile":"interactive-rw","bindings":[{"uri":"files://alice/project-alpha","mode":"ro"}]}`))
	crossReq.Header.Set("X-authentik-username", "dave")
	crossReq.Header.Set("X-authentik-groups", "engineering|approvers")
	crossResp, err := http.DefaultClient.Do(crossReq)
	if err != nil {
		t.Fatal(err)
	}
	var crossBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(crossResp.Body).Decode(&crossBody)
	_ = crossResp.Body.Close()
	if crossResp.StatusCode != http.StatusForbidden || crossBody.Error.Code != "space_acl_denied" {
		t.Fatalf("cross-user resp = %d %+v, want 403 space_acl_denied", crossResp.StatusCode, crossBody)
	}

	// 4. Traversal on validate-bindings -> 400 {"error":{"code":"path_traversal",...}}.
	travReq, _ := http.NewRequest(http.MethodPost, srv.URL+PathValidateBindings,
		strings.NewReader(`{"profile":"interactive-rw","bindings":[{"uri":"files://alice/project-alpha/../../dave","mode":"ro"}]}`))
	travReq.Header.Set("X-authentik-username", "alice")
	travReq.Header.Set("X-authentik-groups", "engineering")
	travResp, err := http.DefaultClient.Do(travReq)
	if err != nil {
		t.Fatal(err)
	}
	var travBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(travResp.Body).Decode(&travBody)
	_ = travResp.Body.Close()
	if travResp.StatusCode != http.StatusBadRequest || travBody.Error.Code != "path_traversal" {
		t.Fatalf("traversal resp = %d %+v, want 400 path_traversal", travResp.StatusCode, travBody)
	}

	// 5. Valid validate-bindings -> 200 {"valid":true,...}.
	valReq, _ := http.NewRequest(http.MethodPost, srv.URL+PathValidateBindings,
		strings.NewReader(`{"profile":"interactive-ro","bindings":[{"uri":"files://alice/project-alpha","mode":"ro"}]}`))
	valReq.Header.Set("X-authentik-username", "alice")
	valReq.Header.Set("X-authentik-groups", "engineering")
	valResp, err := http.DefaultClient.Do(valReq)
	if err != nil {
		t.Fatal(err)
	}
	var valBody map[string]any
	_ = json.NewDecoder(valResp.Body).Decode(&valBody)
	_ = valResp.Body.Close()
	if valResp.StatusCode != http.StatusOK || valBody["valid"] != true || valBody["profile"] != "interactive-ro" {
		t.Fatalf("validate-bindings resp = %d %+v", valResp.StatusCode, valBody)
	}

	// 6. Unconfigured (nil engine) fails closed 403 files_policy_unconfigured.
	unconfiguredMux := http.NewServeMux()
	NewHTTPHandler(nil, extract, nil).RegisterRoutes(unconfiguredMux)
	uncfgSrv := httptest.NewServer(unconfiguredMux)
	defer uncfgSrv.Close()

	uncfgReq, _ := http.NewRequest(http.MethodPost, uncfgSrv.URL+PathValidateBindings,
		strings.NewReader(`{"profile":"interactive-ro","bindings":[]}`))
	uncfgReq.Header.Set("X-authentik-username", "alice")
	uncfgResp, err := http.DefaultClient.Do(uncfgReq)
	if err != nil {
		t.Fatal(err)
	}
	var uncfgBody struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.NewDecoder(uncfgResp.Body).Decode(&uncfgBody)
	_ = uncfgResp.Body.Close()
	if uncfgResp.StatusCode != http.StatusForbidden || uncfgBody.Error.Code != "files_policy_unconfigured" {
		t.Fatalf("unconfigured resp = %d %+v, want 403 files_policy_unconfigured", uncfgResp.StatusCode, uncfgBody)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
