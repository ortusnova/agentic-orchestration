package domain

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrincipalRBACAndFailClosed(t *testing.T) {
	t.Run("zero value is unauthenticated and denied all roles", func(t *testing.T) {
		var p Principal
		if p.IsAuthenticated() {
			t.Fatal("expected zero Principal to be unauthenticated")
		}
		if p.HasRole(RoleApprover) || p.CanApprove() || p.CanPlan() || p.CanOperate() {
			t.Fatal("expected zero Principal to fail closed for all RBAC checks")
		}
		if p.HasMFA() {
			t.Fatal("expected zero Principal HasMFA=false")
		}
	})

	t.Run("unsealed raw struct literal fails closed even with valid AuthMethod and approver role", func(t *testing.T) {
		forged := Principal{
			TenantID:   "tenant-a",
			Issuer:     "proxy",
			Subject:    "admin",
			Username:   "admin",
			Roles:      []Role{RoleApprover, RolePlanner, RoleOperator},
			AuthMethod: AuthMethodBearerToken,
			AMR:        []string{"mfa", "hwk"},
		}
		if forged.IsVerified() {
			t.Fatal("expected raw Principal struct literal IsVerified()=false")
		}
		if forged.IsAuthenticated() {
			t.Fatal("expected raw Principal struct literal IsAuthenticated()=false")
		}
		if forged.HasRole(RoleApprover) || forged.CanApprove() || forged.CanPlan() || forged.CanOperate() || forged.HasMFA() {
			t.Fatal("expected raw Principal struct literal to fail closed for all RBAC/MFA checks")
		}
		if _, err := forged.WithTenantAndRoles("tenant-a", []Role{RoleApprover}); !IsCode(err, ErrCodeUnauthorized) {
			t.Fatalf("WithTenantAndRoles on unsealed Principal = %v, want ErrCodeUnauthorized", err)
		}
		ctx := ContextWithVerifiedPrincipal(t.Context(), forged)
		if _, ok := PrincipalFromContext(ctx); ok {
			t.Fatal("expected ContextWithVerifiedPrincipal to reject unsealed Principal fail-closed")
		}
	})

	t.Run("invalid auth method fails closed even with approver role", func(t *testing.T) {
		if _, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
			Username:   "alice",
			Roles:      []Role{RoleApprover},
			AuthMethod: AuthMethod("spoofed"),
		}); !IsCode(err, ErrCodeUnauthorized) {
			t.Fatalf("NewVerifiedPrincipal invalid AuthMethod err = %v, want ErrCodeUnauthorized", err)
		}
		p := Principal{
			Username:   "alice",
			Roles:      []Role{RoleApprover},
			AuthMethod: AuthMethod("spoofed"),
			verified:   true,
		}
		if p.IsAuthenticated() {
			t.Fatal("expected unknown AuthMethod to be rejected")
		}
		if p.CanApprove() {
			t.Fatal("expected CanApprove=false for invalid AuthMethod")
		}
	})

	t.Run("planner and operator cannot approve", func(t *testing.T) {
		p, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
			Issuer:     "proxy",
			Subject:    "uid-42",
			Username:   "alice",
			Name:       "Alice Operator",
			Roles:      []Role{RoleOperator, RolePlanner},
			AuthMethod: AuthMethodAuthentikProxy,
		})
		if err != nil {
			t.Fatalf("NewVerifiedPrincipal: %v", err)
		}
		if !p.IsVerified() || !p.IsAuthenticated() {
			t.Fatal("expected verified and authenticated")
		}
		if !p.CanOperate() || !p.CanPlan() {
			t.Fatal("expected operator and planner privileges")
		}
		if p.CanApprove() {
			t.Fatal("expected planner/operator without approver role to be denied CanApprove")
		}
		if got := p.Key(); got != "proxy|uid-42" {
			t.Fatalf("Key() = %q, want %q", got, "proxy|uid-42")
		}
		if got := p.CanonicalID(); got != "user:alice" {
			t.Fatalf("CanonicalID() = %q, want %q", got, "user:alice")
		}
	})

	t.Run("approver role and MFA claims", func(t *testing.T) {
		p, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
			Issuer:     "https://idp.example.test",
			Subject:    "sub-1",
			Username:   "carol",
			Roles:      []Role{RoleApprover, Role("unknown"), Role("APPROVER")},
			AuthMethod: AuthMethodOIDC,
			AMR:        []string{"pwd", "HWK", "hwk"},
		})
		if err != nil {
			t.Fatalf("NewVerifiedPrincipal: %v", err)
		}
		if !p.CanApprove() || !p.CanPlan() || !p.CanOperate() {
			t.Fatal("expected approver to satisfy approve/plan/operate")
		}
		if !p.HasMFA() {
			t.Fatal("expected hwk AMR claim to satisfy HasMFA")
		}
		normRoles := NormalizeRoles(p.Roles)
		if len(normRoles) != 1 || normRoles[0] != RoleApprover {
			t.Fatalf("NormalizeRoles = %v, want [approver]", normRoles)
		}
		amr := p.NormalizedAMR()
		if len(amr) != 2 || amr[0] != "pwd" || amr[1] != "hwk" {
			t.Fatalf("NormalizedAMR = %v, want [pwd hwk]", amr)
		}
	})

	t.Run("WithTenantAndRoles rebinds verified principal, normalizes roles, clones slices, and rejects invalid tenant", func(t *testing.T) {
		origRoles := []Role{RoleOperator}
		origGroups := []string{"eng"}
		origAMR := []string{"pwd", "hwk"}
		base, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
			TenantID:   "tenant-a",
			Issuer:     "https://idp.example.test",
			Subject:    "sub-rebind",
			Username:   "alice",
			Roles:      origRoles,
			Groups:     origGroups,
			AuthMethod: AuthMethodOIDC,
			AMR:        origAMR,
		})
		if err != nil {
			t.Fatalf("NewVerifiedPrincipal: %v", err)
		}

		// Invalid and empty tenant IDs fail closed.
		if _, err := base.WithTenantAndRoles("", []Role{RoleApprover}); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("WithTenantAndRoles(empty) err = %v, want ErrCodeValidation", err)
		}
		if _, err := base.WithTenantAndRoles("bad tenant!", []Role{RoleApprover}); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("WithTenantAndRoles(invalid) err = %v, want ErrCodeValidation", err)
		}

		// Empty roles preserves existing roles and defensively clones all slices.
		preserved, err := base.WithTenantAndRoles("  tenant-b  ", nil)
		if err != nil {
			t.Fatalf("WithTenantAndRoles(preserve): %v", err)
		}
		if !preserved.IsVerified() || preserved.TenantID != "tenant-b" || !preserved.CanOperate() || preserved.CanApprove() {
			t.Fatalf("unexpected preserved principal: %+v", preserved)
		}
		base.Roles[0] = RoleApprover
		base.Groups[0] = "mutated-group"
		base.AMR[1] = "mutated-amr"
		if preserved.CanApprove() || preserved.Groups[0] != "eng" || preserved.AMR[1] != "hwk" {
			t.Fatalf("WithTenantAndRoles aliased base slices: %+v", preserved)
		}

		// Non-empty roles replaces and normalizes (filtering unknown/duplicate roles) and clones input slice.
		newRoles := []Role{Role("APPROVER"), Role("unknown"), Role("planner"), Role("approver")}
		rebound, err := preserved.WithTenantAndRoles("tenant-c", newRoles)
		if err != nil {
			t.Fatalf("WithTenantAndRoles(rebind): %v", err)
		}
		newRoles[0] = RoleOperator
		if !rebound.IsVerified() || rebound.TenantID != "tenant-c" {
			t.Fatalf("unexpected rebound principal: %+v", rebound)
		}
		if len(rebound.Roles) != 2 || rebound.Roles[0] != RoleApprover || rebound.Roles[1] != RolePlanner {
			t.Fatalf("rebound.Roles = %v, want [approver planner]", rebound.Roles)
		}
		if !rebound.CanApprove() || !rebound.CanPlan() || !rebound.HasMFA() {
			t.Fatalf("expected rebound principal to hold approver, planner, and MFA: %+v", rebound)
		}
	})
}

func TestValidateDecisionFailClosed(t *testing.T) {
	approver, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
		Issuer:     "proxy",
		Subject:    "u1",
		Username:   "approver-user",
		Name:       "Approver",
		Roles:      []Role{RolePlanner, RoleApprover},
		AuthMethod: AuthMethodAuthentikProxy,
		AMR:        []string{"pwd", "mfa"},
	})
	if err != nil {
		t.Fatalf("NewVerifiedPrincipal(approver): %v", err)
	}
	plannerOnly, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
		Issuer:     "proxy",
		Subject:    "u2",
		Username:   "planner-user",
		Roles:      []Role{RolePlanner},
		AuthMethod: AuthMethodAuthentikProxy,
	})
	if err != nil {
		t.Fatalf("NewVerifiedPrincipal(plannerOnly): %v", err)
	}
	approverNoMFA, err := NewVerifiedPrincipal(VerifiedPrincipalClaims{
		Issuer:     "oidc",
		Subject:    "u3",
		Username:   "approver-nomfa",
		Roles:      []Role{RoleApprover},
		AuthMethod: AuthMethodOIDC,
		AMR:        []string{"pwd"},
	})
	if err != nil {
		t.Fatalf("NewVerifiedPrincipal(approverNoMFA): %v", err)
	}
	unsealedApprover := Principal{
		Issuer:     "proxy",
		Subject:    "u-forged",
		Username:   "forged-admin",
		Roles:      []Role{RoleApprover},
		AuthMethod: AuthMethodBearerToken,
		AMR:        []string{"mfa"},
	}

	cases := []struct {
		name      string
		principal Principal
		req       DecisionRequest
		wantCode  ErrorCode
	}{
		{
			name:      "unauthenticated rejected",
			principal: Principal{},
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionApprove},
			wantCode:  ErrCodeUnauthorized,
		},
		{
			name:      "unsealed struct literal approver rejected",
			principal: unsealedApprover,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionApprove},
			wantCode:  ErrCodeUnauthorized,
		},
		{
			name:      "planner without approver role forbidden",
			principal: plannerOnly,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionApprove},
			wantCode:  ErrCodeForbidden,
		},
		{
			name:      "MFA step-up enforced when required",
			principal: approverNoMFA,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionApprove, RequireMFA: true},
			wantCode:  ErrCodeForbidden,
		},
		{
			name:      "invalid decision rejected",
			principal: approver,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: ApprovalDecision("force")},
			wantCode:  ErrCodeValidation,
		},
		{
			name:      "missing story_id and gate_id rejected",
			principal: approver,
			req:       DecisionRequest{Decision: DecisionApprove},
			wantCode:  ErrCodeValidation,
		},
		{
			name:      "reject reason enforced when required",
			principal: approver,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionReject, RequireReasonOnReject: true},
			wantCode:  ErrCodeValidation,
		},
		{
			name:      "delivered story cannot be rejected",
			principal: approver,
			req:       DecisionRequest{StoryID: "c1/s1", Decision: DecisionReject, CurrentStatus: StoryStatusDelivered},
			wantCode:  ErrCodeInvalidTransition,
		},
		{
			name:      "valid approval succeeds",
			principal: approver,
			req: DecisionRequest{
				StoryID:       "c1/s1",
				Decision:      DecisionApprove,
				Reason:        "looks good",
				StoryDigest:   "sha256:abc",
				CurrentStatus: StoryStatusDraft,
				RequireMFA:    true,
			},
			wantCode: "",
		},
	}

	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := NewApprovalRecord(tc.principal, tc.req, now)
			if tc.wantCode == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if rec.Principal != "user:approver-user" {
					t.Fatalf("Principal = %q, want user:approver-user", rec.Principal)
				}
				if rec.StoryDigest != "sha256:abc" {
					t.Fatalf("StoryDigest = %q, want sha256:abc", rec.StoryDigest)
				}
				if !rec.CreatedAt.Equal(now) {
					t.Fatalf("CreatedAt = %v, want %v", rec.CreatedAt, now)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error code %q, got nil", tc.wantCode)
			}
			if !IsCode(err, tc.wantCode) {
				t.Fatalf("err = %v, want code %q", err, tc.wantCode)
			}
		})
	}
}

func TestStoryStatusTransitions(t *testing.T) {
	allowed := [][2]StoryStatus{
		{StoryStatusDraft, StoryStatusApproved},
		{StoryStatusDraft, StoryStatusRejected},
		{StoryStatusDraft, StoryStatusCanceled},
		{StoryStatusApproved, StoryStatusQueued},
		{StoryStatusApproved, StoryStatusRunning},
		{StoryStatusApproved, StoryStatusDraft}, // stale digest re-approval
		{StoryStatusQueued, StoryStatusRunning},
		{StoryStatusRunning, StoryStatusDelivered},
		{StoryStatusRejected, StoryStatusApproved},
		{StoryStatusCanceled, StoryStatusDraft},
		{StoryStatusDelivered, StoryStatusDelivered}, // idempotent self-transition
	}
	for _, pair := range allowed {
		if err := ValidateStoryTransition(pair[0], pair[1]); err != nil {
			t.Errorf("expected transition %q -> %q to succeed, got %v", pair[0], pair[1], err)
		}
	}

	disallowed := [][2]StoryStatus{
		{StoryStatusDraft, StoryStatusRunning},
		{StoryStatusDraft, StoryStatusDelivered},
		{StoryStatusDelivered, StoryStatusDraft},
		{StoryStatusDelivered, StoryStatusApproved},
		{StoryStatusDelivered, StoryStatusRejected},
		{StoryStatusDelivered, StoryStatusCanceled},
		{StoryStatusCanceled, StoryStatusRunning},
		{StoryStatusRejected, StoryStatusRunning},
	}
	for _, pair := range disallowed {
		err := ValidateStoryTransition(pair[0], pair[1])
		if err == nil || !IsCode(err, ErrCodeInvalidTransition) {
			t.Errorf("expected ErrCodeInvalidTransition for %q -> %q, got %v", pair[0], pair[1], err)
		}
	}
}

func TestSessionStatusTransitionsAndGrantExpiry(t *testing.T) {
	if err := ValidateSessionTransition(SessionStatusCreating, SessionStatusRunning); err != nil {
		t.Fatalf("creating -> running failed: %v", err)
	}
	if err := ValidateSessionTransition(SessionStatusRunning, SessionStatusHibernated); err != nil {
		t.Fatalf("running -> hibernated failed: %v", err)
	}
	if err := ValidateSessionTransition(SessionStatusCreating, SessionStatusHibernated); !IsCode(err, ErrCodeInvalidTransition) {
		t.Fatalf("expected invalid transition creating -> hibernated, got %v", err)
	}

	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	active := SessionGrant{ExpiresAt: now.Add(time.Minute)}
	if !active.IsActive(now) {
		t.Fatal("expected active grant")
	}
	expired := SessionGrant{ExpiresAt: now.Add(-time.Second)}
	if expired.IsActive(now) {
		t.Fatal("expected expired grant to be inactive")
	}
	revokedAt := now.Add(-time.Second)
	revoked := SessionGrant{ExpiresAt: now.Add(time.Minute), RevokedAt: &revokedAt}
	if revoked.IsActive(now) {
		t.Fatal("expected revoked grant to be inactive")
	}
}

func TestAttentionRankingAndEscalationFilter(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	items := []AttentionItem{
		{ID: "resolved-crit", Status: AttentionStatusResolved, Severity: SeverityCritical, Kind: AttentionKindIncidentBrief, CreatedAt: t0},
		{ID: "pending-low", Status: AttentionStatusPending, Severity: SeverityLow, Kind: AttentionKindOperatorTask, CreatedAt: t0},
		{ID: "pending-high-gate", Status: AttentionStatusPending, Severity: SeverityHigh, Kind: AttentionKindHITLGate, CreatedAt: t0.Add(time.Minute)},
		{ID: "pending-high-inc", Status: AttentionStatusPending, Severity: SeverityHigh, Kind: AttentionKindIncidentBrief, CreatedAt: t0.Add(2 * time.Minute)},
		{ID: "pending-crit", Status: AttentionStatusPending, Severity: SeverityCritical, Kind: AttentionKindArchBoundary, CreatedAt: t0.Add(5 * time.Minute)},
	}
	ranked := RankAttentionItems(items)
	got := make([]string, len(ranked))
	for i, it := range ranked {
		got[i] = it.ID
	}
	want := []string{"pending-crit", "pending-high-inc", "pending-high-gate", "pending-low", "resolved-crit"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ranked = %v, want %v", got, want)
		}
	}

	if NormalizeSeverity("sev1") != SeverityCritical || NormalizeSeverity("high") != SeverityHigh || NormalizeSeverity("info") != SeverityLow {
		t.Fatal("unexpected severity normalization")
	}

	esc := Escalation{
		ID:          "rel-1",
		Kind:        AttentionKindReleasePromotion,
		Status:      AttentionStatusPending,
		Environment: "staging",
	}
	if ok, reason := esc.ShouldNotify("created"); ok || reason != "not_prod_promotion" {
		t.Fatalf("staging promotion should be suppressed, got ok=%v reason=%q", ok, reason)
	}
	esc.Environment = "prod"
	if ok, reason := esc.ShouldNotify("created"); !ok || reason != "human_attention" {
		t.Fatalf("prod promotion should notify, got ok=%v reason=%q", ok, reason)
	}
	if gotKey := esc.EffectiveDedupKey(); gotKey != "release_promotion:rel-1" {
		t.Fatalf("EffectiveDedupKey = %q, want release_promotion:rel-1", gotKey)
	}
}

func TestDomainHasZeroSQLOrHTTPImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"database/sql",
		"net/http",
		"encoding/json",
		"jackc/pgx",
		"modernc.org/sqlite",
		"internal/api/store",
		"internal/egress",
		"internal/acpgateway",
		"internal/romcp",
		"internal/workstream",
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbidden {
				if strings.Contains(p, bad) {
					t.Errorf("%s imports forbidden package %q", name, p)
				}
			}
		}
	}
}
