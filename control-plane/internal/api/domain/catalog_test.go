package domain

import (
	"math"
	"testing"
	"time"
)

func TestSessionModeValidation(t *testing.T) {
	for _, mode := range []SessionMode{SessionModeInteractive, SessionModeAutonomous, SessionModeHybrid} {
		if !IsValidSessionMode(mode) {
			t.Fatalf("expected valid session mode %q", mode)
		}
	}
	for _, bad := range []SessionMode{"", "manual", "INTERACTIVE"} {
		if IsValidSessionMode(bad) {
			t.Fatalf("expected invalid session mode %q", bad)
		}
	}
}

func TestWorkstreamFlowValidate(t *testing.T) {
	valid := WorkstreamFlow{
		Slug:             "feature-dev",
		Name:             "Feature Development",
		WorkClass:        "standard",
		DefaultBudgetUSD: 10.5,
		Enabled:          true,
		Steps: []FlowStep{
			{ID: "plan", Name: "Plan", Kind: "agent", TimeoutSeconds: 300},
			{ID: "code", Name: "Implement", Kind: "agent", WorkClass: "standard"},
		},
		Gates: []FlowGate{
			{AfterStep: "plan", Kind: "hitl_approval", RequiredRole: RoleApprover, RequireMFA: true},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid flow failed: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*WorkstreamFlow)
	}{
		{"empty_slug", func(f *WorkstreamFlow) { f.Slug = "" }},
		{"bad_slug_char", func(f *WorkstreamFlow) { f.Slug = "bad slug/1" }},
		{"empty_name", func(f *WorkstreamFlow) { f.Name = "   " }},
		{"negative_budget", func(f *WorkstreamFlow) { f.DefaultBudgetUSD = -1 }},
		{"nan_budget", func(f *WorkstreamFlow) { f.DefaultBudgetUSD = math.NaN() }},
		{"no_steps", func(f *WorkstreamFlow) { f.Steps = nil }},
		{"duplicate_step_id", func(f *WorkstreamFlow) { f.Steps = append(f.Steps, FlowStep{ID: "plan", Name: "Dup", Kind: "agent"}) }},
		{"negative_step_timeout", func(f *WorkstreamFlow) { f.Steps[0].TimeoutSeconds = -5 }},
		{"missing_step_kind", func(f *WorkstreamFlow) { f.Steps[0].Kind = "" }},
		{"dangling_gate_after_step", func(f *WorkstreamFlow) { f.Gates = []FlowGate{{AfterStep: "nonexistent", Kind: "hitl"}} }},
		{"invalid_gate_role", func(f *WorkstreamFlow) {
			f.Gates = []FlowGate{{AfterStep: "plan", Kind: "hitl", RequiredRole: "superadmin"}}
		}},
		{"empty_gate_kind", func(f *WorkstreamFlow) { f.Gates = []FlowGate{{AfterStep: "plan", Kind: ""}} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := valid
			f.Steps = append([]FlowStep(nil), valid.Steps...)
			f.Gates = append([]FlowGate(nil), valid.Gates...)
			tc.mutate(&f)
			if err := f.Validate(); !IsCode(err, ErrCodeValidation) {
				t.Fatalf("case %s: err = %v, want ErrCodeValidation", tc.name, err)
			}
		})
	}
}

func TestProjectRepositoryAndWorkClassValidation(t *testing.T) {
	if err := (ProjectRecord{Slug: "core-platform", Name: "Core Platform"}).Validate(); err != nil {
		t.Fatalf("valid project failed: %v", err)
	}
	if err := (ProjectRecord{Slug: "bad slug", Name: "Core"}).Validate(); !IsCode(err, ErrCodeValidation) {
		t.Fatalf("bad project slug err = %v, want ErrCodeValidation", err)
	}
	if err := (ProjectRecord{Slug: "core", Name: ""}).Validate(); !IsCode(err, ErrCodeValidation) {
		t.Fatalf("empty project name err = %v, want ErrCodeValidation", err)
	}

	if err := (RepositoryRecord{ProjectID: "proj-1", ForgeKind: ForgeKindGitHub, Slug: "acme/app"}).Validate(); err != nil {
		t.Fatalf("valid repository failed: %v", err)
	}
	for _, bad := range []RepositoryRecord{
		{ProjectID: "", ForgeKind: ForgeKindGitHub, Slug: "acme/app"},
		{ProjectID: "proj-1", ForgeKind: "gitlab", Slug: "acme/app"},
		{ProjectID: "proj-1", ForgeKind: ForgeKindForgejo, Slug: "../escape"},
		{ProjectID: "proj-1", ForgeKind: ForgeKindForgejo, Slug: "/leading"},
	} {
		if err := bad.Validate(); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("bad repository %+v err = %v, want ErrCodeValidation", bad, err)
		}
	}

	if err := (WorkClassRecord{Name: "custom-ops", ConfigJSON: `{"budget_usd":25}`}).Validate(); err != nil {
		t.Fatalf("valid workclass failed: %v", err)
	}
	if err := (WorkClassRecord{Name: "custom-ops", ConfigJSON: ""}).Validate(); err != nil {
		t.Fatalf("empty config_json workclass should default cleanly: %v", err)
	}
	for _, bad := range []WorkClassRecord{
		{Name: "", ConfigJSON: `{}`},
		{Name: "custom ops", ConfigJSON: `{}`},
		{Name: "custom-ops", ConfigJSON: `{invalid`},
		{Name: "custom-ops", ConfigJSON: `["not-an-object"]`},
	} {
		if err := bad.Validate(); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("bad workclass %+v err = %v, want ErrCodeValidation", bad, err)
		}
	}
}

func TestUsageAndQuotaWindowValidation(t *testing.T) {
	u := UsageRecord{
		Provider:     "anthropic",
		Model:        "claude-sonnet-4",
		BillingMode:  "api",
		InputTokens:  1000,
		OutputTokens: 250,
		CachedTokens: 50,
		CostUSD:      0.012,
	}
	if err := u.Validate(); err != nil {
		t.Fatalf("valid usage record failed: %v", err)
	}
	if u.TotalTokens() != 1300 {
		t.Fatalf("TotalTokens = %d, want 1300", u.TotalTokens())
	}
	for _, bad := range []UsageRecord{
		{Provider: "", Model: "m", BillingMode: "api"},
		{Provider: "p", Model: "", BillingMode: "api"},
		{Provider: "p", Model: "m", BillingMode: "credits"},
		{Provider: "p", Model: "m", BillingMode: "local", InputTokens: -1},
		{Provider: "p", Model: "m", BillingMode: "subscription", CostUSD: -0.01},
		{Provider: "p", Model: "m", BillingMode: "metered", CostUSD: math.Inf(1)},
	} {
		if err := bad.Validate(); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("bad usage %+v err = %v, want ErrCodeValidation", bad, err)
		}
	}

	now := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	q := QuotaWindow{
		Scope:       "tenant",
		ScopeID:     "acme",
		Period:      "monthly",
		LimitUSD:    100,
		SpentUSD:    45.5,
		LimitTokens: 1_000_000,
		SpentTokens: 100_000,
		WindowStart: now,
		WindowEnd:   now.Add(30 * 24 * time.Hour),
	}
	if err := q.Validate(); err != nil {
		t.Fatalf("valid quota failed: %v", err)
	}
	if q.IsExceeded() {
		t.Fatal("quota should not be exceeded yet")
	}
	q.SpentUSD = 100
	if !q.IsExceeded() {
		t.Fatal("quota should be exceeded at LimitUSD")
	}

	for _, bad := range []QuotaWindow{
		{Scope: "unknown", ScopeID: "x", Period: "daily"},
		{Scope: "tenant", ScopeID: "", Period: "daily"},
		{Scope: "tenant", ScopeID: "x", Period: "yearly"},
		{Scope: "tenant", ScopeID: "x", Period: "daily", LimitUSD: -5},
		{Scope: "tenant", ScopeID: "x", Period: "daily", SpentTokens: -1},
		{Scope: "tenant", ScopeID: "x", Period: "daily", WindowStart: now, WindowEnd: now},
	} {
		if err := bad.Validate(); !IsCode(err, ErrCodeValidation) {
			t.Fatalf("bad quota %+v err = %v, want ErrCodeValidation", bad, err)
		}
	}
}
