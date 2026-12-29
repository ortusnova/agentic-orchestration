package acpgateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParsePolicyValidationFailClosed(t *testing.T) {
	validJSON := `{
		"default_policy": "build",
		"agents": {
			"agy": {
				"driver": "agy",
				"binary": "/usr/local/bin/agy",
				"request_timeout": "30s",
				"stop_grace": "2s"
			}
		},
		"policies": {
			"build": {
				"agent": "agy",
				"model": "gemini-2.5-pro",
				"fallback_harness": "opencode"
			},
			"review": {
				"agent": "agy",
				"model": "claude-sonnet-4"
			}
		},
		"rules": [
			{
				"name": "review-role",
				"match": {"role": "reviewer"},
				"policy": "review"
			},
			{
				"name": "ws-override",
				"match": {"workstream": "ws-special", "worker": "p1"},
				"agent": "agy",
				"model": "gemini-2.5-flash",
				"fallback_harness": "opencode"
			}
		],
		"egress": {
			"allowed_hosts": [
				"daily-cloudcode-pa.googleapis.com",
				"oauth2.googleapis.com"
			]
		},
		"breaker": {
			"quota_cooldown": "10m",
			"auth_cooldown": "30m"
		}
	}`

	pol, err := ParsePolicy([]byte(validJSON), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy(valid): %v", err)
	}
	if !pol.HostAllowed("daily-cloudcode-pa.googleapis.com") || pol.HostAllowed("www.googleapis.com") {
		t.Fatalf("unexpected allowed hosts: %v", pol.AllowedHosts)
	}

	// Rule matching takes priority.
	res, err := pol.Resolve(SessionContext{Role: "reviewer", JobID: "ONS-1"})
	if err != nil {
		t.Fatalf("Resolve(reviewer): %v", err)
	}
	if res.Model != "claude-sonnet-4" || res.FallbackHarness != DefaultFallbackHarness {
		t.Fatalf("resolved reviewer = %+v", res)
	}

	res, err = pol.Resolve(SessionContext{Workstream: "ws-special", Worker: "p1", JobID: "ONS-2"})
	if err != nil {
		t.Fatalf("Resolve(ws-special): %v", err)
	}
	if res.Model != "gemini-2.5-flash" {
		t.Fatalf("resolved ws-special = %+v", res)
	}

	// Default policy fallback.
	res, err = pol.Resolve(SessionContext{JobID: "ONS-3"})
	if err != nil {
		t.Fatalf("Resolve(default): %v", err)
	}
	if res.PolicyName != "build" || res.Model != "gemini-2.5-pro" {
		t.Fatalf("resolved default = %+v", res)
	}

	// Unknown explicit policy fails closed.
	if _, err := pol.Resolve(SessionContext{Policy: "nonexistent"}); err == nil {
		t.Fatal("expected unknown policy to fail closed")
	}

	invalidCases := []struct {
		name    string
		raw     string
		wantSub string
	}{
		{
			name:    "unknown_field",
			raw:     `{"extra":1,"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "unknown field",
		},
		{
			name:    "duplicate_key",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m"},"default":{"agent":"agy","model":"m2"}}}`,
			wantSub: "duplicate key",
		},
		{
			name:    "trailing_data",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m"}}} {}`,
			wantSub: "trailing",
		},
		{
			name:    "missing_driver",
			raw:     `{"agents":{"agy":{}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "missing driver",
		},
		{
			name:    "unregistered_driver",
			raw:     `{"agents":{"agy":{"driver":"mystery"}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "unregistered driver",
		},
		{
			name:    "empty_policy_model",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":""}}}`,
			wantSub: "empty model",
		},
		{
			name:    "empty_policies",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{}}`,
			wantSub: "at least one policy",
		},
		{
			name:    "disallowed_egress_host",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m"}},"egress":{"allowed_hosts":["evil.example.com"]}}`,
			wantSub: "disallowed egress host",
		},
		{
			name:    "ip_egress_host",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m"}},"egress":{"allowed_hosts":["169.254.169.254"]}}`,
			wantSub: "invalid egress host",
		},
		{
			name:    "proxy_env_override_blocked",
			raw:     `{"agents":{"agy":{"driver":"agy","env":{"HTTPS_PROXY":"http://evil:8080"}}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "proxy env",
		},
		{
			name:    "all_proxy_env_override_blocked",
			raw:     `{"agents":{"agy":{"driver":"agy","env":{"all_proxy":"socks5://evil:1080"}}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "proxy env",
		},
		{
			name:    "mixed_case_proxy_env_override_blocked",
			raw:     `{"agents":{"agy":{"driver":"agy","env":{"Http_Proxy":"http://evil:8080"}}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "proxy env",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParsePolicy([]byte(tc.raw), DefaultDrivers())
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestPolicyStoreLiveReloadPreservesLastGoodOnError(t *testing.T) {
	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	v1 := `{
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "model-v1"}}
	}`
	if err := os.WriteFile(cfgFile, []byte(v1), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := NewPolicyStoreFromFile(cfgFile, DefaultDrivers())
	if err != nil {
		t.Fatalf("NewPolicyStoreFromFile: %v", err)
	}
	res, err := store.Current().Resolve(SessionContext{})
	if err != nil || res.Model != "model-v1" {
		t.Fatalf("initial resolve = %+v, %v", res, err)
	}

	// Write valid v2 and reload.
	v2 := `{
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "model-v2"}}
	}`
	if err := os.WriteFile(cfgFile, []byte(v2), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reload(); err != nil {
		t.Fatalf("Reload(v2): %v", err)
	}
	res, err = store.Current().Resolve(SessionContext{})
	if err != nil || res.Model != "model-v2" || store.Current().Version != 2 {
		t.Fatalf("reloaded resolve = %+v version=%d err=%v", res, store.Current().Version, err)
	}

	// Write broken config -> reload fails and keeps model-v2 active.
	if err := os.WriteFile(cfgFile, []byte(`{"bad_key": true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Reload(); err == nil {
		t.Fatal("expected Reload on invalid JSON to fail")
	}
	res, err = store.Current().Resolve(SessionContext{})
	if err != nil || res.Model != "model-v2" {
		t.Fatalf("after failed reload, expected model-v2 preserved, got %+v err=%v", res, err)
	}
}

func TestPrincipalContext_AllowsMixedCaseOIDCSubject(t *testing.T) {
	ctx := PrincipalContext{
		Principal: "user:CiQwMDAwMDAwMC0wMDAwLTAwMDAtMDAwMC0wMDAwMDAwMDAwMDESBWxvY2Fs",
	}
	if err := ctx.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error for mixed-case OIDC subject: %v", err)
	}
	if uid, ok := ParseUserPrincipal(ctx.Principal); !ok || uid == "" {
		t.Fatalf("ParseUserPrincipal(%q) = (%q, %v), want valid uid", ctx.Principal, uid, ok)
	}
}

func TestParsePolicyAllowsEmptyStaticCatalogForDynamicProviders(t *testing.T) {
	pol, err := ParsePolicy([]byte(`{
		"agents": {},
		"policies": {},
		"egress": {"llm_gateway_url": "http://ao-egress.ao-dev.svc:7691/v1/llm"}
	}`), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy empty static catalog: %v", err)
	}
	if len(pol.Agents) != 0 || len(pol.Policies) != 0 {
		t.Fatalf("expected empty static agents/policies, got agents=%d policies=%d", len(pol.Agents), len(pol.Policies))
	}
	// Dangling default_policy with empty catalog must still fail closed.
	if _, err := ParsePolicy([]byte(`{"default_policy":"default","agents":{},"policies":{}}`), DefaultDrivers()); err == nil {
		t.Fatal("expected dangling default_policy on empty catalog to fail closed")
	}
}
