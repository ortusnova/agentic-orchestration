package orgctx

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestACLValidationAndCallerAccess(t *testing.T) {
	for _, valid := range []string{"public", "operator-private", "workstream:ws-123", "space:team-a"} {
		if _, err := ValidateACLScope(valid); err != nil {
			t.Fatalf("expected valid scope %q, got %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "private", "workstream:", "workstream:a..b", "space:", "space:../x", "space:bad/id"} {
		if _, err := ValidateACLScope(invalid); err == nil {
			t.Fatalf("expected invalid scope %q to fail", invalid)
		}
	}

	// Space ACL requires owner_principal or allowed_groups.
	if _, _, _, _, err := ValidateSpaceACL("space:alpha", "alpha", "", nil); err == nil {
		t.Fatalf("expected space without owner or groups to fail closed")
	}

	const testTenant = "tenant-a"
	wsACL, err := CallerACLForWorkstream("ws-1", true, "alice", []string{"eng"})
	if err != nil {
		t.Fatalf("CallerACLForWorkstream: %v", err)
	}
	// Unbound CallerACL must fail closed until bound to an explicit TenantID.
	if wsACL.AllowsRow(testTenant, "public", "default", "", "", nil) {
		t.Fatalf("expected unbound CallerACL to fail closed")
	}
	wsACL, err = wsACL.WithTenant(testTenant)
	if err != nil {
		t.Fatalf("WithTenant: %v", err)
	}
	if !wsACL.AllowsRow(testTenant, "public", "default", "", "", nil) {
		t.Fatalf("expected public row allowed")
	}
	if !wsACL.AllowsRow(testTenant, "workstream:ws-1", "default", "", "", nil) {
		t.Fatalf("expected matching workstream row allowed")
	}
	if wsACL.AllowsRow(testTenant, "workstream:ws-2", "default", "", "", nil) {
		t.Fatalf("expected cross-workstream row denied")
	}
	if wsACL.AllowsRow(testTenant, "operator-private", "default", "", "", nil) {
		t.Fatalf("expected operator-private denied to worker")
	}
	if !wsACL.AllowsRow(testTenant, "space:alpha", "files", "alpha", "user:alice", nil) {
		t.Fatalf("expected owner principal allowed on space")
	}
	if !wsACL.AllowsRow(testTenant, "space:beta", "files", "beta", "user:bob", []string{"eng"}) {
		t.Fatalf("expected group member allowed on space")
	}
	if wsACL.AllowsRow(testTenant, "space:gamma", "files", "gamma", "user:bob", []string{"finance"}) {
		t.Fatalf("expected unrelated space denied")
	}
	if wsACL.AllowsRow("tenant-b", "public", "default", "", "", nil) {
		t.Fatalf("expected cross-tenant public row denied")
	}
	if wsACL.AllowsRow("", "public", "default", "", "", nil) {
		t.Fatalf("expected empty tenant row denied")
	}
}

func TestSecretRedactorAndBoundedJSON(t *testing.T) {
	red := NewSecretRedactor("super-secret-token-value")
	raw := "Authorization: Bearer super-secret-token-value Forgejo: token deadbeef12345678 " +
		"gh_tok=ghp_123456789012345678901234567890123456 gl=glpat-abcdefghijklmnop12 " +
		"hf=hf_AbCdEfGhIjKlMnOpQr gsk=gsk_AbCdEfGhIjKlMnOpQr slack=xoxb-12345678-abcd " +
		"jwt=eyJ12345678.abcdefgh.12345678 private_key=raw-priv-material authorization=raw-auth-val " +
		"dsn=postgres://user:pass123@db:5432/ctx"
	scrubbed := red.ScrubText(raw)
	for _, leaked := range []string{
		"super-secret-token-value",
		"deadbeef12345678",
		"ghp_123456789012345678901234567890123456",
		"glpat-abcdefghijklmnop12",
		"hf_AbCdEfGhIjKlMnOpQr",
		"gsk_AbCdEfGhIjKlMnOpQr",
		"xoxb-12345678-abcd",
		"eyJ12345678.abcdefgh.12345678",
		"raw-priv-material",
		"raw-auth-val",
		"pass123",
	} {
		if strings.Contains(scrubbed, leaked) {
			t.Fatalf("redactor leaked %q in %q", leaked, scrubbed)
		}
	}

	// Non-secret token metrics must be preserved while *_token string fields are redacted.
	val := map[string]any{
		"token_count":  42,
		"input_tokens": 100,
		"access_token": "secret-access-token",
		"content":      strings.Repeat("hello world ", 200),
	}
	bounded := red.FormatBoundedJSON(val, 256)
	if len(bounded) > 256 {
		t.Fatalf("FormatBoundedJSON exceeded maxBytes: %d > 256", len(bounded))
	}
	if strings.Contains(bounded, "secret-access-token") {
		t.Fatalf("FormatBoundedJSON leaked access_token: %s", bounded)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(bounded), &decoded); err != nil {
		t.Fatalf("bounded JSON invalid: %v (%s)", err, bounded)
	}
	if decoded["token_count"] != float64(42) || decoded["truncated"] != true {
		t.Fatalf("unexpected bounded JSON payload: %+v", decoded)
	}
}

func TestConfigSecretsSelfRedactOnFormat(t *testing.T) {
	authCfg := AuthConfig{
		ControlPlaneToken:    secret.New("cp-super-secret-value"),
		OperatorTokens:       []secret.Secret{secret.New("tenant-a:op-super-secret-value")},
		OperatorTokenTenants: map[secret.Secret]string{secret.New("map-super-secret-value"): "tenant-b"},
		OperatorProxySecret:  secret.New("proxy-super-secret-value"),
	}
	embCfg := EmbeddingConfig{Token: secret.New("embed-super-secret-value")}
	telCfg := TelemetryConfig{BearerToken: secret.New("otlp-super-secret-value")}

	formatted := fmt.Sprintf("%+v %#v %+v %+v", authCfg, authCfg, embCfg, telCfg)
	for _, raw := range []string{
		"cp-super-secret-value",
		"op-super-secret-value",
		"map-super-secret-value",
		"proxy-super-secret-value",
		"embed-super-secret-value",
		"otlp-super-secret-value",
	} {
		if strings.Contains(formatted, raw) {
			t.Fatalf("formatted config leaked raw secret %q: %s", raw, formatted)
		}
	}
}

func TestSecretRedactorZeroValueConcurrentSafe(t *testing.T) {
	r := &SecretRedactor{}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			r.AddSecrets(fmt.Sprintf("concurrent-zero-secret-%02d", id))
		}(i)
		go func(id int) {
			defer wg.Done()
			got := r.ScrubText(fmt.Sprintf("Authorization: token deadbeef%02d999999", id))
			if strings.Contains(got, fmt.Sprintf("deadbeef%02d999999", id)) {
				t.Errorf("concurrent zero-value ScrubText leaked token: %q", got)
			}
		}(i)
	}
	wg.Wait()
}
