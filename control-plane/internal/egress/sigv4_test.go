package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// TestSignAWSV4OfficialGoldenVector verifies our Go-stdlib AWS SigV4 signer
// bit-for-bit against the official AWS Signature Version 4 test vector
// (IAM ListUsers, 20150830T123600Z, us-east-1).
func TestSignAWSV4OfficialGoldenVector(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")

	now := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	creds := AWSCredentials{
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: secret.New("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
	}
	if err := signAWSV4(req, nil, creds, "us-east-1", "iam", now, false); err != nil {
		t.Fatalf("signAWSV4: %v", err)
	}
	const wantAuth = "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
	if got := req.Header.Get("Authorization"); got != wantAuth {
		t.Fatalf("Authorization =\n  %s\nwant:\n  %s", got, wantAuth)
	}
	if got := req.Header.Get("X-Amz-Date"); got != "20150830T123600Z" {
		t.Fatalf("X-Amz-Date = %q, want 20150830T123600Z", got)
	}
}

// TestSignAWSV4BedrockModelWithColonsAndSTS verifies SigV4 signing of Bedrock
// ConverseStream requests with colon-bearing model IDs, ARN slashes, payload
// hash, and temporary STS X-Amz-Security-Token headers.
func TestSignAWSV4BedrockModelWithColonsAndSTS(t *testing.T) {
	modelID := "arn:aws:bedrock:us-east-1:123456789012:inference-profile/us.anthropic.claude-sonnet-4-20250514-v1:0"
	u := &url.URL{
		Scheme:  "https",
		Host:    "bedrock-runtime.us-east-1.amazonaws.com",
		Path:    "/model/" + modelID + "/converse-stream",
		RawPath: "/model/" + sigV4EncodeComponent(modelID) + "/converse-stream",
	}
	body := []byte(`{"messages":[{"role":"user","content":[{"text":"hello"}]}]}`)
	req, err := http.NewRequest(http.MethodPost, u.String(), strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	creds := AWSCredentials{
		AccessKeyID:     "ASIATESTKEYID",
		SecretAccessKey: secret.New("test-secret-access-key-value"),
		SessionToken:    secret.New("IQoJb3JpZ2luX2VjEC0test-sts-token"),
	}
	if err := SignAWSV4(req, body, creds, "us-east-1", "bedrock", now); err != nil {
		t.Fatalf("SignAWSV4: %v", err)
	}

	// Canonical URI must double-encode the wire percent-escapes (%3A -> %253A, %2F -> %252F).
	gotCanonURI := sigV4CanonicalURI(req.URL)
	if !strings.Contains(gotCanonURI, "%253A") || !strings.Contains(gotCanonURI, "%252F") {
		t.Fatalf("canonical URI = %q, want double-encoded colons and slashes", gotCanonURI)
	}
	auth := req.Header.Get("Authorization")
	for _, want := range []string{
		"AWS4-HMAC-SHA256 Credential=ASIATESTKEYID/20261212/us-east-1/bedrock/aws4_request",
		"content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
		"Signature=",
	} {
		if !strings.Contains(auth, want) {
			t.Fatalf("Authorization = %q, missing %q", auth, want)
		}
	}
	if got := req.Header.Get("X-Amz-Content-Sha256"); got != sha256Hex(body) {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", got, sha256Hex(body))
	}
	if got := req.Header.Get("X-Amz-Security-Token"); got != creds.SessionToken.Expose() {
		t.Fatalf("X-Amz-Security-Token = %q, want %q", got, creds.SessionToken)
	}
}

func TestSigV4CredentialProviders(t *testing.T) {
	t.Run("credentials_file_reloads_on_mtime", func(t *testing.T) {
		dir := t.TempDir()
		credFile := filepath.Join(dir, "aws-creds.json")
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		writeCreds := func(ak, sk, st string, exp time.Time) {
			raw, _ := json.Marshal(map[string]string{
				"access_key_id":     ak,
				"secret_access_key": sk,
				"session_token":     st,
				"expiration":        exp.Format(time.RFC3339),
			})
			if err := os.WriteFile(credFile, raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeCreds("AKIA1", "SECRET1", "TOK1", now.Add(time.Hour))

		mgr := newSigV4Manager(func() time.Time { return now }, nil, nil)
		defer mgr.close()
		be := GatewayBackend{
			Name:  "bedrock",
			SigV4: &GatewaySigV4Config{Region: "us-east-1", Service: "bedrock", CredentialsFile: credFile},
		}
		c1, err := mgr.credentials(context.Background(), be)
		if err != nil || c1.AccessKeyID != "AKIA1" || c1.SessionToken.Expose() != "TOK1" {
			t.Fatalf("first creds = %+v, err = %v", c1, err)
		}

		// Update file with a new mtime and verify reload.
		writeCreds("AKIA2", "SECRET2", "TOK2", now.Add(2*time.Hour))
		future := time.Now().Add(5 * time.Second)
		if err := os.Chtimes(credFile, future, future); err != nil {
			t.Fatal(err)
		}
		c2, err := mgr.credentials(context.Background(), be)
		if err != nil || c2.AccessKeyID != "AKIA2" || c2.SessionToken.Expose() != "TOK2" {
			t.Fatalf("reloaded creds = %+v, err = %v", c2, err)
		}
	})

	t.Run("openbao_aws_sts_caches_and_refreshes_near_expiry", func(t *testing.T) {
		var calls atomic.Int64
		bao := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Vault-Token") != "bao-sigv4-token" {
				http.Error(w, "unauthorized", http.StatusForbidden)
				return
			}
			if r.URL.Path != "/v1/aws/sts/bedrock" {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"lease_duration": 600,
				"data": map[string]any{
					"access_key":     "ASIA_BAO_" + string(rune('0'+n)),
					"secret_key":     "secret-bao",
					"security_token": "sts-bao-token",
				},
			})
		}))
		defer bao.Close()

		tokFile := filepath.Join(t.TempDir(), "bao-tok")
		if err := os.WriteFile(tokFile, []byte("bao-sigv4-token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		mgr := newSigV4Manager(func() time.Time { return now }, nil, nil)
		defer mgr.close()

		be := GatewayBackend{
			Name: "bedrock-bao",
			SigV4: &GatewaySigV4Config{
				Region:           "us-east-1",
				Service:          "bedrock",
				OpenBaoAddr:      bao.URL,
				OpenBaoTokenFile: tokFile,
				OpenBaoPath:      "aws/sts/bedrock",
				AllowHTTPOpenBao: true,
				RefreshLeeway:    2 * time.Minute,
			},
		}
		c1, err := mgr.credentials(context.Background(), be)
		if err != nil || c1.AccessKeyID != "ASIA_BAO_1" {
			t.Fatalf("c1 = %+v, err = %v", c1, err)
		}
		// Second call within TTL hits cache.
		c2, err := mgr.credentials(context.Background(), be)
		if err != nil || c2.AccessKeyID != "ASIA_BAO_1" || calls.Load() != 1 {
			t.Fatalf("c2 = %+v, calls = %d, err = %v", c2, calls.Load(), err)
		}
		// Advance into refresh leeway -> refreshes cleanly.
		now = now.Add(9 * time.Minute)
		c3, err := mgr.credentials(context.Background(), be)
		if err != nil || c3.AccessKeyID != "ASIA_BAO_2" || calls.Load() != 2 {
			t.Fatalf("c3 = %+v, calls = %d, err = %v", c3, calls.Load(), err)
		}
	})

	t.Run("sts_assume_role_with_web_identity", func(t *testing.T) {
		var sawToken string
		sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			vals, _ := url.ParseQuery(string(b))
			sawToken = vals.Get("WebIdentityToken")
			if vals.Get("Action") != "AssumeRoleWithWebIdentity" || vals.Get("RoleArn") != "arn:aws:iam::123456789012:role/bedrock" {
				http.Error(w, "bad sts params", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "text/xml")
			_, _ = io.WriteString(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>ASIAWEBID</AccessKeyId><SecretAccessKey>webid-secret</SecretAccessKey><SessionToken>webid-session</SessionToken><Expiration>2026-12-12T13:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`)
		}))
		defer sts.Close()

		jwtFile := filepath.Join(t.TempDir(), "sa-jwt")
		if err := os.WriteFile(jwtFile, []byte("eyJhbGciOiJSUzI1NiJ9.test.sig\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		mgr := newSigV4Manager(func() time.Time { return now }, nil, nil)
		defer mgr.close()

		be := GatewayBackend{
			Name: "bedrock-irsa",
			SigV4: &GatewaySigV4Config{
				Region:               "us-east-1",
				Service:              "bedrock",
				RoleARN:              "arn:aws:iam::123456789012:role/bedrock",
				WebIdentityTokenFile: jwtFile,
				STSEndpoint:          sts.URL,
				AllowHTTPSTS:         true,
			},
		}
		c, err := mgr.credentials(context.Background(), be)
		if err != nil {
			t.Fatalf("assumeRoleWithWebIdentity: %v", err)
		}
		if c.AccessKeyID != "ASIAWEBID" || c.SessionToken.Expose() != "webid-session" || sawToken != "eyJhbGciOiJSUzI1NiJ9.test.sig" {
			t.Fatalf("unexpected creds=%+v sawToken=%q", c, sawToken)
		}
	})
}

func TestSigV4ConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "missing_sigv4_block",
			raw:  `{"backends":{"b":{"base_url":"https://bedrock-runtime.us-east-1.amazonaws.com","protocol":"bedrock-converse","transport":"aws-sigv4"}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "requires a sigv4 configuration block",
		},
		{
			name: "missing_region_not_inferable",
			raw:  `{"backends":{"b":{"base_url":"https://bedrock.internal","protocol":"bedrock-converse","transport":"aws-sigv4","sigv4":{"use_env":true}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "sigv4.region is required",
		},
		{
			name: "missing_credential_source",
			raw:  `{"backends":{"b":{"base_url":"https://bedrock-runtime.us-east-1.amazonaws.com","protocol":"bedrock-converse","transport":"aws-sigv4","sigv4":{}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "must declare a credential source",
		},
		{
			name: "rejects_raw_secret_field",
			raw:  `{"backends":{"b":{"base_url":"https://bedrock-runtime.us-east-1.amazonaws.com","protocol":"bedrock-converse","transport":"aws-sigv4","sigv4":{"secret_access_key":"raw"}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: `unknown field "secret_access_key"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLLMGatewayConfig([]byte(tc.raw))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}

	// Valid config infers region from bedrock-runtime.<region>.amazonaws.com.
	cfg := mustParseGateway(t, `{"backends":{"b":{"base_url":"https://bedrock-runtime.us-west-2.amazonaws.com","protocol":"bedrock-converse","transport":"aws-sigv4","sigv4":{"use_env":true}}},"aliases":{"a":[{"backend":"b","model":"us.anthropic.claude-sonnet-4-20250514-v1:0"}]}}`)
	be, _ := cfg.Lookup("b")
	if be.SigV4 == nil || be.SigV4.Region != "us-west-2" || be.SigV4.Service != "bedrock" {
		t.Fatalf("be.SigV4 = %+v, want region=us-west-2 service=bedrock", be.SigV4)
	}
}

func TestSigV4TenantIsolationRedirectBlockingAndBodyCap(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	mgr := newSigV4Manager(func() time.Time { return now }, nil, nil)
	defer mgr.close()

	fileA := filepath.Join(t.TempDir(), "creds-a.json")
	fileB := filepath.Join(t.TempDir(), "creds-b.json")
	_ = os.WriteFile(fileA, []byte(`{"access_key_id":"AKIA_TENANT_A","secret_access_key":"sec-a"}`), 0o600)
	_ = os.WriteFile(fileB, []byte(`{"access_key_id":"AKIA_TENANT_B","secret_access_key":"sec-b"}`), 0o600)

	beA := GatewayBackend{Name: "shared-bedrock", SigV4: &GatewaySigV4Config{Region: "us-east-1", CredentialsFile: fileA}}
	beB := GatewayBackend{Name: "shared-bedrock", SigV4: &GatewaySigV4Config{Region: "us-east-1", CredentialsFile: fileB}}

	cA, err := mgr.credentials(withGatewayTenantID(context.Background(), "tenant-a"), beA)
	if err != nil || cA.AccessKeyID != "AKIA_TENANT_A" {
		t.Fatalf("tenant-a creds = %+v, err = %v", cA, err)
	}
	cB, err := mgr.credentials(withGatewayTenantID(context.Background(), "tenant-b"), beB)
	if err != nil || cB.AccessKeyID != "AKIA_TENANT_B" {
		t.Fatalf("tenant-b creds = %+v, err = %v (cross-tenant cache collision!)", cB, err)
	}

	// STS redirect is refused without leaking WebIdentityToken.
	var stolen atomic.Int64
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		stolen.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evil.Close()
	redirSTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redirSTS.Close()

	jwtFile := filepath.Join(t.TempDir(), "jwt")
	_ = os.WriteFile(jwtFile, []byte("secret-jwt\n"), 0o600)
	beRedir := GatewayBackend{
		Name: "redir-sts",
		SigV4: &GatewaySigV4Config{
			Region:               "us-east-1",
			RoleARN:              "arn:aws:iam::123456789012:role/bedrock",
			WebIdentityTokenFile: jwtFile,
			STSEndpoint:          redirSTS.URL,
			AllowHTTPSTS:         true,
		},
	}
	if _, err := mgr.credentials(withGatewayTenantID(context.Background(), "tenant-a"), beRedir); err == nil {
		t.Fatal("expected STS redirect to fail closed")
	}
	if stolen.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", stolen.Load())
	}

	// Oversized request body fails closed in cloneRequestBodyBytes.
	oversized := bytes.NewReader(make([]byte, maxSigV4BodyBytes+1))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://bedrock-runtime.us-east-1.amazonaws.com/model/m/converse", oversized)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cloneRequestBodyBytes(req); err == nil || !strings.Contains(err.Error(), "exceeds sigv4 signing limit") {
		t.Fatalf("cloneRequestBodyBytes oversized: got err=%v, want signing limit error", err)
	}
}
