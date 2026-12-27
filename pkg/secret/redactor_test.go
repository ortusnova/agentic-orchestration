package secret_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestRedactorScrubLiteralsAndCanonicalPatterns(t *testing.T) {
	r := secret.NewRedactor("my-custom-secret-999")
	r.AddSecret(secret.New("another-exact-token-777"))

	pem := "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEF\n-----END PRIVATE KEY-----"
	jwt := "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyLTEyMyJ9.signaturepart123456"

	cases := []struct {
		name     string
		input    string
		leaked   string
		expected string
	}{
		{
			name:     "exact literal",
			input:    "upstream failed with my-custom-secret-999 in body",
			leaked:   "my-custom-secret-999",
			expected: "upstream failed with [REDACTED] in body",
		},
		{
			name:     "added Secret literal",
			input:    "hdr=another-exact-token-777",
			leaked:   "another-exact-token-777",
			expected: "hdr=[REDACTED]",
		},
		{
			name:     "bearer header",
			input:    "Authorization: Bearer tok_live_abc123456789",
			leaked:   "tok_live_abc123456789",
			expected: "Authorization: Bearer [REDACTED]",
		},
		{
			name:     "basic header",
			input:    "Authorization: Basic dXNlcjpwYXNzMTIzNA==",
			leaked:   "dXNlcjpwYXNzMTIzNA==",
			expected: "Authorization: Basic [REDACTED]",
		},
		{
			name:     "github classic token",
			input:    "git error: ghp_1234567890abcdef1234567890abcdef",
			leaked:   "ghp_1234567890abcdef1234567890abcdef",
			expected: "git error: [REDACTED]",
		},
		{
			name:     "github fine-grained pat",
			input:    "pat github_pat_11AAABBBCCC_0123456789abcdef",
			leaked:   "github_pat_11AAABBBCCC_0123456789abcdef",
			expected: "pat [REDACTED]",
		},
		{
			name:     "openai / anthropic api key",
			input:    "key sk-ant-api03-abcdefghijklmnopqrstuvwxyz",
			leaked:   "sk-ant-api03-abcdefghijklmnopqrstuvwxyz",
			expected: "key [REDACTED]",
		},
		{
			name:     "aws access key",
			input:    "aws AKIAIOSFODNN7EXAMPLE here",
			leaked:   "AKIAIOSFODNN7EXAMPLE",
			expected: "aws [REDACTED] here",
		},
		{
			name:     "url userinfo",
			input:    "dial postgres://app:superpass123@db.internal:5432/ao",
			leaked:   "superpass123",
			expected: "dial postgres://[REDACTED]@db.internal:5432/ao",
		},
		{
			name:     "jwt",
			input:    "jwt=" + jwt,
			leaked:   "signaturepart123456",
			expected: "jwt=[REDACTED]",
		},
		{
			name:     "pem private key",
			input:    "failed to parse " + pem + " end",
			leaked:   "MIIEvQIBADANBgkqhkiG9w0BAQEF",
			expected: "failed to parse [REDACTED] end",
		},
		{
			name:     "key value assignment",
			input:    `{"client_secret":"supersecretvalue","ok":true}`,
			leaked:   "supersecretvalue",
			expected: `{"client_secret":"[REDACTED]","ok":true}`,
		},
		{
			name:     "bearer and basic with non-space whitespace",
			input:    "auth1=Bearer\tabcdefgh12345678\nauth2=Basic\nsecretcred987654",
			leaked:   "secretcred987654",
			expected: "auth1=Bearer\t[REDACTED]\nauth2=Basic\n[REDACTED]",
		},
		{
			name:     "base64 value with trailing = padding",
			input:    "token=YWJjZGVmZ2hpamtsbW5vcA==",
			leaked:   "YWJjZGVm",
			expected: "token=[REDACTED]",
		},
		{
			name:     "value with embedded colons",
			input:    "api_key=sk_live:123456:tail",
			leaked:   "sk_live",
			expected: "api_key=[REDACTED]",
		},
		{
			name:     "value with embedded equals",
			input:    "password=foo=bar",
			leaked:   "foo=bar",
			expected: "password=[REDACTED]",
		},
		{
			name:     "multiline whitespace after separator",
			input:    "token=\n  secret123",
			leaked:   "secret123",
			expected: "token=\n  [REDACTED]",
		},
		{
			name:     "forgejo token auth scheme",
			input:    "Authorization: token 0123456789abcdef0123456789abcdef",
			leaked:   "0123456789abcdef0123456789abcdef",
			expected: "Authorization: token [REDACTED]",
		},
		{
			name:     "gitlab pat",
			input:    "err glpat-abcdefghijklmnop1234 done",
			leaked:   "glpat-abcdefghijklmnop1234",
			expected: "err [REDACTED] done",
		},
		{
			name:     "google oauth access token",
			input:    "failed with ya29.super-secret-oauth-token expired",
			leaked:   "ya29.super-secret-oauth-token",
			expected: "failed with [REDACTED] expired",
		},
		{
			name:     "x-api-key header",
			input:    "x-api-key: live_key_123456",
			leaked:   "live_key_123456",
			expected: "x-api-key: [REDACTED]",
		},
		{
			name:     "id_token and sandbox_token kv",
			input:    "id_token=idtok_secret_99 sandbox_token=sbtok_secret_88",
			leaked:   "sbtok_secret_88",
			expected: "id_token=[REDACTED] sandbox_token=[REDACTED]",
		},
		{
			name:     "huggingface token",
			input:    "err hf_AbCdEfGhIjKlMnOpQrSt done",
			leaked:   "hf_AbCdEfGhIjKlMnOpQrSt",
			expected: "err [REDACTED] done",
		},
		{
			name:     "groq token",
			input:    "err gsk_AbCdEfGhIjKlMnOpQrSt done",
			leaked:   "gsk_AbCdEfGhIjKlMnOpQrSt",
			expected: "err [REDACTED] done",
		},
		{
			name:     "slack token",
			input:    "err xoxb-12345678-abcdefgh done",
			leaked:   "xoxb-12345678-abcdefgh",
			expected: "err [REDACTED] done",
		},
		{
			name:     "short jwt 8-char segments",
			input:    "jwt=eyJ12345678.abcdefgh.12345678",
			leaked:   "abcdefgh",
			expected: "jwt=[REDACTED]",
		},
		{
			name:     "kv private_key authorization and dsn",
			input:    `private_key="my-priv-key-val" authorization=opaque-auth-val dsn=custom-dsn-secret`,
			leaked:   "my-priv-key-val",
			expected: `private_key="[REDACTED]" authorization=[REDACTED] dsn=[REDACTED]`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := r.Scrub(tc.input)
			if strings.Contains(got, tc.leaked) {
				t.Fatalf("Scrub leaked %q in %q", tc.leaked, got)
			}
			if got != tc.expected {
				t.Fatalf("Scrub = %q, want %q", got, tc.expected)
			}
			// Idempotency: scrubbing twice produces identical output.
			if again := r.Scrub(got); again != got {
				t.Fatalf("Scrub not idempotent: first=%q second=%q", got, again)
			}
		})
	}
}

func TestRedactorOverlappingAndTruncated(t *testing.T) {
	r := secret.NewRedactor("abcdefgh", "efghijkl")
	if got, want := r.Scrub("xx abcdefghijkl yy"), "xx [REDACTED] yy"; got != want {
		t.Fatalf("overlapping Scrub = %q, want %q", got, want)
	}

	r2 := secret.NewRedactor("tok-0123456789")
	if got, want := r2.ScrubTruncated("the key is tok-01234"), "the key is "; got != want {
		t.Fatalf("ScrubTruncated = %q, want %q", got, want)
	}
	if got, want := r2.ScrubTruncated("whole tok-0123456789 then tok-0"), "whole [REDACTED] then "; got != want {
		t.Fatalf("ScrubTruncated whole+partial = %q, want %q", got, want)
	}
	if got := r2.ScrubTruncated("clean words."); got != "clean words." {
		t.Fatalf("ScrubTruncated altered clean text: %q", got)
	}
}

func TestRedactorAddSourceAndEnvironAndWarnOnce(t *testing.T) {
	var logs bytes.Buffer
	r := secret.NewRedactor()
	r.SetWarnLogger(slog.New(slog.NewTextHandler(&logs, nil)))

	r.AddSource("pin", "1234")
	r.AddSource("pin", "5678")
	if got := r.Scrub("pin 1234"); got != "pin 1234" {
		t.Fatalf("short env secret masked: %q", got)
	}
	if n := strings.Count(logs.String(), "too short to mask"); n != 1 {
		t.Fatalf("got %d warnings, want 1:\n%s", n, logs.String())
	}
	r.AddSource("blank", "   ")
	if strings.Contains(logs.String(), "name=blank") {
		t.Fatal("blank value should not warn")
	}

	r.AddSource("header", "Bearer abcdefgh123\r\nsecond-line-value")
	for _, s := range []string{"abcdefgh123", "second-line-value", "Bearer abcdefgh123"} {
		if got := r.Scrub(s); got != secret.Redacted {
			t.Errorf("Scrub(%q) = %q, want %q", s, got, secret.Redacted)
		}
	}

	r.AddEnviron([]string{
		"OPENROUTER_API_KEY=sk-or-0123456789",
		"DATABASE_URL=postgres://app:hunter2hunter2@db:5432/x",
		"HOME=/home/someone-long",
		"NOT_AN_ENTRY",
	})
	for _, s := range []string{"sk-or-0123456789", "app:hunter2hunter2", "hunter2hunter2"} {
		if got := r.Scrub(s); got != secret.Redacted {
			t.Errorf("Scrub(%q) = %q, want %q", s, got, secret.Redacted)
		}
	}
	if got := r.Scrub("/home/someone-long"); got != "/home/someone-long" {
		t.Errorf("ordinary env path masked: %q", got)
	}
}

func TestRedactorReplaceAttrAndScrubError(t *testing.T) {
	r := secret.NewRedactor("viewer-token-xyz")
	var out bytes.Buffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{ReplaceAttr: r.ReplaceAttr}))
	log.Info("start",
		slog.String("t", "viewer-token-xyz"),
		slog.Any("err", errors.New("bad viewer-token-xyz")),
		slog.Any("argv", []string{"agent", "--token", "viewer-token-xyz"}),
		slog.Int("n", 3),
	)
	if strings.Contains(out.String(), "viewer-token-xyz") {
		t.Fatalf("secret reached log: %s", out.String())
	}
	if !strings.Contains(out.String(), "n=3") {
		t.Fatalf("int attribute lost: %s", out.String())
	}
	if got := r.ScrubError(nil); got != "" {
		t.Fatalf("ScrubError(nil) = %q", got)
	}
	if got := r.ScrubError(errors.New("err viewer-token-xyz")); got != "err [REDACTED]" {
		t.Fatalf("ScrubError = %q", got)
	}
}

func TestRedactorConcurrency(t *testing.T) {
	r := secret.NewRedactor("initial-secret-value")
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			tok := fmt.Sprintf("concurrent-secret-%02d", id)
			r.Add(tok)
			r.AddSecret(secret.New("sec-val-" + tok))
		}(i)
		go func(id int) {
			defer wg.Done()
			msg := fmt.Sprintf("Authorization: Bearer concurrent-token-%02d initial-secret-value", id)
			got := r.Scrub(msg)
			if strings.Contains(got, "initial-secret-value") || strings.Contains(got, "concurrent-token-") {
				t.Errorf("concurrent Scrub leaked secret: %q", got)
			}
		}(i)
	}
	wg.Wait()
}

func TestStatelessScrubAndHelpers(t *testing.T) {
	if got := secret.Scrub("token raw-one-off-secret Bearer xyz12345", "raw-one-off-secret"); got != "token [REDACTED] Bearer [REDACTED]" {
		t.Fatalf("Scrub = %q", got)
	}
	if !secret.IsSecretEnvName("OPENAI_API_KEY") || !secret.IsSecretEnvName("PG_CONNECTION_STRING") || secret.IsSecretEnvName("PATH") {
		t.Fatal("IsSecretEnvName mismatch")
	}
	if got := secret.URLUserinfo("postgres://u:p@host/db"); got != "u:p" {
		t.Fatalf("URLUserinfo = %q", got)
	}
	if got := secret.RedactURL("https://user:secretpass@example.com/path"); strings.Contains(got, "secretpass") {
		t.Fatalf("RedactURL leaked password: %q", got)
	}
}
