package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

func TestNewProviderValidation(t *testing.T) {
	if _, err := NewProvider("gitlab", "https://gitlab.example", "", nil); err == nil {
		t.Fatal("expected error for unsupported forge kind")
	}
	if _, err := NewProvider(domain.ForgeKindForgejo, "", "", nil); err == nil {
		t.Fatal("expected error when forgejo base URL is empty")
	}
	if _, err := NewProvider(domain.ForgeKindGitHub, "ftp://api.github.com", "", nil); err == nil {
		t.Fatal("expected error for non-http(s) base URL")
	}
	for _, badURL := range []string{
		"https://user:pass@api.github.com",
		"https:///missing-host",
		"https://api.github.com/path#frag",
	} {
		if _, err := NewProvider(domain.ForgeKindGitHub, badURL, "", nil); err == nil {
			t.Fatalf("expected error for invalid base URL %q", badURL)
		}
	}
	gh, err := NewProvider(domain.ForgeKindGitHub, "", "tok", nil)
	if err != nil {
		t.Fatalf("NewProvider(github, default URL): %v", err)
	}
	if gh.Kind() != domain.ForgeKindGitHub {
		t.Fatalf("Kind() = %q, want github", gh.Kind())
	}
}

func TestForgeSSRFAndCrossOriginRedirectBlocked(t *testing.T) {
	var evilHits int
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		evilHits++
		w.WriteHeader(http.StatusOK)
	}))
	defer evil.Close()

	// 1. Default client (nil) rejects loopback, cloud metadata, and non-cluster private IPs fail-closed.
	ghLoop, err := NewGitHubProvider(evil.URL, "gh-tok", nil)
	if err != nil {
		t.Fatalf("NewGitHubProvider loopback URL: %v", err)
	}
	if _, err := ghLoop.PullsSince(context.Background(), "acme/app", ""); err == nil {
		t.Fatal("expected default GitHubProvider to block loopback SSRF unconditionally")
	}
	ghMeta, err := NewGitHubProvider("http://169.254.169.254", "gh-tok", nil)
	if err != nil {
		t.Fatalf("NewGitHubProvider metadata URL: %v", err)
	}
	if _, err := ghMeta.PullsSince(context.Background(), "acme/app", ""); err == nil {
		t.Fatal("expected default GitHubProvider to block metadata SSRF")
	}
	ghPriv, err := NewGitHubProvider("http://10.0.0.1", "gh-tok", nil)
	if err != nil {
		t.Fatalf("NewGitHubProvider private IP URL: %v", err)
	}
	if _, err := ghPriv.PullsSince(context.Background(), "acme/app", ""); err == nil {
		t.Fatal("expected default GitHubProvider to block RFC1918 private IP SSRF")
	}

	// 2. Non-loopback default client blocks dialing loopback IPs (DNS rebinding protection).
	ghDefault, err := NewGitHubProvider("", "gh-tok", nil)
	if err != nil {
		t.Fatalf("NewGitHubProvider default: %v", err)
	}
	if tr, ok := ghDefault.http.client.Transport.(*http.Transport); !ok || tr.DialContext == nil {
		t.Fatal("expected default GitHubProvider to wire httpx DialContext")
	} else if conn, dialErr := tr.DialContext(context.Background(), "tcp", "127.0.0.1:80"); dialErr == nil {
		_ = conn.Close()
		t.Fatal("expected default GitHubProvider DialContext to block loopback IP")
	}

	// 3. Cross-origin redirect is blocked even when caller provides an httptest client.
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redir.Close()

	ghRedir, err := NewGitHubProvider(redir.URL, "gh-secret", redir.Client())
	if err != nil {
		t.Fatalf("NewGitHubProvider redirector: %v", err)
	}
	if _, err := ghRedir.PullsSince(context.Background(), "acme/app", ""); err == nil {
		t.Fatal("expected cross-origin redirect to be rejected")
	}
	if evilHits != 0 {
		t.Fatalf("evil redirect target received %d hits, want 0", evilHits)
	}
}

func TestGitHubProvider_PaginationCommitAndRateLimit(t *testing.T) {
	var serverURL string
	var gotAuth, gotAccept, gotAPIVer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAccept = r.Header.Get("Accept")
		gotAPIVer = r.Header.Get("X-GitHub-Api-Version")

		switch {
		case r.URL.Path == "/repos/acme/app/pulls" && r.URL.Query().Get("page") == "":
			w.Header().Set("Link", fmt.Sprintf(`<%s/repos/acme/app/pulls?state=closed&sort=updated&direction=desc&per_page=100&page=2>; rel="next"`, serverURL))
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":           30,
					"title":            "PR 30",
					"merged":           true,
					"merged_at":        "2026-06-01T12:00:00Z",
					"updated_at":       "2026-06-01T12:00:00Z",
					"html_url":         "https://github.com/acme/app/pull/30",
					"merge_commit_sha": "sha-30",
					"head":             map[string]any{"ref": "ao/c1--s3"},
				},
			})
		case r.URL.Path == "/repos/acme/app/pulls" && r.URL.Query().Get("page") == "2":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":     29,
					"title":      "PR 29",
					"merged":     true,
					"merged_at":  "2026-06-01T11:00:00Z",
					"updated_at": "2026-06-01T11:00:00Z",
				},
				{
					"number":     28,
					"title":      "PR 28 (before cursor)",
					"merged":     true,
					"merged_at":  "2026-06-01T09:00:00Z",
					"updated_at": "2026-06-01T09:00:00Z",
				},
			})
		case r.URL.Path == "/repos/acme/app/commits/sha-30":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commit": map[string]any{"message": "Merge PR #30\n\nStory: c1/s3"},
			})
		case r.URL.Path == "/repos/acme/limited/pulls":
			w.Header().Set("Retry-After", "45")
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC).Unix(), 10))
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"API rate limit exceeded"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	serverURL = srv.URL

	p, err := NewGitHubProvider(srv.URL, "gh-secret-tok", srv.Client())
	if err != nil {
		t.Fatalf("NewGitHubProvider: %v", err)
	}
	p.http.nowFn = func() time.Time { return time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC) }

	// Pagination stops at since cursor (excludes PR #28).
	pulls, err := p.PullsSince(context.Background(), "acme/app", "2026-06-01T10:00:00Z")
	if err != nil {
		t.Fatalf("PullsSince: %v", err)
	}
	if len(pulls) != 2 || pulls[0].Number != 30 || pulls[1].Number != 29 {
		t.Fatalf("pulls = %+v, want [#30, #29]", pulls)
	}
	if gotAuth != "Bearer gh-secret-tok" || gotAccept != "application/vnd.github+json" || gotAPIVer != "2022-11-28" {
		t.Fatalf("unexpected GitHub headers: auth=%q accept=%q ver=%q", gotAuth, gotAccept, gotAPIVer)
	}

	// CommitMessage lookup.
	msg, err := p.CommitMessage(context.Background(), "acme/app", "sha-30")
	if err != nil {
		t.Fatalf("CommitMessage: %v", err)
	}
	if msg != "Merge PR #30\n\nStory: c1/s3" {
		t.Fatalf("CommitMessage = %q", msg)
	}

	// Rate-limit parsing on HTTP 403 + X-RateLimit-Remaining: 0.
	_, err = p.PullsSince(context.Background(), "acme/limited", "")
	rlErr, ok := errors.AsType[*ports.ForgeRateLimitError](err)
	if !ok {
		t.Fatalf("expected *ports.ForgeRateLimitError, got %T: %v", err, err)
	}
	if rlErr.Forge != domain.ForgeKindGitHub || rlErr.StatusCode != http.StatusForbidden {
		t.Fatalf("unexpected rate limit error: %+v", rlErr)
	}
	if rlErr.RetryAfter != 45*time.Second {
		t.Fatalf("RetryAfter = %v, want 45s", rlErr.RetryAfter)
	}
	if !rlErr.ResetAt.Equal(time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)) {
		t.Fatalf("ResetAt = %v, want 2026-06-01T13:00:00Z", rlErr.ResetAt)
	}
}

func TestGitHubProvider_RefusesCrossOriginNextLink(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Link", `<https://evil.example/repos/acme/app/pulls?page=2>; rel="next"`)
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"number": 1, "merged": true, "updated_at": "2026-06-01T12:00:00Z"},
		})
	}))
	defer srv.Close()

	p, err := NewGitHubProvider(srv.URL, "tok", srv.Client())
	if err != nil {
		t.Fatalf("NewGitHubProvider: %v", err)
	}
	_, err = p.PullsSince(context.Background(), "acme/app", "")
	fe, ok := errors.AsType[*ports.ForgeError](err)
	if !ok {
		t.Fatalf("expected *ports.ForgeError for cross-origin Link, got %T: %v", err, err)
	}
	if fe.Message != "refused cross-origin forge endpoint" {
		t.Fatalf("message = %q", fe.Message)
	}
}

func TestForgejoProvider_PaginationCommitAndRateLimit(t *testing.T) {
	var gotAuth, gotAccept string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAccept = r.Header.Get("Accept")

		switch {
		case r.URL.Path == "/api/v1/repos/acme/svc/pulls" && r.URL.Query().Get("page") == "1":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":           12,
					"title":            "FJ 12",
					"merged":           true,
					"merged_at":        "2026-06-02T12:00:00Z",
					"updated_at":       "2026-06-02T12:00:00Z",
					"merge_commit_sha": "fj-sha-12",
				},
				{
					"number":     11,
					"title":      "FJ 11",
					"merged":     true,
					"merged_at":  "2026-06-02T11:00:00Z",
					"updated_at": "2026-06-02T11:00:00Z",
				},
			})
		case r.URL.Path == "/api/v1/repos/acme/svc/pulls" && r.URL.Query().Get("page") == "2":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"number":     10,
					"title":      "FJ 10",
					"merged":     true,
					"merged_at":  "2026-06-02T10:30:00Z",
					"updated_at": "2026-06-02T10:30:00Z",
				},
			})
		case r.URL.Path == "/api/v1/repos/acme/svc/git/commits/fj-sha-12":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"commit": map[string]any{"message": "feat: forgejo commit\n\nStory: c2/s1"},
			})
		case r.URL.Path == "/api/v1/repos/acme/ratelimited/pulls":
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`too many requests`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	p, err := NewForgejoProvider(srv.URL, "fj-tok", srv.Client())
	if err != nil {
		t.Fatalf("NewForgejoProvider: %v", err)
	}
	p.pageSize = 2

	pulls, err := p.PullsSince(context.Background(), "acme/svc", "2026-06-02T10:00:00Z")
	if err != nil {
		t.Fatalf("PullsSince: %v", err)
	}
	if len(pulls) != 3 || pulls[0].Number != 12 || pulls[1].Number != 11 || pulls[2].Number != 10 {
		t.Fatalf("pulls = %+v, want [#12, #11, #10]", pulls)
	}
	if gotAuth != "token fj-tok" || gotAccept != "application/json" {
		t.Fatalf("unexpected Forgejo headers: auth=%q accept=%q", gotAuth, gotAccept)
	}

	msg, err := p.CommitMessage(context.Background(), "acme/svc", "fj-sha-12")
	if err != nil {
		t.Fatalf("CommitMessage: %v", err)
	}
	if msg != "feat: forgejo commit\n\nStory: c2/s1" {
		t.Fatalf("CommitMessage = %q", msg)
	}

	_, err = p.PullsSince(context.Background(), "acme/ratelimited", "")
	rlErr, ok := errors.AsType[*ports.ForgeRateLimitError](err)
	if !ok {
		t.Fatalf("expected *ports.ForgeRateLimitError, got %T: %v", err, err)
	}
	if rlErr.Forge != domain.ForgeKindForgejo || rlErr.StatusCode != http.StatusTooManyRequests || rlErr.RetryAfter != 120*time.Second {
		t.Fatalf("unexpected rate limit error: %+v", rlErr)
	}
}

func TestWebhookSignatureVerification(t *testing.T) {
	const secret = "super-secret-hmac-key"
	body := []byte(`{"action":"closed","pull_request":{"number":7,"merged":true}}`)
	ghSig := SignGitHubWebhook(secret, body)
	fjSig := SignForgejoWebhook(secret, body)

	gh := &GitHubProvider{}
	fj := &ForgejoProvider{}

	// Missing secret fails closed.
	if err := gh.VerifyWebhookSignature(http.Header{"X-Hub-Signature-256": {ghSig}}, body, ""); err == nil {
		t.Fatal("expected error when secret is empty for GitHub")
	}
	if err := fj.VerifyWebhookSignature(http.Header{"X-Forgejo-Signature": {fjSig}}, body, ""); err == nil {
		t.Fatal("expected error when secret is empty for Forgejo")
	}

	// Missing signature headers fail closed.
	if err := gh.VerifyWebhookSignature(http.Header{}, body, secret); err == nil {
		t.Fatal("expected missing_signature error for GitHub")
	}
	if err := fj.VerifyWebhookSignature(http.Header{}, body, secret); err == nil {
		t.Fatal("expected missing_signature error for Forgejo")
	}

	// GitHub valid + invalid prefix + wrong digest.
	if err := gh.VerifyWebhookSignature(http.Header{"X-Hub-Signature-256": {ghSig}}, body, secret); err != nil {
		t.Fatalf("valid GitHub signature rejected: %v", err)
	}
	if err := gh.VerifyWebhookSignature(http.Header{"X-Hub-Signature-256": {fjSig}}, body, secret); err == nil {
		t.Fatal("GitHub signature without sha256= prefix should fail")
	}
	if err := gh.VerifyWebhookSignature(http.Header{"X-Hub-Signature-256": {"sha256=deadbeef"}}, body, secret); err == nil {
		t.Fatal("GitHub invalid signature should fail")
	}

	// Forgejo accepts X-Forgejo-Signature, X-Gitea-Signature, and X-Hub-Signature-256.
	if err := fj.VerifyWebhookSignature(http.Header{"X-Forgejo-Signature": {fjSig}}, body, secret); err != nil {
		t.Fatalf("valid X-Forgejo-Signature rejected: %v", err)
	}
	if err := fj.VerifyWebhookSignature(http.Header{"X-Gitea-Signature": {"sha256=" + fjSig}}, body, secret); err != nil {
		t.Fatalf("valid X-Gitea-Signature with sha256= rejected: %v", err)
	}
	if err := fj.VerifyWebhookSignature(http.Header{"X-Hub-Signature-256": {ghSig}}, body, secret); err != nil {
		t.Fatalf("valid X-Hub-Signature-256 on Forgejo rejected: %v", err)
	}
	// If both headers are present and one is invalid, Forgejo must fail closed.
	if err := fj.VerifyWebhookSignature(http.Header{
		"X-Forgejo-Signature": {fjSig},
		"X-Hub-Signature-256": {"sha256=deadbeef"},
	}, body, secret); err == nil {
		t.Fatal("Forgejo should fail closed when secondary X-Hub-Signature-256 is invalid")
	}

	// Auto-detect helper VerifyWebhookSignature.
	kind, err := VerifyWebhookSignature(body, http.Header{"X-Hub-Signature-256": {ghSig}}, secret, "")
	if err != nil || kind != domain.ForgeKindGitHub {
		t.Fatalf("VerifyWebhookSignature(github) = (%q, %v)", kind, err)
	}
	kind, err = VerifyWebhookSignature(body, http.Header{"X-Forgejo-Signature": {fjSig}}, secret, "")
	if err != nil || kind != domain.ForgeKindForgejo {
		t.Fatalf("VerifyWebhookSignature(forgejo) = (%q, %v)", kind, err)
	}
}

func TestParsePullRequestWebhook(t *testing.T) {
	gh := &GitHubProvider{}
	fj := &ForgejoProvider{}

	mergedPayload := []byte(`{
		"action": "closed",
		"repository": {"full_name": "acme/core"},
		"pull_request": {
			"number": 99,
			"title": "feat: modular forge",
			"merged": true,
			"merged_at": "2026-06-01T15:00:00Z",
			"updated_at": "2026-06-01T15:00:01Z",
			"html_url": "https://github.com/acme/core/pull/99",
			"merge_commit_sha": "deadbeef",
			"head": {"ref": "ao/chg--st1"},
			"merge_commit": {"message": "Merge #99\n\nStory: chg/st1"}
		}
	}`)

	// GitHub pull_request event.
	ev, matched, err := gh.ParsePullRequestWebhook(http.Header{
		"X-GitHub-Event":    {"pull_request"},
		"X-GitHub-Delivery": {"gh-99"},
	}, mergedPayload)
	if err != nil || !matched {
		t.Fatalf("GitHub ParsePullRequestWebhook = (%+v, %v, %v)", ev, matched, err)
	}
	if ev.Forge != domain.ForgeKindGitHub || ev.Repository != "acme/core" || ev.DeliveryID != "gh-99" || ev.PR.Number != 99 || ev.PR.HeadBranch != "ao/chg--st1" {
		t.Fatalf("unexpected GitHub WebhookPREvent: %+v", ev)
	}

	// Non-pull_request event returns matched=false, err=nil.
	ev, matched, err = gh.ParsePullRequestWebhook(http.Header{
		"X-GitHub-Event":    {"push"},
		"X-GitHub-Delivery": {"gh-push-1"},
	}, []byte(`{"repository":{"full_name":"acme/core"}}`))
	if err != nil || matched || ev.Repository != "acme/core" || ev.DeliveryID != "gh-push-1" {
		t.Fatalf("unexpected push event parse: ev=%+v matched=%v err=%v", ev, matched, err)
	}

	// Forgejo fallback to base.repo.full_name and deterministic sha256 delivery ID.
	baseRepoPayload := []byte(`{
		"action": "closed",
		"pull_request": {
			"number": 5,
			"merged": true,
			"merged_at": "2026-06-01T16:00:00Z",
			"base": {"repo": {"full_name": "acme/forgejo-repo"}}
		}
	}`)
	ev, matched, err = fj.ParsePullRequestWebhook(http.Header{
		"X-Gitea-Event": {"pull_request"},
	}, baseRepoPayload)
	if err != nil || !matched {
		t.Fatalf("Forgejo ParsePullRequestWebhook = (%+v, %v, %v)", ev, matched, err)
	}
	if ev.Forge != domain.ForgeKindForgejo || ev.Repository != "acme/forgejo-repo" || ev.DeliveryID == "" {
		t.Fatalf("unexpected Forgejo WebhookPREvent: %+v", ev)
	}

	// Invalid JSON fails with *WebhookPayloadError.
	if _, _, err := gh.ParsePullRequestWebhook(http.Header{}, []byte(`not-json`)); err == nil {
		t.Fatal("expected error for malformed JSON")
	} else if _, ok := errors.AsType[*WebhookPayloadError](err); !ok {
		t.Fatalf("expected *WebhookPayloadError, got %T", err)
	}

	// Merged PR missing repository fails with *WebhookPayloadError.
	if _, _, err := gh.ParsePullRequestWebhook(http.Header{"X-GitHub-Event": {"pull_request"}}, []byte(`{
		"action": "closed",
		"pull_request": {"number": 5, "merged": true}
	}`)); err == nil {
		t.Fatal("expected error for merged PR missing repository")
	} else if _, ok := errors.AsType[*WebhookPayloadError](err); !ok {
		t.Fatalf("expected *WebhookPayloadError, got %T", err)
	}

	// Merged PR with invalid number fails with *WebhookPayloadError.
	if _, _, err := fj.ParsePullRequestWebhook(http.Header{"X-Forgejo-Event": {"pull_request"}}, []byte(`{
		"action": "closed",
		"repository": {"full_name": "acme/core"},
		"pull_request": {"number": 0, "merged": true}
	}`)); err == nil {
		t.Fatal("expected error for merged PR with number=0")
	} else if _, ok := errors.AsType[*WebhookPayloadError](err); !ok {
		t.Fatalf("expected *WebhookPayloadError, got %T", err)
	}
}

func TestCommonHelpers_LinkHeaderRateLimitAndErrors(t *testing.T) {
	// ParseNextLink extracts rel="next" among multiple links.
	link := `<https://api.github.com/repos/a/b/pulls?page=1>; rel="prev", <https://api.github.com/repos/a/b/pulls?page=3>; rel="next", <https://api.github.com/repos/a/b/pulls?page=5>; rel="last"`
	if got := ParseNextLink(link); got != "https://api.github.com/repos/a/b/pulls?page=3" {
		t.Fatalf("ParseNextLink = %q", got)
	}
	if got := ParseNextLink(`<https://api.github.com/repos/a/b/pulls?page=1>; rel="prev"`); got != "" {
		t.Fatalf("ParseNextLink without next = %q", got)
	}

	// ParseRateLimitHeaders supports HTTP-date Retry-After.
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	hdr := http.Header{
		"Retry-After": {now.Add(90 * time.Second).Format(http.TimeFormat)},
	}
	retryAfter, _ := ParseRateLimitHeaders(hdr, now)
	if retryAfter != 90*time.Second {
		t.Fatalf("HTTP-date RetryAfter = %v, want 90s", retryAfter)
	}

	// CompareRFC3339 handles timezone offsets accurately.
	if cmp := CompareRFC3339("2026-06-01T14:00:00+02:00", "2026-06-01T12:00:00Z"); cmp != 0 {
		t.Fatalf("CompareRFC3339 equal instants = %d, want 0", cmp)
	}

	// Non-rate-limit HTTP 500 returns *ports.ForgeError (not *ports.ForgeRateLimitError).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer srv.Close()

	gh, err := NewGitHubProvider(srv.URL, "tok", srv.Client())
	if err != nil {
		t.Fatalf("NewGitHubProvider: %v", err)
	}
	// Empty SHA short-circuits without hitting the server.
	if msg, err := gh.CommitMessage(context.Background(), "acme/app", "   "); err != nil || msg != "" {
		t.Fatalf("CommitMessage(empty sha) = (%q, %v), want (\"\", nil)", msg, err)
	}
	// Invalid repository slug fails with *ports.ForgeError.
	if _, err := gh.PullsSince(context.Background(), "invalid-slug", ""); err == nil {
		t.Fatal("expected error for invalid repository slug")
	}
	// HTTP 500 maps to *ports.ForgeError with StatusCode=500.
	_, err = gh.PullsSince(context.Background(), "acme/app", "")
	if _, isRL := errors.AsType[*ports.ForgeRateLimitError](err); isRL {
		t.Fatalf("HTTP 500 should not be ForgeRateLimitError: %v", err)
	}
	fe, ok := errors.AsType[*ports.ForgeError](err)
	if !ok || fe.StatusCode != http.StatusInternalServerError {
		t.Fatalf("expected ForgeError(500), got %T: %v", err, err)
	}
}

func TestWrapForgeHTTPClient_PrivateNetworkPolicyByForgeKind(t *testing.T) {
	t.Parallel()

	// Self-hosted Forgejo on an RFC1918 LAN IP is permitted by outbound IP policy
	// (still pinned to baseURL.Host and blocking loopback/link-local/metadata).
	fjProv, err := NewForgejoProvider("https://192.0.2.10:1", "tok", nil)
	if err != nil {
		t.Fatalf("NewForgejoProvider: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err = fjProv.PullsSince(ctx, "org/repo", "")
	if err == nil {
		t.Fatal("expected dial timeout/refusal to unreachable test address")
	}
	if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "blocked") {
		t.Fatalf("forgejo should not be blocked by private-network SSRF filter: %v", err)
	}

	// Self-hosted Forgejo on RFC1918 192.168.x.x is allowed past the SSRF check
	// (fails at dial timeout/refusal rather than private-network block).
	fjRFC1918, err := NewForgejoProvider("https://192.168.254.254:1", "tok", nil)
	if err != nil {
		t.Fatalf("NewForgejoProvider(rfc1918): %v", err)
	}
	ctxRFC, cancelRFC := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancelRFC()
	_, err = fjRFC1918.PullsSince(ctxRFC, "org/repo", "")
	if err == nil {
		t.Fatal("expected dial error for unreachable RFC1918 address")
	}
	if strings.Contains(err.Error(), "blocked by outbound policy") {
		t.Fatalf("forgejo RFC1918 target must not be rejected by outbound IP policy: %v", err)
	}

	// GitHub provider MUST still reject RFC1918 private IPs fail-closed.
	ghRFC1918, err := NewGitHubProvider("https://192.168.254.254:1", "tok", nil)
	if err != nil {
		t.Fatalf("NewGitHubProvider(rfc1918): %v", err)
	}
	_, err = ghRFC1918.PullsSince(context.Background(), "org/repo", "")
	if err == nil || !strings.Contains(err.Error(), "blocked by outbound policy") {
		t.Fatalf("github RFC1918 target must fail closed with outbound policy error, got: %v", err)
	}

	// Loopback MUST remain blocked for Forgejo too.
	fjLoopback, err := NewForgejoProvider("https://127.0.0.1:1", "tok", nil)
	if err != nil {
		t.Fatalf("NewForgejoProvider(loopback): %v", err)
	}
	_, err = fjLoopback.PullsSince(context.Background(), "org/repo", "")
	if err == nil || !strings.Contains(err.Error(), "blocked by outbound policy") {
		t.Fatalf("forgejo loopback target must fail closed with outbound policy error, got: %v", err)
	}
}

func TestGitHubProvider_OpenHygienePR_AtomicCommitAndIdempotent(t *testing.T) {
	t.Parallel()

	var (
		createdBlobs   int
		sawTreeDelete  bool
		sawRefPatch    bool
		existingOpenPR bool
		refExists      bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gh-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/org/specs/pulls":
			if existingOpenPR {
				_, _ = w.Write([]byte(`[{"number":42,"title":"existing","html_url":"https://github.com/org/specs/pull/42","head":{"ref":"steward/spec-hygiene-abc","sha":"sha-existing"},"base":{"ref":"main"}}]`))
				return
			}
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/org/specs/git/ref/heads/main":
			_, _ = w.Write([]byte(`{"object":{"sha":"base-commit-sha"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/org/specs/git/commits/base-commit-sha":
			_, _ = w.Write([]byte(`{"tree":{"sha":"base-tree-sha"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/org/specs/git/blobs":
			createdBlobs++
			_, _ = w.Write([]byte(`{"sha":"blob-sha-1"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/org/specs/git/trees":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode tree req: %v", err)
			}
			for _, item := range body["tree"].([]any) {
				entry := item.(map[string]any)
				if entry["path"] == "openspec/changes/old/tasks.md" && entry["sha"] == nil {
					sawTreeDelete = true
				}
			}
			_, _ = w.Write([]byte(`{"sha":"new-tree-sha"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/org/specs/git/commits":
			_, _ = w.Write([]byte(`{"sha":"new-commit-sha"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/org/specs/git/refs":
			if refExists {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"message":"Reference already exists"}`))
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"ref":"refs/heads/steward/spec-hygiene-abc"}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/org/specs/git/refs/heads/steward/spec-hygiene-abc":
			sawRefPatch = true
			_, _ = w.Write([]byte(`{"ref":"refs/heads/steward/spec-hygiene-abc"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/repos/org/specs/pulls":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"number":77,"html_url":"https://github.com/org/specs/pull/77"}`))
		default:
			t.Errorf("unexpected GitHub request: %s %s", r.Method, r.URL.RequestURI())
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	prov, err := NewGitHubProvider(srv.URL, "gh-tok", srv.Client())
	if err != nil {
		t.Fatalf("NewGitHubProvider: %v", err)
	}
	req := ports.HygienePRRequest{
		Owner:         "org",
		Repo:          "specs",
		BaseBranch:    "main",
		Branch:        "steward/spec-hygiene-abc",
		CommitMessage: "chore(spec): hygiene",
		Title:         "chore(spec): hygiene",
		Body:          "automated",
		Mutations: []ports.FileMutation{
			{Kind: "write", Path: "openspec/triage/spec-steward-report.md", Content: []byte("# report\n")},
			{Kind: "delete", Path: "openspec/changes/old/tasks.md"},
		},
	}

	res, err := prov.OpenHygienePR(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenHygienePR: %v", err)
	}
	if res.Number != 77 || res.CommitSHA != "new-commit-sha" || res.URL != "https://github.com/org/specs/pull/77" {
		t.Fatalf("unexpected PRResult: %+v", res)
	}
	if createdBlobs != 1 || !sawTreeDelete {
		t.Fatalf("createdBlobs=%d sawTreeDelete=%v, want 1/true", createdBlobs, sawTreeDelete)
	}

	// Retry when branch ref already exists (422) falls back cleanly to PATCH ref.
	refExists = true
	if _, err := prov.OpenHygienePR(context.Background(), req); err != nil {
		t.Fatalf("OpenHygienePR ref-patch retry: %v", err)
	}
	if !sawRefPatch {
		t.Fatal("expected PATCH /git/refs/heads/... fallback on 422")
	}

	// Existing open PR returns idempotently without creating a duplicate PR.
	existingOpenPR = true
	res2, err := prov.OpenHygienePR(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenHygienePR idempotent: %v", err)
	}
	if res2.Number != 42 || res2.CommitSHA != "sha-existing" {
		t.Fatalf("expected idempotent existing PR #42, got %+v", res2)
	}

	// Invalid request fails closed before network I/O.
	bad := req
	bad.Branch = "main"
	if _, err := prov.OpenHygienePR(context.Background(), bad); err == nil {
		t.Fatal("expected error when branch == base_branch")
	}
}

func TestForgejoProvider_OpenHygienePR_MultiFileAndIdempotent(t *testing.T) {
	t.Parallel()

	var (
		existingOpenPR bool
		gotOps         []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "token fj-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/specs/pulls":
			if existingOpenPR {
				_, _ = w.Write([]byte(`[{"number":9,"title":"existing","html_url":"https://git.example/org/specs/pulls/9","head":{"ref":"steward/spec-hygiene-xyz","sha":"fj-existing"},"base":{"ref":"main"}}]`))
				return
			}
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/specs/contents/openspec/triage/report.md":
			http.NotFound(w, r)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/org/specs/contents/openspec/changes/old/tasks.md":
			_, _ = w.Write([]byte(`{"sha":"old-file-sha"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/org/specs/contents":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode contents req: %v", err)
			}
			for _, f := range body["files"].([]any) {
				gotOps = append(gotOps, f.(map[string]any))
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"commit":{"sha":"fj-commit-sha"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/org/specs/pulls":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"number":12,"html_url":"https://git.example/org/specs/pulls/12"}`))
		default:
			t.Errorf("unexpected Forgejo request: %s %s", r.Method, r.URL.RequestURI())
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	prov, err := NewForgejoProvider(srv.URL, "fj-tok", srv.Client())
	if err != nil {
		t.Fatalf("NewForgejoProvider: %v", err)
	}
	req := ports.HygienePRRequest{
		Owner:         "org",
		Repo:          "specs",
		BaseBranch:    "main",
		Branch:        "steward/spec-hygiene-xyz",
		CommitMessage: "chore(spec): hygiene",
		Title:         "chore(spec): hygiene",
		Body:          "automated",
		Mutations: []ports.FileMutation{
			{Kind: "write", Path: "openspec/triage/report.md", Content: []byte("# report\n")},
			{Kind: "delete", Path: "openspec/changes/old/tasks.md"},
		},
	}

	res, err := prov.OpenHygienePR(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenHygienePR: %v", err)
	}
	if res.Number != 12 || res.CommitSHA != "fj-commit-sha" || res.URL != "https://git.example/org/specs/pulls/12" {
		t.Fatalf("unexpected PRResult: %+v", res)
	}
	if len(gotOps) != 2 || gotOps[0]["operation"] != "create" || gotOps[1]["operation"] != "delete" {
		t.Fatalf("unexpected Forgejo file ops: %+v", gotOps)
	}

	existingOpenPR = true
	res2, err := prov.OpenHygienePR(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenHygienePR idempotent: %v", err)
	}
	if res2.Number != 9 || res2.CommitSHA != "fj-existing" {
		t.Fatalf("expected existing PR #9, got %+v", res2)
	}
}
