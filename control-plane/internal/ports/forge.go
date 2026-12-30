package ports

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// ForgePR is the normalized pull request payload returned by a ForgeProvider
// or decoded from a GitHub/Forgejo webhook event.
type ForgePR struct {
	Number             int    `json:"number"`
	Title              string `json:"title"`
	Body               string `json:"body"`
	State              string `json:"state"`
	Merged             bool   `json:"merged"`
	MergedAt           string `json:"merged_at"`
	UpdatedAt          string `json:"updated_at"`
	ClosedAt           string `json:"closed_at"`
	HTMLURL            string `json:"html_url"`
	URL                string `json:"url"`
	HeadBranch         string `json:"head_branch"`
	MergeCommitSHA     string `json:"merge_commit_sha"`
	MergeCommitMessage string `json:"merge_commit_message"`
}

// IsMerged reports whether p represents a merged pull request.
func (p ForgePR) IsMerged() bool {
	return p.Merged || strings.TrimSpace(p.MergedAt) != ""
}

// EffectiveTimestamp returns the canonical ordering timestamp for p.
func (p ForgePR) EffectiveTimestamp() string {
	for _, ts := range []string{p.UpdatedAt, p.MergedAt, p.ClosedAt} {
		if trimmed := strings.TrimSpace(ts); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// WebhookPREvent carries a normalized pull_request webhook event extracted by
// a ForgeProvider.
type WebhookPREvent struct {
	Forge      domain.ForgeKind
	Repository string
	Action     string
	DeliveryID string
	PR         ForgePR
}

// ForgeError reports a failed upstream Git forge API request.
type ForgeError struct {
	Forge      domain.ForgeKind
	StatusCode int
	Message    string
	Cause      error
}

func (e *ForgeError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("forge %s error: %s: %v", e.Forge, e.Message, e.Cause)
	}
	return fmt.Sprintf("forge %s error: %s", e.Forge, e.Message)
}

func (e *ForgeError) Unwrap() error { return e.Cause }

// ForgeRateLimitError reports an HTTP 403/429 rate-limit response from a forge.
type ForgeRateLimitError struct {
	ForgeError
	RetryAfter time.Duration
	ResetAt    time.Time
}

// Unwrap exposes the embedded ForgeError so errors.AsType[*ForgeError] matches
// rate-limit errors cleanly (preventing 500 internal_error fallthroughs).
func (e *ForgeRateLimitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ForgeError
}

// WebhookAuthError reports failed HMAC verification or missing webhook secret.
type WebhookAuthError struct {
	Code    string
	Message string
}

func (e *WebhookAuthError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	return e.Code + ": " + e.Message
}

// OpenPullRequest carries normalized metadata for an open pull request
// fetched via OpenPRClient.
type OpenPullRequest struct {
	Number     int    `json:"number"`
	Title      string `json:"title"`
	HTMLURL    string `json:"html_url"`
	Author     string `json:"author"`
	Draft      bool   `json:"draft"`
	HeadBranch string `json:"head_branch"`
	HeadSHA    string `json:"head_sha"`
	BaseBranch string `json:"base_branch"`
	UpdatedAt  string `json:"updated_at"`
}

// OpenPRClient is an optional extension of ForgeProvider for read-only open
// pull request and changed-file listings (used by spec-PR and read-only MCP
// endpoints so GitHub/Forgejo REST transport stays in one canonical adapter).
type OpenPRClient interface {
	ListOpenPulls(ctx context.Context, owner, repo string, limit int) ([]OpenPullRequest, error)
	PullFiles(ctx context.Context, owner, repo string, number int) ([]string, error)
}

// FileMutation describes a single file write or delete applied when opening a
// planning_store hygiene pull request.
type FileMutation struct {
	Kind    string `json:"kind"` // "write" or "delete"
	Path    string `json:"path"`
	Content []byte `json:"content,omitempty"`
}

// HygienePRRequest describes a clean hygiene pull request against a
// planning_store repository.
type HygienePRRequest struct {
	Owner         string         `json:"owner"`
	Repo          string         `json:"repo"`
	BaseBranch    string         `json:"base_branch"`
	Branch        string         `json:"branch"`
	CommitMessage string         `json:"commit_message"`
	Title         string         `json:"title"`
	Body          string         `json:"body"`
	Mutations     []FileMutation `json:"mutations"`
}

// HygienePRResult describes a pull request created (or matched idempotently)
// by HygienePRClient.
type HygienePRResult struct {
	Number    int    `json:"number"`
	URL       string `json:"url"`
	Branch    string `json:"branch"`
	CommitSHA string `json:"commit_sha"`
}

// HygienePRClient commits validated file mutations to a clean branch on a Git
// forge (GitHub or Forgejo) and opens a pull request.
type HygienePRClient interface {
	OpenHygienePR(ctx context.Context, req HygienePRRequest) (HygienePRResult, error)
}

// ForgeClient abstracts read-only closed-PR pagination and commit message
// lookups against a Git forge (GitHub, Forgejo, or any future adapter).
type ForgeClient interface {
	Kind() domain.ForgeKind
	PullsSince(ctx context.Context, repository, since string) ([]ForgePR, error)
	CommitMessage(ctx context.Context, repository, sha string) (string, error)
}

// ForgeProvider extends ForgeClient with webhook authentication and payload
// normalization so forge-specific protocol details stay isolated in adapter
// packages rather than api/http.
type ForgeProvider interface {
	ForgeClient
	VerifyWebhookSignature(headers http.Header, body []byte, secret string) error
	ParsePullRequestWebhook(headers http.Header, body []byte) (WebhookPREvent, bool, error)
}
