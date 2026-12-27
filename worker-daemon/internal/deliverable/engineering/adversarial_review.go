package engineering

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// DefaultAdversarialReviewModel is the logical model alias targeted on the
// control-plane LLM gateway when a WorkClass does not override it.
const DefaultAdversarialReviewModel = "review"

// DefaultGatewayChatPath is the control-plane LLM gateway OpenAI-compatible
// chat completions endpoint path.
const DefaultGatewayChatPath = "/v1/llm/chat/completions"

const (
	defaultAdversarialReviewTimeout   = 2 * time.Minute
	defaultAdversarialReviewDiffBytes = 128 << 10
	maxAdversarialReviewRespBytes     = 1 << 20
)

// ReviewSeverity classifies an adversarial review finding.
type ReviewSeverity string

const (
	SeverityBlocking ReviewSeverity = "blocking"
	SeverityWarning  ReviewSeverity = "warning"
	SeverityInfo     ReviewSeverity = "info"
)

// ReviewFinding is one structured finding emitted by an AdversarialReviewer.
type ReviewFinding struct {
	Severity ReviewSeverity `json:"severity"`
	File     string         `json:"file,omitempty"`
	Line     int            `json:"line,omitempty"`
	Rule     string         `json:"rule,omitempty"`
	Message  string         `json:"message"`
}

// AdversarialReviewRequest carries the PR diff, acceptance criteria, and
// verification output submitted to an independent cross-model review session.
type AdversarialReviewRequest struct {
	TenantID           string                `json:"tenant_id,omitempty"`
	WorkstreamID       string                `json:"workstream_id"`
	RunID              string                `json:"run_id"`
	Attempt            int                   `json:"attempt"`
	WorkClassID        string                `json:"work_class_id"`
	StoryID            string                `json:"story_id"`
	Repository         string                `json:"repository"`
	Branch             string                `json:"branch"`
	BaseBranch         string                `json:"base_branch"`
	HeadSHA            string                `json:"head_sha"`
	ModelAlias         string                `json:"model_alias"`
	AcceptanceCriteria string                `json:"acceptance_criteria,omitempty"`
	DiffPatch          string                `json:"diff_patch,omitempty"`
	ChangedFiles       []workclass.DiffEntry `json:"changed_files,omitempty"`
	VerificationOutput string                `json:"verification_output,omitempty"`
}

// AdversarialReviewResult is the structured pass/fail verdict returned by an
// AdversarialReviewer.
type AdversarialReviewResult struct {
	Passed     bool            `json:"passed"`
	ModelAlias string          `json:"model_alias"`
	ReviewID   string          `json:"review_id,omitempty"`
	Summary    string          `json:"summary,omitempty"`
	Findings   []ReviewFinding `json:"findings,omitempty"`
}

// BlockingFindings returns every finding that blocks shipping. Unrecognized
// severities are treated as blocking fail-closed.
func (r AdversarialReviewResult) BlockingFindings() []ReviewFinding {
	var blocking []ReviewFinding
	for _, f := range r.Findings {
		switch ReviewSeverity(strings.ToLower(strings.TrimSpace(string(f.Severity)))) {
		case SeverityWarning, SeverityInfo:
		default:
			blocking = append(blocking, f)
		}
	}
	return blocking
}

// HasBlockingFindings reports whether r contains any blocking (or unknown-severity) finding.
func (r AdversarialReviewResult) HasBlockingFindings() bool {
	return len(r.BlockingFindings()) > 0
}

// EffectivePassed reports whether the review cleanly passed with zero blocking
// findings. Even if a model reports passed=true alongside a blocking finding,
// EffectivePassed fails closed.
func (r AdversarialReviewResult) EffectivePassed() bool {
	return r.Passed && !r.HasBlockingFindings()
}

// AdversarialReviewer runs an independent cross-model review session targeting
// a logical model alias (default "review") and returns structured pass/fail findings.
type AdversarialReviewer interface {
	Review(ctx context.Context, req AdversarialReviewRequest) (AdversarialReviewResult, error)
}

// GatewayAdversarialReviewer calls the control-plane OpenAI-compatible LLM
// gateway (/v1/llm/chat/completions) targeting the logical model alias
// (default "review") and parses structured JSON review findings fail-closed.
type GatewayAdversarialReviewer struct {
	// BaseURL is the control-plane gateway base URL (e.g. "http://cp-egress:7691"
	// or "https://cp.example.org/v1/llm").
	BaseURL string
	// ModelAlias overrides DefaultAdversarialReviewModel when req.ModelAlias is empty.
	ModelAlias string
	// TokenFile optionally points to a file containing the gateway bearer token.
	TokenFile string
	// BearerToken optionally carries the gateway bearer token directly (for tests).
	BearerToken secret.Secret
	// TokenFunc optionally mints a short-lived tenant-scoped attempt token per
	// review request. When set, TokenFunc takes precedence and fails closed
	// without falling back to TokenFile or BearerToken.
	TokenFunc func(ctx context.Context, req AdversarialReviewRequest) (string, error)
	// IdentityHeader and WorkerID optionally attach the worker identity header
	// required by ao-egress (defaults to protocol.DefaultIdentityHeader when WorkerID is set).
	IdentityHeader string
	WorkerID       string
	// HTTP is the HTTP client used for gateway calls (may carry Pomerium mTLS).
	HTTP *http.Client
	// Timeout bounds one review request. Default: 2 minutes.
	Timeout time.Duration
	// MaxDiffBytes caps the diff patch bytes submitted in the review prompt.
	// Default: 128 KiB.
	MaxDiffBytes int
}

const adversarialReviewSystemPrompt = `You are an independent adversarial code reviewer evaluating a pull request before automated merge.
Inspect the PR diff, changed files, acceptance criteria, and verification output critically for correctness defects, security or boundary violations, missing tests, regressions, or unmet acceptance criteria.
Respond with ONLY a single valid JSON object matching this exact schema (no prose outside JSON):
{"passed": boolean, "summary": string, "findings": [{"severity": "blocking"|"warning"|"info", "file": string, "line": integer, "rule": string, "message": string}]}
Set "passed" to true ONLY when there are zero "blocking" findings.`

// Review submits req to the control-plane LLM gateway and parses the structured
// pass/fail review result fail-closed.
func (g *GatewayAdversarialReviewer) Review(ctx context.Context, req AdversarialReviewRequest) (AdversarialReviewResult, error) {
	if g == nil {
		return AdversarialReviewResult{}, errors.New("engineering: adversarial reviewer is nil")
	}
	endpoint, err := g.chatEndpoint()
	if err != nil {
		return AdversarialReviewResult{}, err
	}
	alias := strings.TrimSpace(req.ModelAlias)
	if alias == "" {
		alias = strings.TrimSpace(g.ModelAlias)
	}
	if alias == "" {
		alias = DefaultAdversarialReviewModel
	}
	tok, err := g.token(ctx, req)
	if err != nil {
		return AdversarialReviewResult{}, err
	}

	payload := map[string]any{
		"model":       alias,
		"stream":      false,
		"temperature": 0,
		"messages": []map[string]string{
			{"role": "system", "content": adversarialReviewSystemPrompt},
			{"role": "user", "content": g.buildUserPrompt(req)},
		},
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: encode adversarial review request: %w", err)
	}

	timeout := g.Timeout
	if timeout <= 0 {
		timeout = defaultAdversarialReviewTimeout
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(rctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: build adversarial review request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if tok != "" {
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}
	if tid := firstNonEmpty(strings.TrimSpace(req.TenantID), cp.TenantIDFromContext(ctx)); tid != "" {
		httpReq.Header.Set(cp.HeaderTenantID, tid)
	}
	if w := strings.TrimSpace(g.WorkerID); w != "" {
		idHdr := firstNonEmpty(strings.TrimSpace(g.IdentityHeader), protocol.DefaultIdentityHeader)
		httpReq.Header.Set(idHdr, w)
	}

	client := g.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: adversarial review gateway call: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAdversarialReviewRespBytes))
	if err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: read adversarial review response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: adversarial review gateway HTTP %d: %s",
			resp.StatusCode, redactSecret(strings.TrimSpace(string(raw)), tok))
	}

	var completion struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &completion); err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: decode adversarial review completion: %w", err)
	}
	if len(completion.Choices) == 0 {
		return AdversarialReviewResult{}, errors.New("engineering: adversarial review gateway returned no choices")
	}
	content := strings.TrimSpace(completion.Choices[0].Message.Content)
	if content == "" {
		return AdversarialReviewResult{}, errors.New("engineering: adversarial review gateway returned empty content")
	}

	return ParseAdversarialReviewResponse(content, alias, completion.ID)
}

func (g *GatewayAdversarialReviewer) chatEndpoint() (string, error) {
	base := strings.TrimSpace(g.BaseURL)
	if base == "" {
		return "", errors.New("engineering: adversarial review gateway base URL is required")
	}
	base = strings.TrimRight(base, "/")
	switch {
	case strings.HasSuffix(base, "/chat/completions"):
		return base, nil
	case strings.HasSuffix(base, "/v1/llm"):
		return base + "/chat/completions", nil
	default:
		return base + DefaultGatewayChatPath, nil
	}
}

func (g *GatewayAdversarialReviewer) token(ctx context.Context, req AdversarialReviewRequest) (string, error) {
	if g.TokenFunc != nil {
		tok, err := g.TokenFunc(ctx, req)
		if err != nil {
			return "", fmt.Errorf("engineering: mint adversarial review token: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return "", errors.New("engineering: adversarial review token func returned empty token")
		}
		return tok, nil
	}
	if g.TokenFile != "" {
		b, err := os.ReadFile(g.TokenFile) // #nosec G304 -- operator-configured secret path
		if err != nil {
			return "", fmt.Errorf("engineering: read adversarial review token: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return "", errors.New("engineering: adversarial review token file is empty")
		}
		return tok, nil
	}
	return strings.TrimSpace(g.BearerToken.Expose()), nil
}

func (g *GatewayAdversarialReviewer) buildUserPrompt(req AdversarialReviewRequest) string {
	maxDiff := g.MaxDiffBytes
	if maxDiff <= 0 {
		maxDiff = defaultAdversarialReviewDiffBytes
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Story: %s\nWorkClass: %s\nRepository: %s\nBranch: %s -> %s\nHeadSHA: %s\n",
		req.StoryID, req.WorkClassID, req.Repository, req.Branch, req.BaseBranch, req.HeadSHA)
	if req.AcceptanceCriteria != "" {
		b.WriteString("\n## Acceptance Criteria\n")
		b.WriteString(req.AcceptanceCriteria)
		b.WriteString("\n")
	}
	if len(req.ChangedFiles) > 0 {
		b.WriteString("\n## Changed Files\n")
		for _, f := range req.ChangedFiles {
			if f.Operation == workclass.DiffRename || f.Operation == workclass.DiffCopy {
				fmt.Fprintf(&b, "- [%s] %s -> %s\n", f.Operation, f.OldPath, f.NewPath)
			} else {
				op := f.Operation
				if op == "" {
					op = workclass.DiffModify
				}
				fmt.Fprintf(&b, "- [%s] %s\n", op, firstNonEmpty(f.Path, f.NewPath, f.OldPath))
			}
		}
	}
	if req.VerificationOutput != "" {
		b.WriteString("\n## Verification Output\n")
		b.WriteString(req.VerificationOutput)
		b.WriteString("\n")
	}
	if req.DiffPatch != "" {
		b.WriteString("\n## PR Diff\n")
		patch := req.DiffPatch
		if len(patch) > maxDiff {
			patch = patch[:maxDiff] + "\n... [diff truncated]\n"
		}
		b.WriteString(patch)
		b.WriteString("\n")
	}
	return b.String()
}

// ParseAdversarialReviewResponse decodes a reviewer's JSON response fail-closed.
// Optional Markdown ```json fences are stripped before strict decoding.
func ParseAdversarialReviewResponse(raw, modelAlias, reviewID string) (AdversarialReviewResult, error) {
	cleaned := stripJSONCodeFence(raw)
	if cleaned == "" {
		return AdversarialReviewResult{}, errors.New("engineering: empty adversarial review payload")
	}
	var wire struct {
		Passed   *bool           `json:"passed"`
		Summary  string          `json:"summary"`
		Findings []ReviewFinding `json:"findings"`
	}
	dec := json.NewDecoder(strings.NewReader(cleaned))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil {
		return AdversarialReviewResult{}, fmt.Errorf("engineering: parse adversarial review findings: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return AdversarialReviewResult{}, errors.New("engineering: unexpected trailing data in adversarial review payload")
	}
	if wire.Passed == nil {
		return AdversarialReviewResult{}, errors.New("engineering: adversarial review payload missing required \"passed\" field")
	}

	findings := make([]ReviewFinding, 0, len(wire.Findings))
	for i, f := range wire.Findings {
		sev := ReviewSeverity(strings.ToLower(strings.TrimSpace(string(f.Severity))))
		if sev == "" {
			return AdversarialReviewResult{}, fmt.Errorf("engineering: adversarial review finding %d missing severity", i)
		}
		switch sev {
		case SeverityBlocking, SeverityWarning, SeverityInfo:
			f.Severity = sev
		default:
			// Treat unknown severity as blocking fail-closed.
			f.Severity = SeverityBlocking
		}
		f.Message = strings.TrimSpace(f.Message)
		if f.Message == "" {
			return AdversarialReviewResult{}, fmt.Errorf("engineering: adversarial review finding %d missing message", i)
		}
		findings = append(findings, f)
	}

	alias := strings.TrimSpace(modelAlias)
	if alias == "" {
		alias = DefaultAdversarialReviewModel
	}
	res := AdversarialReviewResult{
		Passed:     *wire.Passed,
		ModelAlias: alias,
		ReviewID:   reviewID,
		Summary:    strings.TrimSpace(wire.Summary),
		Findings:   findings,
	}
	if res.HasBlockingFindings() {
		res.Passed = false
	}
	return res, nil
}

func stripJSONCodeFence(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	_, body, ok := strings.Cut(trimmed, "\n")
	if !ok {
		return trimmed
	}
	if idx := strings.LastIndex(body, "```"); idx >= 0 {
		body = body[:idx]
	}
	return strings.TrimSpace(body)
}
