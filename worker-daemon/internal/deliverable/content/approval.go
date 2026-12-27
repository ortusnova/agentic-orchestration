package content

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

const (
	// DefaultApprovalHTTPTimeout bounds Control Plane approval lookup requests.
	DefaultApprovalHTTPTimeout = 15 * time.Second
	// DefaultApprovalMaxResponseBytes bounds Control Plane approval responses.
	DefaultApprovalMaxResponseBytes int64 = 1 << 20 // 1 MiB
)

// ControlPlaneApprovalStoreConfig configures a ControlPlaneApprovalStore backed
// by the Control Plane RBAC approval ledger instead of process-local memory.
type ControlPlaneApprovalStoreConfig struct {
	BaseURL          string
	TokenFile        string
	BearerToken      secret.Secret
	TokenFunc        func(ctx context.Context) (string, error)
	IdentityHeader   string
	WorkerID         string
	TenantID         string
	HTTPClient       *http.Client
	Timeout          time.Duration
	MaxResponseBytes int64
}

// ControlPlaneApprovalStore implements ApprovalStore by querying the
// authoritative Control Plane approval endpoint for (workstreamID, draftSHA256)
// so human approval decisions survive worker restarts and remain tenant-scoped.
type ControlPlaneApprovalStore struct {
	baseURL          string
	tokenFile        string
	bearerToken      secret.Secret
	tokenFunc        func(ctx context.Context) (string, error)
	identityHeader   string
	workerID         string
	tenantID         string
	httpClient       *http.Client
	timeout          time.Duration
	maxResponseBytes int64
}

var _ ApprovalStore = (*ControlPlaneApprovalStore)(nil)

// NewControlPlaneApprovalStore validates cfg fail-closed and constructs a
// ControlPlaneApprovalStore.
func NewControlPlaneApprovalStore(cfg ControlPlaneApprovalStoreConfig) (*ControlPlaneApprovalStore, error) {
	rawURL := strings.TrimSpace(cfg.BaseURL)
	if rawURL == "" {
		return nil, errors.New("content: control plane approval store base_url is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("content: invalid approval store base_url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("content: unsupported approval store base_url scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, errors.New("content: approval store base_url host is required")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("content: approval store base_url must not contain query or fragment")
	}
	if cfg.MaxResponseBytes < 0 {
		return nil, errors.New("content: approval store max_response_bytes must be non-negative")
	}
	if cfg.Timeout < 0 {
		return nil, errors.New("content: approval store timeout must be non-negative")
	}

	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultApprovalHTTPTimeout
	}
	maxBytes := cfg.MaxResponseBytes
	if maxBytes == 0 {
		maxBytes = DefaultApprovalMaxResponseBytes
	}
	var httpClient *http.Client
	if cfg.HTTPClient != nil {
		cloned := *cfg.HTTPClient
		cloned.CheckRedirect = httpx.RejectRedirect
		httpClient = &cloned
	} else {
		httpClient = httpx.NewOutboundClient(httpx.OutboundPolicy{
			AllowPrivateNetworks: true,
			RedirectMode:         httpx.RedirectReject,
			Timeout:              timeout,
		})
	}
	idHeader := strings.TrimSpace(cfg.IdentityHeader)
	if idHeader == "" {
		idHeader = protocol.DefaultIdentityHeader
	}

	return &ControlPlaneApprovalStore{
		baseURL:          strings.TrimRight(parsed.String(), "/"),
		tokenFile:        strings.TrimSpace(cfg.TokenFile),
		bearerToken:      secret.New(strings.TrimSpace(cfg.BearerToken.Expose())),
		tokenFunc:        cfg.TokenFunc,
		identityHeader:   idHeader,
		workerID:         strings.TrimSpace(cfg.WorkerID),
		tenantID:         strings.TrimSpace(cfg.TenantID),
		httpClient:       httpClient,
		timeout:          timeout,
		maxResponseBytes: maxBytes,
	}, nil
}

// GetApproval queries GET {BaseURL}/api/v1/approvals/content/{workstreamID}?draft_sha256={draftSHA256}.
// A 404 response returns (HumanApproval{}, false, nil); any non-200/404 status
// or transport error fails closed.
func (s *ControlPlaneApprovalStore) GetApproval(ctx context.Context, workstreamID, draftSHA256 string) (HumanApproval, bool, error) {
	if s == nil {
		return HumanApproval{}, false, errors.New("content: nil ControlPlaneApprovalStore")
	}
	wsID := strings.TrimSpace(workstreamID)
	sha := strings.TrimSpace(draftSHA256)
	if err := validateApprovalPathSegment(wsID); err != nil {
		return HumanApproval{}, false, err
	}
	if sha == "" {
		return HumanApproval{}, false, fmt.Errorf("%w: draft_sha256 is required", ErrApprovalInvalid)
	}
	tenantID := strings.TrimSpace(cp.TenantIDFromContext(ctx))
	if tenantID == "" {
		tenantID = s.tenantID
	}
	if tenantID == "" {
		return HumanApproval{}, false, fmt.Errorf("%w: tenant_id is required", ErrApprovalInvalid)
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	tok, err := s.resolveToken(reqCtx)
	if err != nil {
		return HumanApproval{}, false, err
	}

	endpoint := s.baseURL + "/api/v1/approvals/content/" + url.PathEscape(wsID) + "?draft_sha256=" + url.QueryEscape(sha)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return HumanApproval{}, false, fmt.Errorf("content: build approval lookup request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	var scrubLiterals []string
	if tok != "" {
		scrubLiterals = append(scrubLiterals, tok)
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if s.workerID != "" {
		req.Header.Set(s.identityHeader, s.workerID)
	}
	req.Header.Set("X-Tenant-ID", tenantID)

	resp, err := s.httpClient.Do(req) // #nosec G704 -- BaseURL is validated at construction and path segments are validated/escaped.
	if err != nil {
		return HumanApproval{}, false, fmt.Errorf("content: control plane approval lookup failed: %s", secret.Scrub(err.Error(), scrubLiterals...))
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return HumanApproval{}, false, nil
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, s.maxResponseBytes+1))
	if err != nil {
		return HumanApproval{}, false, fmt.Errorf("content: read control plane approval response: %w", err)
	}
	if int64(len(raw)) > s.maxResponseBytes {
		return HumanApproval{}, false, fmt.Errorf("content: control plane approval response exceeded %d bytes", s.maxResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return HumanApproval{}, false, fmt.Errorf("content: control plane approval lookup HTTP %d: %s", resp.StatusCode, secret.Scrub(strings.TrimSpace(string(raw)), scrubLiterals...))
	}

	dec, found, err := decodeApprovalResponse(raw)
	if err != nil {
		return HumanApproval{}, false, fmt.Errorf("content: decode control plane approval response: %w", err)
	}
	return dec, found, nil
}

func (s *ControlPlaneApprovalStore) resolveToken(ctx context.Context) (string, error) {
	if s.tokenFunc != nil {
		tok, err := s.tokenFunc(ctx)
		if err != nil {
			return "", fmt.Errorf("content: mint control plane approval token: %w", err)
		}
		return strings.TrimSpace(tok), nil
	}
	if s.tokenFile != "" {
		raw, err := os.ReadFile(s.tokenFile) // #nosec G304 -- operator configures token file path
		if err != nil {
			return "", fmt.Errorf("content: read approval token file: %w", err)
		}
		tok := strings.TrimSpace(string(raw))
		clear(raw)
		if tok == "" {
			return "", errors.New("content: approval token file is empty")
		}
		return tok, nil
	}
	return strings.TrimSpace(s.bearerToken.Expose()), nil
}

func decodeApprovalResponse(raw []byte) (HumanApproval, bool, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return HumanApproval{}, false, nil
	}
	var env struct {
		Approval *HumanApproval `json:"approval"`
		Found    *bool          `json:"found"`
	}
	if err := json.Unmarshal(raw, &env); err == nil {
		if env.Found != nil && !*env.Found {
			return HumanApproval{}, false, nil
		}
		if env.Approval != nil {
			return *env.Approval, true, nil
		}
	}
	var direct HumanApproval
	if err := json.Unmarshal(raw, &direct); err != nil {
		return HumanApproval{}, false, err
	}
	if strings.TrimSpace(direct.WorkstreamID) == "" && strings.TrimSpace(direct.DraftSHA256) == "" && direct.Status == "" {
		return HumanApproval{}, false, nil
	}
	return direct, true, nil
}

func validateApprovalPathSegment(id string) error {
	if id == "" {
		return fmt.Errorf("%w: workstream_id is required", ErrApprovalInvalid)
	}
	if len(id) > 256 || id == "." || id == ".." || strings.Contains(id, "..") {
		return fmt.Errorf("%w: invalid workstream_id %q", ErrApprovalInvalid, id)
	}
	for _, r := range id {
		if r == '/' || r == '\\' || r == '?' || r == '#' || r == '%' || r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%w: invalid character in workstream_id %q", ErrApprovalInvalid, id)
		}
	}
	return nil
}

type approvalOutcome int

const (
	approvalOutcomeMatched approvalOutcome = iota
	approvalOutcomeMissing
	approvalOutcomePending
	approvalOutcomeSHAMismatch
	approvalOutcomeRejected
	approvalOutcomeInvalid
)

type approvalCheckResult struct {
	outcome  approvalOutcome
	approval HumanApproval
	reason   string
}

func checkExactSHAApproval(ctx context.Context, store ApprovalStore, workstreamID, liveDraftSHA string) (approvalCheckResult, error) {
	if strings.TrimSpace(liveDraftSHA) == "" {
		return approvalCheckResult{
			outcome: approvalOutcomeInvalid,
			reason:  "live draft_sha256 is empty",
		}, nil
	}
	if store == nil {
		return approvalCheckResult{
			outcome: approvalOutcomeMissing,
			reason:  fmt.Sprintf("explicit human approval for draft_sha256 %s is required (approval store not configured)", liveDraftSHA),
		}, nil
	}
	dec, found, err := store.GetApproval(ctx, workstreamID, liveDraftSHA)
	if err != nil {
		return approvalCheckResult{}, fmt.Errorf("content: query approval store: %w", err)
	}
	if !found {
		return approvalCheckResult{
			outcome: approvalOutcomeMissing,
			reason:  fmt.Sprintf("explicit human approval for draft_sha256 %s is required before publishing", liveDraftSHA),
		}, nil
	}
	if dec.WorkstreamID != "" && dec.WorkstreamID != workstreamID {
		return approvalCheckResult{
			outcome:  approvalOutcomeInvalid,
			approval: dec,
			reason:   fmt.Sprintf("human approval workstream_id %q does not match %q", dec.WorkstreamID, workstreamID),
		}, nil
	}
	if !shaEqual(dec.DraftSHA256, liveDraftSHA) {
		return approvalCheckResult{
			outcome:  approvalOutcomeSHAMismatch,
			approval: dec,
			reason:   fmt.Sprintf("human approval covers draft_sha256 %s, not current draft_sha256 %s", dec.DraftSHA256, liveDraftSHA),
		}, nil
	}
	switch dec.Status {
	case ApprovalRejected:
		return approvalCheckResult{
			outcome:  approvalOutcomeRejected,
			approval: dec,
			reason:   fmt.Sprintf("draft_sha256 %s was rejected by %s", liveDraftSHA, firstNonEmpty(strings.TrimSpace(dec.ApprovedBy), "reviewer")),
		}, nil
	case ApprovalPending, "":
		return approvalCheckResult{
			outcome:  approvalOutcomePending,
			approval: dec,
			reason:   fmt.Sprintf("human approval for draft_sha256 %s is still pending", liveDraftSHA),
		}, nil
	case ApprovalApproved:
		if strings.TrimSpace(dec.ApprovedBy) == "" {
			return approvalCheckResult{
				outcome:  approvalOutcomeInvalid,
				approval: dec,
				reason:   fmt.Sprintf("human approval for draft_sha256 %s is missing approver identity", liveDraftSHA),
			}, nil
		}
		return approvalCheckResult{
			outcome:  approvalOutcomeMatched,
			approval: dec,
			reason:   fmt.Sprintf("explicit human approval by %s verified for draft_sha256 %s", dec.ApprovedBy, liveDraftSHA),
		}, nil
	default:
		return approvalCheckResult{
			outcome:  approvalOutcomeInvalid,
			approval: dec,
			reason:   fmt.Sprintf("unsupported human approval status %q", dec.Status),
		}, nil
	}
}

func shaEqual(a, b string) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// validateApprovalForPublish ensures an approvalCheckResult permits publishing
// and maps every non-matching outcome to a fail-closed, non-retryable error.
func validateApprovalForPublish(res approvalCheckResult) error {
	switch res.outcome {
	case approvalOutcomeMatched:
		return nil
	case approvalOutcomeMissing, approvalOutcomePending:
		return fmt.Errorf("%w: %s", deliverable.ErrHumanWait, res.reason)
	case approvalOutcomeSHAMismatch:
		return fmt.Errorf("%w: %s", ErrDraftTampered, res.reason)
	case approvalOutcomeRejected:
		return fmt.Errorf("%w: %s", deliverable.ErrNotAuthorized, res.reason)
	default:
		return fmt.Errorf("%w: %s", ErrApprovalInvalid, res.reason)
	}
}
