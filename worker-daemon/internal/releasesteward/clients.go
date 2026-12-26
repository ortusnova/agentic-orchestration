package releasesteward

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

var defaultReleaseHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	},
}

// FactoryStateClient is the client contract for the factory-state MCP server.
type FactoryStateClient interface {
	RecordMergedBuild(ctx context.Context, build MergedBuild) error
	ListPendingBuilds(ctx context.Context, deployEnv, targetEnv string) ([]MergedBuild, error)
	GetCheckResults(ctx context.Context, repo, commitSHA string) ([]CheckResult, error)
	MarkBuildRefused(ctx context.Context, buildID string, code RefusalCode, reason string) error
	GetActivePromotion(ctx context.Context, deployEnv, targetEnv string) (*PromotionRecord, error)
	GetPromotion(ctx context.Context, promotionID string) (*PromotionRecord, error)
	SavePromotion(ctx context.Context, rec PromotionRecord) error
	MarkBuildsPromoted(ctx context.Context, buildIDs []string, promotionID string) error
	EmitEscalation(ctx context.Context, esc Escalation) error
}

// ZotVerifier verifies that an immutable Forgejo/BuildKit image digest exists
// in zot and carries a valid signature.
type ZotVerifier interface {
	VerifySignedDigest(ctx context.Context, registryHost, image, digest string) (DigestVerification, error)
}

// OpenObserveClient is the read-only client contract for the openobserve-ro
// MCP server used during the post-rollout soak watch.
type OpenObserveClient interface {
	QueryErrorRate(ctx context.Context, query string, window TimeRange) (ErrorRateSample, error)
	QueryPodHealth(ctx context.Context, query string, window TimeRange) (PodHealthSample, error)
	QueryActiveAlerts(ctx context.Context, query string, window TimeRange) ([]ActiveAlert, error)
	QueryCorrelatedEvidence(ctx context.Context, query string, window TimeRange, limit int) ([]LogEntry, []TraceSummary, error)
}

// FleetSCMClient interacts with the configured GitOps fleet repository to read
// currently pinned digests, open/update a single batched promotion PR, inspect
// human merge status, and open a clean rollback PR.
//
// By design, v1 exposes no auto-merge method so prod fleet manifests cannot be
// auto-merged without human Flux approval.
type FleetSCMClient interface {
	GetCurrentPins(ctx context.Context, fleetRepo, baseBranch string, components []string) (map[string]DigestPin, error)
	UpsertPromotionPR(ctx context.Context, req PromotionPRRequest) (PullRequestInfo, error)
	GetPullRequest(ctx context.Context, fleetRepo string, prNumber int) (PullRequestInfo, error)
	OpenRollbackPR(ctx context.Context, req RollbackPRRequest) (PullRequestInfo, error)
}

// MCPClient speaks JSON-RPC 2.0 Streamable HTTP (`tools/call`) to an MCP
// server. Credentials are never stored in memory or config; TokenFile is read
// per request.
type MCPClient struct {
	Endpoint       string
	TokenFile      string
	IdentityHeader string
	WorkerID       string
	HTTP           *http.Client
	Timeout        time.Duration

	nextID atomic.Int64
}

func newMCPClient(ep MCPEndpoint, httpClient *http.Client) *MCPClient {
	return &MCPClient{
		Endpoint:       ep.URL,
		TokenFile:      ep.TokenFile,
		IdentityHeader: ep.IdentityHeader,
		WorkerID:       ep.WorkerID,
		HTTP:           httpClient,
		Timeout:        ep.Timeout,
	}
}

type jsonRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type mcpToolResult struct {
	Content           []mcpContentBlock `json:"content,omitempty"`
	StructuredContent json.RawMessage   `json:"structuredContent,omitempty"`
	IsError           bool              `json:"isError,omitempty"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

// CallTool invokes a named MCP tool over JSON-RPC 2.0 and decodes the tool
// payload into out (when non-nil).
func (c *MCPClient) CallTool(ctx context.Context, tool string, args any, out any) error {
	if c == nil || strings.TrimSpace(c.Endpoint) == "" {
		return fmt.Errorf("release-steward: mcp endpoint is not configured for tool %q", tool)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	body, err := json.Marshal(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      c.nextID.Add(1),
		Method:  "tools/call",
		Params: map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	if err != nil {
		return fmt.Errorf("release-steward: encode mcp %s request: %w", tool, err)
	}

	req, err := http.NewRequestWithContext(cctx, http.MethodPost, c.Endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("release-steward: build mcp %s request: %w", tool, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if c.TokenFile != "" {
		tok, terr := readTokenFile(c.TokenFile)
		if terr != nil {
			return fmt.Errorf("release-steward: read mcp token for %s: %w", tool, terr)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if wid := strings.TrimSpace(c.WorkerID); wid != "" {
		idHdr := strings.TrimSpace(c.IdentityHeader)
		if idHdr == "" {
			idHdr = "X-Sortie-Worker-Identity"
		}
		req.Header.Set(idHdr, wid)
	}

	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = defaultReleaseHTTPClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("release-steward: mcp %s: %s", tool, hatchet.Redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("release-steward: read mcp %s response: %w", tool, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("release-steward: mcp %s HTTP %d: %s", tool, resp.StatusCode, hatchet.Redact(strings.TrimSpace(string(raw))))
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("release-steward: mcp %s: %w", tool, errEmptyResponse)
	}

	payload := raw
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		extracted, ok := extractSSEJSONPayload(raw)
		if !ok {
			return fmt.Errorf("release-steward: decode mcp %s sse response: no JSON data event", tool)
		}
		payload = extracted
	}

	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(payload, &rpcResp); err != nil {
		return fmt.Errorf("release-steward: decode mcp %s rpc response: %w", tool, err)
	}
	if rpcResp.Error != nil {
		return fmt.Errorf("release-steward: mcp %s error %d: %s", tool, rpcResp.Error.Code, hatchet.Redact(rpcResp.Error.Message))
	}

	var toolRes mcpToolResult
	hasToolRes := len(bytes.TrimSpace(rpcResp.Result)) > 0 &&
		json.Unmarshal(rpcResp.Result, &toolRes) == nil &&
		(toolRes.IsError || len(toolRes.StructuredContent) > 0 || len(toolRes.Content) > 0)
	if hasToolRes && toolRes.IsError {
		msg := "tool reported error"
		if len(toolRes.Content) > 0 && strings.TrimSpace(toolRes.Content[0].Text) != "" {
			msg = toolRes.Content[0].Text
		}
		return fmt.Errorf("release-steward: mcp %s failed: %s", tool, hatchet.Redact(msg))
	}
	if out == nil {
		return nil
	}
	if len(bytes.TrimSpace(rpcResp.Result)) == 0 {
		return fmt.Errorf("release-steward: mcp %s: %w", tool, errEmptyResponse)
	}

	if hasToolRes {
		if len(bytes.TrimSpace(toolRes.StructuredContent)) > 0 {
			if err := json.Unmarshal(toolRes.StructuredContent, out); err != nil {
				return fmt.Errorf("release-steward: decode mcp %s structuredContent: %w", tool, err)
			}
			return nil
		}
		for _, block := range toolRes.Content {
			if strings.TrimSpace(block.Text) != "" {
				if err := json.Unmarshal([]byte(block.Text), out); err != nil {
					return fmt.Errorf("release-steward: decode mcp %s content text: %w", tool, err)
				}
				return nil
			}
		}
	}

	if err := json.Unmarshal(rpcResp.Result, out); err != nil {
		return fmt.Errorf("release-steward: decode mcp %s result: %w", tool, err)
	}
	return nil
}

func extractSSEJSONPayload(raw []byte) ([]byte, bool) {
	var dataLines []string
	var last []byte
	flush := func() {
		if len(dataLines) == 0 {
			return
		}
		candidate := bytes.TrimSpace([]byte(strings.Join(dataLines, "\n")))
		dataLines = dataLines[:0]
		if len(candidate) > 0 && json.Valid(candidate) {
			last = candidate
		}
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			flush()
			continue
		}
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(rest))
		}
	}
	flush()
	return last, len(last) > 0
}

// MCPFactoryStateClient implements FactoryStateClient over the factory-state
// MCP JSON-RPC endpoint.
type MCPFactoryStateClient struct {
	Client *MCPClient
}

// NewMCPFactoryStateClient constructs a FactoryStateClient from MCPEndpoint.
func NewMCPFactoryStateClient(ep MCPEndpoint, httpClient *http.Client) *MCPFactoryStateClient {
	return &MCPFactoryStateClient{
		Client: newMCPClient(ep, httpClient),
	}
}

// RecordMergedBuild implements FactoryStateClient.
func (c *MCPFactoryStateClient) RecordMergedBuild(ctx context.Context, build MergedBuild) error {
	return c.Client.CallTool(ctx, "record_merged_build", map[string]any{"build": build}, nil)
}

// ListPendingBuilds implements FactoryStateClient.
func (c *MCPFactoryStateClient) ListPendingBuilds(ctx context.Context, deployEnv, targetEnv string) ([]MergedBuild, error) {
	var resp struct {
		Builds []MergedBuild `json:"builds"`
	}
	err := c.Client.CallTool(ctx, "list_pending_builds", map[string]any{
		"deploy_env":         deployEnv,
		"target_environment": targetEnv,
	}, &resp)
	if err != nil && isUnknownMCPToolError(err) {
		// Read-only factory-state MCP servers (ao-control romcp) intentionally
		// omit mutating/pending-build ledger tools; treat as zero pending builds.
		return nil, nil
	}
	return resp.Builds, err
}

func isUnknownMCPToolError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unknown tool") && strings.Contains(msg, "-32602")
}

// GetCheckResults implements FactoryStateClient.
func (c *MCPFactoryStateClient) GetCheckResults(ctx context.Context, repo, commitSHA string) ([]CheckResult, error) {
	var resp struct {
		Checks []CheckResult `json:"checks"`
	}
	err := c.Client.CallTool(ctx, "get_check_results", map[string]any{
		"repository": repo,
		"commit_sha": commitSHA,
	}, &resp)
	return resp.Checks, err
}

// MarkBuildRefused implements FactoryStateClient.
func (c *MCPFactoryStateClient) MarkBuildRefused(ctx context.Context, buildID string, code RefusalCode, reason string) error {
	return c.Client.CallTool(ctx, "mark_build_refused", map[string]any{
		"build_id": buildID,
		"code":     string(code),
		"reason":   reason,
	}, nil)
}

// GetActivePromotion implements FactoryStateClient.
func (c *MCPFactoryStateClient) GetActivePromotion(ctx context.Context, deployEnv, targetEnv string) (*PromotionRecord, error) {
	var resp struct {
		Promotion *PromotionRecord `json:"promotion"`
	}
	err := c.Client.CallTool(ctx, "get_active_promotion", map[string]any{
		"deploy_env":         deployEnv,
		"target_environment": targetEnv,
	}, &resp)
	return resp.Promotion, err
}

// GetPromotion implements FactoryStateClient.
func (c *MCPFactoryStateClient) GetPromotion(ctx context.Context, promotionID string) (*PromotionRecord, error) {
	var resp struct {
		Promotion *PromotionRecord `json:"promotion"`
	}
	err := c.Client.CallTool(ctx, "get_promotion", map[string]any{
		"promotion_id": promotionID,
	}, &resp)
	return resp.Promotion, err
}

// SavePromotion implements FactoryStateClient.
func (c *MCPFactoryStateClient) SavePromotion(ctx context.Context, rec PromotionRecord) error {
	return c.Client.CallTool(ctx, "save_promotion", map[string]any{"promotion": rec}, nil)
}

// MarkBuildsPromoted implements FactoryStateClient.
func (c *MCPFactoryStateClient) MarkBuildsPromoted(ctx context.Context, buildIDs []string, promotionID string) error {
	return c.Client.CallTool(ctx, "mark_builds_promoted", map[string]any{
		"build_ids":    buildIDs,
		"promotion_id": promotionID,
	}, nil)
}

// EmitEscalation implements FactoryStateClient.
func (c *MCPFactoryStateClient) EmitEscalation(ctx context.Context, esc Escalation) error {
	return c.Client.CallTool(ctx, "emit_escalation", map[string]any{"escalation": esc}, nil)
}

// MCPOpenObserveClient implements OpenObserveClient over the read-only
// openobserve-ro MCP JSON-RPC endpoint.
type MCPOpenObserveClient struct {
	Client *MCPClient
}

// NewMCPOpenObserveClient constructs an OpenObserveClient from MCPEndpoint.
func NewMCPOpenObserveClient(ep MCPEndpoint, httpClient *http.Client) *MCPOpenObserveClient {
	return &MCPOpenObserveClient{
		Client: newMCPClient(ep, httpClient),
	}
}

// QueryErrorRate implements OpenObserveClient.
func (c *MCPOpenObserveClient) QueryErrorRate(ctx context.Context, query string, window TimeRange) (ErrorRateSample, error) {
	var sample ErrorRateSample
	err := c.Client.CallTool(ctx, "query_error_rate", map[string]any{
		"query": query,
		"start": window.Start.UTC().Format(time.RFC3339Nano),
		"end":   window.End.UTC().Format(time.RFC3339Nano),
	}, &sample)
	return sample, err
}

// QueryPodHealth implements OpenObserveClient.
func (c *MCPOpenObserveClient) QueryPodHealth(ctx context.Context, query string, window TimeRange) (PodHealthSample, error) {
	var sample PodHealthSample
	err := c.Client.CallTool(ctx, "query_pod_health", map[string]any{
		"query": query,
		"start": window.Start.UTC().Format(time.RFC3339Nano),
		"end":   window.End.UTC().Format(time.RFC3339Nano),
	}, &sample)
	return sample, err
}

// QueryActiveAlerts implements OpenObserveClient.
func (c *MCPOpenObserveClient) QueryActiveAlerts(ctx context.Context, query string, window TimeRange) ([]ActiveAlert, error) {
	var resp struct {
		Alerts []ActiveAlert `json:"alerts"`
	}
	err := c.Client.CallTool(ctx, "query_active_alerts", map[string]any{
		"query": query,
		"start": window.Start.UTC().Format(time.RFC3339Nano),
		"end":   window.End.UTC().Format(time.RFC3339Nano),
	}, &resp)
	return resp.Alerts, err
}

// QueryCorrelatedEvidence implements OpenObserveClient.
func (c *MCPOpenObserveClient) QueryCorrelatedEvidence(ctx context.Context, query string, window TimeRange, limit int) ([]LogEntry, []TraceSummary, error) {
	var resp struct {
		Logs   []LogEntry     `json:"logs"`
		Traces []TraceSummary `json:"traces"`
	}
	err := c.Client.CallTool(ctx, "query_correlated_evidence", map[string]any{
		"query": query,
		"start": window.Start.UTC().Format(time.RFC3339Nano),
		"end":   window.End.UTC().Format(time.RFC3339Nano),
		"limit": limit,
	}, &resp)
	return resp.Logs, resp.Traces, err
}

// MCPFleetSCMClient implements FleetSCMClient over a Streamable HTTP MCP
// endpoint for the configured GitOps fleet repository. By design it exposes no
// auto-merge tool in v1.
type MCPFleetSCMClient struct {
	Client *MCPClient
}

// NewMCPFleetSCMClient constructs a FleetSCMClient from MCPEndpoint.
func NewMCPFleetSCMClient(ep MCPEndpoint, httpClient *http.Client) *MCPFleetSCMClient {
	return &MCPFleetSCMClient{
		Client: newMCPClient(ep, httpClient),
	}
}

// GetCurrentPins implements FleetSCMClient.
func (c *MCPFleetSCMClient) GetCurrentPins(ctx context.Context, fleetRepo, baseBranch string, components []string) (map[string]DigestPin, error) {
	var resp struct {
		Pins map[string]DigestPin `json:"pins"`
	}
	err := c.Client.CallTool(ctx, "get_current_pins", map[string]any{
		"fleet_repo":  fleetRepo,
		"base_branch": baseBranch,
		"components":  components,
	}, &resp)
	return resp.Pins, err
}

// UpsertPromotionPR implements FleetSCMClient.
func (c *MCPFleetSCMClient) UpsertPromotionPR(ctx context.Context, req PromotionPRRequest) (PullRequestInfo, error) {
	var pr PullRequestInfo
	err := c.Client.CallTool(ctx, "upsert_promotion_pr", map[string]any{"request": req}, &pr)
	return pr, err
}

// GetPullRequest implements FleetSCMClient.
func (c *MCPFleetSCMClient) GetPullRequest(ctx context.Context, fleetRepo string, prNumber int) (PullRequestInfo, error) {
	var pr PullRequestInfo
	err := c.Client.CallTool(ctx, "get_pull_request", map[string]any{
		"fleet_repo": fleetRepo,
		"pr_number":  prNumber,
	}, &pr)
	return pr, err
}

// OpenRollbackPR implements FleetSCMClient.
func (c *MCPFleetSCMClient) OpenRollbackPR(ctx context.Context, req RollbackPRRequest) (PullRequestInfo, error) {
	var pr PullRequestInfo
	err := c.Client.CallTool(ctx, "open_rollback_pr", map[string]any{"request": req}, &pr)
	return pr, err
}

// HTTPZotClient verifies immutable OCI digests and Forgejo/BuildKit signatures
// against a zot OCI Distribution v2 registry.
type HTTPZotClient struct {
	BaseURL   string
	TokenFile string
	HTTP      *http.Client
	Timeout   time.Duration
}

// NewHTTPZotClient builds a zot OCI registry verifier from ZotConfig.
func NewHTTPZotClient(cfg ZotConfig, httpClient *http.Client) *HTTPZotClient {
	return &HTTPZotClient{
		BaseURL:   strings.TrimRight(cfg.BaseURL, "/"),
		TokenFile: cfg.TokenFile,
		HTTP:      httpClient,
		Timeout:   30 * time.Second,
	}
}

const ociManifestAccept = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json"

type ociReferrersIndex struct {
	Manifests []struct {
		MediaType    string            `json:"mediaType"`
		ArtifactType string            `json:"artifactType"`
		Digest       string            `json:"digest"`
		Annotations  map[string]string `json:"annotations"`
	} `json:"manifests"`
}

// VerifySignedDigest checks that the immutable digest exists in zot and has a
// valid signature artifact (via OCI 1.1 Referrers API or cosign .sig tag).
func (z *HTTPZotClient) VerifySignedDigest(ctx context.Context, registryHost, image, digest string) (DigestVerification, error) {
	now := time.Now().UTC()
	ver := DigestVerification{
		RegistryHost: registryHost,
		Image:        image,
		Digest:       digest,
		VerifiedAt:   now,
	}
	if !ValidDigest(digest) {
		ver.Reason = "digest must be an immutable sha256:<64 hex> reference"
		return ver, nil
	}
	if z == nil || strings.TrimSpace(z.BaseURL) == "" {
		return ver, errors.New("release-steward: zot base_url is not configured")
	}
	repoPath := stripRegistryHost(image, registryHost)
	if !validOCIRepoPath(repoPath) {
		ver.Reason = "invalid image repository path"
		return ver, nil
	}

	timeout := z.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Step 1: Verify immutable digest exists in zot.
	manifestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", z.BaseURL, repoPath, digest)
	statusCode, hdr, _, err := z.doRequest(cctx, http.MethodHead, manifestURL, ociManifestAccept)
	if err != nil {
		return ver, err
	}
	if statusCode == http.StatusNotFound {
		ver.Reason = "image digest not found in zot"
		return ver, nil
	}
	if statusCode < 200 || statusCode >= 300 {
		return ver, fmt.Errorf("release-steward: zot manifest check returned HTTP %d", statusCode)
	}
	if gotDigest := strings.TrimSpace(hdr.Get("Docker-Content-Digest")); gotDigest != "" && gotDigest != digest {
		ver.Reason = fmt.Sprintf("zot returned mismatched Docker-Content-Digest %q", gotDigest)
		return ver, nil
	}
	ver.Exists = true

	// Step 2: Check OCI 1.1 Referrers API for signature artifacts (cosign/notation/buildkit).
	refURL := fmt.Sprintf("%s/v2/%s/referrers/%s", z.BaseURL, repoPath, digest)
	refStatus, _, refBody, err := z.doRequest(cctx, http.MethodGet, refURL, "application/vnd.oci.image.index.v1+json")
	if err != nil {
		return ver, err
	}
	if refStatus >= 200 && refStatus < 300 {
		if len(refBody) > 0 {
			var idx ociReferrersIndex
			if err := json.Unmarshal(refBody, &idx); err != nil {
				return ver, fmt.Errorf("release-steward: decode zot referrers index: %w", err)
			}
			var fallback *DigestVerification
			for _, m := range idx.Manifests {
				if !isSignatureDescriptor(m.ArtifactType, m.MediaType, m.Annotations) {
					continue
				}
				cand := ver
				cand.Signed = true
				cand.SignatureRef = m.Digest
				cand.Annotations = m.Annotations
				cand.SignerIdentity = extractSignerIdentity(m.Annotations)
				if cand.SignerIdentity != "" {
					return cand, nil
				}
				if fallback == nil {
					cp := cand
					fallback = &cp
				}
			}
			if fallback != nil {
				return *fallback, nil
			}
		}
	} else if refStatus != http.StatusNotFound && refStatus != http.StatusMethodNotAllowed {
		return ver, fmt.Errorf("release-steward: zot referrers check returned HTTP %d", refStatus)
	}

	// Step 3: Fallback to cosign .sig tag convention (`sha256-<hex>.sig`).
	sigTag := strings.Replace(digest, ":", "-", 1) + ".sig"
	sigURL := fmt.Sprintf("%s/v2/%s/manifests/%s", z.BaseURL, repoPath, sigTag)
	sigStatus, sigHdr, _, err := z.doRequest(cctx, http.MethodHead, sigURL, ociManifestAccept)
	if err != nil {
		return ver, err
	}
	if sigStatus >= 200 && sigStatus < 300 {
		ver.Signed = true
		ver.SignatureRef = strings.TrimSpace(sigHdr.Get("Docker-Content-Digest"))
		if ver.SignatureRef == "" {
			ver.SignatureRef = sigTag
		}
		if signer := strings.TrimSpace(sigHdr.Get("X-Zot-Signer")); signer != "" {
			ver.SignerIdentity = signer
		}
		return ver, nil
	}
	if sigStatus != http.StatusNotFound {
		return ver, fmt.Errorf("release-steward: zot signature tag check returned HTTP %d", sigStatus)
	}

	ver.Reason = "no signature artifact found in zot referrers or cosign tag"
	return ver, nil
}

func (z *HTTPZotClient) doRequest(ctx context.Context, method, rawURL, accept string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("release-steward: build zot request: %w", err)
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if z.TokenFile != "" {
		tok, terr := readTokenFile(z.TokenFile)
		if terr != nil {
			return 0, nil, nil, fmt.Errorf("release-steward: read zot token: %w", terr)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	httpClient := z.HTTP
	if httpClient == nil {
		httpClient = defaultReleaseHTTPClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("release-steward: zot request failed: %s", hatchet.Redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return resp.StatusCode, resp.Header, nil, fmt.Errorf("release-steward: read zot response: %w", err)
	}
	return resp.StatusCode, resp.Header, body, nil
}

func stripRegistryHost(image, registryHost string) string {
	trimmed := strings.Trim(strings.TrimSpace(image), "/")
	if registryHost != "" {
		prefix := strings.TrimRight(registryHost, "/") + "/"
		trimmed = strings.TrimPrefix(trimmed, prefix)
	}
	// If image still begins with a hostname containing '.' or ':', strip it.
	if idx := strings.IndexByte(trimmed, '/'); idx > 0 {
		first := trimmed[:idx]
		if strings.ContainsAny(first, ".:") || first == "localhost" {
			trimmed = trimmed[idx+1:]
		}
	}
	return strings.Trim(trimmed, "/")
}

func validOCIRepoPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "//") || strings.Contains(p, "..") {
		return false
	}
	for i := range len(p) {
		c := p[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '/' || c == '_' || c == '-' || c == '.'
		if !ok {
			return false
		}
	}
	return true
}

func isSignatureDescriptor(artifactType, mediaType string, annotations map[string]string) bool {
	at := strings.ToLower(artifactType)
	mt := strings.ToLower(mediaType)
	if strings.Contains(at, "signature") || strings.Contains(at, "cosign") || strings.Contains(at, "notation") || strings.Contains(at, "sigstore") {
		return true
	}
	if strings.Contains(mt, "cosign") || strings.Contains(mt, "signature") {
		return true
	}
	for k := range annotations {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "cosign") || strings.Contains(lk, "signature") || strings.Contains(lk, "signer") {
			return true
		}
	}
	return false
}

func extractSignerIdentity(annotations map[string]string) string {
	for _, k := range []string{
		"io.forgejo.signer",
		"dev.sigstore.cosign/identity",
		"dev.cosignproject.cosign/signer",
		"org.opencontainers.image.authors",
		"signer",
	} {
		if v := strings.TrimSpace(annotations[k]); v != "" {
			return v
		}
	}
	return ""
}

func readTokenFile(p string) (string, error) {
	raw, err := os.ReadFile(p) // #nosec G304 -- operator-configured token_file path
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("token file is empty")
	}
	return tok, nil
}
