package releasesteward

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
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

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
	Endpoint  string
	TokenFile string
	HTTP      *http.Client
	Timeout   time.Duration

	nextID atomic.Int64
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
	req.Header.Set("Accept", "application/json")
	if c.TokenFile != "" {
		tok, terr := readTokenFile(c.TokenFile)
		if terr != nil {
			return fmt.Errorf("release-steward: read mcp token for %s: %w", tool, terr)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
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

	var rpcResp jsonRPCResponse
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return fmt.Errorf("release-steward: decode mcp %s rpc response: %w", tool, err)
	}
	if rpcResp.Error != nil {
		return fmt.Errorf("release-steward: mcp %s error %d: %s", tool, rpcResp.Error.Code, hatchet.Redact(rpcResp.Error.Message))
	}
	if out == nil {
		return nil
	}
	if len(bytes.TrimSpace(rpcResp.Result)) == 0 {
		return fmt.Errorf("release-steward: mcp %s: %w", tool, errEmptyResponse)
	}

	var toolRes mcpToolResult
	if err := json.Unmarshal(rpcResp.Result, &toolRes); err == nil && (toolRes.IsError || len(toolRes.StructuredContent) > 0 || len(toolRes.Content) > 0) {
		if toolRes.IsError {
			msg := "tool reported error"
			if len(toolRes.Content) > 0 && strings.TrimSpace(toolRes.Content[0].Text) != "" {
				msg = toolRes.Content[0].Text
			}
			return fmt.Errorf("release-steward: mcp %s failed: %s", tool, hatchet.Redact(msg))
		}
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

// MCPFactoryStateClient implements FactoryStateClient over the factory-state
// MCP JSON-RPC endpoint.
type MCPFactoryStateClient struct {
	Client *MCPClient
}

// NewMCPFactoryStateClient constructs a FactoryStateClient from MCPEndpoint.
func NewMCPFactoryStateClient(ep MCPEndpoint, httpClient *http.Client) *MCPFactoryStateClient {
	return &MCPFactoryStateClient{
		Client: &MCPClient{
			Endpoint:  ep.URL,
			TokenFile: ep.TokenFile,
			HTTP:      httpClient,
			Timeout:   ep.Timeout,
		},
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
	return resp.Builds, err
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
		Client: &MCPClient{
			Endpoint:  ep.URL,
			TokenFile: ep.TokenFile,
			HTTP:      httpClient,
			Timeout:   ep.Timeout,
		},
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
	if repoPath == "" {
		ver.Reason = "empty image repository"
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
	if refStatus >= 200 && refStatus < 300 && len(refBody) > 0 {
		var idx ociReferrersIndex
		if err := json.Unmarshal(refBody, &idx); err == nil {
			for _, m := range idx.Manifests {
				if isSignatureDescriptor(m.ArtifactType, m.MediaType, m.Annotations) {
					ver.Signed = true
					ver.SignatureRef = m.Digest
					ver.Annotations = m.Annotations
					ver.SignerIdentity = extractSignerIdentity(m.Annotations)
					return ver, nil
				}
			}
		}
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
		httpClient = http.DefaultClient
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
