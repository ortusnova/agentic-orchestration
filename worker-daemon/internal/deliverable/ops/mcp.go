package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
)

// AlertQuery filters read-only OpenObserve alerts.
type AlertQuery struct {
	Service      string        `json:"service,omitempty"`
	Namespace    string        `json:"namespace,omitempty"`
	AlertName    string        `json:"alert_name,omitempty"`
	Fingerprint  string        `json:"fingerprint,omitempty"`
	WorkstreamID string        `json:"workstream_id,omitempty"`
	Lookback     time.Duration `json:"lookback,omitempty"`
}

// LogQuery filters read-only OpenObserve log entries.
type LogQuery struct {
	Service      string        `json:"service,omitempty"`
	Namespace    string        `json:"namespace,omitempty"`
	Query        string        `json:"query,omitempty"`
	WorkstreamID string        `json:"workstream_id,omitempty"`
	Lookback     time.Duration `json:"lookback,omitempty"`
	Limit        int           `json:"limit,omitempty"`
}

// TraceQuery filters read-only OpenObserve distributed trace spans.
type TraceQuery struct {
	Service      string        `json:"service,omitempty"`
	Namespace    string        `json:"namespace,omitempty"`
	WorkstreamID string        `json:"workstream_id,omitempty"`
	Lookback     time.Duration `json:"lookback,omitempty"`
	Limit        int           `json:"limit,omitempty"`
}

// ClusterQuery filters read-only Kubernetes pod and Flux events via cluster-ro.
type ClusterQuery struct {
	Cluster   string        `json:"cluster,omitempty"`
	Namespace string        `json:"namespace,omitempty"`
	Service   string        `json:"service,omitempty"`
	Lookback  time.Duration `json:"lookback,omitempty"`
	Limit     int           `json:"limit,omitempty"`
}

// CommitQuery filters read-only recent commits correlated with an incident.
type CommitQuery struct {
	Repository string        `json:"repository,omitempty"`
	Branch     string        `json:"branch,omitempty"`
	Service    string        `json:"service,omitempty"`
	Lookback   time.Duration `json:"lookback,omitempty"`
	Limit      int           `json:"limit,omitempty"`
}

// OpenObserveRO is the strictly read-only MCP client interface for
// openobserve-ro. It deliberately exposes zero mutating methods.
type OpenObserveRO interface {
	QueryAlerts(ctx context.Context, q AlertQuery) ([]AlertRecord, error)
	QueryLogs(ctx context.Context, q LogQuery) ([]LogEntry, error)
	QueryTraces(ctx context.Context, q TraceQuery) ([]TraceSpan, error)
}

// ClusterRO is the strictly read-only MCP client interface for cluster-ro.
// It deliberately exposes zero mutating methods.
type ClusterRO interface {
	ListPodEvents(ctx context.Context, q ClusterQuery) ([]PodEvent, error)
	ListFluxEvents(ctx context.Context, q ClusterQuery) ([]FluxEvent, error)
	RecentCommits(ctx context.Context, q CommitQuery) ([]CommitRef, error)
}

// MCPToolCaller invokes a named MCP tool on a server and returns its raw JSON payload.
type MCPToolCaller interface {
	CallTool(ctx context.Context, server, tool string, args any) (json.RawMessage, error)
}

// HTTPMCPToolCaller adapts the shared cp.MCPClient to MCPToolCaller so ops
// deliverables share the canonical JSON-RPC 2.0 Streamable HTTP MCP transport.
type HTTPMCPToolCaller struct {
	Client *cp.MCPClient
}

// NewHTTPMCPToolCaller constructs an MCPToolCaller backed by client.
func NewHTTPMCPToolCaller(client *cp.MCPClient) *HTTPMCPToolCaller {
	return &HTTPMCPToolCaller{Client: client}
}

// CallTool invokes tool via the shared cp.MCPClient.
func (c *HTTPMCPToolCaller) CallTool(ctx context.Context, server, tool string, args any) (json.RawMessage, error) {
	if c == nil || c.Client == nil {
		return nil, fmt.Errorf("ops: MCP client is not configured for %s/%s", server, tool)
	}
	raw, err := c.Client.CallToolRaw(ctx, tool, args)
	if err != nil {
		return nil, fmt.Errorf("ops: mcp %s/%s: %w", server, tool, err)
	}
	return raw, nil
}

// ReadOnlyMCPClient wraps a generic MCPToolCaller with fail-closed
// CheckReadOnlyTool enforcement so ops-triage can never invoke a mutating tool.
type ReadOnlyMCPClient struct {
	Server string
	Caller MCPToolCaller
}

// Call invokes tool on c.Server only after CheckReadOnlyTool approves it.
func (c *ReadOnlyMCPClient) Call(ctx context.Context, tool string, args any) (json.RawMessage, error) {
	if c == nil || c.Caller == nil {
		return nil, errors.New("ops: read-only MCP caller is not configured")
	}
	if err := CheckReadOnlyTool(tool); err != nil {
		return nil, err
	}
	return c.Caller.CallTool(ctx, c.Server, tool, args)
}

// Canonical MCP server identifiers consumed by read-only ops-triage.
const (
	MCPServerOpenObserveRO = "openobserve-ro"
	MCPServerClusterRO     = "cluster-ro"
)

// OpenObserveMCPClient implements OpenObserveRO over a ReadOnlyMCPClient
// targeting the "openobserve-ro" MCP server.
type OpenObserveMCPClient struct {
	Client *ReadOnlyMCPClient
}

// NewOpenObserveMCPClient constructs a read-only OpenObserveRO client backed
// by caller and gated through CheckReadOnlyTool.
func NewOpenObserveMCPClient(caller MCPToolCaller) *OpenObserveMCPClient {
	return &OpenObserveMCPClient{
		Client: &ReadOnlyMCPClient{Server: MCPServerOpenObserveRO, Caller: caller},
	}
}

// QueryAlerts invokes query_alerts on openobserve-ro.
func (c *OpenObserveMCPClient) QueryAlerts(ctx context.Context, q AlertQuery) ([]AlertRecord, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: openobserve-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "query_alerts", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[AlertRecord](raw, "alerts", "items")
}

// QueryLogs invokes query_logs on openobserve-ro.
func (c *OpenObserveMCPClient) QueryLogs(ctx context.Context, q LogQuery) ([]LogEntry, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: openobserve-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "query_logs", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[LogEntry](raw, "logs", "hits", "items")
}

// QueryTraces invokes query_traces on openobserve-ro.
func (c *OpenObserveMCPClient) QueryTraces(ctx context.Context, q TraceQuery) ([]TraceSpan, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: openobserve-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "query_traces", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[TraceSpan](raw, "traces", "spans", "items")
}

// ClusterROMCPClient implements ClusterRO over a ReadOnlyMCPClient targeting
// the "cluster-ro" MCP server.
type ClusterROMCPClient struct {
	Client *ReadOnlyMCPClient
}

// NewClusterROMCPClient constructs a read-only ClusterRO client backed by
// caller and gated through CheckReadOnlyTool.
func NewClusterROMCPClient(caller MCPToolCaller) *ClusterROMCPClient {
	return &ClusterROMCPClient{
		Client: &ReadOnlyMCPClient{Server: MCPServerClusterRO, Caller: caller},
	}
}

// ListPodEvents invokes list_pod_events on cluster-ro.
func (c *ClusterROMCPClient) ListPodEvents(ctx context.Context, q ClusterQuery) ([]PodEvent, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: cluster-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "list_pod_events", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[PodEvent](raw, "pod_events", "events", "items")
}

// ListFluxEvents invokes list_flux_events on cluster-ro.
func (c *ClusterROMCPClient) ListFluxEvents(ctx context.Context, q ClusterQuery) ([]FluxEvent, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: cluster-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "list_flux_events", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[FluxEvent](raw, "flux_events", "events", "items")
}

// RecentCommits invokes get_recent_commits on cluster-ro.
func (c *ClusterROMCPClient) RecentCommits(ctx context.Context, q CommitQuery) ([]CommitRef, error) {
	if c == nil || c.Client == nil {
		return nil, errors.New("ops: cluster-ro MCP client is not configured")
	}
	raw, err := c.Client.Call(ctx, "get_recent_commits", q)
	if err != nil {
		return nil, err
	}
	return decodeMCPList[CommitRef](raw, "commits", "recent_commits", "items")
}

func decodeMCPList[T any](raw json.RawMessage, keys ...string) ([]T, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var out []T
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("ops: decode MCP array payload: %w", err)
		}
		return out, nil
	}
	var env map[string]json.RawMessage
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("ops: decode MCP object payload: %w", err)
	}
	for _, k := range keys {
		if field, ok := env[k]; ok {
			var out []T
			if err := json.Unmarshal(field, &out); err != nil {
				return nil, fmt.Errorf("ops: decode MCP field %q: %w", k, err)
			}
			return out, nil
		}
	}
	return nil, nil
}

// SpawnWorkstreamRequest is the bounded child workstream request sent to
// spawn_workstream when ops-triage triggers a dev/VM-verified ops-repair run.
type SpawnWorkstreamRequest struct {
	ParentWorkstreamID  string            `json:"parent_workstream_id"`
	Deliverable         string            `json:"deliverable"`
	Workflow            string            `json:"workflow"`
	WorkClass           WorkClass         `json:"work_class"`
	DeployEnv           string            `json:"deploy_env"`
	VerificationEnv     string            `json:"verification_env"`
	EnvMode             string            `json:"env_mode"`
	IncidentFingerprint string            `json:"incident_fingerprint"`
	Repository          string            `json:"repository"`
	BaseBranch          string            `json:"base_branch"`
	Branch              string            `json:"branch"`
	TargetPaths         []string          `json:"target_paths"`
	MaxTurns            int               `json:"max_turns"`
	TimeoutSeconds      int               `json:"timeout_seconds"`
	MaxCostUSD          float64           `json:"max_cost_usd"`
	Brief               IncidentBrief     `json:"brief"`
	BriefMarkdown       string            `json:"brief_markdown"`
	Labels              map[string]string `json:"labels,omitempty"`
}

// SpawnWorkstreamResponse records the spawned child ops-repair workstream.
type SpawnWorkstreamResponse struct {
	WorkstreamID string `json:"workstream_id"`
	RunID        string `json:"run_id,omitempty"`
	URL          string `json:"url,omitempty"`
}

// WorkstreamSpawner abstracts the spawn_workstream control-plane capability.
type WorkstreamSpawner interface {
	SpawnWorkstream(ctx context.Context, req SpawnWorkstreamRequest) (SpawnWorkstreamResponse, error)
}

// PullRequestRequest describes the remediation PR opened by ops-repair.
type PullRequestRequest struct {
	Repository          string            `json:"repository"`
	BaseBranch          string            `json:"base_branch"`
	Branch              string            `json:"branch"`
	HeadSHA             string            `json:"head_sha"`
	Title               string            `json:"title"`
	Body                string            `json:"body"`
	Draft               bool              `json:"draft"`
	WorkstreamID        string            `json:"workstream_id"`
	IncidentFingerprint string            `json:"incident_fingerprint"`
	Labels              []string          `json:"labels,omitempty"`
	Metadata            map[string]string `json:"metadata,omitempty"`
}

// PullRequest is the PR returned by SCMClient.EnsurePullRequest.
type PullRequest struct {
	Number  int    `json:"number"`
	URL     string `json:"url"`
	HeadSHA string `json:"head_sha"`
}

// SCMClient creates or updates remediation pull requests for ops-repair.
// It deliberately exposes no MergePullRequest method so autonomous ops
// workflows can never auto-merge a pull request.
type SCMClient interface {
	EnsurePullRequest(ctx context.Context, req PullRequestRequest) (PullRequest, error)
}

// EngineeringSCMBridge adapts an engineering.SCMClient to ops.SCMClient while
// strictly refusing any merge capability (EnsurePullRequest only).
type EngineeringSCMBridge struct {
	Client engineering.SCMClient
}

// EnsurePullRequest delegates PR creation/update to the underlying
// engineering.SCMClient without ever invoking MergePullRequest.
func (b *EngineeringSCMBridge) EnsurePullRequest(ctx context.Context, req PullRequestRequest) (PullRequest, error) {
	if b == nil || b.Client == nil {
		return PullRequest{}, errors.New("ops: engineering SCM bridge client is nil")
	}
	spec := engineering.StorySpec{
		StoryID:    firstNonEmpty(req.IncidentFingerprint, req.WorkstreamID),
		Repository: req.Repository,
		BaseBranch: firstNonEmpty(req.BaseBranch, "main"),
		Branch:     req.Branch,
		Title:      req.Title,
		AutoMerge:  false,
	}
	pr, err := b.Client.EnsurePullRequest(ctx, spec, req.HeadSHA, req.Body)
	if err != nil {
		return PullRequest{}, err
	}
	return PullRequest{Number: pr.Number, URL: pr.URL, HeadSHA: pr.HeadSHA}, nil
}

// InboxEscalation is delivered to the operator inbox whenever an ops workflow
// pauses fail-closed on ErrHumanWait (prod mutation, protected_paths, or policy denial).
type InboxEscalation struct {
	WorkstreamID        string           `json:"workstream_id"`
	RunID               string           `json:"run_id"`
	DeployEnv           string           `json:"deploy_env"`
	Workflow            string           `json:"workflow"`
	WorkClass           WorkClass        `json:"work_class"`
	IncidentFingerprint string           `json:"incident_fingerprint"`
	EscalationKind      EscalationKind   `json:"escalation_kind"`
	Reason              string           `json:"reason"`
	BlockedPaths        []string         `json:"blocked_paths,omitempty"`
	MatchedRules        []string         `json:"matched_rules,omitempty"`
	DryRun              bool             `json:"dry_run,omitempty"`
	Brief               IncidentBrief    `json:"brief"`
	BriefMarkdown       string           `json:"brief_markdown"`
	ProposedPlan        RemediationPlan  `json:"proposed_plan"`
	ACPSession          ACPSessionHandle `json:"acp_session"`
	CreatedAt           time.Time        `json:"created_at"`
}

// InboxReceipt acknowledges durable delivery of an escalation to the operator inbox.
type InboxReceipt struct {
	ItemID string `json:"item_id"`
	URL    string `json:"url,omitempty"`
}

// InboxNotifier delivers fail-closed human-attention escalations (Incident Brief
// + proposed remediation plan) to the operator inbox.
type InboxNotifier interface {
	DeliverEscalation(ctx context.Context, esc InboxEscalation) (InboxReceipt, error)
}

// BriefRecord captures a deduplicated IncidentBrief entry in a BriefStore.
type BriefRecord struct {
	Document           BriefDocument `json:"document"`
	RepairWorkstreamID string        `json:"repair_workstream_id,omitempty"`
}

// BriefRecordResult is returned by BriefStore.RecordBrief.
type BriefRecordResult struct {
	Document           BriefDocument `json:"document"`
	Deduplicated       bool          `json:"deduplicated"`
	OccurrenceCount    int           `json:"occurrence_count"`
	RepairWorkstreamID string        `json:"repair_workstream_id,omitempty"`
}

// BriefStore persists and deduplicates IncidentBriefs by incident.fingerprint.
type BriefStore interface {
	RecordBrief(ctx context.Context, doc BriefDocument, dedupWindow time.Duration) (BriefRecordResult, error)
	MarkRepairSpawned(ctx context.Context, fingerprint, repairWorkstreamID string) error
	LookupByFingerprint(ctx context.Context, fingerprint string) (BriefRecord, bool, error)
}

// MemoryBriefStore is a thread-safe in-memory BriefStore supporting
// fingerprint deduplication within a configurable window.
type MemoryBriefStore struct {
	mu      sync.RWMutex
	records map[string]BriefRecord
}

// NewMemoryBriefStore creates an empty thread-safe MemoryBriefStore.
func NewMemoryBriefStore() *MemoryBriefStore {
	return &MemoryBriefStore{records: make(map[string]BriefRecord)}
}

// RecordBrief stores or deduplicates doc keyed by doc.Brief.IncidentFingerprint.
func (s *MemoryBriefStore) RecordBrief(ctx context.Context, doc BriefDocument, dedupWindow time.Duration) (BriefRecordResult, error) {
	if err := ctx.Err(); err != nil {
		return BriefRecordResult{}, err
	}
	fp := strings.TrimSpace(doc.Brief.IncidentFingerprint)
	if fp == "" {
		return BriefRecordResult{}, errors.New("ops: incident_fingerprint is required to record brief")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = make(map[string]BriefRecord)
	}
	existing, found := s.records[fp]
	now := doc.Brief.LastSeenAt
	if now.IsZero() {
		now = doc.Brief.CreatedAt
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	if found && (dedupWindow <= 0 || now.Sub(existing.Document.Brief.LastSeenAt) <= dedupWindow) {
		doc.Brief.BriefID = existing.Document.Brief.BriefID
		doc.Brief.FirstSeenAt = existing.Document.Brief.FirstSeenAt
		doc.Brief.LastSeenAt = now
		doc.Brief.OccurrenceCount = max(1, existing.Document.Brief.OccurrenceCount) + 1
		doc.Brief.Deduplicated = true
		doc.Markdown = doc.Brief.RenderMarkdown()
		rec := BriefRecord{
			Document:           doc,
			RepairWorkstreamID: existing.RepairWorkstreamID,
		}
		s.records[fp] = rec
		return BriefRecordResult{
			Document:           doc,
			Deduplicated:       true,
			OccurrenceCount:    doc.Brief.OccurrenceCount,
			RepairWorkstreamID: rec.RepairWorkstreamID,
		}, nil
	}

	if doc.Brief.FirstSeenAt.IsZero() {
		doc.Brief.FirstSeenAt = now
	}
	doc.Brief.LastSeenAt = now
	if doc.Brief.OccurrenceCount <= 0 {
		doc.Brief.OccurrenceCount = 1
	}
	doc.Brief.Deduplicated = false
	if doc.Markdown == "" {
		doc.Markdown = doc.Brief.RenderMarkdown()
	}
	s.records[fp] = BriefRecord{Document: doc}
	return BriefRecordResult{
		Document:        doc,
		Deduplicated:    false,
		OccurrenceCount: doc.Brief.OccurrenceCount,
	}, nil
}

// MarkRepairSpawned records the bounded ops-repair workstream ID spawned for fingerprint.
func (s *MemoryBriefStore) MarkRepairSpawned(ctx context.Context, fingerprint, repairWorkstreamID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[fingerprint]
	if !ok {
		return nil
	}
	rec.RepairWorkstreamID = repairWorkstreamID
	s.records[fingerprint] = rec
	return nil
}

// LookupByFingerprint returns the recorded IncidentBrief for fingerprint.
func (s *MemoryBriefStore) LookupByFingerprint(ctx context.Context, fingerprint string) (BriefRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return BriefRecord{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[fingerprint]
	return rec, ok, nil
}

// RepairOutput captures the bounded ops-repair execution outcome before gating.
type RepairOutput struct {
	SessionID            string           `json:"session_id"`
	ACPSession           ACPSessionHandle `json:"acp_session"`
	HeadSHA              string           `json:"head_sha"`
	Branch               string           `json:"branch"`
	ChangedPaths         []string         `json:"changed_paths,omitempty"`
	DiffSummary          string           `json:"diff_summary,omitempty"`
	Plan                 RemediationPlan  `json:"plan"`
	RequiresProdMutation bool             `json:"requires_prod_mutation,omitempty"`
	StopReason           string           `json:"stop_reason,omitempty"`
	Transcript           string           `json:"transcript_ref,omitempty"`
	SnapshotRef          string           `json:"snapshot_ref,omitempty"`
}

// RepairExecutor executes a bounded remediation session in an isolated workspace.
type RepairExecutor interface {
	RunRepair(ctx context.Context, ws deliverable.WorkstreamContext, spec RepairSpec, space deliverable.Workspace) (RepairOutput, error)
}

// VerificationResult records the outcome of dev / ENV=vm verification.
type VerificationResult struct {
	Passed      bool              `json:"passed"`
	Environment string            `json:"environment"` // must be "dev"
	EnvMode     string            `json:"env_mode"`    // must be "vm" (ENV=vm)
	Summary     string            `json:"summary"`
	Commands    []string          `json:"commands,omitempty"`
	Evidence    map[string]string `json:"evidence,omitempty"`
}

// DevVerifier runs verification of an ops-repair change against dev / ENV=vm.
type DevVerifier interface {
	VerifyDevVM(ctx context.Context, ws deliverable.WorkstreamContext, spec RepairSpec, out RepairOutput) (VerificationResult, error)
}

// TriageAnalysisRequest holds all read-only inputs for diagnosing an incident.
type TriageAnalysisRequest struct {
	Workstream deliverable.WorkstreamContext
	Spec       OpsSpec
	Evidence   CorrelationEvidence
	ACPSession ACPSessionHandle
	Now        time.Time
}

// TriageAnalysisResult holds the synthesized root cause, blast radius,
// confidence, recommended action, and remediation plan.
type TriageAnalysisResult struct {
	RootCause         string
	BlastRadius       BlastRadius
	Confidence        float64
	RecommendedAction RecommendedAction
	ProposedPlan      RemediationPlan
	Playbook          *PlaybookMatch
	ACPSession        ACPSessionHandle
}

// TriageAnalyzer synthesizes correlated read-only evidence into an IncidentBrief diagnosis.
type TriageAnalyzer interface {
	Analyze(ctx context.Context, req TriageAnalysisRequest) (TriageAnalysisResult, error)
}

// DefaultTriageAnalyzer provides deterministic evidence-based triage correlation
// when no external agentic triage session analyzer is supplied.
type DefaultTriageAnalyzer struct{}

var prodMutationKeywords = []string{
	"etcd", "talos", "node notready", "disk pressure", "disk full",
	"certificate expired", "cert-manager", "cnpg failover", "primary failover",
	"kubectl delete", "kubectl drain", "kubectl cordon", "reboot node",
	"prod cluster", "direct prod", "rotate secret",
}

// Analyze correlates alerts, logs, traces, pod/Flux events, and recent commits
// into a structured diagnosis with root cause, blast radius, confidence, and action plan.
func (DefaultTriageAnalyzer) Analyze(ctx context.Context, req TriageAnalysisRequest) (TriageAnalysisResult, error) {
	if err := ctx.Err(); err != nil {
		return TriageAnalysisResult{}, err
	}
	ev := req.Evidence
	spec := req.Spec

	services := make([]string, 0)
	namespaces := make([]string, 0)
	pods := make([]string, 0)
	targetPaths := slices.Clone(spec.TargetPaths)

	if spec.Alert != nil {
		if spec.Alert.Service != "" {
			services = append(services, spec.Alert.Service)
		}
		if spec.Alert.Namespace != "" {
			namespaces = append(namespaces, spec.Alert.Namespace)
		}
	}
	for _, a := range ev.Alerts {
		if a.Service != "" {
			services = append(services, a.Service)
		}
		if a.Namespace != "" {
			namespaces = append(namespaces, a.Namespace)
		}
	}
	for _, l := range ev.Logs {
		if l.Service != "" {
			services = append(services, l.Service)
		}
		if l.Namespace != "" {
			namespaces = append(namespaces, l.Namespace)
		}
		if l.Pod != "" {
			pods = append(pods, l.Pod)
		}
	}
	for _, tr := range ev.Traces {
		if tr.Service != "" {
			services = append(services, tr.Service)
		}
	}
	for _, pe := range ev.PodEvents {
		if pe.Namespace != "" {
			namespaces = append(namespaces, pe.Namespace)
		}
		if pe.Pod != "" {
			pods = append(pods, pe.Pod)
		}
	}
	for _, fe := range ev.FluxEvents {
		if fe.Namespace != "" {
			namespaces = append(namespaces, fe.Namespace)
		}
	}
	for _, c := range ev.RecentCommits {
		targetPaths = append(targetPaths, c.Files...)
	}

	services = uniqueSortedStrings(services)
	namespaces = uniqueSortedStrings(namespaces)
	pods = uniqueSortedStrings(pods)
	targetPaths = uniqueSortedStrings(targetPaths)

	scope := "service"
	switch {
	case spec.EventKind == EventCIFailed && len(pods) == 0 && len(namespaces) == 0:
		scope = "ci"
	case len(namespaces) > 1:
		scope = "cluster"
	case len(namespaces) == 1 && len(services) > 1:
		scope = "namespace"
	case len(pods) > 0 && len(services) <= 1:
		scope = "pod"
	}

	requiresProd := spec.RequiresProdMutation || spec.AllowClusterMutation
	if spec.Alert != nil && strings.EqualFold(spec.Alert.Labels["requires_prod_mutation"], "true") {
		requiresProd = true
	}
	if !requiresProd {
		combined := collectDiagnosticText(spec, ev)
		for _, kw := range prodMutationKeywords {
			if strings.Contains(combined, kw) {
				requiresProd = true
				break
			}
		}
	}

	rootCause := buildRootCause(spec, ev)
	confidence := scoreConfidence(ev, len(targetPaths) > 0)
	playbookMatch, hasPlaybook := EvaluatePlaybooks(spec, ev, req.Now)

	repo := spec.Repository
	if repo == "" && len(ev.RecentCommits) > 0 {
		repo = ev.RecentCommits[0].Repository
	}
	baseBranch := firstNonEmpty(spec.BaseBranch, "main")
	verifyEnv := firstNonEmpty(spec.VerificationEnv, "dev")
	envMode := firstNonEmpty(spec.EnvMode, "vm")

	var action RecommendedAction
	var plan RemediationPlan
	switch {
	case requiresProd:
		action = RecommendedAction{
			Kind:                 ActionProdClusterMutation,
			Summary:              "Escalation required: remediation needs direct production cluster intervention",
			Steps:                []string{"Review correlated Incident Brief and traces", "Verify blast radius in prod read-only view", "Execute approved operator runbook with human supervision"},
			TargetRepository:     repo,
			TargetBaseBranch:     baseBranch,
			TargetPaths:          targetPaths,
			RequiresProdMutation: true,
			VerificationEnv:      verifyEnv,
			EnvMode:              envMode,
			EstimatedRisk:        "high",
		}
	case hasPlaybook:
		if playbookMatch.SuggestedRootCause != "" {
			if rootCause != "" && !strings.Contains(strings.ToLower(playbookMatch.SuggestedRootCause), strings.ToLower(rootCause)) {
				rootCause = playbookMatch.SuggestedRootCause + "; " + rootCause
			} else {
				rootCause = playbookMatch.SuggestedRootCause
			}
		}
		if playbookMatch.ConfidenceFloor > confidence {
			confidence = playbookMatch.ConfidenceFloor
		}
		action = playbookMatch.RecommendedAction
		if action.TargetRepository == "" {
			action.TargetRepository = repo
		}
		if action.TargetBaseBranch == "" {
			action.TargetBaseBranch = baseBranch
		}
		if action.VerificationEnv == "" {
			action.VerificationEnv = verifyEnv
		}
		if action.EnvMode == "" {
			action.EnvMode = envMode
		}
		if len(action.TargetPaths) == 0 && len(targetPaths) > 0 && (action.Kind == ActionCodeFix || action.Kind == ActionManifestFix) {
			action.TargetPaths = slices.Clone(targetPaths)
		}
	case len(targetPaths) > 0:
		kind := ActionCodeFix
		if allManifestPaths(targetPaths) {
			kind = ActionManifestFix
		}
		action = RecommendedAction{
			Kind:                 kind,
			Summary:              fmt.Sprintf("Draft bounded dev/VM-verified remediation PR for %s", strings.Join(targetPaths, ", ")),
			Steps:                []string{"Reproduce fault against dev / ENV=vm", "Patch affected non-protected file(s) with regression test", "Run verification suite and open draft remediation PR without auto-merge"},
			TargetRepository:     repo,
			TargetBaseBranch:     baseBranch,
			TargetPaths:          targetPaths,
			RequiresProdMutation: false,
			VerificationEnv:      verifyEnv,
			EnvMode:              envMode,
			EstimatedRisk:        "low",
		}
	default:
		action = RecommendedAction{
			Kind:                 ActionManualInvestigation,
			Summary:              "Insufficient target-path correlation for autonomous repair; attach to acp-broker session to investigate",
			Steps:                []string{"Attach to acp-broker triage session", "Inspect correlated logs, traces, and pod/Flux events", "Identify target files or operator runbook"},
			TargetRepository:     repo,
			TargetBaseBranch:     baseBranch,
			RequiresProdMutation: false,
			VerificationEnv:      verifyEnv,
			EnvMode:              envMode,
			EstimatedRisk:        "medium",
		}
	}

	plan = RemediationPlan{
		Summary:              action.Summary,
		ActionKind:           action.Kind,
		Repository:           action.TargetRepository,
		BaseBranch:           action.TargetBaseBranch,
		TargetPaths:          slices.Clone(action.TargetPaths),
		Steps:                slices.Clone(action.Steps),
		RequiresProdMutation: action.RequiresProdMutation,
		VerificationEnv:      action.VerificationEnv,
		EnvMode:              action.EnvMode,
		Rationale:            rootCause,
	}

	blastSummary := fmt.Sprintf("Scope=%s; services=%d; namespaces=%d; pods=%d", scope, len(services), len(namespaces), len(pods))
	return TriageAnalysisResult{
		RootCause: rootCause,
		BlastRadius: BlastRadius{
			Scope:              scope,
			AffectedServices:   services,
			AffectedNamespaces: namespaces,
			AffectedPods:       pods,
			Summary:            blastSummary,
		},
		Confidence:        confidence,
		RecommendedAction: action,
		ProposedPlan:      plan,
		Playbook:          playbookMatch,
		ACPSession:        req.ACPSession,
	}, nil
}

func collectDiagnosticText(spec OpsSpec, ev CorrelationEvidence) string {
	var parts []string
	if spec.Alert != nil {
		parts = append(parts, spec.Alert.AlertName, spec.Alert.Summary, spec.Alert.Message)
	}
	if spec.CI != nil {
		parts = append(parts, spec.CI.FailureSummary)
	}
	for _, a := range ev.Alerts {
		parts = append(parts, a.Name, a.Message)
	}
	for _, l := range ev.Logs {
		parts = append(parts, l.Message)
	}
	for _, pe := range ev.PodEvents {
		parts = append(parts, pe.Reason, pe.Message)
	}
	for _, fe := range ev.FluxEvents {
		parts = append(parts, fe.Reason, fe.Message)
	}
	return strings.ToLower(strings.Join(parts, " "))
}

func buildRootCause(spec OpsSpec, ev CorrelationEvidence) string {
	var clauses []string
	if spec.Alert != nil && firstNonEmpty(spec.Alert.Summary, spec.Alert.Message) != "" {
		clauses = append(clauses, firstNonEmpty(spec.Alert.Summary, spec.Alert.Message))
	} else if spec.CI != nil && spec.CI.FailureSummary != "" {
		clauses = append(clauses, fmt.Sprintf("CI job %s failed: %s", firstNonEmpty(spec.CI.JobName, spec.CI.WorkflowName, "ci"), spec.CI.FailureSummary))
	}
	for _, pe := range ev.PodEvents {
		if pe.Reason != "" {
			clauses = append(clauses, fmt.Sprintf("pod %s/%s reported %s (%s)", pe.Namespace, pe.Pod, pe.Reason, pe.Message))
			break
		}
	}
	for _, fe := range ev.FluxEvents {
		if !fe.Ready {
			clauses = append(clauses, fmt.Sprintf("flux %s/%s not ready: %s (%s)", fe.Kind, fe.Name, fe.Reason, fe.Message))
			break
		}
	}
	for _, tr := range ev.Traces {
		if strings.EqualFold(tr.Status, "error") || tr.ErrorMessage != "" {
			clauses = append(clauses, fmt.Sprintf("trace %s (%s.%s) errored: %s", tr.TraceID, tr.Service, tr.Operation, firstNonEmpty(tr.ErrorMessage, tr.Status)))
			break
		}
	}
	for _, l := range ev.Logs {
		if strings.EqualFold(l.Level, "error") || strings.EqualFold(l.Level, "fatal") {
			clauses = append(clauses, fmt.Sprintf("error log in %s: %s", firstNonEmpty(l.Service, l.Pod, "service"), l.Message))
			break
		}
	}
	if len(ev.RecentCommits) > 0 {
		c := ev.RecentCommits[0]
		short := c.SHA
		if len(short) > 12 {
			short = short[:12]
		}
		clauses = append(clauses, fmt.Sprintf("correlated recent commit %s (%s)", short, c.Subject))
	}
	if len(clauses) == 0 {
		return "Correlated alert/event triggered ops-triage with no additional error detail."
	}
	return strings.Join(clauses, "; ")
}

func scoreConfidence(ev CorrelationEvidence, hasPaths bool) float64 {
	score := 0.35
	if len(ev.Alerts) > 0 {
		score += 0.1
	}
	if len(ev.Logs) > 0 {
		score += 0.15
	}
	if len(ev.Traces) > 0 {
		score += 0.15
	}
	if len(ev.PodEvents) > 0 || len(ev.FluxEvents) > 0 {
		score += 0.1
	}
	if len(ev.RecentCommits) > 0 {
		score += 0.1
	}
	if hasPaths {
		score += 0.05
	}
	if score > 0.99 {
		return 0.99
	}
	return score
}

func allManifestPaths(paths []string) bool {
	if len(paths) == 0 {
		return false
	}
	for _, p := range paths {
		lp := strings.ToLower(p)
		if !strings.HasSuffix(lp, ".yaml") && !strings.HasSuffix(lp, ".yml") && !strings.HasSuffix(lp, ".json") {
			return false
		}
	}
	return true
}
