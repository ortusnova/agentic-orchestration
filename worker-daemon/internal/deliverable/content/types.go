// Package content implements the content Deliverable Adapter over Hatchet steps
// (openspec multi-domain-deliverables-and-intake, design D1).
//
// It executes a three-stage content production pipeline (research -> draft ->
// editorial review), enforces a mandatory exact-SHA Hatchet HITL human approval
// gate in VerifyGate, and fail-closed re-verifies both draft integrity and
// exact-SHA human approval inside ShipDeliverable before emitting a checksummed
// artifact bundle (manifest.json + draft files) and invoking a Publisher.
package content

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Deliverable kind, Hatchet workflow identifier, and event names.
const (
	Kind                  = "content"
	WorkflowName          = "content"
	EventContentRequested = "content.requested"
	EventApprovalDecided  = "content.approval.decided"
	BundleSchemaVersion   = "content.bundle.v1"
)

// Session execution stage names in strict pipeline order.
const (
	StageResearch = "research"
	StageDraft    = "draft"
	StageReview   = "review"
)

// Verification gate identifiers emitted in deliverable.GateResult.
const (
	GateEditorialReview  = "content-editorial-review"
	GatePublishIntegrity = "content-publish-integrity"
	GateHumanApproval    = "content-hitl-approval"
)

// ApprovalStatus represents the explicit human decision on a draft SHA-256.
type ApprovalStatus string

const (
	ApprovalPending  ApprovalStatus = "pending"
	ApprovalApproved ApprovalStatus = "approved"
	ApprovalRejected ApprovalStatus = "rejected"
)

// Domain sentinel errors returned by the content adapter on fail-closed checks.
var (
	// ErrDraftTampered indicates the draft's live SHA-256 differs from the
	// session-recorded or human-approved SHA-256, or draft files were altered.
	// It wraps deliverable.ErrNotAuthorized so Hatchet treats it as fail-closed
	// and non-retryable.
	ErrDraftTampered = fmt.Errorf("%w: content draft tampered or SHA-256 mismatch", deliverable.ErrNotAuthorized)
	// ErrApprovalInvalid indicates a human approval record is malformed,
	// mismatched to the workstream, or missing an approver identity.
	ErrApprovalInvalid = fmt.Errorf("%w: content human approval decision invalid", deliverable.ErrNotAuthorized)
	// ErrBundleCorrupt indicates an emitted artifact bundle fails manifest or
	// checksum verification.
	ErrBundleCorrupt = errors.New("content: artifact bundle integrity check failed")
)

// ContentSpec is the JSON input payload carried in WorkstreamContext.Input for
// a content deliverable.
type ContentSpec struct {
	ContentID  string   `json:"content_id,omitempty"`
	Title      string   `json:"title"`
	Topic      string   `json:"topic,omitempty"`
	Brief      string   `json:"brief,omitempty"`
	Audience   string   `json:"audience,omitempty"`
	Format     string   `json:"format,omitempty"`
	Channel    string   `json:"channel,omitempty"`
	TargetPath string   `json:"target_path,omitempty"`
	Sources    []string `json:"sources,omitempty"`
	StyleGuide string   `json:"style_guide,omitempty"`
	Tags       []string `json:"tags,omitempty"`
}

// SourceRef is a research reference gathered during the research stage.
type SourceRef struct {
	Title       string    `json:"title"`
	URL         string    `json:"url,omitempty"`
	Notes       string    `json:"notes,omitempty"`
	RetrievedAt time.Time `json:"retrieved_at,omitempty"`
}

// ResearchOutput captures the result of the research stage.
type ResearchOutput struct {
	Summary     string            `json:"summary"`
	Sources     []SourceRef       `json:"sources,omitempty"`
	KeyFindings []string          `json:"key_findings,omitempty"`
	Outline     []string          `json:"outline,omitempty"`
	StopReason  string            `json:"stop_reason,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// DraftFile is a single file belonging to a content deliverable draft.
type DraftFile struct {
	Path        string `json:"path"`
	ContentType string `json:"content_type,omitempty"`
	Content     []byte `json:"content"`
}

// DraftOutput captures the result of the draft stage.
type DraftOutput struct {
	SessionID   string            `json:"session_id,omitempty"`
	Title       string            `json:"title,omitempty"`
	Summary     string            `json:"summary,omitempty"`
	Files       []DraftFile       `json:"files"`
	Transcript  string            `json:"transcript_ref,omitempty"`
	SnapshotRef string            `json:"snapshot_ref,omitempty"`
	StopReason  string            `json:"stop_reason,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// ReviewComment is a single editorial finding recorded during review.
type ReviewComment struct {
	File       string `json:"file,omitempty"`
	Severity   string `json:"severity,omitempty"`
	Message    string `json:"message"`
	Suggestion string `json:"suggestion,omitempty"`
}

// ReviewOutput captures the result of the editorial review stage.
// Editorial review passing checks content quality only; it never substitutes
// for mandatory human HITL approval before publishing.
type ReviewOutput struct {
	Approved     bool              `json:"approved"`
	ReviewerID   string            `json:"reviewer_id,omitempty"`
	Score        float64           `json:"score,omitempty"`
	Summary      string            `json:"summary,omitempty"`
	Comments     []ReviewComment   `json:"comments,omitempty"`
	RevisedFiles []DraftFile       `json:"revised_files,omitempty"`
	StopReason   string            `json:"stop_reason,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// HumanApproval is an explicit human HITL decision scoped to a workstream and
// the exact SHA-256 digest of the draft being approved for publish/export.
type HumanApproval struct {
	ApprovalID   string         `json:"approval_id,omitempty"`
	WorkstreamID string         `json:"workstream_id"`
	DraftSHA256  string         `json:"draft_sha256"`
	Status       ApprovalStatus `json:"status"`
	ApprovedBy   string         `json:"approved_by"`
	ApprovedAt   time.Time      `json:"approved_at,omitempty"`
	Comment      string         `json:"comment,omitempty"`
}

// ApprovalRequest is delivered to an optional ApprovalNotifier when VerifyGate
// pauses on NeedsHuman so an operator can inspect the draft and approve its
// exact draft_sha256.
type ApprovalRequest struct {
	WorkstreamID  string              `json:"workstream_id"`
	RunID         string              `json:"run_id"`
	DeployEnv     string              `json:"deploy_env"`
	ContentID     string              `json:"content_id"`
	Title         string              `json:"title"`
	Channel       string              `json:"channel,omitempty"`
	Format        string              `json:"format"`
	DraftSHA256   string              `json:"draft_sha256"`
	Files         []ManifestFileEntry `json:"files"`
	ReviewSummary string              `json:"review_summary,omitempty"`
	Reason        string              `json:"reason"`
	RequestedAt   time.Time           `json:"requested_at"`
}

// ApprovalReceipt is returned by ApprovalNotifier after recording a HITL request.
type ApprovalReceipt struct {
	RequestID string `json:"request_id"`
}

// ManifestFileEntry records the path, size, content type, and SHA-256 digest of
// a single draft file inside manifest.json.
type ManifestFileEntry struct {
	Path        string `json:"path"`
	SHA256      string `json:"sha256"`
	SizeBytes   int64  `json:"size_bytes"`
	ContentType string `json:"content_type,omitempty"`
}

// ApprovalRecord embeds the verified human approval provenance inside manifest.json.
type ApprovalRecord struct {
	ApprovalID  string    `json:"approval_id,omitempty"`
	ApprovedBy  string    `json:"approved_by"`
	ApprovedAt  time.Time `json:"approved_at,omitempty"`
	DraftSHA256 string    `json:"draft_sha256"`
	Comment     string    `json:"comment,omitempty"`
}

// ReviewSummaryRecord embeds the editorial review summary inside manifest.json.
type ReviewSummaryRecord struct {
	Passed     bool    `json:"passed"`
	ReviewerID string  `json:"reviewer_id,omitempty"`
	Summary    string  `json:"summary,omitempty"`
	Score      float64 `json:"score,omitempty"`
}

// BundleManifest is serialized to manifest.json inside every emitted checksummed
// content artifact bundle.
type BundleManifest struct {
	SchemaVersion string              `json:"schema_version"`
	WorkstreamID  string              `json:"workstream_id"`
	RunID         string              `json:"run_id"`
	DeployEnv     string              `json:"deploy_env"`
	ContentID     string              `json:"content_id"`
	Title         string              `json:"title"`
	Format        string              `json:"format"`
	Channel       string              `json:"channel,omitempty"`
	DraftSHA256   string              `json:"draft_sha256"`
	Files         []ManifestFileEntry `json:"files"`
	Approval      ApprovalRecord      `json:"approval"`
	Review        ReviewSummaryRecord `json:"review"`
	CreatedAt     time.Time           `json:"created_at"`
}

// PublishRequest is passed to Publisher.Publish only after ShipDeliverable has
// re-verified draft integrity and exact-SHA human approval and emitted the
// checksummed artifact bundle.
type PublishRequest struct {
	WorkstreamID   string            `json:"workstream_id"`
	RunID          string            `json:"run_id"`
	DeployEnv      string            `json:"deploy_env"`
	ContentID      string            `json:"content_id"`
	Title          string            `json:"title"`
	Channel        string            `json:"channel,omitempty"`
	Format         string            `json:"format"`
	DraftSHA256    string            `json:"draft_sha256"`
	BundleDir      string            `json:"bundle_dir"`
	ManifestPath   string            `json:"manifest_path"`
	ManifestSHA256 string            `json:"manifest_sha256"`
	Manifest       BundleManifest    `json:"manifest"`
	Files          []DraftFile       `json:"files"`
	Approval       HumanApproval     `json:"approval"`
	Metadata       map[string]string `json:"metadata,omitempty"`
}

// PublishResult describes the external publication or export outcome returned
// by Publisher.Publish.
type PublishResult struct {
	ArtifactURL string            `json:"artifact_url"`
	ExternalID  string            `json:"external_id,omitempty"`
	CommitSHA   string            `json:"commit_sha,omitempty"`
	PublishedAt time.Time         `json:"published_at,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Researcher executes stage 1 of ExecuteSession: gathering sources, findings,
// and an outline for the content brief.
type Researcher interface {
	Research(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace) (ResearchOutput, error)
}

// Drafter executes stage 2 of ExecuteSession: producing the initial draft files
// from the content brief and research output.
type Drafter interface {
	Draft(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput) (DraftOutput, error)
}

// Reviewer executes stage 3 of ExecuteSession: performing editorial review (and
// optional revisions) on the draft before the mandatory human approval gate.
type Reviewer interface {
	Review(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput, draft DraftOutput) (ReviewOutput, error)
}

// ApprovalStore provides authoritative lookup of explicit human HITL approvals
// keyed by workstream and exact draft SHA-256.
type ApprovalStore interface {
	GetApproval(ctx context.Context, workstreamID, draftSHA256 string) (HumanApproval, bool, error)
}

// ApprovalNotifier optionally notifies an operator inbox or Hatchet HITL
// surface when VerifyGate pauses awaiting exact-SHA human approval.
type ApprovalNotifier interface {
	RequestApproval(ctx context.Context, req ApprovalRequest) (ApprovalReceipt, error)
}

// Publisher dispatches a verified, human-approved content artifact bundle to an
// external destination (CMS, docs repository, export store, newsletter, etc.).
type Publisher interface {
	Publish(ctx context.Context, req PublishRequest) (PublishResult, error)
}

// ParseSpec decodes and validates a ContentSpec from WorkstreamContext.Input.
func ParseSpec(ws deliverable.WorkstreamContext) (ContentSpec, error) {
	if len(ws.Input) == 0 {
		return ContentSpec{}, errors.New("content: input payload is required")
	}
	var spec ContentSpec
	if err := json.Unmarshal(ws.Input, &spec); err != nil {
		return ContentSpec{}, fmt.Errorf("content: decode input payload: %w", err)
	}
	spec.Title = strings.TrimSpace(spec.Title)
	if spec.Title == "" {
		return ContentSpec{}, errors.New("content: title is required")
	}
	spec.ContentID = strings.TrimSpace(spec.ContentID)
	if spec.ContentID == "" {
		spec.ContentID = ws.WorkstreamID
	}
	if strings.ContainsAny(spec.ContentID, `/\`) || spec.ContentID == "." || spec.ContentID == ".." {
		return ContentSpec{}, fmt.Errorf("content: invalid content_id %q", spec.ContentID)
	}
	spec.Format = strings.TrimSpace(spec.Format)
	if spec.Format == "" {
		spec.Format = "markdown"
	}
	spec.Channel = strings.TrimSpace(spec.Channel)
	spec.TargetPath = strings.TrimSpace(spec.TargetPath)
	if spec.TargetPath == "" {
		spec.TargetPath = "draft.md"
	}
	cleanTarget, err := validateDraftPath(spec.TargetPath)
	if err != nil {
		return ContentSpec{}, fmt.Errorf("content: invalid target_path: %w", err)
	}
	spec.TargetPath = cleanTarget
	return spec, nil
}

// validateDraftPath validates and normalizes a relative draft file path,
// rejecting absolute paths, traversal segments, backslashes, control
// characters, and the reserved manifest.json filename.
func validateDraftPath(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("path is empty")
	}
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("path %q must use forward slashes", raw)
	}
	for i := range len(raw) {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return "", fmt.Errorf("path %q contains control character", raw)
		}
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("path %q must be relative", raw)
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("path %q contains invalid segment %q", raw, seg)
		}
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("path %q escapes draft root", raw)
	}
	if strings.EqualFold(cleaned, "manifest.json") {
		return "", errors.New("path \"manifest.json\" is reserved for bundle manifest")
	}
	return cleaned, nil
}

func safeName(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.', c == '_':
		default:
			b[i] = '_'
		}
	}
	out := strings.Trim(string(b), ".")
	if out == "" || out == "." || out == ".." {
		return "content"
	}
	return out
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
