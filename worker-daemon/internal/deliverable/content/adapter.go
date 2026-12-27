package content

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Config controls workspace and artifact bundle paths for the content Adapter.
type Config struct {
	// WorkspaceRoot isolates per-workstream workspaces on the worker host.
	// When empty, PrepareWorkspace creates a dedicated temporary directory.
	WorkspaceRoot string
	// BundleRoot optionally overrides where ShipDeliverable emits checksummed
	// artifact bundles (manifest.json + draft files). When empty, bundles are
	// emitted into <workspace.RootDir>/bundle.
	BundleRoot string
}

// Adapter implements deliverable.Adapter for Kind == "content".
//
// Every content workstream runs research -> draft -> editorial review in
// ExecuteSession, pauses behind a mandatory exact-SHA human HITL approval gate
// in VerifyGate, and fail-closed re-verifies draft integrity and exact-SHA
// human approval inside ShipDeliverable before emitting a checksummed artifact
// bundle and invoking Publisher.
type Adapter struct {
	Config     Config
	Researcher Researcher
	Drafter    Drafter
	Reviewer   Reviewer
	Approvals  ApprovalStore
	Notifier   ApprovalNotifier
	Publisher  Publisher
	Telemetry  cp.SpanRecorder
	Log        *slog.Logger
	Now        func() time.Time
}

// Kind implements deliverable.Adapter.
func (*Adapter) Kind() string { return Kind }

var _ deliverable.Adapter = (*Adapter)(nil)

// PrepareWorkspace validates the content specification and prepares an isolated
// workspace directory for the research, draft, and review stages.
func (a *Adapter) PrepareWorkspace(_ context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	if err := ws.Validate(); err != nil {
		return deliverable.Workspace{}, err
	}
	spec, err := ParseSpec(ws)
	if err != nil {
		return deliverable.Workspace{}, err
	}

	rootDir, err := a.prepareDir(ws)
	if err != nil {
		return deliverable.Workspace{}, err
	}

	return deliverable.Workspace{
		RootDir: rootDir,
		Metadata: map[string]string{
			"content_id":  spec.ContentID,
			"title":       spec.Title,
			"format":      spec.Format,
			"channel":     spec.Channel,
			"target_path": spec.TargetPath,
		},
	}, nil
}

// ExecuteSession runs the three content production stages in strict order:
// research -> draft -> editorial review, writes the final draft files into the
// workspace, and records the canonical draft_sha256 and per-file checksums.
func (a *Adapter) ExecuteSession(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (res deliverable.SessionResult, retErr error) {
	started := time.Now().UTC()
	defer func() {
		if a.Telemetry != nil {
			sp := cp.OTLPSpan{
				ServiceName:  "worker-daemon",
				ScopeName:    "worker-daemon/deliverable/content",
				Name:         "content.execute_session",
				TenantID:     ws.TenantID,
				WorkstreamID: ws.WorkstreamID,
				JobID:        ws.RunID,
				Attempt:      max(1, ws.Attempt),
				DeployEnv:    ws.DeployEnv,
				StartTime:    started,
				EndTime:      time.Now().UTC(),
				Status:       "ok",
				Attributes: []cp.OTLPAttribute{
					cp.StrAttr(cp.AttrDeliverableStep, deliverable.StepExecuteSession),
				},
			}
			if retErr != nil {
				sp.Status = "error"
				sp.ErrorMessage = retErr.Error()
			}
			a.Telemetry.RecordSpan(ctx, sp)
		}
	}()
	spec, err := ParseSpec(ws)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	wsDir, err := ensureContainedDir(a.Config.WorkspaceRoot, space.RootDir)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	if a.Researcher == nil {
		return deliverable.SessionResult{}, errors.New("content: researcher is not configured")
	}
	if a.Drafter == nil {
		return deliverable.SessionResult{}, errors.New("content: drafter is not configured")
	}
	if a.Reviewer == nil {
		return deliverable.SessionResult{}, errors.New("content: reviewer is not configured")
	}

	// Stage 1: Research.
	research, err := a.Researcher.Research(ctx, ws, spec, space)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: research stage: %w", err)
	}
	if isQuotaStop(research.StopReason) {
		return deliverable.SessionResult{StopReason: research.StopReason},
			fmt.Errorf("%w: research stage stopped: %s", deliverable.ErrQuotaStopped, research.StopReason)
	}

	// Stage 2: Draft.
	draft, err := a.Drafter.Draft(ctx, ws, spec, space, research)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: draft stage: %w", err)
	}
	if isQuotaStop(draft.StopReason) {
		return deliverable.SessionResult{
				SessionID:  draft.SessionID,
				Transcript: draft.Transcript,
				StopReason: draft.StopReason,
			},
			fmt.Errorf("%w: draft stage stopped: %s", deliverable.ErrQuotaStopped, draft.StopReason)
	}
	if _, _, err := ComputeManifestEntries(draft.Files); err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: draft stage output invalid: %w", err)
	}

	// Stage 3: Editorial review.
	review, err := a.Reviewer.Review(ctx, ws, spec, space, research, draft)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: review stage: %w", err)
	}
	if isQuotaStop(review.StopReason) {
		return deliverable.SessionResult{
				SessionID:  draft.SessionID,
				Transcript: draft.Transcript,
				StopReason: review.StopReason,
			},
			fmt.Errorf("%w: review stage stopped: %s", deliverable.ErrQuotaStopped, review.StopReason)
	}

	finalFiles := draft.Files
	if len(review.RevisedFiles) > 0 {
		finalFiles = review.RevisedFiles
	}
	entries, sortedFiles, err := ComputeManifestEntries(finalFiles)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: final draft invalid: %w", err)
	}
	draftSHA := computeDigestFromEntries(entries)

	if err := writeDraftFiles(wsDir, sortedFiles); err != nil {
		return deliverable.SessionResult{}, err
	}
	if err := writeStageArtifact(wsDir, "research.json", research); err != nil {
		return deliverable.SessionResult{}, err
	}
	if err := writeStageArtifact(wsDir, "review.json", review); err != nil {
		return deliverable.SessionResult{}, err
	}

	entriesJSON, err := json.Marshal(entries)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: marshal draft_files_json: %w", err)
	}
	reviewRec := ReviewSummaryRecord{
		Passed:     review.Approved,
		ReviewerID: review.ReviewerID,
		Summary:    review.Summary,
		Score:      review.Score,
	}
	reviewRecJSON, err := json.Marshal(reviewRec)
	if err != nil {
		return deliverable.SessionResult{}, fmt.Errorf("content: marshal review_summary_json: %w", err)
	}

	sessionID := firstNonEmpty(draft.SessionID, fmt.Sprintf("content-%s-%s", safeName(ws.WorkstreamID), safeName(ws.RunID)))
	draftTitle := firstNonEmpty(draft.Title, spec.Title)
	summary := firstNonEmpty(draft.Summary, review.Summary, research.Summary, draftTitle)

	return deliverable.SessionResult{
		SessionID:   sessionID,
		Transcript:  draft.Transcript,
		SnapshotRef: draft.SnapshotRef,
		Summary:     summary,
		Metadata: map[string]string{
			"content_id":             spec.ContentID,
			"draft_title":            draftTitle,
			"format":                 spec.Format,
			"channel":                spec.Channel,
			"draft_sha256":           draftSHA,
			"draft_files_json":       string(entriesJSON),
			"stages":                 strings.Join([]string{StageResearch, StageDraft, StageReview}, ","),
			"review_passed":          strconv.FormatBool(review.Approved),
			"review_summary":         review.Summary,
			"review_reviewer_id":     review.ReviewerID,
			"review_score":           strconv.FormatFloat(review.Score, 'f', 4, 64),
			"review_summary_json":    string(reviewRecJSON),
			"research_sources_count": strconv.Itoa(len(research.Sources)),
		},
	}, nil
}

// VerifyGate enforces editorial review pass, on-disk draft integrity, and the
// mandatory Hatchet HITL human approval gate matching the draft's exact
// draft_sha256. Whenever explicit human approval matching draft_sha256 is
// absent, VerifyGate returns GateResult{Passed: false, NeedsHuman: true} so
// deliverable.Run pauses with deliverable.ErrHumanWait and never calls
// ShipDeliverable.
func (a *Adapter) VerifyGate(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	spec, err := ParseSpec(ws)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	wsDir, err := ensureContainedDir(a.Config.WorkspaceRoot, space.RootDir)
	if err != nil {
		return deliverable.GateResult{}, err
	}

	sessionSHA := strings.TrimSpace(session.Metadata["draft_sha256"])
	evidence := map[string]string{
		"content_id":   spec.ContentID,
		"channel":      spec.Channel,
		"draft_sha256": sessionSHA,
	}

	if session.Metadata["review_passed"] != "true" {
		reason := firstNonEmpty(session.Metadata["review_summary"], "editorial review did not approve the draft")
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GateEditorialReview,
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	var decodeFailed bool
	var integrityReason string
	expectedEntries, decodeErr := decodeDraftEntries(session)
	if decodeErr != nil {
		decodeFailed = true
		integrityReason = decodeErr.Error()
	}
	if decodeFailed {
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GatePublishIntegrity,
			VerdictReason: integrityReason,
			Evidence:      evidence,
		}, nil
	}

	_, liveEntries, liveSHA, err := readAndVerifyDraftFiles(wsDir, expectedEntries, sessionSHA)
	if err != nil {
		if liveSHA != "" {
			evidence["live_draft_sha256"] = liveSHA
		}
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GatePublishIntegrity,
			VerdictReason: err.Error(),
			Evidence:      evidence,
		}, nil
	}
	evidence["draft_sha256"] = liveSHA
	evidence["file_count"] = strconv.Itoa(len(liveEntries))

	checkRes, err := checkExactSHAApproval(ctx, a.Approvals, ws.WorkstreamID, liveSHA)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	if checkRes.approval.DraftSHA256 != "" {
		evidence["approved_draft_sha256"] = checkRes.approval.DraftSHA256
	}
	if checkRes.approval.ApprovalID != "" {
		evidence["approval_id"] = checkRes.approval.ApprovalID
	}
	if checkRes.approval.ApprovedBy != "" {
		evidence["approved_by"] = checkRes.approval.ApprovedBy
	}

	switch checkRes.outcome {
	case approvalOutcomeMatched:
		return deliverable.GateResult{
			Passed:        true,
			NeedsHuman:    false,
			GateName:      GateHumanApproval,
			VerdictReason: checkRes.reason,
			Evidence:      evidence,
		}, nil

	case approvalOutcomeRejected:
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GateHumanApproval,
			VerdictReason: checkRes.reason,
			Evidence:      evidence,
		}, nil

	default:
		// Mandatory HITL pause: absence of exact-SHA human approval always
		// returns NeedsHuman: true so Hatchet parks durably on ErrHumanWait.
		if a.Notifier != nil {
			receipt, nerr := a.Notifier.RequestApproval(ctx, ApprovalRequest{
				WorkstreamID:  ws.WorkstreamID,
				RunID:         ws.RunID,
				DeployEnv:     ws.DeployEnv,
				ContentID:     spec.ContentID,
				Title:         firstNonEmpty(session.Metadata["draft_title"], spec.Title),
				Channel:       spec.Channel,
				Format:        spec.Format,
				DraftSHA256:   liveSHA,
				Files:         liveEntries,
				ReviewSummary: session.Metadata["review_summary"],
				Reason:        checkRes.reason,
				RequestedAt:   a.now(),
			})
			if nerr != nil {
				return deliverable.GateResult{}, fmt.Errorf("content: request human approval notification: %w", nerr)
			}
			if receipt.RequestID != "" {
				evidence["approval_request_id"] = receipt.RequestID
			}
		}
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      GateHumanApproval,
			VerdictReason: checkRes.reason,
			Evidence:      evidence,
		}, nil
	}
}

// ShipDeliverable fail-closed re-verifies gate status, editorial review pass,
// live on-disk draft SHA-256 integrity, and exact-SHA human approval BEFORE
// emitting a checksummed artifact bundle (manifest.json + draft files) and
// invoking Publisher.
func (a *Adapter) ShipDeliverable(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	if gate.NeedsHuman {
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, gate.VerdictReason)
	}
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship unverified gate %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec, err := ParseSpec(ws)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	wsDir, err := ensureContainedDir(a.Config.WorkspaceRoot, space.RootDir)
	if err != nil {
		return deliverable.ShipResult{}, err
	}

	if session.Metadata["review_passed"] != "true" {
		return deliverable.ShipResult{}, fmt.Errorf("%w: editorial review did not pass", deliverable.ErrGateFailed)
	}

	sessionSHA := strings.TrimSpace(session.Metadata["draft_sha256"])
	gateSHA := strings.TrimSpace(gate.Evidence["draft_sha256"])
	if sessionSHA == "" || gateSHA == "" || !shaEqual(sessionSHA, gateSHA) {
		return deliverable.ShipResult{}, fmt.Errorf("%w: session draft_sha256 %q does not match gate draft_sha256 %q",
			ErrDraftTampered, sessionSHA, gateSHA)
	}
	if gateApprovedSHA := strings.TrimSpace(gate.Evidence["approved_draft_sha256"]); gateApprovedSHA != "" && !shaEqual(gateApprovedSHA, sessionSHA) {
		return deliverable.ShipResult{}, fmt.Errorf("%w: gate approved_draft_sha256 %q does not match draft_sha256 %q",
			ErrDraftTampered, gateApprovedSHA, sessionSHA)
	}

	expectedEntries, err := decodeDraftEntries(session)
	if err != nil {
		return deliverable.ShipResult{}, fmt.Errorf("%w: %w", ErrDraftTampered, err)
	}

	// Re-read and re-hash the actual draft files from disk fail-closed.
	verifiedFiles, verifiedEntries, liveSHA, err := readAndVerifyDraftFiles(wsDir, expectedEntries, sessionSHA)
	if err != nil {
		return deliverable.ShipResult{}, err
	}

	// Re-verify explicit exact-SHA human approval fail-closed before any
	// bundle emission or external publish dispatch.
	checkRes, err := checkExactSHAApproval(ctx, a.Approvals, ws.WorkstreamID, liveSHA)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	if err := validateApprovalForPublish(checkRes); err != nil {
		return deliverable.ShipResult{}, err
	}

	if a.Publisher == nil {
		return deliverable.ShipResult{}, errors.New("content: publisher is not configured")
	}

	bundleDir, err := a.resolveBundleDir(ws, wsDir)
	if err != nil {
		return deliverable.ShipResult{}, err
	}

	reviewRec := decodeReviewSummary(session)
	manifest := BundleManifest{
		SchemaVersion: BundleSchemaVersion,
		WorkstreamID:  ws.WorkstreamID,
		RunID:         ws.RunID,
		DeployEnv:     ws.DeployEnv,
		ContentID:     spec.ContentID,
		Title:         firstNonEmpty(session.Metadata["draft_title"], spec.Title),
		Format:        spec.Format,
		Channel:       spec.Channel,
		DraftSHA256:   liveSHA,
		Files:         verifiedEntries,
		Approval: ApprovalRecord{
			ApprovalID:  checkRes.approval.ApprovalID,
			ApprovedBy:  checkRes.approval.ApprovedBy,
			ApprovedAt:  checkRes.approval.ApprovedAt,
			DraftSHA256: checkRes.approval.DraftSHA256,
			Comment:     checkRes.approval.Comment,
		},
		Review:    reviewRec,
		CreatedAt: a.now(),
	}

	manifestPath, manifestSHA, err := emitArtifactBundle(bundleDir, manifest, verifiedFiles)
	if err != nil {
		return deliverable.ShipResult{}, err
	}

	pubReq := PublishRequest{
		WorkstreamID:   ws.WorkstreamID,
		RunID:          ws.RunID,
		DeployEnv:      ws.DeployEnv,
		ContentID:      spec.ContentID,
		Title:          manifest.Title,
		Channel:        spec.Channel,
		Format:         spec.Format,
		DraftSHA256:    liveSHA,
		BundleDir:      bundleDir,
		ManifestPath:   manifestPath,
		ManifestSHA256: manifestSHA,
		Manifest:       manifest,
		Files:          verifiedFiles,
		Approval:       checkRes.approval,
		Metadata: map[string]string{
			"workstream_id":   ws.WorkstreamID,
			"content_id":      spec.ContentID,
			"draft_sha256":    liveSHA,
			"manifest_sha256": manifestSHA,
			"approved_by":     checkRes.approval.ApprovedBy,
		},
	}
	pubRes, err := a.Publisher.Publish(ctx, pubReq)
	if err != nil {
		return deliverable.ShipResult{}, fmt.Errorf("content: publish deliverable: %w", err)
	}

	meta := map[string]string{
		"content_id":      spec.ContentID,
		"channel":         spec.Channel,
		"draft_sha256":    liveSHA,
		"bundle_dir":      bundleDir,
		"manifest_path":   manifestPath,
		"manifest_sha256": manifestSHA,
		"approved_by":     checkRes.approval.ApprovedBy,
		"approval_id":     checkRes.approval.ApprovalID,
		"external_id":     pubRes.ExternalID,
		"file_count":      strconv.Itoa(len(verifiedEntries)),
	}
	for k, v := range pubRes.Metadata {
		if _, reserved := meta[k]; !reserved {
			meta[k] = v
		}
	}

	if a.Log != nil {
		a.Log.Info("published content deliverable",
			slog.String("workstream_id", ws.WorkstreamID),
			slog.String("content_id", spec.ContentID),
			slog.String("draft_sha256", liveSHA),
			slog.String("approved_by", checkRes.approval.ApprovedBy),
			slog.String("artifact_url", pubRes.ArtifactURL),
		)
	}

	return deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: pubRes.ArtifactURL,
		CommitSHA:   pubRes.CommitSHA,
		Metadata:    maps.Clone(meta),
	}, nil
}

func (a *Adapter) prepareDir(ws deliverable.WorkstreamContext) (string, error) {
	if strings.TrimSpace(a.Config.WorkspaceRoot) == "" {
		dir, err := os.MkdirTemp("", "content-"+safeName(ws.WorkstreamID)+"-*")
		if err != nil {
			return "", fmt.Errorf("content: create temp workspace dir: %w", err)
		}
		return dir, nil
	}
	absRoot, err := filepath.Abs(a.Config.WorkspaceRoot)
	if err != nil {
		return "", fmt.Errorf("content: resolve workspace root: %w", err)
	}
	dir := filepath.Join(absRoot, safeName(ws.WorkstreamID), safeName(ws.RunID))
	dir, err = ensureContainedDir(absRoot, dir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("content: create workspace dir: %w", err)
	}
	return dir, nil
}

func (a *Adapter) resolveBundleDir(ws deliverable.WorkstreamContext, wsDir string) (string, error) {
	if strings.TrimSpace(a.Config.BundleRoot) == "" {
		return filepath.Join(wsDir, bundleSubdirName), nil
	}
	absBundleRoot, err := filepath.Abs(a.Config.BundleRoot)
	if err != nil {
		return "", fmt.Errorf("content: resolve bundle root: %w", err)
	}
	dir := filepath.Join(absBundleRoot, safeName(ws.WorkstreamID), safeName(ws.RunID))
	return ensureContainedDir(absBundleRoot, dir)
}

func (a *Adapter) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

func isQuotaStop(reason string) bool {
	return reason == "quota_exceeded" || reason == "runaway_loop"
}

func decodeDraftEntries(session deliverable.SessionResult) ([]ManifestFileEntry, error) {
	raw := strings.TrimSpace(session.Metadata["draft_files_json"])
	if raw == "" {
		return nil, errors.New("content: session metadata is missing draft_files_json")
	}
	var entries []ManifestFileEntry
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return nil, fmt.Errorf("content: decode draft_files_json: %w", err)
	}
	if len(entries) == 0 {
		return nil, errors.New("content: session draft_files_json lists zero files")
	}
	return entries, nil
}

func decodeReviewSummary(session deliverable.SessionResult) ReviewSummaryRecord {
	if raw := strings.TrimSpace(session.Metadata["review_summary_json"]); raw != "" {
		var rec ReviewSummaryRecord
		if err := json.Unmarshal([]byte(raw), &rec); err == nil {
			return rec
		}
	}
	score, _ := strconv.ParseFloat(session.Metadata["review_score"], 64)
	return ReviewSummaryRecord{
		Passed:     session.Metadata["review_passed"] == "true",
		ReviewerID: session.Metadata["review_reviewer_id"],
		Summary:    session.Metadata["review_summary"],
		Score:      score,
	}
}
