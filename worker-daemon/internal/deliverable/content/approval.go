package content

import (
	"context"
	"crypto/subtle"
	"fmt"
	"strings"
	"sync"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

type approvalKey struct {
	workstreamID string
	draftSHA256  string
}

// MemoryApprovalStore is a thread-safe in-memory ApprovalStore suitable for
// local development, tests, and single-process verification.
type MemoryApprovalStore struct {
	mu      sync.RWMutex
	byExact map[approvalKey]HumanApproval
	latest  map[string]HumanApproval
}

// NewMemoryApprovalStore returns an initialized thread-safe MemoryApprovalStore.
func NewMemoryApprovalStore() *MemoryApprovalStore {
	return &MemoryApprovalStore{
		byExact: make(map[approvalKey]HumanApproval),
		latest:  make(map[string]HumanApproval),
	}
}

// Record stores an explicit human approval or rejection decision for a
// workstream and exact draft_sha256.
func (s *MemoryApprovalStore) Record(approval HumanApproval) error {
	approval.WorkstreamID = strings.TrimSpace(approval.WorkstreamID)
	approval.DraftSHA256 = strings.TrimSpace(approval.DraftSHA256)
	approval.ApprovedBy = strings.TrimSpace(approval.ApprovedBy)
	if approval.WorkstreamID == "" {
		return fmt.Errorf("%w: workstream_id is required", ErrApprovalInvalid)
	}
	if approval.DraftSHA256 == "" {
		return fmt.Errorf("%w: draft_sha256 is required", ErrApprovalInvalid)
	}
	if approval.Status == "" {
		approval.Status = ApprovalApproved
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byExact == nil {
		s.byExact = make(map[approvalKey]HumanApproval)
	}
	if s.latest == nil {
		s.latest = make(map[string]HumanApproval)
	}
	s.byExact[approvalKey{
		workstreamID: approval.WorkstreamID,
		draftSHA256:  approval.DraftSHA256,
	}] = approval
	s.latest[approval.WorkstreamID] = approval
	return nil
}

// GetApproval looks up the human approval for workstreamID and draftSHA256.
// If an exact (workstreamID, draftSHA256) record exists it is returned;
// otherwise, if a latest decision for workstreamID exists (covering a different
// draft SHA-256), it is returned so callers can detect stale/mismatched SHAs
// fail-closed.
func (s *MemoryApprovalStore) GetApproval(_ context.Context, workstreamID, draftSHA256 string) (HumanApproval, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if dec, ok := s.byExact[approvalKey{workstreamID: workstreamID, draftSHA256: draftSHA256}]; ok {
		return dec, true, nil
	}
	if dec, ok := s.latest[workstreamID]; ok {
		return dec, true, nil
	}
	return HumanApproval{}, false, nil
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
