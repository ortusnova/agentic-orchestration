package service

import (
	"context"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// StoryService is the transport-agnostic, DI-injectable core domain service
// governing tenant-scoped Stories, StoryDependencies, and RBAC/MFA approval
// decisions with immutable approval_audit writes.
type StoryService struct {
	store store.TenantTxRunner
}

// NewStoryService constructs a StoryService backed by st.
func NewStoryService(st store.TenantTxRunner) *StoryService {
	return &StoryService{store: st}
}

func (s *StoryService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "story store not configured")
	}
	return nil
}

// CreateStoryInput describes a native story creation request.
type CreateStoryInput struct {
	ID                 string
	PlanKey            string
	EpicID             string
	Project            string
	ChangeName         string
	StoryKey           string
	Title              string
	Body               string
	DeliverableKind    string
	Repository         string
	ReviewMode         string
	Depth              int
	HasSpec            bool
	Covers             []string
	AcceptanceCriteria []string
	Supersedes         string
	Dependencies       []string
	Metadata           map[string]any
}

// StoryWithDependencies pairs a persisted Story with its normalized dependencies.
type StoryWithDependencies struct {
	Story        domain.Story
	Dependencies []domain.StoryDependency
}

// StoryDetail aggregates a Story with its dependencies and approval audit trail.
type StoryDetail struct {
	Story        domain.Story
	Dependencies []domain.StoryDependency
	Audit        []domain.ApprovalRecord
}

// StoryDecisionInput describes an RBAC/MFA approval decision on a Story.
type StoryDecisionInput struct {
	StoryID               string
	Decision              domain.ApprovalDecision
	Reason                string
	StoryDigest           string
	RequireMFA            bool
	RequireReasonOnReject bool
}

// StoryDecisionResult returns the updated Story and the immutable audit record.
type StoryDecisionResult struct {
	Story domain.Story
	Audit domain.ApprovalRecord
}

// ListStories returns tenant-scoped Stories matching filter.
func (s *StoryService) ListStories(ctx context.Context, tid domain.TenantID, filter store.StoryFilter) ([]domain.Story, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var stories []domain.Story
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		stories, err = repos.Work.ListStories(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return stories, nil
}

// CreateStory creates a native draft Story and persists any initial dependencies
// atomically within one tenant transaction.
func (s *StoryService) CreateStory(ctx context.Context, tid domain.TenantID, principal domain.Principal, in CreateStoryInput) (StoryWithDependencies, error) {
	if err := s.checkStore(); err != nil {
		return StoryWithDependencies{}, err
	}
	cleanTID, err := requirePrincipalInTenant(tid, principal)
	if err != nil {
		return StoryWithDependencies{}, err
	}
	var out StoryWithDependencies
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		out.Story, txErr = repos.Work.CreateStory(ctx, domain.Story{
			ID:                 domain.StoryID(in.ID).Normalized(),
			PlanKey:            strings.TrimSpace(in.PlanKey),
			EpicID:             domain.EpicID(in.EpicID).Normalized(),
			Project:            strings.TrimSpace(in.Project),
			ChangeName:         strings.TrimSpace(in.ChangeName),
			StoryKey:           strings.TrimSpace(in.StoryKey),
			Title:              in.Title,
			Body:               in.Body,
			DeliverableKind:    strings.TrimSpace(in.DeliverableKind),
			Source:             domain.StorySourceNative,
			Status:             domain.StoryStatusDraft,
			Repository:         strings.TrimSpace(in.Repository),
			ReviewMode:         strings.TrimSpace(in.ReviewMode),
			Depth:              in.Depth,
			HasSpec:            in.HasSpec,
			Covers:             in.Covers,
			AcceptanceCriteria: in.AcceptanceCriteria,
			Supersedes:         strings.TrimSpace(in.Supersedes),
			Metadata:           in.Metadata,
			CreatedBy:          principal.CanonicalID(),
		})
		if txErr != nil {
			return txErr
		}
		deps := make([]domain.StoryDependency, 0, len(in.Dependencies))
		for _, blocker := range in.Dependencies {
			clean := strings.TrimSpace(blocker)
			if clean == "" {
				continue
			}
			deps = append(deps, domain.StoryDependency{
				BlockerID: domain.StoryID(clean),
				BlockedID: out.Story.ID,
				Kind:      domain.DependencyBlocks,
			})
		}
		if len(deps) > 0 {
			if txErr = repos.Work.ReplaceStoryDependencies(ctx, out.Story.ID.String(), deps); txErr != nil {
				return txErr
			}
		}
		out.Dependencies, txErr = repos.Work.ListStoryDependencies(ctx, out.Story.ID.String())
		return txErr
	}); err != nil {
		return StoryWithDependencies{}, err
	}
	return out, nil
}

// GetStory fetches a tenant-scoped Story together with its dependencies and
// append-only approval audit records.
func (s *StoryService) GetStory(ctx context.Context, tid domain.TenantID, storyID string) (StoryDetail, error) {
	if err := s.checkStore(); err != nil {
		return StoryDetail{}, err
	}
	id := strings.TrimSpace(storyID)
	if id == "" {
		return StoryDetail{}, domain.NewError(domain.ErrCodeValidation, "story id is required")
	}
	var out StoryDetail
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var txErr error
		out.Story, txErr = repos.Work.GetStory(ctx, id)
		if txErr != nil {
			return txErr
		}
		out.Dependencies, txErr = repos.Work.ListStoryDependencies(ctx, out.Story.ID.String())
		if txErr != nil {
			return txErr
		}
		out.Audit, txErr = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{StoryID: out.Story.ID.String()})
		return txErr
	}); err != nil {
		return StoryDetail{}, err
	}
	return out, nil
}

// RecordStoryDecision enforces RBAC/MFA approval rules and records the story
// transition + immutable approval_audit entry atomically.
func (s *StoryService) RecordStoryDecision(ctx context.Context, tid domain.TenantID, principal domain.Principal, in StoryDecisionInput) (StoryDecisionResult, error) {
	if err := s.checkStore(); err != nil {
		return StoryDecisionResult{}, err
	}
	cleanTID, err := requirePrincipalInTenant(tid, principal)
	if err != nil {
		return StoryDecisionResult{}, err
	}
	storyID := strings.TrimSpace(in.StoryID)
	if storyID == "" {
		return StoryDecisionResult{}, domain.NewError(domain.ErrCodeValidation, "story id is required")
	}
	var out StoryDecisionResult
	if err := s.store.WithTx(ctx, cleanTID, func(repos store.Repos) error {
		var txErr error
		out.Story, out.Audit, txErr = repos.Approvals.RecordApproval(ctx, principal, domain.DecisionRequest{
			StoryID:               domain.StoryID(storyID),
			Decision:              in.Decision,
			Reason:                strings.TrimSpace(in.Reason),
			StoryDigest:           strings.TrimSpace(in.StoryDigest),
			RequireMFA:            in.RequireMFA,
			RequireReasonOnReject: in.RequireReasonOnReject,
		})
		return txErr
	}); err != nil {
		return StoryDecisionResult{}, err
	}
	return out, nil
}
