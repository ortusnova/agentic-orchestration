package apihttp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

const (
	maxStoryBodyBytes    = 64 << 10 // 64 KiB
	maxDecisionBodyBytes = 16 << 10 // 16 KiB
)

// StoryLedgerStore defines the tenant-scoped Unit-of-Work persistence interface
// required by the RBAC work and approval ledger HTTP routes. *store.Store
// implements this interface directly.
type StoryLedgerStore interface {
	store.TenantTxRunner
}

// StoriesConfig configures the RBAC story and approval HTTP handlers.
type StoriesConfig struct {
	Auth                  *Authenticator
	Store                 StoryLedgerStore
	RequireMFA            bool
	RequireReasonOnReject bool
	Logger                *slog.Logger
	OnStoryChanged        func(project string)
}

// StoriesHandler exposes the RBAC work and approval ledger routes:
//   - GET  /api/v1/stories
//   - POST /api/v1/stories
//   - GET  /api/v1/stories/{id}
//   - POST /api/v1/stories/{id}/approve
//   - POST /api/v1/stories/{id}/reject
//   - POST /api/v1/stories/{id}/cancel
type StoriesHandler struct {
	auth                  *Authenticator
	store                 StoryLedgerStore
	requireMFA            bool
	requireReasonOnReject bool
	log                   *slog.Logger
	onStoryChanged        func(project string)
}

// NewStoriesHandler validates cfg and constructs a StoriesHandler.
func NewStoriesHandler(cfg StoriesConfig) (*StoriesHandler, error) {
	if cfg.Auth == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "stories handler requires Authenticator")
	}
	if cfg.Store == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "stories handler requires Store")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &StoriesHandler{
		auth:                  cfg.Auth,
		store:                 cfg.Store,
		requireMFA:            cfg.RequireMFA,
		requireReasonOnReject: cfg.RequireReasonOnReject,
		log:                   log,
		onStoryChanged:        cfg.OnStoryChanged,
	}, nil
}

// RegisterRoutes mounts the RBAC story and approval ledger routes on mux.
func (h *StoriesHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("GET /api/v1/stories", h.auth.RequireOperator(http.HandlerFunc(h.handleListStories)))
	mux.Handle("POST /api/v1/stories", h.auth.RequireOrigin(h.auth.RequirePlanner(http.HandlerFunc(h.handleCreateStory))))
	mux.Handle("GET /api/v1/stories/{id}", h.auth.RequireOperator(http.HandlerFunc(h.handleGetStory)))
	mux.Handle("POST /api/v1/stories/{id}/approve",
		h.auth.RequireOrigin(h.auth.RequireApprover(h.requireMFA)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.handleStoryDecision(w, r, domain.DecisionApprove)
		}))),
	)
	mux.Handle("POST /api/v1/stories/{id}/reject",
		h.auth.RequireOrigin(h.auth.RequireApprover(h.requireMFA)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.handleStoryDecision(w, r, domain.DecisionReject)
		}))),
	)
	mux.Handle("POST /api/v1/stories/{id}/cancel",
		h.auth.RequireOrigin(h.auth.RequireApprover(h.requireMFA)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.handleStoryDecision(w, r, domain.DecisionCancel)
		}))),
	)
}

// StoryDTO is the JSON wire representation of a Story.
type StoryDTO struct {
	ID                 string             `json:"id"`
	PlanKey            string             `json:"plan_key"`
	EpicID             string             `json:"epic_id"`
	Project            string             `json:"project"`
	ChangeName         string             `json:"change_name"`
	StoryKey           string             `json:"story_key"`
	Title              string             `json:"title"`
	Body               string             `json:"body"`
	DeliverableKind    string             `json:"deliverable_kind"`
	Source             domain.StorySource `json:"source"`
	Status             domain.StoryStatus `json:"status"`
	Repository         string             `json:"repository"`
	ReviewMode         string             `json:"review_mode"`
	Depth              int                `json:"depth"`
	HasSpec            bool               `json:"has_spec"`
	Covers             []string           `json:"covers"`
	AcceptanceCriteria []string           `json:"acceptance_criteria"`
	StoryDigest        string             `json:"story_digest"`
	ApprovedDigest     string             `json:"approved_digest"`
	NeedsReapproval    bool               `json:"needs_reapproval"`
	Supersedes         string             `json:"supersedes"`
	DeliveredBy        []string           `json:"delivered_by"`
	Metadata           map[string]any     `json:"metadata"`
	CreatedBy          string             `json:"created_by"`
	CreatedAt          float64            `json:"created_at"`
	UpdatedAt          float64            `json:"updated_at"`
}

// StoryDependencyDTO is the JSON wire representation of a StoryDependency.
type StoryDependencyDTO struct {
	BlockerID string                     `json:"blocker_id"`
	BlockedID string                     `json:"blocked_id"`
	Kind      domain.StoryDependencyKind `json:"kind"`
	CreatedAt float64                    `json:"created_at"`
}

// ApprovalAuditDTO is the JSON wire representation of an append-only ApprovalRecord.
type ApprovalAuditDTO struct {
	ID            int64                   `json:"id"`
	StoryID       string                  `json:"story_id,omitempty"`
	GateID        string                  `json:"gate_id,omitempty"`
	Principal     string                  `json:"principal"`
	PrincipalKey  string                  `json:"principal_key"`
	PrincipalName string                  `json:"principal_name"`
	Roles         []domain.Role           `json:"roles"`
	AuthMethod    domain.AuthMethod       `json:"auth_method"`
	AMR           []string                `json:"amr"`
	Decision      domain.ApprovalDecision `json:"decision"`
	Reason        string                  `json:"reason"`
	StoryDigest   string                  `json:"story_digest"`
	Timestamp     float64                 `json:"timestamp"`
	CreatedAt     float64                 `json:"created_at"`
}

// StoryDecisionResponse matches the frontend StoryDecisionResponse wire contract.
type StoryDecisionResponse struct {
	StoryID  string                  `json:"story_id"`
	Status   domain.StoryStatus      `json:"status"`
	Decision domain.ApprovalDecision `json:"decision"`
	AuditID  int64                   `json:"audit_id"`
	Story    *StoryDTO               `json:"story,omitempty"`
}

func toStoryDTO(st domain.Story) StoryDTO {
	covers := st.Covers
	if covers == nil {
		covers = []string{}
	}
	ac := st.AcceptanceCriteria
	if ac == nil {
		ac = []string{}
	}
	deliv := st.DeliveredBy
	if deliv == nil {
		deliv = []string{}
	}
	meta := st.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	return StoryDTO{
		ID:                 st.ID,
		PlanKey:            st.PlanKey,
		EpicID:             st.EpicID,
		Project:            st.Project,
		ChangeName:         st.ChangeName,
		StoryKey:           st.StoryKey,
		Title:              st.Title,
		Body:               st.Body,
		DeliverableKind:    st.DeliverableKind,
		Source:             st.Source,
		Status:             st.Status,
		Repository:         st.Repository,
		ReviewMode:         st.ReviewMode,
		Depth:              st.Depth,
		HasSpec:            st.HasSpec,
		Covers:             covers,
		AcceptanceCriteria: ac,
		StoryDigest:        st.StoryDigest,
		ApprovedDigest:     st.ApprovedDigest,
		NeedsReapproval:    st.NeedsReapproval,
		Supersedes:         st.Supersedes,
		DeliveredBy:        deliv,
		Metadata:           meta,
		CreatedBy:          st.CreatedBy,
		CreatedAt:          timeToUnixFloat(st.CreatedAt),
		UpdatedAt:          timeToUnixFloat(st.UpdatedAt),
	}
}

func toStoryDependencyDTO(dep domain.StoryDependency) StoryDependencyDTO {
	return StoryDependencyDTO{
		BlockerID: dep.BlockerID,
		BlockedID: dep.BlockedID,
		Kind:      dep.Kind,
		CreatedAt: timeToUnixFloat(dep.CreatedAt),
	}
}

func toApprovalAuditDTO(rec domain.ApprovalRecord) ApprovalAuditDTO {
	roles := rec.Roles
	if roles == nil {
		roles = []domain.Role{}
	}
	amr := rec.AMR
	if amr == nil {
		amr = []string{}
	}
	ts := timeToUnixFloat(rec.CreatedAt)
	return ApprovalAuditDTO{
		ID:            rec.ID,
		StoryID:       rec.StoryID,
		GateID:        rec.GateID,
		Principal:     rec.Principal,
		PrincipalKey:  rec.PrincipalKey,
		PrincipalName: rec.PrincipalName,
		Roles:         roles,
		AuthMethod:    rec.AuthMethod,
		AMR:           amr,
		Decision:      rec.Decision,
		Reason:        rec.Reason,
		StoryDigest:   rec.StoryDigest,
		Timestamp:     ts,
		CreatedAt:     ts,
	}
}

func (h *StoriesHandler) handleListStories(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.StoryFilter{
		Project:    strings.TrimSpace(q.Get("project")),
		EpicID:     strings.TrimSpace(q.Get("epic_id")),
		ChangeName: strings.TrimSpace(q.Get("change")),
	}
	if filter.ChangeName == "" {
		filter.ChangeName = strings.TrimSpace(q.Get("change_name"))
	}
	if rawStatus := strings.TrimSpace(q.Get("status")); rawStatus != "" {
		st := domain.StoryStatus(strings.ToLower(rawStatus))
		if !domain.IsValidStoryStatus(st) {
			writeError(w, http.StatusBadRequest, "validation_error", "invalid story status filter")
			return
		}
		filter.Status = st
	}
	if rawSource := strings.TrimSpace(q.Get("source")); rawSource != "" {
		src := domain.StorySource(strings.ToLower(rawSource))
		if !domain.IsValidStorySource(src) {
			writeError(w, http.StatusBadRequest, "validation_error", "invalid story source filter")
			return
		}
		filter.Source = src
	}
	if rawReapp := strings.TrimSpace(q.Get("needs_reapproval")); rawReapp != "" {
		b, err := strconv.ParseBool(rawReapp)
		if err != nil {
			writeError(w, http.StatusBadRequest, "validation_error", "invalid needs_reapproval boolean")
			return
		}
		filter.NeedsReapproval = &b
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
			return
		}
		filter.Limit = n
	}

	var stories []domain.Story
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var listErr error
		stories, listErr = repos.Work.ListStories(r.Context(), filter)
		return listErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	out := make([]StoryDTO, 0, len(stories))
	for _, st := range stories {
		out = append(out, toStoryDTO(st))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stories": out,
		"total":   len(out),
	})
}

type createStoryRequest struct {
	ID                 string         `json:"id"`
	PlanKey            string         `json:"plan_key"`
	EpicID             string         `json:"epic_id"`
	Project            string         `json:"project"`
	ChangeName         string         `json:"change_name"`
	StoryKey           string         `json:"story_key"`
	Title              string         `json:"title"`
	Body               string         `json:"body"`
	DeliverableKind    string         `json:"deliverable_kind"`
	Repository         string         `json:"repository"`
	ReviewMode         string         `json:"review_mode"`
	Depth              int            `json:"depth"`
	HasSpec            bool           `json:"has_spec"`
	Covers             []string       `json:"covers"`
	AcceptanceCriteria []string       `json:"acceptance_criteria"`
	Supersedes         string         `json:"supersedes"`
	Dependencies       []string       `json:"dependencies"`
	DependsOn          []string       `json:"depends_on"`
	Metadata           map[string]any `json:"metadata"`
}

func (h *StoriesHandler) handleCreateStory(w http.ResponseWriter, r *http.Request) {
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}

	var req createStoryRequest
	if err := decodeBoundedJSON(r.Body, maxStoryBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	rawDeps := req.Dependencies
	if len(rawDeps) == 0 && len(req.DependsOn) > 0 {
		rawDeps = req.DependsOn
	}

	var (
		story      domain.Story
		storedDeps []domain.StoryDependency
	)
	err := h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		story, txErr = repos.Work.CreateStory(r.Context(), domain.Story{
			ID:                 strings.TrimSpace(req.ID),
			PlanKey:            strings.TrimSpace(req.PlanKey),
			EpicID:             strings.TrimSpace(req.EpicID),
			Project:            strings.TrimSpace(req.Project),
			ChangeName:         strings.TrimSpace(req.ChangeName),
			StoryKey:           strings.TrimSpace(req.StoryKey),
			Title:              req.Title,
			Body:               req.Body,
			DeliverableKind:    strings.TrimSpace(req.DeliverableKind),
			Source:             domain.StorySourceNative,
			Status:             domain.StoryStatusDraft,
			Repository:         strings.TrimSpace(req.Repository),
			ReviewMode:         strings.TrimSpace(req.ReviewMode),
			Depth:              req.Depth,
			HasSpec:            req.HasSpec,
			Covers:             req.Covers,
			AcceptanceCriteria: req.AcceptanceCriteria,
			Supersedes:         strings.TrimSpace(req.Supersedes),
			Metadata:           req.Metadata,
			CreatedBy:          principal.CanonicalID(),
		})
		if txErr != nil {
			return txErr
		}
		deps := make([]domain.StoryDependency, 0, len(rawDeps))
		for _, blocker := range rawDeps {
			clean := strings.TrimSpace(blocker)
			if clean == "" {
				continue
			}
			deps = append(deps, domain.StoryDependency{
				BlockerID: clean,
				BlockedID: story.ID,
				Kind:      domain.DependencyBlocks,
			})
		}
		if len(deps) > 0 {
			if txErr = repos.Work.ReplaceStoryDependencies(r.Context(), story.ID, deps); txErr != nil {
				return txErr
			}
		}
		storedDeps, txErr = repos.Work.ListStoryDependencies(r.Context(), story.ID)
		return txErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}

	depDTOs := make([]StoryDependencyDTO, 0, len(storedDeps))
	for _, d := range storedDeps {
		depDTOs = append(depDTOs, toStoryDependencyDTO(d))
	}

	h.log.Info("story created",
		slog.String("story_id", story.ID),
		slog.String("project", story.Project),
		slog.String("principal", principal.CanonicalID()),
	)
	if h.onStoryChanged != nil {
		h.onStoryChanged(story.Project)
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"story":        toStoryDTO(story),
		"dependencies": depDTOs,
	})
}

func (h *StoriesHandler) handleGetStory(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "story id is required")
		return
	}

	var (
		story  domain.Story
		deps   []domain.StoryDependency
		audits []domain.ApprovalRecord
	)
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		story, txErr = repos.Work.GetStory(r.Context(), id)
		if txErr != nil {
			return txErr
		}
		deps, txErr = repos.Work.ListStoryDependencies(r.Context(), story.ID)
		if txErr != nil {
			return txErr
		}
		audits, txErr = repos.Approvals.ListApprovalAudit(r.Context(), store.ApprovalAuditFilter{StoryID: story.ID})
		return txErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}

	depDTOs := make([]StoryDependencyDTO, 0, len(deps))
	for _, d := range deps {
		depDTOs = append(depDTOs, toStoryDependencyDTO(d))
	}
	auditDTOs := make([]ApprovalAuditDTO, 0, len(audits))
	for _, a := range audits {
		auditDTOs = append(auditDTOs, toApprovalAuditDTO(a))
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"story":        toStoryDTO(story),
		"dependencies": depDTOs,
		"audit":        auditDTOs,
	})
}

type storyDecisionRequest struct {
	Reason      string `json:"reason"`
	Comment     string `json:"comment"`
	StoryDigest string `json:"story_digest"`
}

func (h *StoriesHandler) handleStoryDecision(w http.ResponseWriter, r *http.Request, decision domain.ApprovalDecision) {
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	storyID := strings.TrimSpace(r.PathValue("id"))
	if storyID == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "story id is required")
		return
	}

	var req storyDecisionRequest
	if err := decodeBoundedJSON(r.Body, maxDecisionBodyBytes, &req, true); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = strings.TrimSpace(req.Comment)
	}

	var (
		updated domain.Story
		audit   domain.ApprovalRecord
	)
	err := h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		updated, audit, txErr = repos.Approvals.RecordApproval(r.Context(), principal, domain.DecisionRequest{
			StoryID:               storyID,
			Decision:              decision,
			Reason:                reason,
			StoryDigest:           strings.TrimSpace(req.StoryDigest),
			RequireMFA:            h.requireMFA,
			RequireReasonOnReject: h.requireReasonOnReject,
		})
		return txErr
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}

	h.log.Info("story decision recorded",
		slog.String("story_id", updated.ID),
		slog.String("decision", string(decision)),
		slog.String("status", string(updated.Status)),
		slog.Int64("audit_id", audit.ID),
		slog.String("principal", principal.CanonicalID()),
	)
	if h.onStoryChanged != nil {
		h.onStoryChanged(updated.Project)
	}

	dto := toStoryDTO(updated)
	writeJSON(w, http.StatusOK, StoryDecisionResponse{
		StoryID:  updated.ID,
		Status:   updated.Status,
		Decision: audit.Decision,
		AuditID:  audit.ID,
		Story:    &dto,
	})
}

// decodeBoundedJSON reads up to maxBytes from r and decodes JSON into dst.
// When allowEmpty is true, an empty or whitespace-only body succeeds without error.
func decodeBoundedJSON(r io.Reader, maxBytes int64, dst any, allowEmpty bool) error {
	if r == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return errors.New("failed to read request body")
	}
	if int64(len(raw)) > maxBytes {
		return errors.New("request body exceeds maximum allowed size")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	if err := json.Unmarshal(trimmed, dst); err != nil {
		return errors.New("invalid JSON payload")
	}
	return nil
}

func writeDomainError(w http.ResponseWriter, err error) {
	if de, ok := errors.AsType[*domain.Error](err); ok {
		switch de.Code {
		case domain.ErrCodeValidation:
			writeError(w, http.StatusBadRequest, string(de.Code), de.Message)
		case domain.ErrCodeUnauthorized:
			writeError(w, http.StatusUnauthorized, string(de.Code), de.Message)
		case domain.ErrCodeForbidden:
			writeError(w, http.StatusForbidden, string(de.Code), de.Message)
		case domain.ErrCodeNotFound:
			writeError(w, http.StatusNotFound, string(de.Code), de.Message)
		case domain.ErrCodeConflict, domain.ErrCodeInvalidTransition:
			writeError(w, http.StatusConflict, string(de.Code), de.Message)
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}
	writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}

func timeToUnixFloat(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}
