package apihttp

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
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
	Service               *service.StoryService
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
	svc                   *service.StoryService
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
	svc := cfg.Service
	if svc == nil {
		if cfg.Store == nil {
			return nil, domain.NewError(domain.ErrCodeValidation, "stories handler requires Store")
		}
		svc = service.NewStoryService(cfg.Store)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &StoriesHandler{
		auth:                  cfg.Auth,
		svc:                   svc,
		requireMFA:            cfg.RequireMFA,
		requireReasonOnReject: cfg.RequireReasonOnReject,
		log:                   log,
		onStoryChanged:        cfg.OnStoryChanged,
	}, nil
}

// RegisterRoutes mounts the RBAC story and approval ledger routes on mux.
func (h *StoriesHandler) RegisterRoutes(mux *http.ServeMux) {
	tr := NewTypedRouter(mux, h.auth)
	tr.HandleTenantFunc("GET /api/v1/stories", RouteSecurity{Role: domain.RoleOperator, AuditAction: "story.list"}, h.handleListStories)
	tr.HandleTenantFunc("POST /api/v1/stories", RouteSecurity{Role: domain.RolePlanner, AuditAction: "story.create"}, h.handleCreateStory)
	tr.HandleTenantFunc("GET /api/v1/stories/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "story.get"}, h.handleGetStory)
	tr.HandleTenantFunc("POST /api/v1/stories/{id}/approve", RouteSecurity{
		Role:        domain.RoleApprover,
		RequireMFA:  h.requireMFA,
		AuditAction: "story.approve",
	}, func(w http.ResponseWriter, r *http.Request) {
		h.handleStoryDecision(w, r, domain.DecisionApprove)
	})
	tr.HandleTenantFunc("POST /api/v1/stories/{id}/reject", RouteSecurity{
		Role:        domain.RoleApprover,
		RequireMFA:  h.requireMFA,
		AuditAction: "story.reject",
	}, func(w http.ResponseWriter, r *http.Request) {
		h.handleStoryDecision(w, r, domain.DecisionReject)
	})
	tr.HandleTenantFunc("POST /api/v1/stories/{id}/cancel", RouteSecurity{
		Role:        domain.RoleApprover,
		RequireMFA:  h.requireMFA,
		AuditAction: "story.cancel",
	}, func(w http.ResponseWriter, r *http.Request) {
		h.handleStoryDecision(w, r, domain.DecisionCancel)
	})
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
		ID:                 st.ID.String(),
		PlanKey:            st.PlanKey,
		EpicID:             st.EpicID.String(),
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
		BlockerID: dep.BlockerID.String(),
		BlockedID: dep.BlockedID.String(),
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
		StoryID:       rec.StoryID.String(),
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

	stories, err := h.svc.ListStories(r.Context(), tenantID, filter)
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
	if !decodeRequestJSON(w, r, maxStoryBodyBytes, &req, false) {
		return
	}

	rawDeps := req.Dependencies
	if len(rawDeps) == 0 && len(req.DependsOn) > 0 {
		rawDeps = req.DependsOn
	}

	created, err := h.svc.CreateStory(r.Context(), tenantID, principal, service.CreateStoryInput{
		ID:                 req.ID,
		PlanKey:            req.PlanKey,
		EpicID:             req.EpicID,
		Project:            req.Project,
		ChangeName:         req.ChangeName,
		StoryKey:           req.StoryKey,
		Title:              req.Title,
		Body:               req.Body,
		DeliverableKind:    req.DeliverableKind,
		Repository:         req.Repository,
		ReviewMode:         req.ReviewMode,
		Depth:              req.Depth,
		HasSpec:            req.HasSpec,
		Covers:             req.Covers,
		AcceptanceCriteria: req.AcceptanceCriteria,
		Supersedes:         req.Supersedes,
		Dependencies:       rawDeps,
		Metadata:           req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	story := created.Story
	storedDeps := created.Dependencies

	depDTOs := make([]StoryDependencyDTO, 0, len(storedDeps))
	for _, d := range storedDeps {
		depDTOs = append(depDTOs, toStoryDependencyDTO(d))
	}

	h.log.Info("story created",
		slog.String("story_id", story.ID.String()),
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

	detail, err := h.svc.GetStory(r.Context(), tenantID, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	story := detail.Story
	deps := detail.Dependencies
	audits := detail.Audit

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
	if !decodeRequestJSON(w, r, maxDecisionBodyBytes, &req, true) {
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = strings.TrimSpace(req.Comment)
	}

	res, err := h.svc.RecordStoryDecision(r.Context(), tenantID, principal, service.StoryDecisionInput{
		StoryID:               storyID,
		Decision:              decision,
		Reason:                reason,
		StoryDigest:           req.StoryDigest,
		RequireMFA:            h.requireMFA,
		RequireReasonOnReject: h.requireReasonOnReject,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	updated := res.Story
	audit := res.Audit

	h.log.Info("story decision recorded",
		slog.String("story_id", updated.ID.String()),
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
		StoryID:  updated.ID.String(),
		Status:   updated.Status,
		Decision: audit.Decision,
		AuditID:  audit.ID,
		Story:    &dto,
	})
}

func timeToUnixFloat(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}
