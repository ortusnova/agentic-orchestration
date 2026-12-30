package apihttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	maxSnapshotFileBytes    = 1 << 20 // 1 MiB per file in planning-store snapshot
	maxHygienePRBodyBytes   = 4 << 20 // 4 MiB max payload for planning-store hygiene PR mutations
	maxClientErrorBodyBytes = 8 << 10 // 8 KiB
	maxInboxCreateBodyBytes = 32 << 10
	clientErrorWindow       = 60 * time.Second
	clientErrorMaxPerWindow = 30
)

var (
	reSnapshotArchivePrefix     = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}-(.+)$`)
	reSnapshotSupersededBy      = regexp.MustCompile(`(?im)^(?:\*\*|)?superseded[\s_-]*by(?:\*\*|)?\s*:\s*` + "`?" + `([A-Za-z0-9][A-Za-z0-9._-]*)` + "`?")
	planningStoreImmutableGlobs = append(
		workclass.MandatoryProtectedPaths(),
		".git/**",
		"**/.git/**",
		"decisions/**",
		"openspec/decisions/**",
		"**/decision.json",
	)
)

// WorkLedgerStore is the tenant-scoped Unit-of-Work persistence contract
// required by WorkLedgerRouter. *store.Store implements this interface directly.
type WorkLedgerStore interface {
	StoryLedgerStore
	ForgeSyncStore
	ProjectGraphStore
}

// WorkLedgerConfig configures WorkLedgerRouter and all Step C2a HTTP routes.
type WorkLedgerConfig struct {
	Auth                  *Authenticator
	Store                 WorkLedgerStore
	PlanningService       *service.PlanningService
	GovernanceService     *service.GovernanceService
	PlanSyncStore         store.TenantTxRunner // optional runner for PlanSyncer sync/retry
	Projects              *ProjectRegistry
	ForgeSync             *ForgeSyncService
	SpecPRClient          SpecPRClient
	HygienePRClient       ports.HygienePRClient
	Escalations           *EscalationEmitter
	InternalToken         string // optional internal bearer token for /api/v1/planning-store/*
	RequireMFA            bool
	RequireReasonOnReject bool
	Logger                *slog.Logger
	Now                   func() time.Time
}

// WorkLedgerRouter mounts all Step C2a work ledger, forge sync, backlog,
// planning snapshot, operator read, telemetry, and declarative project routes.
type WorkLedgerRouter struct {
	auth            *Authenticator
	planning        *service.PlanningService
	governance      *service.GovernanceService
	projects        *ProjectRegistry
	stories         *StoriesHandler
	forgeSync       *ForgeSyncService
	specPRClient    SpecPRClient
	hygienePRClient ports.HygienePRClient
	escalations     *EscalationEmitter
	internalToken   string
	requireMFA      bool
	log             *slog.Logger
	nowFn           func() time.Time

	errMu      sync.Mutex
	errWindows map[string][]time.Time
}

// NewWorkLedgerRouter validates cfg and constructs a WorkLedgerRouter.
func NewWorkLedgerRouter(cfg WorkLedgerConfig) (*WorkLedgerRouter, error) {
	if cfg.Auth == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "work ledger router requires Authenticator")
	}
	if cfg.Store == nil {
		return nil, domain.NewError(domain.ErrCodeValidation, "work ledger router requires Store")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	planningSvc := cfg.PlanningService
	if planningSvc == nil {
		planningSvc = service.NewPlanningService(cfg.Store)
	}
	governanceSvc := cfg.GovernanceService
	if governanceSvc == nil {
		governanceSvc = service.NewGovernanceService(cfg.Store)
	}
	projects := cfg.Projects
	if projects == nil {
		var err error
		projects, err = NewProjectRegistry(ProjectRegistryConfig{
			Store:           cfg.Store,
			PlanningService: planningSvc,
			PlanSyncStore:   cfg.PlanSyncStore,
			Now:             nowFn,
			Logger:          log,
		})
		if err != nil {
			return nil, err
		}
	}

	storiesHandler, err := NewStoriesHandler(StoriesConfig{
		Auth:                  cfg.Auth,
		Store:                 cfg.Store,
		RequireMFA:            cfg.RequireMFA,
		RequireReasonOnReject: cfg.RequireReasonOnReject,
		Logger:                log,
	})
	if err != nil {
		return nil, err
	}

	hygieneClient := cfg.HygienePRClient
	if hygieneClient == nil && cfg.SpecPRClient != nil {
		hygieneClient, _ = cfg.SpecPRClient.(ports.HygienePRClient)
	}

	return &WorkLedgerRouter{
		auth:            cfg.Auth,
		planning:        planningSvc,
		governance:      governanceSvc,
		projects:        projects,
		stories:         storiesHandler,
		forgeSync:       cfg.ForgeSync,
		specPRClient:    cfg.SpecPRClient,
		hygienePRClient: hygieneClient,
		escalations:     cfg.Escalations,
		internalToken:   strings.TrimSpace(cfg.InternalToken),
		requireMFA:      cfg.RequireMFA,
		log:             log,
		nowFn:           nowFn,
		errWindows:      make(map[string][]time.Time),
	}, nil
}

// RegisterWorkLedgerRoutes constructs a WorkLedgerRouter from cfg and mounts
// all C2a routes on mux without modifying C1b's auth router files.
func RegisterWorkLedgerRoutes(mux *http.ServeMux, cfg WorkLedgerConfig) (*WorkLedgerRouter, error) {
	rt, err := NewWorkLedgerRouter(cfg)
	if err != nil {
		return nil, err
	}
	rt.RegisterRoutes(mux)
	return rt, nil
}

// RegisterRoutes mounts all Step C2a HTTP routes on mux.
func (rt *WorkLedgerRouter) RegisterRoutes(mux *http.ServeMux) {
	// 1. RBAC stories & approvals
	rt.stories.RegisterRoutes(mux)

	// 2. Forge sync & HMAC webhooks
	RegisterForgeSyncRoutes(mux, rt.auth, rt.forgeSync)

	// 3. Spec PRs (read-only; retired 409 /approve), strictly tenant-scoped.
	RegisterTenantSpecPRRoutes(mux, rt.auth, func(ctx context.Context, tenantID domain.TenantID, project string) (string, string, bool) {
		pc, ok := rt.projects.ResolveForTenant(ctx, tenantID, project)
		if !ok {
			return "", "", false
		}
		return pc.StorePath, pc.Repository, true
	}, rt.specPRClient)

	// 4. Declarative read-only projects, Go MergedGraph & SSE
	rt.projects.RegisterProjectRoutes(mux, rt.auth)

	// 5. Planning snapshot, hygiene PR writer, goals, plan status, operator read routes & telemetry
	tr := NewTypedRouter(mux, rt.auth)
	tr.HandlePublicFunc("GET /api/v1/planning-store/snapshot", "worker or operator auth verified inside handlePlanningStoreSnapshot", rt.handlePlanningStoreSnapshot)
	tr.HandlePublicFunc("POST /api/v1/planning-store/hygiene-pr", "non-browser internal steward bearer token and tenant planning-store repo ownership verified inside handlePlanningStoreHygienePR", rt.handlePlanningStoreHygienePR)
	tr.HandleTenantFunc("GET /api/v1/goals", RouteSecurity{Role: domain.RoleOperator, AuditAction: "planning.goal.list"}, rt.handleGoals)
	tr.HandleTenantFunc("GET /api/v1/plan/status", RouteSecurity{Role: domain.RoleOperator, AuditAction: "planning.status"}, rt.handlePlanStatus)
	tr.HandleTenantFunc("GET /api/v1/inbox", RouteSecurity{Role: domain.RoleOperator, AuditAction: "inbox.list"}, rt.handleListInbox)
	tr.HandleTenantFunc("POST /api/v1/inbox", RouteSecurity{Role: domain.RoleApprover, RequireMFA: rt.requireMFA, AuditAction: "inbox.create"}, rt.handleCreateInboxItem)
	tr.HandleTenantFunc("GET /api/v1/boundary-proposals", RouteSecurity{Role: domain.RoleOperator, AuditAction: "boundary_proposal.list"}, rt.handleListBoundaryProposals)
	tr.HandleTenantFunc("GET /api/v1/deliveries", RouteSecurity{Role: domain.RoleOperator, AuditAction: "delivery.list"}, rt.handleListDeliveries)
	tr.HandleTenantFunc("GET /api/v1/workstreams", RouteSecurity{Role: domain.RoleOperator, AuditAction: "workstream.list"}, rt.handleListWorkstreams)
	tr.HandleTenantFunc("GET /api/v1/backlog/next", RouteSecurity{Role: domain.RoleOperator, AuditAction: "backlog.next"}, rt.handleBacklogNext)
	tr.HandleTenantFunc("POST /api/v1/telemetry/client-error", RouteSecurity{AuditAction: "telemetry.client_error"}, rt.handleClientError)
}

// ---------------------------------------------------------------------------
// GET /api/v1/planning-store/snapshot (worker-daemon/internal/steward/sources.go)
// ---------------------------------------------------------------------------

// PlanningChangeSnapshot matches worker-daemon/internal/steward/sources.go ChangeSnapshot.
type PlanningChangeSnapshot struct {
	ID            string    `json:"id"`
	Path          string    `json:"path"`
	Proposal      string    `json:"proposal,omitempty"`
	Design        string    `json:"design,omitempty"`
	TasksMarkdown string    `json:"tasks_markdown,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
	Archived      bool      `json:"archived,omitempty"`
	ArchiveName   string    `json:"archive_name,omitempty"`
	SupersededBy  string    `json:"superseded_by,omitempty"`
}

// PlanningStoreSnapshot matches worker-daemon/internal/steward/sources.go
// httpPlanningStoreSnapshot exactly.
type PlanningStoreSnapshot struct {
	GoalsYAML string                   `json:"goals_yaml"`
	Changes   []PlanningChangeSnapshot `json:"changes"`
	Files     map[string]string        `json:"files,omitempty"`
}

// BuildPlanningStoreSnapshot safely reads goals.yaml, openspec/{plan,milestones}.yaml,
// and active + archived changes under storeRoot using os.OpenRoot so symlinks
// and path escapes cannot leave storeRoot.
func BuildPlanningStoreSnapshot(storeRoot string) (PlanningStoreSnapshot, error) {
	absRoot, err := filepath.Abs(strings.TrimSpace(storeRoot))
	if err != nil {
		return PlanningStoreSnapshot{}, err
	}
	root, err := os.OpenRoot(absRoot)
	if err != nil {
		return PlanningStoreSnapshot{}, err
	}
	defer func() { _ = root.Close() }()

	files := make(map[string]string)
	goalsYAML, ok := safeReadRootText(root, "goals.yaml")
	if !ok {
		goalsYAML, ok = safeReadRootText(root, "openspec/goals.yaml")
	}
	if ok && goalsYAML != "" {
		files["goals.yaml"] = goalsYAML
	}
	for _, extra := range []string{"openspec/plan.yaml", "openspec/milestones.yaml"} {
		if content, found := safeReadRootText(root, extra); found {
			files[extra] = content
		}
	}

	changes := make([]PlanningChangeSnapshot, 0)
	changesFS := root.FS()
	entries, err := fs.ReadDir(changesFS, "openspec/changes")
	if err == nil {
		for _, entry := range entries {
			if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
				continue
			}
			name := entry.Name()
			if name == "archive" {
				archEntries, archErr := fs.ReadDir(changesFS, "openspec/changes/archive")
				if archErr != nil {
					continue
				}
				for _, arch := range archEntries {
					if !arch.IsDir() || arch.Type()&os.ModeSymlink != 0 {
						continue
					}
					dirName := arch.Name()
					cid := dirName
					if m := reSnapshotArchivePrefix.FindStringSubmatch(dirName); len(m) == 2 {
						cid = m[1]
					}
					changes = append(changes, readChangeSnapshotFromRoot(
						root,
						cid,
						"openspec/changes/archive/"+dirName,
						true,
						dirName,
					))
				}
				continue
			}
			changes = append(changes, readChangeSnapshotFromRoot(
				root,
				name,
				"openspec/changes/"+name,
				false,
				"",
			))
		}
	}

	slices.SortFunc(changes, func(a, b PlanningChangeSnapshot) int {
		if a.Archived != b.Archived {
			if !a.Archived {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})

	return PlanningStoreSnapshot{
		GoalsYAML: goalsYAML,
		Changes:   changes,
		Files:     files,
	}, nil
}

func safeReadRootText(root *os.Root, relPath string) (string, bool) {
	info, err := root.Lstat(relPath)
	if err != nil || info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Size() > maxSnapshotFileBytes {
		return "", false
	}
	f, err := root.Open(relPath)
	if err != nil {
		return "", false
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxSnapshotFileBytes+1))
	if err != nil || len(raw) > maxSnapshotFileBytes {
		return "", false
	}
	return string(raw), true
}

func readChangeSnapshotFromRoot(root *os.Root, changeID, relDir string, archived bool, archiveName string) PlanningChangeSnapshot {
	proposal, _ := safeReadRootText(root, relDir+"/proposal.md")
	design, _ := safeReadRootText(root, relDir+"/design.md")
	var tasksMD string
	if !archived {
		tasksMD, _ = safeReadRootText(root, relDir+"/tasks.md")
	}

	var latest time.Time
	for _, fname := range []string{"proposal.md", "design.md", "tasks.md"} {
		if info, err := root.Lstat(relDir + "/" + fname); err == nil && !info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			if mt := info.ModTime().UTC(); mt.After(latest) {
				latest = mt
			}
		}
	}

	supersededBy := ""
	for _, doc := range []string{proposal, design} {
		if m := reSnapshotSupersededBy.FindStringSubmatch(doc); len(m) == 2 {
			supersededBy = strings.TrimSpace(m[1])
			break
		}
	}

	// Archived changes only need metadata (ID, ArchiveName, UpdatedAt,
	// SupersededBy) for duplicate-archive and triage checks; omitting their
	// markdown bodies keeps /api/v1/planning-store/snapshot bounded as
	// historical archives grow.
	if archived {
		proposal = ""
		design = ""
	}

	return PlanningChangeSnapshot{
		ID:            changeID,
		Path:          relDir,
		Proposal:      proposal,
		Design:        design,
		TasksMarkdown: tasksMD,
		UpdatedAt:     latest,
		Archived:      archived,
		ArchiveName:   archiveName,
		SupersededBy:  supersededBy,
	}
}

func (rt *WorkLedgerRouter) matchesInternalBearer(authHeader string) bool {
	if rt.internalToken == "" || strings.TrimSpace(authHeader) == "" {
		return false
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(authHeader), " ")
	if !ok || !strings.EqualFold(scheme, "bearer") {
		return false
	}
	tok := strings.TrimSpace(token)
	if tok == "" {
		return false
	}
	wantSum := sha256.Sum256([]byte(rt.internalToken))
	gotSum := sha256.Sum256([]byte(tok))
	return subtle.ConstantTimeCompare(wantSum[:], gotSum[:]) == 1
}

func (rt *WorkLedgerRouter) handlePlanningStoreSnapshot(w http.ResponseWriter, r *http.Request) {
	authorized := false
	var tenantID domain.TenantID
	if rt.matchesInternalBearer(r.Header.Get("Authorization")) {
		authorized = true
		if rawTid := strings.TrimSpace(firstNonEmpty(r.Header.Get("X-Tenant-ID"), r.Header.Get("X-Ortus-Tenant-ID"))); rawTid != "" {
			tid := domain.TenantID(rawTid).Normalized()
			if err := tid.Validate(); err != nil {
				writeError(w, http.StatusBadRequest, "invalid_tenant", "invalid tenant header")
				return
			}
			tenantID = tid
		} else {
			writeError(w, http.StatusForbidden, "tenant_required", "internal planning snapshot requires verified tenant header")
			return
		}
	} else {
		if rt.auth == nil {
			writeError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
			return
		}
		var res authResult
		r, res = rt.auth.ensureAuthenticatedResult(r)
		if !res.principal.IsAuthenticated() {
			status := res.errStatus
			if status == 0 {
				status = http.StatusUnauthorized
			}
			code := res.errCode
			if code == "" {
				code = "unauthorized"
			}
			msg := res.errMsg
			if msg == "" {
				msg = "authentication required"
			}
			writeError(w, status, code, msg)
			return
		}
		if !res.principal.CanOperate() {
			writeError(w, http.StatusForbidden, "role_required", "this action requires the operator role")
			return
		}
		tid, err := tenantIDFromPrincipal(res.principal)
		if err != nil {
			writeDomainError(w, err)
			return
		}
		tenantID = tid
		authorized = true
	}
	if !authorized {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
		return
	}

	ctx := ContextWithTenantID(r.Context(), tenantID)
	project := strings.TrimSpace(r.URL.Query().Get("project"))
	pc, ok := rt.projects.ResolveForTenant(ctx, tenantID, project)
	if !ok || pc.StorePath == "" {
		writeError(w, http.StatusNotFound, "no_planning_store", "no planning store configured")
		return
	}
	snap, err := BuildPlanningStoreSnapshot(pc.StorePath)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

// PlanningHygienePRRequest matches worker-daemon/internal/steward/sources.go PRRequest.
type PlanningHygienePRRequest struct {
	Repository    string               `json:"repository"`
	BaseBranch    string               `json:"base_branch"`
	Branch        string               `json:"branch"`
	CommitMessage string               `json:"commit_message"`
	Title         string               `json:"title"`
	Body          string               `json:"body"`
	Mutations     []ports.FileMutation `json:"mutations"`
}

func validateMutablePlanningPath(relPath string) error {
	raw := strings.TrimSpace(relPath)
	if raw == "" {
		return errors.New("empty mutation path")
	}
	pat, _, matched, err := workclass.MatchAnyProtectedPath(planningStoreImmutableGlobs, raw)
	if err != nil {
		return err
	}
	if matched {
		return fmt.Errorf("path %q matches protected planning_store pattern %q", relPath, pat)
	}
	return nil
}

func (rt *WorkLedgerRouter) handlePlanningStoreHygienePR(w http.ResponseWriter, r *http.Request) {
	if !rt.matchesInternalBearer(r.Header.Get("Authorization")) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "internal steward bearer token required")
		return
	}
	rawTid := strings.TrimSpace(firstNonEmpty(r.Header.Get("X-Tenant-ID"), r.Header.Get("X-Ortus-Tenant-ID")))
	if rawTid == "" {
		writeError(w, http.StatusForbidden, "tenant_required", "internal planning hygiene PR requires verified tenant header")
		return
	}
	tenantID := domain.TenantID(rawTid).Normalized()
	if err := tenantID.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_tenant", "invalid tenant header")
		return
	}

	var req PlanningHygienePRRequest
	if !decodeRequestJSON(w, r, maxHygienePRBodyBytes, &req, false) {
		return
	}

	if rt.hygienePRClient == nil {
		writeError(w, http.StatusServiceUnavailable, "planning_store_writer_unavailable", "planning store PR writer is not configured")
		return
	}

	ctx := ContextWithTenantID(r.Context(), tenantID)
	project := strings.TrimSpace(r.URL.Query().Get("project"))
	pc, ok := rt.projects.ResolveForTenant(ctx, tenantID, project)
	if !ok {
		writeError(w, http.StatusNotFound, "no_planning_store", "no planning store configured")
		return
	}
	owner, repo, detected := DetectSpecStoreRepo(ctx, pc.StorePath, pc.Repository)
	if !detected {
		writeError(w, http.StatusNotFound, "no_planning_store", "planning store repository is not configured for tenant")
		return
	}
	tenantRepo := owner + "/" + repo
	if requestedRepo := strings.TrimSpace(req.Repository); requestedRepo != "" {
		reqOwner, reqRepo, parsed := ParseRepoSlug(requestedRepo)
		if !parsed || !strings.EqualFold(reqOwner+"/"+reqRepo, tenantRepo) {
			writeError(w, http.StatusForbidden, "forbidden", "requested repository does not match tenant planning store")
			return
		}
	}

	baseBranch := strings.TrimSpace(req.BaseBranch)
	if baseBranch == "" {
		baseBranch = "main"
	}
	branch := strings.TrimSpace(req.Branch)
	if branch == "" || branch == baseBranch {
		writeError(w, http.StatusBadRequest, "validation_error", "non-empty hygiene PR branch distinct from base_branch is required")
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "PR title is required")
		return
	}
	if len(req.Mutations) == 0 {
		writeError(w, http.StatusBadRequest, "validation_error", "at least one file mutation is required")
		return
	}
	for _, m := range req.Mutations {
		kind := strings.ToLower(strings.TrimSpace(m.Kind))
		if kind != "write" && kind != "delete" {
			writeError(w, http.StatusBadRequest, "validation_error", fmt.Sprintf("unsupported mutation kind %q", m.Kind))
			return
		}
		if err := validateMutablePlanningPath(m.Path); err != nil {
			writeError(w, http.StatusForbidden, "protected_path_mutation", err.Error())
			return
		}
	}

	res, err := rt.hygienePRClient.OpenHygienePR(ctx, ports.HygienePRRequest{
		Owner:         owner,
		Repo:          repo,
		BaseBranch:    baseBranch,
		Branch:        branch,
		CommitMessage: strings.TrimSpace(req.CommitMessage),
		Title:         title,
		Body:          req.Body,
		Mutations:     req.Mutations,
	})
	if err != nil {
		if _, isForge := errors.AsType[*ForgeError](err); isForge {
			rt.log.Error("planning-store hygiene PR forge call failed",
				slog.String("tenant_id", string(tenantID)),
				slog.String("repository", tenantRepo),
				slog.String("branch", branch),
				slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
			)
			writeError(w, http.StatusBadGateway, "forge_error", "upstream forge hygiene PR creation failed")
			return
		}
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

// ---------------------------------------------------------------------------
// GET /api/v1/goals & GET /api/v1/plan/status (UI/CLI + romcp factory-state)
// ---------------------------------------------------------------------------

// GoalDTO is the JSON wire representation of an operator Goal.
type GoalDTO struct {
	ID           string            `json:"id"`
	Title        string            `json:"title"`
	Description  string            `json:"description"`
	Status       domain.GoalStatus `json:"status"`
	Priority     int               `json:"priority"`
	Project      string            `json:"project"`
	Tags         []string          `json:"tags"`
	CreatedBy    string            `json:"created_by"`
	CreatedAt    float64           `json:"created_at"`
	UpdatedAt    float64           `json:"updated_at"`
	StatusReason string            `json:"status_reason"`
}

func toGoalDTO(g domain.Goal) GoalDTO {
	tags := g.Tags
	if tags == nil {
		tags = []string{}
	}
	return GoalDTO{
		ID:           g.ID,
		Title:        g.Title,
		Description:  g.Description,
		Status:       g.Status,
		Priority:     g.Priority,
		Project:      g.Project,
		Tags:         tags,
		CreatedBy:    g.CreatedBy,
		CreatedAt:    timeToUnixFloat(g.CreatedAt),
		UpdatedAt:    timeToUnixFloat(g.UpdatedAt),
		StatusReason: g.StatusReason,
	}
}

// GetGoals implements romcp.PlanningStateProvider in-process and backs GET /api/v1/goals.
func (rt *WorkLedgerRouter) GetGoals(ctx context.Context, statusFilter string, limit int) (any, error) {
	return rt.buildGoalsResponse(ctx, statusFilter, "", limit)
}

func (rt *WorkLedgerRouter) buildGoalsResponse(ctx context.Context, statusFilter, project string, limit int) (map[string]any, error) {
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	var stFilter domain.GoalStatus
	if raw := strings.ToLower(strings.TrimSpace(statusFilter)); raw != "" {
		st := domain.GoalStatus(raw)
		if !domain.IsValidGoalStatus(st) {
			return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("invalid goal status %q", statusFilter))
		}
		stFilter = st
	}
	goals, err := rt.planning.ListGoals(ctx, tenantID, store.GoalFilter{
		Status:  stFilter,
		Project: strings.TrimSpace(project),
	})
	if err != nil {
		return nil, err
	}
	if limit > 0 && len(goals) > limit {
		goals = goals[:limit]
	}
	out := make([]GoalDTO, 0, len(goals))
	for _, g := range goals {
		out = append(out, toGoalDTO(g))
	}
	return map[string]any{
		"goals": out,
		"total": len(out),
	}, nil
}

func (rt *WorkLedgerRouter) handleGoals(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	q := r.URL.Query()
	limit := 100
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
			return
		}
		limit = min(n, 500)
	}
	resp, err := rt.buildGoalsResponse(r.Context(), q.Get("status"), q.Get("project"), limit)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// GetPlanStatus implements romcp.PlanningStateProvider in-process and backs GET /api/v1/plan/status.
func (rt *WorkLedgerRouter) GetPlanStatus(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error) {
	return rt.buildPlanStatusResponse(ctx, "", changeFilter, storyFilter, limit)
}

func (rt *WorkLedgerRouter) buildPlanStatusResponse(ctx context.Context, project, changeFilter, storyFilter string, limit int) (map[string]any, error) {
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	proj := strings.TrimSpace(project)
	planData, err := rt.planning.LoadPlanStatusData(ctx, tenantID, proj, changeFilter)
	if err != nil {
		return nil, err
	}
	epics := planData.Epics
	stories := planData.Stories
	deliveredKeys := planData.DeliveredPlanKeys

	changes := make([]map[string]any, 0, len(epics))
	for _, ep := range epics {
		if changeFilter != "" && ep.ChangeName != changeFilter {
			continue
		}
		changes = append(changes, map[string]any{
			"id":            ep.ID.String(),
			"project":       ep.Project,
			"name":          ep.ChangeName,
			"title":         ep.Title,
			"has_spec":      ep.HasSpec,
			"depth":         ep.Depth,
			"source_digest": ep.SourceDigest,
		})
		if len(changes) >= limit {
			break
		}
	}

	deliverables := make([]map[string]any, 0, len(stories))
	readyCount := 0
	deliveredCount := 0
	inProgressCount := 0
	sf := strings.TrimSpace(storyFilter)
	for _, st := range stories {
		if sf != "" && st.ID.String() != sf && st.StoryKey != sf && st.PlanKey != sf {
			continue
		}
		_, isDeliv := deliveredKeys[strings.ToLower(st.PlanKey)]
		effStatus := st.Status
		if isDeliv {
			effStatus = domain.StoryStatusDelivered
		}
		switch effStatus {
		case domain.StoryStatusDelivered:
			deliveredCount++
		case domain.StoryStatusRunning, domain.StoryStatusQueued:
			inProgressCount++
		case domain.StoryStatusApproved:
			readyCount++
		case domain.StoryStatusDraft, domain.StoryStatusRejected, domain.StoryStatusCanceled:
		}
		if len(deliverables) < limit {
			deliverables = append(deliverables, map[string]any{
				"id":               st.ID.String(),
				"story_key":        st.StoryKey,
				"plan_key":         st.PlanKey,
				"project":          st.Project,
				"change":           st.ChangeName,
				"title":            st.Title,
				"kind":             st.DeliverableKind,
				"source":           st.Source,
				"status":           effStatus,
				"repository":       st.Repository,
				"has_spec":         st.HasSpec,
				"needs_reapproval": st.NeedsReapproval,
			})
		}
	}

	valid := true
	var valErrs []openspec.PlanError
	sourceDigest := ""
	if pc, ok := rt.projects.GetConfig(proj); ok && pc.StorePath != "" {
		if vr, vErr := openspec.Validate(pc.StorePath); vErr == nil && vr != nil {
			valid = vr.OK()
			valErrs = vr.Errors
			if vr.Graph != nil {
				sourceDigest = vr.Graph.SourceDigest
			}
		}
	}
	if valErrs == nil {
		valErrs = []openspec.PlanError{}
	}

	return map[string]any{
		"project":           proj,
		"valid":             valid,
		"source_digest":     sourceDigest,
		"changes":           changes,
		"deliverables":      deliverables,
		"change_count":      len(changes),
		"deliverable_count": len(deliverables),
		"ready":             readyCount,
		"in_progress":       inProgressCount,
		"delivered":         deliveredCount,
		"errors":            valErrs,
	}, nil
}

func (rt *WorkLedgerRouter) handlePlanStatus(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	q := r.URL.Query()
	limit := 100
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
			return
		}
		limit = min(n, 500)
	}
	resp, err := rt.buildPlanStatusResponse(r.Context(), q.Get("project"), q.Get("change"), q.Get("story_id"), limit)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// ---------------------------------------------------------------------------
// Operator Read Routes: /api/v1/{inbox,deliveries,workstreams,backlog/next}
// ---------------------------------------------------------------------------

func (rt *WorkLedgerRouter) reconcileBacklogs(ctx context.Context, project string) (map[string]BacklogProjection, error) {
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	var targets []ProjectConfig
	trimmed := strings.TrimSpace(project)
	if trimmed != "" {
		pc, ok := rt.projects.GetConfig(trimmed)
		if !ok || pc.Slug != trimmed {
			return nil, domain.NewError(domain.ErrCodeNotFound, fmt.Sprintf("unknown project %q", trimmed))
		}
		targets = []ProjectConfig{pc}
	} else {
		for _, slug := range rt.projects.Slugs() {
			if pc, ok := rt.projects.GetConfig(slug); ok {
				targets = append(targets, pc)
			}
		}
	}

	out := make(map[string]BacklogProjection, len(targets))
	for _, pc := range targets {
		var vr *openspec.ValidationResult
		if pc.StorePath != "" {
			if res, err := openspec.Validate(pc.StorePath); err == nil {
				vr = res
			}
		}
		var doc BacklogProjection
		if _, err := rt.planning.ReconcileProjectBacklog(ctx, tenantID, pc.Slug, func(snap service.BacklogSnapshot) ([]domain.AttentionItem, error) {
			doc = computeBacklogProjectionFromSnapshot(snap, pc.Slug, vr)
			return ProjectBacklogToAttentionItems(pc.Slug, doc), nil
		}); err != nil {
			return nil, err
		}
		out[pc.Slug] = doc
	}
	return out, nil
}

func (rt *WorkLedgerRouter) handleBacklogNext(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	project := strings.TrimSpace(r.URL.Query().Get("project"))
	backlogs, err := rt.reconcileBacklogs(r.Context(), project)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, AggregateBacklogs(backlogs))
}

func (rt *WorkLedgerRouter) handleListInbox(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	project := strings.TrimSpace(q.Get("project"))
	refresh := true
	if raw := strings.TrimSpace(q.Get("refresh")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			refresh = b
		}
	}
	includeResolved := false
	if raw := strings.TrimSpace(q.Get("include_resolved")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			includeResolved = b
		}
	}

	if refresh {
		if project == "" {
			_, _ = rt.reconcileBacklogs(r.Context(), "")
		} else if _, ok := rt.projects.GetConfig(project); ok {
			_, _ = rt.reconcileBacklogs(r.Context(), project)
		}
	}

	filter := store.AttentionFilter{
		Project:         project,
		IncludeResolved: includeResolved,
	}
	if k := strings.TrimSpace(q.Get("kind")); k != "" {
		filter.Kind = domain.AttentionKind(strings.ToLower(k))
	}
	if cat := strings.TrimSpace(q.Get("category")); cat != "" {
		filter.Category = domain.AttentionCategory(strings.ToLower(cat))
	}
	if sev := strings.TrimSpace(q.Get("severity")); sev != "" {
		filter.Severity = domain.NormalizeSeverity(sev)
	}

	inboxData, err := rt.planning.ListInboxData(r.Context(), tenantID, filter, project)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	items := inboxData.Items
	waitingByBlocker := inboxData.WaitingByBlocker
	inbox := GroupAttentionInbox(items)
	if len(waitingByBlocker) > 0 {
		itemsByID := make(map[string]domain.AttentionItem, len(items))
		for _, it := range items {
			itemsByID[it.ID] = it
		}
		for i := range inbox.Items {
			if rawItem, ok := itemsByID[inbox.Items[i].ID]; ok {
				if waiting := service.WaitingStoriesForAttentionItem(rawItem, waitingByBlocker); len(waiting) > 0 {
					if rev, ok := domain.ExtractBoundaryProposalReview(rawItem, waiting); ok {
						dto := ToBoundaryProposalReviewDTO(rev)
						inbox.Items[i].BoundaryProposal = &dto
					}
				}
			}
		}
		for gi := range inbox.Groups {
			for ii := range inbox.Groups[gi].Items {
				if rawItem, ok := itemsByID[inbox.Groups[gi].Items[ii].ID]; ok {
					if waiting := service.WaitingStoriesForAttentionItem(rawItem, waitingByBlocker); len(waiting) > 0 {
						if rev, ok := domain.ExtractBoundaryProposalReview(rawItem, waiting); ok {
							dto := ToBoundaryProposalReviewDTO(rev)
							inbox.Groups[gi].Items[ii].BoundaryProposal = &dto
						}
					}
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, inbox)
}

func (rt *WorkLedgerRouter) handleListBoundaryProposals(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	project := strings.TrimSpace(q.Get("project"))
	includeResolved := parseBoolParam(q.Get("include_resolved"))
	reviews, err := rt.governance.ListBoundaryProposalReviews(r.Context(), tenantID, project, includeResolved)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	proposals := make([]BoundaryProposalReviewDTO, 0, len(reviews))
	for _, rev := range reviews {
		proposals = append(proposals, ToBoundaryProposalReviewDTO(rev))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"proposals": proposals,
		"total":     len(proposals),
	})
}

type createInboxRequest struct {
	ID              string         `json:"id"`
	Kind            string         `json:"kind"`
	Title           string         `json:"title"`
	Summary         string         `json:"summary"`
	Source          string         `json:"source"`
	Severity        string         `json:"severity"`
	DecisionMode    string         `json:"decision_mode"`
	DecisionCommand string         `json:"decision_command"`
	WorkstreamID    string         `json:"workstream_id"`
	GateID          string         `json:"gate_id"`
	Project         string         `json:"project"`
	Environment     string         `json:"environment"`
	URL             string         `json:"url"`
	DedupKey        string         `json:"dedup_key"`
	RequiresHuman   *bool          `json:"requires_human"`
	ProdReady       *bool          `json:"prod_ready"`
	Metadata        map[string]any `json:"metadata"`
}

func (rt *WorkLedgerRouter) handleCreateInboxItem(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req createInboxRequest
	if !decodeRequestJSON(w, r, maxInboxCreateBodyBytes, &req, false) {
		return
	}
	item, created, err := rt.planning.CreateInboxItem(r.Context(), tenantID, domain.AttentionItem{
		ID:              strings.TrimSpace(req.ID),
		Kind:            domain.AttentionKind(strings.ToLower(strings.TrimSpace(req.Kind))),
		Title:           req.Title,
		Summary:         req.Summary,
		Source:          req.Source,
		Severity:        domain.NormalizeSeverity(req.Severity),
		DecisionMode:    domain.DecisionMode(strings.TrimSpace(req.DecisionMode)),
		DecisionCommand: req.DecisionCommand,
		WorkstreamID:    domain.WorkstreamID(req.WorkstreamID).Normalized(),
		GateID:          req.GateID,
		Project:         req.Project,
		Environment:     req.Environment,
		URL:             req.URL,
		DedupKey:        req.DedupKey,
		Metadata:        req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}

	var emitRes *EmitResult
	if created && rt.escalations != nil {
		res := rt.escalations.Emit(r.Context(), domain.Escalation{
			ID:            item.ID,
			Kind:          item.Kind,
			Status:        item.Status,
			Severity:      item.Severity,
			Title:         item.Title,
			Summary:       item.Summary,
			Source:        item.Source,
			WorkstreamID:  item.WorkstreamID,
			GateID:        item.GateID,
			Project:       item.Project,
			Environment:   item.Environment,
			URL:           item.URL,
			DedupKey:      item.DedupKey,
			RequiresHuman: req.RequiresHuman,
			ProdReady:     req.ProdReady,
			CreatedAt:     item.CreatedAt,
		}, "created")
		emitRes = &res
	}

	if item.Project != "" {
		if _, ok := rt.projects.GetConfig(item.Project); ok {
			_, _ = rt.projects.Rebuild(r.Context(), item.Project)
		}
	}

	statusCode := http.StatusOK
	if created {
		statusCode = http.StatusCreated
	}
	writeJSON(w, statusCode, map[string]any{
		"item":       toAttentionItemDTO(item, 0, "runtime"),
		"created":    created,
		"escalation": emitRes,
	})
}

func (rt *WorkLedgerRouter) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.DeliveryFilter{
		Project:    strings.TrimSpace(q.Get("project")),
		ChangeName: strings.TrimSpace(q.Get("change")),
		PlanKey:    strings.TrimSpace(q.Get("plan_key")),
		Repository: strings.TrimSpace(q.Get("repository")),
	}
	if src := strings.TrimSpace(q.Get("source")); src != "" {
		filter.Source = domain.DeliverySource(strings.ToLower(src))
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "validation_error", "limit must be a positive integer")
			return
		}
		filter.Limit = n
	}

	delivData, err := rt.planning.ListDeliveriesWithSyncState(r.Context(), tenantID, filter)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	deliveries := delivData.Deliveries
	states := delivData.SyncStates

	delivDTOs := make([]DeliveryDTO, 0, len(deliveries))
	for _, d := range deliveries {
		delivDTOs = append(delivDTOs, toDeliveryDTO(d))
	}
	stateDTOs := make([]ForgeSyncStateDTO, 0, len(states))
	for _, st := range states {
		stateDTOs = append(stateDTOs, toForgeSyncStateDTO(st))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deliveries": delivDTOs,
		"total":      len(delivDTOs),
		"sync_state": stateDTOs,
	})
}

// WorkstreamDTO is the JSON wire representation of a runtime Workstream.
type WorkstreamDTO struct {
	ID          string                  `json:"id"`
	Project     string                  `json:"project"`
	PlanKey     string                  `json:"plan_key"`
	Kind        string                  `json:"kind"`
	Status      domain.WorkstreamStatus `json:"status"`
	Repository  string                  `json:"repository"`
	Branch      string                  `json:"branch"`
	PRRef       string                  `json:"pr_ref"`
	WorkerHost  string                  `json:"worker_host"`
	SessionID   string                  `json:"session_id"`
	Metadata    map[string]any          `json:"metadata"`
	CreatedAt   float64                 `json:"created_at"`
	UpdatedAt   float64                 `json:"updated_at"`
	CompletedAt *float64                `json:"completed_at"`
}

func toWorkstreamDTO(ws domain.Workstream) WorkstreamDTO {
	meta := ws.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	var comp *float64
	if ws.CompletedAt != nil {
		v := timeToUnixFloat(*ws.CompletedAt)
		comp = &v
	}
	return WorkstreamDTO{
		ID:          ws.ID.String(),
		Project:     ws.Project,
		PlanKey:     ws.PlanKey,
		Kind:        ws.Kind,
		Status:      ws.Status,
		Repository:  ws.Repository,
		Branch:      ws.Branch,
		PRRef:       ws.PRRef,
		WorkerHost:  ws.WorkerHost,
		SessionID:   ws.SessionID.String(),
		Metadata:    meta,
		CreatedAt:   timeToUnixFloat(ws.CreatedAt),
		UpdatedAt:   timeToUnixFloat(ws.UpdatedAt),
		CompletedAt: comp,
	}
}

func (rt *WorkLedgerRouter) handleListWorkstreams(w http.ResponseWriter, r *http.Request) {
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.WorkstreamFilter{
		Project: strings.TrimSpace(q.Get("project")),
		PlanKey: strings.TrimSpace(q.Get("plan_key")),
		Kind:    strings.TrimSpace(q.Get("kind")),
	}
	if rawStatus := strings.TrimSpace(q.Get("status")); rawStatus != "" {
		st := domain.WorkstreamStatus(strings.ToLower(rawStatus))
		if !domain.IsValidWorkstreamStatus(st) {
			writeError(w, http.StatusBadRequest, "validation_error", "invalid workstream status filter")
			return
		}
		filter.Status = st
	}
	list, err := rt.planning.ListWorkstreams(r.Context(), tenantID, filter)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	out := make([]WorkstreamDTO, 0, len(list))
	for _, ws := range list {
		out = append(out, toWorkstreamDTO(ws))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"workstreams": out,
		"total":       len(out),
	})
}

// ---------------------------------------------------------------------------
// POST /api/v1/telemetry/client-error
// ---------------------------------------------------------------------------

type clientErrorRequest struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Source  string `json:"source"`
	Path    string `json:"path"`
	Route   string `json:"route"`
	Status  *int   `json:"status"`
	Count   int    `json:"count"`
}

func (rt *WorkLedgerRouter) handleClientError(w http.ResponseWriter, r *http.Request) {
	principal, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
		return
	}

	var req clientErrorRequest
	if !decodeRequestJSON(w, r, maxClientErrorBodyBytes, &req, false) {
		return
	}
	if err := validateClientError(&req); err != nil {
		writeDomainError(w, err)
		return
	}

	actorKey := principal.Key()
	if !rt.allowClientError(actorKey) {
		writeJSON(w, http.StatusAccepted, map[string]any{
			"accepted":  false,
			"throttled": true,
		})
		return
	}

	statusVal := 0
	if req.Status != nil {
		statusVal = *req.Status
	}
	rt.log.Warn("workbench.client_error",
		slog.String("actor", actorKey),
		slog.String("kind", req.Kind),
		slog.String("message", req.Message),
		slog.String("source", req.Source),
		slog.String("path", req.Path),
		slog.String("route", req.Route),
		slog.Int("status", statusVal),
		slog.Int("count", req.Count),
	)
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": true})
}

func validateClientError(req *clientErrorRequest) error {
	req.Kind = strings.TrimSpace(req.Kind)
	if req.Kind == "" {
		req.Kind = "runtime"
	}
	if len(req.Kind) > 64 {
		return domain.NewError(domain.ErrCodeValidation, "kind must be at most 64 characters")
	}
	req.Message = strings.TrimSpace(req.Message)
	if req.Message == "" || len(req.Message) > 512 {
		return domain.NewError(domain.ErrCodeValidation, "message must be between 1 and 512 characters")
	}
	req.Source = strings.TrimSpace(req.Source)
	if len(req.Source) > 256 {
		return domain.NewError(domain.ErrCodeValidation, "source must be at most 256 characters")
	}
	req.Path = strings.TrimSpace(req.Path)
	if len(req.Path) > 256 {
		return domain.NewError(domain.ErrCodeValidation, "path must be at most 256 characters")
	}
	req.Route = strings.TrimSpace(req.Route)
	if len(req.Route) > 256 {
		return domain.NewError(domain.ErrCodeValidation, "route must be at most 256 characters")
	}
	if req.Status != nil && (*req.Status < 0 || *req.Status > 599) {
		return domain.NewError(domain.ErrCodeValidation, "status must be between 0 and 599")
	}
	if req.Count == 0 {
		req.Count = 1
	}
	if req.Count < 1 || req.Count > 1000 {
		return domain.NewError(domain.ErrCodeValidation, "count must be between 1 and 1000")
	}
	return nil
}

func (rt *WorkLedgerRouter) allowClientError(actorKey string) bool {
	now := rt.nowFn().UTC()
	cutoff := now.Add(-clientErrorWindow)

	rt.errMu.Lock()
	defer rt.errMu.Unlock()

	bucket := rt.errWindows[actorKey]
	kept := bucket[:0]
	for _, ts := range bucket {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= clientErrorMaxPerWindow {
		rt.errWindows[actorKey] = kept
		return false
	}
	rt.errWindows[actorKey] = append(kept, now)
	return true
}
