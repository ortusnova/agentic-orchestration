package apihttp

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ProjectConfig declares one read-only project backed by an optional local
// OpenSpec store checkout and CNPG api_store.
type ProjectConfig struct {
	Slug       string `json:"slug"`
	Name       string `json:"name"`
	StorePath  string `json:"store_path"`
	Repository string `json:"repository,omitempty"`
}

// ProjectsFromWorkClassCatalog builds a declarative project list from a
// workclass.Catalog's planning_store binding and an optional local --spec-store
// checkout path.
func ProjectsFromWorkClassCatalog(cat *workclass.Catalog, specStorePath string) []ProjectConfig {
	storePath := strings.TrimSpace(specStorePath)
	repo := ""
	if cat != nil {
		if ps := cat.PlanningStore(); ps != nil {
			repo = strings.TrimSpace(ps.Repo)
		}
	}
	if storePath == "" && repo == "" {
		return nil
	}
	slug := "default"
	name := "Default"
	if repo != "" {
		if _, repoName, ok := ParseRepoSlug(repo); ok {
			slug = normalizeProjectSlug(repoName)
			name = repoName
		}
	} else if base := filepath.Base(filepath.Clean(storePath)); base != "" && base != "." && base != string(filepath.Separator) {
		slug = normalizeProjectSlug(base)
		name = base
	}
	return []ProjectConfig{{
		Slug:       slug,
		Name:       name,
		StorePath:  storePath,
		Repository: repo,
	}}
}

func normalizeProjectSlug(raw string) string {
	low := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	lastDash := false
	for _, r := range low {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			lastDash = false
		case !lastDash && b.Len() > 0:
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "default"
	}
	return out
}

// HatchetWorker describes one live Hatchet worker host for the fleet projection.
type HatchetWorker struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Status   string   `json:"status"`
	Slots    int      `json:"slots"`
	Active   int      `json:"active"`
	Labels   []string `json:"labels,omitempty"`
	LastSeen *float64 `json:"last_seen"`
}

// HatchetRun describes one recent Hatchet workflow run for the graph/fleet projection.
type HatchetRun struct {
	ID           string   `json:"id"`
	WorkflowID   string   `json:"workflow_id,omitempty"`
	WorkflowName string   `json:"workflow_name,omitempty"`
	Status       string   `json:"status"`
	PlanKey      string   `json:"plan_key,omitempty"`
	WorkerID     string   `json:"worker_id,omitempty"`
	WorkerName   string   `json:"worker_name,omitempty"`
	StartedAt    *float64 `json:"started_at,omitempty"`
	FinishedAt   *float64 `json:"finished_at,omitempty"`
	Error        string   `json:"error,omitempty"`
}

// HatchetReader reads live Hatchet workers and recent workflow runs without
// coupling api_http to any specific Hatchet SDK transport.
type HatchetReader interface {
	ListWorkers(ctx context.Context) ([]HatchetWorker, error)
	ListRuns(ctx context.Context, limit int) ([]HatchetRun, error)
}

// ProjectGraphStore defines the tenant-scoped Unit-of-Work store contract used
// to build a project's MergedGraph and ProjectSummary. *store.Store satisfies
// this interface directly.
type ProjectGraphStore interface {
	BacklogStore
}

// ---------------------------------------------------------------------------
// Go MergedGraph, ProjectSummary, Home, and Fleet Wire DTOs
// matching workbench/frontend/src/lib/{types.ts,home.ts,fleet.ts}
// ---------------------------------------------------------------------------

// ProjectSummary matches frontend ProjectSummary for GET /api/projects.
type ProjectSummary struct {
	ID            int     `json:"id"`
	Slug          string  `json:"slug"`
	Name          string  `json:"name"`
	StorePath     string  `json:"store_path"`
	Repository    string  `json:"repository,omitempty"`
	CreatedAt     float64 `json:"created_at"`
	Valid         bool    `json:"valid"`
	Errors        int     `json:"errors"`
	Epics         int     `json:"epics"`
	Stories       int     `json:"stories"`
	SessionActive bool    `json:"session_active"`
}

// MergedGraphRuntime matches frontend Runtime on GraphNode.
type MergedGraphRuntime struct {
	Status    string  `json:"status"` // running | retrying | budget_held
	Stage     *string `json:"stage,omitempty"`
	SessionID *string `json:"session_id,omitempty"`
	Holder    *string `json:"holder,omitempty"`
	Watchable bool    `json:"watchable"`
}

// MergedGraphRunState matches frontend RunState on GraphNode.
type MergedGraphRunState struct {
	Status    string   `json:"status"` // running | stuck | waiting | pull
	Worker    *string  `json:"worker"`
	Slot      *int     `json:"slot"`
	Why       string   `json:"why"`
	Release   *string  `json:"release"`
	Kind      *string  `json:"kind"`
	Action    *string  `json:"action"`
	Phase     *string  `json:"phase"`
	Step      *string  `json:"step"`
	StartedAt *float64 `json:"started_at,omitempty"`
}

// MergedGraphApprovedBy matches frontend GraphNode.approved_by.
type MergedGraphApprovedBy struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

// MergedDeliveryPull matches frontend DeliveryPull.
type MergedDeliveryPull struct {
	Ref            string  `json:"ref"`
	State          string  `json:"state"`
	URL            string  `json:"url"`
	MergeCommit    *string `json:"merge_commit"`
	MergeCommitURL *string `json:"merge_commit_url"`
	MergedAt       *string `json:"merged_at"`
	Reason         *string `json:"reason"`
	Attribution    *string `json:"attribution,omitempty"`
	Source         *string `json:"source,omitempty"`
	ForgeKind      *string `json:"forge_kind,omitempty"`
	HeadBranch     *string `json:"head_branch,omitempty"`
	PRTitle        *string `json:"pr_title,omitempty"`
}

// MergedDelivery matches frontend Delivery on GraphNode.
type MergedDelivery struct {
	State string               `json:"state"` // delivered | unconfirmed
	Pulls []MergedDeliveryPull `json:"pulls"`
}

// MergedGraphNode matches frontend GraphNode in workbench/frontend/src/lib/types.ts.
type MergedGraphNode struct {
	ID                 string                 `json:"id,omitempty"`
	PlanKey            string                 `json:"plan_key"`
	Kind               string                 `json:"kind"` // epic | story
	Change             string                 `json:"change"`
	Title              string                 `json:"title"`
	Body               string                 `json:"body,omitempty"`
	Approval           *string                `json:"approval"` // approved | draft | unplanned | null
	HasSpec            *bool                  `json:"has_spec"`
	Depth              int                    `json:"depth"`
	DeliverableKind    *string                `json:"deliverable_kind"`
	Covers             []string               `json:"covers"`
	AcceptanceCriteria []string               `json:"acceptance_criteria"`
	Status             string                 `json:"status"` // draft | synced | orphaned
	Tracker            any                    `json:"tracker"`
	Runtime            *MergedGraphRuntime    `json:"runtime"`
	RunState           *MergedGraphRunState   `json:"run_state,omitempty"`
	PlanStatus         *string                `json:"plan_status,omitempty"`
	ApprovedBy         *MergedGraphApprovedBy `json:"approved_by,omitempty"`
	ApprovedAt         *float64               `json:"approved_at,omitempty"`
	Review             string                 `json:"review,omitempty"`
	Supersedes         *string                `json:"supersedes,omitempty"`
	State              string                 `json:"state,omitempty"`
	Delivery           *MergedDelivery        `json:"delivery,omitempty"`
}

// MergedFleetWorker represents one Hatchet worker in the frontend Fleet schema.
type MergedFleetWorker struct {
	Name       string   `json:"name"`
	Remote     bool     `json:"remote"`
	LastSeen   *float64 `json:"last_seen"`
	Slots      int      `json:"slots"`
	SlotsKnown bool     `json:"slots_known"`
	Busy       int      `json:"busy"`
	Verdict    string   `json:"verdict"` // moving | idle | draining | stuck
	Reasons    []any    `json:"reasons"`
	Lanes      []any    `json:"lanes"`
	Jobs       []any    `json:"jobs"`
	Stuck      []any    `json:"stuck"`
	Waits      []any    `json:"waits"`
	Next       []any    `json:"next"`
	Unmanaged  []any    `json:"unmanaged"`
	Draining   any      `json:"draining"`
	Labels     []string `json:"labels,omitempty"`
}

// MergedFleet matches frontend Fleet populated from Hatchet workers & runs.
type MergedFleet struct {
	GeneratedAt float64             `json:"generated_at"`
	Workers     []MergedFleetWorker `json:"workers"`
	Pulls       []any               `json:"pulls"`
	Runs        []HatchetRun        `json:"runs,omitempty"`
	Error       string              `json:"error,omitempty"`
}

// MergedHomeDelivery matches frontend HomeDelivery in home.ts.
type MergedHomeDelivery struct {
	ID             int64   `json:"id"`
	Project        string  `json:"project"`
	PlanKey        string  `json:"plan_key"`
	Change         string  `json:"change"`
	Story          string  `json:"story"`
	Label          string  `json:"label"`
	StoryTitle     string  `json:"story_title"`
	ForgeKind      string  `json:"forge_kind"`
	Repository     string  `json:"repository"`
	PRNumber       int     `json:"pr_number"`
	PRRef          string  `json:"pr_ref"`
	PRURL          *string `json:"pr_url"`
	PRTitle        string  `json:"pr_title"`
	HeadBranch     string  `json:"head_branch"`
	MergeCommitSHA *string `json:"merge_commit_sha"`
	CommitShort    *string `json:"commit_short"`
	CommitURL      *string `json:"commit_url"`
	Attribution    string  `json:"attribution"`
	Source         string  `json:"source"`
	MergedAt       *string `json:"merged_at"`
	RecordedAt     float64 `json:"recorded_at"`
}

// MergedHomeDoc matches the active fields of frontend HomeDoc in home.ts.
type MergedHomeDoc struct {
	Version        int                  `json:"version"`
	GeneratedAt    float64              `json:"generated_at"`
	Plan           map[string]any       `json:"plan"`
	StoryProgress  string               `json:"story_progress"`
	Deliveries     []MergedHomeDelivery `json:"deliveries"`
	GoalsDrift     *openspec.GoalsDrift `json:"goals_drift"`
	AttentionInbox *AttentionInbox      `json:"attention_inbox"`
	NeedsPerson    map[string]any       `json:"needs_person"`
}

// MergedGraph matches frontend MergedGraph in workbench/frontend/src/lib/types.ts.
type MergedGraph struct {
	Version          int                   `json:"version"`
	GeneratedAt      float64               `json:"generated_at"`
	Nodes            []MergedGraphNode     `json:"nodes"`
	Parents          []openspec.ParentEdge `json:"parents"`
	Blocks           []openspec.BlockEdge  `json:"blocks"`
	UnplannedChanges []string              `json:"unplanned_changes"`
	Validation       MergedGraphValidation `json:"validation"`
	Sync             *SyncStatus           `json:"sync"`
	Home             *MergedHomeDoc        `json:"home"`
	Fleet            *MergedFleet          `json:"fleet"`
}

// ---------------------------------------------------------------------------
// ProjectRegistry & SSE Hub
// ---------------------------------------------------------------------------

// ProjectRegistryConfig configures the declarative read-only project registry.
type ProjectRegistryConfig struct {
	Projects          []ProjectConfig
	Store             ProjectGraphStore
	PlanSyncStore     store.TenantTxRunner
	TenantID          domain.TenantID
	MultiTenant       bool
	Hatchet           HatchetReader
	HeartbeatInterval time.Duration
	Now               func() time.Time
	Logger            *slog.Logger
}

type projectState struct {
	id         int
	cfg        ProjectConfig
	syncer     *store.PlanSyncer
	createdAt  time.Time
	mu         sync.RWMutex
	version    int
	lastVal    *openspec.ValidationResult
	graph      MergedGraph
	syncStatus SyncStatus
	subs       map[chan MergedGraph]domain.TenantID
}

// ProjectRegistry manages declarative read-only projects, Go MergedGraph
// computation, PlanSync retry triggers, and live SSE event fan-out.
type ProjectRegistry struct {
	store           ProjectGraphStore
	planSyncStore   store.TenantTxRunner
	hatchet         HatchetReader
	defaultTenantID domain.TenantID
	multiTenant     bool
	heartbeat       time.Duration
	nowFn           func() time.Time
	log             *slog.Logger

	mu       sync.RWMutex
	order    []string
	projects map[string]*projectState
}

// NewProjectRegistry validates cfg and initializes declarative read-only projects.
func NewProjectRegistry(cfg ProjectRegistryConfig) (*ProjectRegistry, error) {
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = defaultSSEHeartbeatInterval
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	defaultTenant := cfg.TenantID.Normalized()
	if cfg.MultiTenant {
		defaultTenant = ""
	} else if defaultTenant.IsEmpty() {
		defaultTenant = domain.DefaultTenantID
	}
	reg := &ProjectRegistry{
		store:           cfg.Store,
		planSyncStore:   cfg.PlanSyncStore,
		hatchet:         cfg.Hatchet,
		defaultTenantID: defaultTenant,
		multiTenant:     cfg.MultiTenant,
		heartbeat:       hb,
		nowFn:           nowFn,
		log:             log,
		projects:        make(map[string]*projectState, len(cfg.Projects)),
	}

	now := nowFn().UTC()
	for idx, pc := range cfg.Projects {
		slug := normalizeProjectSlug(pc.Slug)
		if _, dup := reg.projects[slug]; dup {
			return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("duplicate project slug %q", slug))
		}
		name := strings.TrimSpace(pc.Name)
		if name == "" {
			name = slug
		}
		cleanCfg := ProjectConfig{
			Slug:       slug,
			Name:       name,
			StorePath:  strings.TrimSpace(pc.StorePath),
			Repository: strings.TrimSpace(pc.Repository),
		}
		var syncer *store.PlanSyncer
		syncState := SyncStatus{State: "disabled"}
		if cleanCfg.StorePath != "" && cfg.PlanSyncStore != nil && !defaultTenant.IsEmpty() {
			var err error
			syncer, err = store.NewPlanSyncer(cfg.PlanSyncStore, store.PlanSyncConfig{
				TenantID:  defaultTenant,
				Project:   slug,
				StoreRoot: cleanCfg.StorePath,
				Logger:    log,
				Now:       nowFn,
			})
			if err != nil {
				return nil, err
			}
			syncState = SyncStatus{State: "idle"}
		} else if cleanCfg.StorePath != "" {
			syncState = SyncStatus{State: "idle"}
		}

		ps := &projectState{
			id:         idx + 1,
			cfg:        cleanCfg,
			syncer:     syncer,
			createdAt:  now,
			syncStatus: syncState,
			subs:       make(map[chan MergedGraph]domain.TenantID),
			graph:      emptyMergedGraph(now),
		}
		reg.projects[slug] = ps
		reg.order = append(reg.order, slug)
	}
	return reg, nil
}

// Slugs returns all registered project slugs in declaration order.
func (r *ProjectRegistry) Slugs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.order...)
}

// GetConfig returns the declarative ProjectConfig for slug (or the first
// project when slug is empty).
func (r *ProjectRegistry) GetConfig(slug string) (ProjectConfig, bool) {
	ps, ok := r.lookup(slug)
	if !ok {
		return ProjectConfig{}, false
	}
	return ps.cfg, true
}

// ResolveForTenant verifies that project (or the tenant's first project when
// empty) is accessible to tenantID, checking tenant DB projects in multi-tenant
// mode before falling back to declarative store configs.
func (r *ProjectRegistry) ResolveForTenant(ctx context.Context, tenantID domain.TenantID, slug string) (ProjectConfig, bool) {
	trimmed := strings.TrimSpace(slug)
	if r.multiTenant && r.store != nil {
		var dbProjects []domain.ProjectRecord
		var dbRepos []domain.RepositoryRecord
		_ = r.store.Read(ctx, tenantID, func(repos store.Repos) error {
			var err error
			dbProjects, err = repos.Catalog.ListProjects(ctx, store.ProjectFilter{})
			if err != nil {
				return err
			}
			dbRepos, _ = repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
			return nil
		})
		if len(dbProjects) > 0 {
			for _, p := range dbProjects {
				if trimmed == "" || p.Slug == trimmed || p.ID == trimmed {
					cfg := ProjectConfig{
						Slug: p.Slug,
						Name: p.Name,
					}
					if decl, ok := r.lookup(p.Slug); ok && decl.cfg.Slug == p.Slug {
						cfg.StorePath = decl.cfg.StorePath
						cfg.Repository = decl.cfg.Repository
					}
					if cfg.Repository == "" {
						for _, repo := range dbRepos {
							if repo.ProjectID == p.ID {
								if owner, name, ok := ParseRepoSlug(repo.Slug); ok {
									cfg.Repository = owner + "/" + name
									break
								}
							}
						}
					}
					return cfg, true
				}
			}
			// Tenant has DB projects registered; refuse access to unregistered slugs.
			return ProjectConfig{}, false
		}
	}
	return r.GetConfig(trimmed)
}

func (r *ProjectRegistry) lookup(slug string) (*projectState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	trimmed := strings.TrimSpace(slug)
	if trimmed == "" {
		if len(r.order) == 0 {
			return nil, false
		}
		return r.projects[r.order[0]], true
	}
	ps, ok := r.projects[trimmed]
	return ps, ok
}

// ---------------------------------------------------------------------------
// DAG/Graph, Fleet & Home Projections
// ---------------------------------------------------------------------------

func (r *ProjectRegistry) buildMergedGraph(ctx context.Context, ps *projectState, valRes *openspec.ValidationResult) (MergedGraph, error) {
	now := r.nowFn().UTC()
	nowFloat := timeToUnixFloat(now)
	slug := ps.cfg.Slug

	graph := emptyMergedGraph(now)
	ps.mu.RLock()
	syncCopy := ps.syncStatus
	ps.mu.RUnlock()
	graph.Sync = &syncCopy

	var stories []domain.Story
	var deliveries []domain.Delivery
	var workstreams []domain.Workstream
	var attentionItems []domain.AttentionItem
	var audits []domain.ApprovalRecord
	var deps []domain.StoryDependency

	if r.store != nil {
		tenantID, err := tenantIDFromContext(ctx, r.defaultTenantID)
		if err != nil {
			return MergedGraph{}, err
		}
		if err := r.store.Read(ctx, tenantID, func(repos store.Repos) error {
			var readErr error
			if stories, readErr = repos.Work.ListStories(ctx, store.StoryFilter{Project: slug, Limit: 2000}); readErr != nil {
				return readErr
			}
			if deliveries, readErr = repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{Project: slug, Limit: 200}); readErr != nil {
				return readErr
			}
			if workstreams, readErr = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{Project: slug}); readErr != nil {
				return readErr
			}
			if attentionItems, readErr = repos.Execution.ListAttentionItems(ctx, store.AttentionFilter{Project: slug, IncludeResolved: false}); readErr != nil {
				return readErr
			}
			if audits, readErr = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{Limit: 2000}); readErr != nil {
				return readErr
			}
			if valRes == nil || valRes.Graph == nil {
				deps, _ = repos.Work.ListStoryDependencies(ctx, "")
			}
			return nil
		}); err != nil {
			return MergedGraph{}, err
		}
	}

	// Fetch live Hatchet workers & runs via HatchetReader (degrading gracefully on error).
	var hatchetWorkers []HatchetWorker
	var hatchetRuns []HatchetRun
	var hatchetErr string
	if r.hatchet != nil {
		if ws, err := r.hatchet.ListWorkers(ctx); err != nil {
			hatchetErr = err.Error()
		} else {
			hatchetWorkers = ws
		}
		if runs, err := r.hatchet.ListRuns(ctx, 100); err != nil {
			if hatchetErr == "" {
				hatchetErr = err.Error()
			}
		} else {
			hatchetRuns = runs
		}
	}

	// Index stories, latest approvals, deliveries, and active runs by plan_key / story ID.
	storyByPlanKey := make(map[string]domain.Story, len(stories))
	for _, st := range stories {
		if pk := strings.ToLower(strings.TrimSpace(st.PlanKey)); pk != "" {
			storyByPlanKey[pk] = st
		}
	}
	latestApprovalByStory := make(map[string]domain.ApprovalRecord)
	for _, rec := range audits {
		if rec.StoryID != "" && rec.Decision == domain.DecisionApprove {
			latestApprovalByStory[rec.StoryID] = rec
		}
	}
	deliveriesByPlanKey := make(map[string][]domain.Delivery)
	for _, d := range deliveries {
		pk := strings.ToLower(strings.TrimSpace(d.PlanKey))
		if pk != "" {
			deliveriesByPlanKey[pk] = append(deliveriesByPlanKey[pk], d)
		}
	}
	activeWSByPlanKey := make(map[string]domain.Workstream)
	for _, ws := range workstreams {
		if !domain.IsTerminalWorkstreamStatus(ws.Status) && ws.PlanKey != "" {
			activeWSByPlanKey[strings.ToLower(ws.PlanKey)] = ws
		}
	}
	activeRunByPlanKey := make(map[string]HatchetRun)
	for _, run := range hatchetRuns {
		stUpper := strings.ToUpper(strings.TrimSpace(run.Status))
		if (stUpper == "RUNNING" || stUpper == "QUEUED" || stUpper == "PENDING") && strings.TrimSpace(run.PlanKey) != "" {
			activeRunByPlanKey[strings.ToLower(strings.TrimSpace(run.PlanKey))] = run
		}
	}

	if valRes != nil {
		graph.Validation = MergedGraphValidation{
			Valid:  valRes.OK(),
			Errors: nonNilPlanErrors(valRes.Errors),
		}
		if valRes.Graph != nil {
			graph.Parents = append([]openspec.ParentEdge(nil), valRes.Graph.Parents...)
			if graph.Parents == nil {
				graph.Parents = []openspec.ParentEdge{}
			}
			graph.Blocks = append([]openspec.BlockEdge(nil), valRes.Graph.Blocks...)
			if graph.Blocks == nil {
				graph.Blocks = []openspec.BlockEdge{}
			}
			graph.UnplannedChanges = append([]string(nil), valRes.Graph.UnplannedChanges...)
			if graph.UnplannedChanges == nil {
				graph.UnplannedChanges = []string{}
			}

			seenPlanKeys := make(map[string]struct{})
			for _, n := range valRes.Graph.Nodes {
				node := buildMergedNodeFromOpenSpec(n, storyByPlanKey, latestApprovalByStory, deliveriesByPlanKey, activeWSByPlanKey, activeRunByPlanKey)
				graph.Nodes = append(graph.Nodes, node)
				if n.Kind == "story" {
					seenPlanKeys[strings.ToLower(n.PlanKey)] = struct{}{}
				}
			}

			// Include native Postgres stories that do not come from OpenSpec YAML.
			for _, st := range stories {
				if st.Source != domain.StorySourceNative {
					continue
				}
				pk := strings.ToLower(strings.TrimSpace(st.PlanKey))
				if pk != "" {
					if _, exists := seenPlanKeys[pk]; exists {
						continue
					}
				}
				graph.Nodes = append(graph.Nodes, buildMergedNodeFromStory(st, latestApprovalByStory, deliveriesByPlanKey, activeWSByPlanKey, activeRunByPlanKey))
			}
		}
	}

	// If no OpenSpec graph was present, project directly from Postgres stories + dependencies.
	if valRes == nil || valRes.Graph == nil {
		for _, st := range stories {
			graph.Nodes = append(graph.Nodes, buildMergedNodeFromStory(st, latestApprovalByStory, deliveriesByPlanKey, activeWSByPlanKey, activeRunByPlanKey))
		}
		for _, d := range deps {
			graph.Blocks = append(graph.Blocks, openspec.BlockEdge{
				Blocker: d.BlockerID,
				Blocked: d.BlockedID,
			})
		}
	}

	// Build Fleet projection from Hatchet workers & runs.
	fleetWorkers := make([]MergedFleetWorker, 0, len(hatchetWorkers))
	for _, w := range hatchetWorkers {
		verdict := "idle"
		switch strings.ToUpper(strings.TrimSpace(w.Status)) {
		case "INACTIVE", "PAUSED":
			verdict = "draining"
		default:
			if w.Active > 0 {
				verdict = "moving"
			}
		}
		fleetWorkers = append(fleetWorkers, MergedFleetWorker{
			Name:       firstNonEmptyString(w.Name, w.ID),
			Remote:     true,
			LastSeen:   w.LastSeen,
			Slots:      w.Slots,
			SlotsKnown: w.Slots > 0,
			Busy:       w.Active,
			Verdict:    verdict,
			Reasons:    []any{},
			Lanes:      []any{},
			Jobs:       []any{},
			Stuck:      []any{},
			Waits:      []any{},
			Next:       []any{},
			Unmanaged:  []any{},
			Labels:     w.Labels,
		})
	}
	graph.Fleet = &MergedFleet{
		GeneratedAt: nowFloat,
		Workers:     fleetWorkers,
		Pulls:       []any{},
		Runs:        hatchetRuns,
		Error:       hatchetErr,
	}

	// Build Home projection with CNPG deliveries, AttentionInbox, and goals_drift.
	titleByKey := make(map[string]string, len(graph.Nodes))
	for _, n := range graph.Nodes {
		if n.Kind == "story" {
			titleByKey[strings.ToLower(n.PlanKey)] = n.Title
		}
	}
	homeDeliveries := formatHomeDeliveries(deliveries, titleByKey)
	inbox := GroupAttentionInbox(attentionItems)
	var drift *openspec.GoalsDrift
	if valRes != nil && valRes.GoalsDrift != nil && valRes.GoalsDrift.Present {
		cp := *valRes.GoalsDrift
		drift = &cp
	}
	storyProgress := "unknown"
	if len(hatchetWorkers) > 0 || len(workstreams) > 0 {
		storyProgress = "live"
	} else if len(homeDeliveries) > 0 || len(stories) > 0 {
		storyProgress = "last_known"
	}

	graph.Home = &MergedHomeDoc{
		GeneratedAt: nowFloat,
		Plan: map[string]any{
			"valid":     graph.Validation.Valid,
			"errors":    len(graph.Validation.Errors),
			"has_graph": len(graph.Nodes) > 0,
		},
		StoryProgress:  storyProgress,
		Deliveries:     homeDeliveries,
		GoalsDrift:     drift,
		AttentionInbox: &inbox,
		NeedsPerson: map[string]any{
			"total":         inbox.Counts.Total,
			"inbox_total":   inbox.Counts.Total,
			"inbox_runtime": inbox.Counts.ByGroup["runtime"],
			"approve":       inbox.Counts.ByGroup["approve"],
		},
	}

	return graph, nil
}

func buildMergedNodeFromOpenSpec(
	n openspec.GraphNode,
	storyByPlanKey map[string]domain.Story,
	latestApprovalByStory map[string]domain.ApprovalRecord,
	deliveriesByPlanKey map[string][]domain.Delivery,
	activeWSByPlanKey map[string]domain.Workstream,
	activeRunByPlanKey map[string]HatchetRun,
) MergedGraphNode {
	hasSpec := n.HasSpec
	covers := n.Covers
	if covers == nil {
		covers = []string{}
	}
	ac := n.AcceptanceCriteria
	if ac == nil {
		ac = []string{}
	}
	node := MergedGraphNode{
		PlanKey:            n.PlanKey,
		Kind:               n.Kind,
		Change:             n.Change,
		Title:              n.Title,
		Body:               n.Body,
		HasSpec:            &hasSpec,
		Depth:              n.Depth,
		DeliverableKind:    n.DeliverableKind,
		Covers:             covers,
		AcceptanceCriteria: ac,
		Status:             "synced",
		Review:             n.Review,
	}

	if n.Kind != "story" {
		if n.Approval != "" {
			app := n.Approval
			node.Approval = &app
		}
		return node
	}

	pk := strings.ToLower(n.PlanKey)
	st, hasStory := storyByPlanKey[pk]
	if hasStory {
		node.ID = st.ID
		if st.Supersedes != "" {
			sup := st.Supersedes
			node.Supersedes = &sup
		}
		enrichStoryNode(&node, st, latestApprovalByStory, deliveriesByPlanKey[pk], activeWSByPlanKey[pk], activeRunByPlanKey[pk])
	} else {
		app := "draft"
		node.Approval = &app
		ps := "draft"
		if !n.HasSpec {
			ps = "needs_spec"
		}
		if dels := deliveriesByPlanKey[pk]; len(dels) > 0 {
			node.Delivery = buildMergedDelivery(dels)
			ps = "delivered"
		}
		node.PlanStatus = &ps
		node.State = ps
	}
	return node
}

func buildMergedNodeFromStory(
	st domain.Story,
	latestApprovalByStory map[string]domain.ApprovalRecord,
	deliveriesByPlanKey map[string][]domain.Delivery,
	activeWSByPlanKey map[string]domain.Workstream,
	activeRunByPlanKey map[string]HatchetRun,
) MergedGraphNode {
	pk := st.PlanKey
	if pk == "" {
		pk = st.ID
	}
	hasSpec := st.HasSpec
	dk := st.DeliverableKind
	if dk == "" {
		dk = "story"
	}
	covers := st.Covers
	if covers == nil {
		covers = []string{}
	}
	ac := st.AcceptanceCriteria
	if ac == nil {
		ac = []string{}
	}
	node := MergedGraphNode{
		ID:                 st.ID,
		PlanKey:            pk,
		Kind:               "story",
		Change:             st.ChangeName,
		Title:              st.Title,
		Body:               st.Body,
		HasSpec:            &hasSpec,
		Depth:              st.Depth,
		DeliverableKind:    &dk,
		Covers:             covers,
		AcceptanceCriteria: ac,
		Status:             "synced",
		Review:             st.ReviewMode,
	}
	if st.Supersedes != "" {
		sup := st.Supersedes
		node.Supersedes = &sup
	}
	lowPK := strings.ToLower(pk)
	enrichStoryNode(&node, st, latestApprovalByStory, deliveriesByPlanKey[lowPK], activeWSByPlanKey[lowPK], activeRunByPlanKey[lowPK])
	return node
}

func enrichStoryNode(
	node *MergedGraphNode,
	st domain.Story,
	latestApprovalByStory map[string]domain.ApprovalRecord,
	dels []domain.Delivery,
	ws domain.Workstream,
	run HatchetRun,
) {
	approval := "draft"
	switch st.Status {
	case domain.StoryStatusApproved, domain.StoryStatusQueued, domain.StoryStatusRunning, domain.StoryStatusDelivered:
		approval = "approved"
	case domain.StoryStatusDraft, domain.StoryStatusRejected, domain.StoryStatusCanceled:
	}
	node.Approval = &approval

	if rec, ok := latestApprovalByStory[st.ID]; ok {
		node.ApprovedBy = &MergedGraphApprovedBy{
			Name: firstNonEmptyString(rec.PrincipalName, rec.Principal),
			ID:   firstNonEmptyString(rec.PrincipalKey, rec.Principal),
		}
		ts := timeToUnixFloat(rec.CreatedAt)
		node.ApprovedAt = &ts
	}

	if len(dels) > 0 {
		node.Delivery = buildMergedDelivery(dels)
	}

	if run.ID != "" {
		stage := run.WorkflowName
		worker := firstNonEmptyString(run.WorkerName, run.WorkerID)
		node.Runtime = &MergedGraphRuntime{
			Status: "running",
			Stage:  stringPtrIfNotEmpty(stage),
			Holder: stringPtrIfNotEmpty(worker),
		}
		node.RunState = &MergedGraphRunState{
			Status:    "running",
			Worker:    stringPtrIfNotEmpty(worker),
			Why:       "Hatchet workflow run " + run.ID,
			StartedAt: run.StartedAt,
		}
	} else if ws.ID != "" {
		stage := ws.Kind
		node.Runtime = &MergedGraphRuntime{
			Status:    "running",
			Stage:     stringPtrIfNotEmpty(stage),
			SessionID: stringPtrIfNotEmpty(ws.SessionID),
			Holder:    stringPtrIfNotEmpty(ws.WorkerHost),
		}
	}

	planStatus := derivePlanStatus(st, len(dels) > 0, node.Runtime != nil)
	node.PlanStatus = &planStatus
	node.State = string(st.Status)
	if len(dels) > 0 {
		node.State = "delivered"
	}
}

func derivePlanStatus(st domain.Story, hasDelivery, isRunning bool) string {
	if hasDelivery || st.Status == domain.StoryStatusDelivered || len(st.DeliveredBy) > 0 {
		return "delivered"
	}
	switch st.Status {
	case domain.StoryStatusCanceled:
		return "cancelled"
	case domain.StoryStatusRejected:
		return "needs_revision"
	case domain.StoryStatusRunning:
		return "building"
	case domain.StoryStatusQueued:
		return "released"
	case domain.StoryStatusApproved:
		if isRunning {
			return "building"
		}
		return "ready"
	default:
		if st.NeedsReapproval {
			return "needs_rereview"
		}
		return "draft"
	}
}

func buildMergedDelivery(dels []domain.Delivery) *MergedDelivery {
	pulls := make([]MergedDeliveryPull, 0, len(dels))
	for _, d := range dels {
		attr := string(d.Attribution)
		src := string(d.Source)
		fk := string(d.ForgeKind)
		hb := d.HeadBranch
		pt := d.PRTitle
		pulls = append(pulls, MergedDeliveryPull{
			Ref:            d.PRRef,
			State:          "merged",
			URL:            d.PRURL,
			MergeCommit:    stringPtrIfNotEmpty(d.MergeCommitSHA),
			MergeCommitURL: commitURLForDelivery(d),
			MergedAt:       stringPtrIfNotEmpty(d.MergedAt),
			Attribution:    stringPtrIfNotEmpty(attr),
			Source:         stringPtrIfNotEmpty(src),
			ForgeKind:      stringPtrIfNotEmpty(fk),
			HeadBranch:     stringPtrIfNotEmpty(hb),
			PRTitle:        stringPtrIfNotEmpty(pt),
		})
	}
	return &MergedDelivery{
		State: "delivered",
		Pulls: pulls,
	}
}

func formatHomeDeliveries(dels []domain.Delivery, titleByKey map[string]string) []MergedHomeDelivery {
	out := make([]MergedHomeDelivery, 0, len(dels))
	for _, d := range dels {
		title := titleByKey[strings.ToLower(d.PlanKey)]
		if title == "" {
			title = d.PlanKey
		}
		var commitShort *string
		if len(d.MergeCommitSHA) >= 7 {
			s := d.MergeCommitSHA[:7]
			commitShort = &s
		} else if d.MergeCommitSHA != "" {
			s := d.MergeCommitSHA
			commitShort = &s
		}
		out = append(out, MergedHomeDelivery{
			ID:             d.ID,
			Project:        d.Project,
			PlanKey:        d.PlanKey,
			Change:         d.ChangeName,
			Story:          d.StoryID,
			Label:          d.StoryID,
			StoryTitle:     title,
			ForgeKind:      string(d.ForgeKind),
			Repository:     d.Repository,
			PRNumber:       d.PRNumber,
			PRRef:          d.PRRef,
			PRURL:          stringPtrIfNotEmpty(d.PRURL),
			PRTitle:        d.PRTitle,
			HeadBranch:     d.HeadBranch,
			MergeCommitSHA: stringPtrIfNotEmpty(d.MergeCommitSHA),
			CommitShort:    commitShort,
			CommitURL:      commitURLForDelivery(d),
			Attribution:    string(d.Attribution),
			Source:         string(d.Source),
			MergedAt:       stringPtrIfNotEmpty(d.MergedAt),
			RecordedAt:     timeToUnixFloat(d.RecordedAt),
		})
	}
	return out
}

func commitURLForDelivery(d domain.Delivery) *string {
	if d.MergeCommitSHA == "" || d.Repository == "" {
		return nil
	}
	if d.ForgeKind == domain.ForgeKindGitHub {
		u := fmt.Sprintf("https://github.com/%s/commit/%s", d.Repository, d.MergeCommitSHA)
		return &u
	}
	if idx := strings.Index(d.PRURL, "/pulls/"); idx > 0 {
		u := d.PRURL[:idx] + "/commit/" + d.MergeCommitSHA
		return &u
	}
	return nil
}

func emptyMergedGraph(now time.Time) MergedGraph {
	return MergedGraph{
		Version:          0,
		GeneratedAt:      timeToUnixFloat(now),
		Nodes:            []MergedGraphNode{},
		Parents:          []openspec.ParentEdge{},
		Blocks:           []openspec.BlockEdge{},
		UnplannedChanges: []string{},
		Validation:       MergedGraphValidation{Valid: true, Errors: []openspec.PlanError{}, Version: 0},
	}
}

func stringPtrIfNotEmpty(s string) *string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

// ---------------------------------------------------------------------------
// Attention Inbox Grouping (shared by MergedHomeDoc and GET /api/v1/inbox)
// ---------------------------------------------------------------------------

type attentionGroupDef struct {
	id    string
	title string
	kinds []domain.AttentionKind
}

var canonicalAttentionGroups = []attentionGroupDef{
	{
		id:    "runtime",
		title: "Runtime HITL & incidents",
		kinds: []domain.AttentionKind{
			domain.AttentionKindIncidentBrief,
			domain.AttentionKindEscalation,
			domain.AttentionKindHITLGate,
			domain.AttentionKindReleasePromotion,
			domain.AttentionKindArchBoundary,
		},
	},
	{
		id:    "approve",
		title: "Approve",
		kinds: []domain.AttentionKind{domain.AttentionKindDraftApprovalBatch},
	},
	{
		id:    "needs_breakdown",
		title: "Needs breakdown",
		kinds: []domain.AttentionKind{domain.AttentionKindNeedsBreakdown, domain.AttentionKindUnattachedChange},
	},
	{
		id:    "operator_metal",
		title: "Operator / Metal tasks",
		kinds: []domain.AttentionKind{domain.AttentionKindOperatorTask, domain.AttentionKindMetalTask},
	},
	{
		id:    "goals_drift",
		title: "Goals drift",
		kinds: []domain.AttentionKind{domain.AttentionKindGoalsDrift},
	},
}

// AttentionItemDTO matches frontend AttentionItem in workbench/frontend/src/lib/home.ts.
type AttentionItemDTO struct {
	ID               string                     `json:"id"`
	Kind             domain.AttentionKind       `json:"kind"`
	Category         domain.AttentionCategory   `json:"category"`
	Source           string                     `json:"source"`
	Severity         domain.AttentionSeverity   `json:"severity"`
	Title            string                     `json:"title"`
	Summary          string                     `json:"summary"`
	Status           domain.AttentionStatus     `json:"status"`
	DecisionMode     domain.DecisionMode        `json:"decision_mode"`
	DecisionCommand  string                     `json:"decision_command"`
	WorkstreamID     string                     `json:"workstream_id"`
	GateID           string                     `json:"gate_id"`
	Project          string                     `json:"project"`
	Environment      string                     `json:"environment"`
	URL              string                     `json:"url"`
	DedupKey         string                     `json:"dedup_key"`
	Metadata         map[string]any             `json:"metadata"`
	CreatedAt        float64                    `json:"created_at"`
	UpdatedAt        float64                    `json:"updated_at"`
	ResolvedAt       *float64                   `json:"resolved_at"`
	ResolvedBy       *string                    `json:"resolved_by"`
	Resolution       *string                    `json:"resolution"`
	ResolutionReason *string                    `json:"resolution_reason"`
	Rank             int                        `json:"rank"`
	Group            string                     `json:"group"`
	BoundaryProposal *BoundaryProposalReviewDTO `json:"boundary_proposal,omitempty"`
}

// AttentionGroup matches frontend AttentionGroup in home.ts.
type AttentionGroup struct {
	ID    string             `json:"id"`
	Title string             `json:"title"`
	Count int                `json:"count"`
	Items []AttentionItemDTO `json:"items"`
}

// AttentionInboxCounts matches frontend AttentionInbox.counts.
type AttentionInboxCounts struct {
	Total      int            `json:"total"`
	ByGroup    map[string]int `json:"by_group"`
	ByKind     map[string]int `json:"by_kind"`
	BySeverity map[string]int `json:"by_severity"`
	ByCategory map[string]int `json:"by_category"`
}

// AttentionInbox matches frontend AttentionInbox in workbench/frontend/src/lib/home.ts.
type AttentionInbox struct {
	Items  []AttentionItemDTO   `json:"items"`
	Groups []AttentionGroup     `json:"groups"`
	Counts AttentionInboxCounts `json:"counts"`
}

// GroupAttentionInbox deterministically ranks and partitions attention items
// into the five canonical UI inbox groups.
func GroupAttentionInbox(items []domain.AttentionItem) AttentionInbox {
	kindToGroup := make(map[domain.AttentionKind]string)
	for _, g := range canonicalAttentionGroups {
		for _, k := range g.kinds {
			kindToGroup[k] = g.id
		}
	}

	rankedRaw := domain.RankAttentionItems(items)
	ranked := make([]AttentionItemDTO, 0, len(rankedRaw))
	buckets := make(map[string][]AttentionItemDTO, len(canonicalAttentionGroups))
	for _, g := range canonicalAttentionGroups {
		buckets[g.id] = []AttentionItemDTO{}
	}
	byKind := make(map[string]int)
	bySeverity := make(map[string]int)
	byCategory := make(map[string]int)

	for idx, it := range rankedRaw {
		gid, ok := kindToGroup[it.Kind]
		if !ok {
			gid = "runtime"
		}
		dto := toAttentionItemDTO(it, idx+1, gid)
		ranked = append(ranked, dto)
		buckets[gid] = append(buckets[gid], dto)
		byKind[string(it.Kind)]++
		bySeverity[string(it.Severity)]++
		byCategory[string(it.Category)]++
	}

	groups := make([]AttentionGroup, 0, len(canonicalAttentionGroups))
	byGroup := make(map[string]int, len(canonicalAttentionGroups))
	for _, g := range canonicalAttentionGroups {
		grpItems := buckets[g.id]
		groups = append(groups, AttentionGroup{
			ID:    g.id,
			Title: g.title,
			Count: len(grpItems),
			Items: grpItems,
		})
		byGroup[g.id] = len(grpItems)
	}

	return AttentionInbox{
		Items:  ranked,
		Groups: groups,
		Counts: AttentionInboxCounts{
			Total:      len(ranked),
			ByGroup:    byGroup,
			ByKind:     byKind,
			BySeverity: bySeverity,
			ByCategory: byCategory,
		},
	}
}

func toAttentionItemDTO(it domain.AttentionItem, rank int, group string) AttentionItemDTO {
	meta := it.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	var resolvedAt *float64
	if it.ResolvedAt != nil {
		v := timeToUnixFloat(*it.ResolvedAt)
		resolvedAt = &v
	}
	var bpDTO *BoundaryProposalReviewDTO
	if rev, ok := domain.ExtractBoundaryProposalReview(it, nil); ok {
		dto := ToBoundaryProposalReviewDTO(rev)
		bpDTO = &dto
	}
	return AttentionItemDTO{
		ID:               it.ID,
		Kind:             it.Kind,
		Category:         it.Category,
		Source:           it.Source,
		Severity:         it.Severity,
		Title:            it.Title,
		Summary:          it.Summary,
		Status:           it.Status,
		DecisionMode:     it.DecisionMode,
		DecisionCommand:  it.DecisionCommand,
		WorkstreamID:     it.WorkstreamID,
		GateID:           it.GateID,
		Project:          it.Project,
		Environment:      it.Environment,
		URL:              it.URL,
		DedupKey:         it.DedupKey,
		Metadata:         meta,
		CreatedAt:        timeToUnixFloat(it.CreatedAt),
		UpdatedAt:        timeToUnixFloat(it.UpdatedAt),
		ResolvedAt:       resolvedAt,
		ResolvedBy:       stringPtrIfNotEmpty(it.ResolvedBy),
		Resolution:       stringPtrIfNotEmpty(it.Resolution),
		ResolutionReason: stringPtrIfNotEmpty(it.ResolutionReason),
		Rank:             rank,
		Group:            group,
		BoundaryProposal: bpDTO,
	}
}
