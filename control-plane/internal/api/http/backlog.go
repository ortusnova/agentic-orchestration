package apihttp

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

// BacklogStore defines the tenant-scoped Unit-of-Work store contract needed to
// compute backlog projections and reconcile backlog attention items.
// *store.Store implements this interface directly.
type BacklogStore interface {
	store.TenantTxRunner
}

// BacklogStoryItem describes one ready, blocked, or in-progress story in a
// backlog projection.
type BacklogStoryItem struct {
	ID         string             `json:"id"`
	PlanKey    string             `json:"plan_key"`
	Project    string             `json:"project,omitempty"`
	Change     string             `json:"change"`
	Title      string             `json:"title"`
	Kind       string             `json:"kind"`
	Source     domain.StorySource `json:"source"`
	Status     domain.StoryStatus `json:"status"`
	State      string             `json:"state"`
	Approval   string             `json:"approval"`
	HasSpec    bool               `json:"has_spec"`
	Review     string             `json:"review,omitempty"`
	Repository string             `json:"repository,omitempty"`
	BlockedBy  []string           `json:"blocked_by,omitempty"`
	Milestones []string           `json:"milestones"`
}

// BacklogTaskItem describes one unblocked [operator] or [metal] task from
// openspec/changes/<change>/tasks.md.
type BacklogTaskItem struct {
	ID         string   `json:"id"`
	Project    string   `json:"project,omitempty"`
	Change     string   `json:"change"`
	Number     *string  `json:"number"`
	Text       string   `json:"text"`
	Kind       string   `json:"kind"`
	Line       int      `json:"line"`
	Milestones []string `json:"milestones"`
}

// NeedsBreakdownItem describes an active change with zero stories and unchecked tasks.
type NeedsBreakdownItem struct {
	Project        string              `json:"project,omitempty"`
	Change         string              `json:"change"`
	Planned        bool                `json:"planned"`
	Milestones     []string            `json:"milestones"`
	HasBreakdown   bool                `json:"has_breakdown"`
	UncheckedTasks int                 `json:"unchecked_tasks"`
	TotalTasks     int                 `json:"total_tasks"`
	TaskCounts     openspec.TaskCounts `json:"task_counts"`
}

// UnattachedChangeItem describes an active change not attached to any milestone.
type UnattachedChangeItem struct {
	Project      string `json:"project,omitempty"`
	Change       string `json:"change"`
	HasBreakdown bool   `json:"has_breakdown"`
	Stories      int    `json:"stories"`
}

// BacklogProjection is the JSON response for GET /api/v1/backlog/next.
type BacklogProjection struct {
	Project            *string                `json:"project"`
	SourceDigest       string                 `json:"source_digest"`
	Offline            bool                   `json:"offline"`
	Goal               *string                `json:"goal"`
	NextMilestone      *string                `json:"next_milestone"`
	CriticalPath       []string               `json:"critical_path"`
	Milestones         []any                  `json:"milestones"`
	Ready              []BacklogStoryItem     `json:"ready"`
	Blocked            []BacklogStoryItem     `json:"blocked"`
	InProgress         []BacklogStoryItem     `json:"in_progress"`
	NeedsBreakdown     []NeedsBreakdownItem   `json:"needs_breakdown"`
	OperatorTasks      []BacklogTaskItem      `json:"operator_tasks"`
	MetalTasks         []BacklogTaskItem      `json:"metal_tasks"`
	UnattachedChanges  []UnattachedChangeItem `json:"unattached_changes"`
	GoalsDrift         openspec.GoalsDrift    `json:"goals_drift"`
	DeliveriesRecorded []string               `json:"deliveries_recorded"`
	Errors             []openspec.PlanError   `json:"errors,omitempty"`
	Projects           []BacklogProjection    `json:"projects,omitempty"`
}

// EmptyBacklog returns an initialized, non-nil-slice empty BacklogProjection.
func EmptyBacklog(project string) BacklogProjection {
	var projPtr *string
	if p := strings.TrimSpace(project); p != "" {
		projPtr = &p
	}
	return BacklogProjection{
		Project:           projPtr,
		Offline:           true,
		CriticalPath:      []string{},
		Milestones:        []any{},
		Ready:             []BacklogStoryItem{},
		Blocked:           []BacklogStoryItem{},
		InProgress:        []BacklogStoryItem{},
		NeedsBreakdown:    []NeedsBreakdownItem{},
		OperatorTasks:     []BacklogTaskItem{},
		MetalTasks:        []BacklogTaskItem{},
		UnattachedChanges: []UnattachedChangeItem{},
		GoalsDrift: openspec.GoalsDrift{
			Present:               false,
			Path:                  nil,
			HasDrift:              false,
			MissingLinkedChanges:  []openspec.GoalDriftEntry{},
			DoneGoalActiveChanges: []openspec.GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		},
		DeliveriesRecorded: []string{},
	}
}

// ComputeBacklogProjection computes ready, blocked, and in-progress stories
// from api_store (stories + story_dependencies + deliveries + workstreams),
// optionally enriched with validated OpenSpec tasks, needs_breakdown, and
// goals.yaml drift when validationResult is provided.
func ComputeBacklogProjection(
	ctx context.Context,
	st BacklogStore,
	project string,
	validationResult *openspec.ValidationResult,
) (BacklogProjection, error) {
	doc := EmptyBacklog(project)
	if st == nil {
		return doc, nil
	}
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return doc, err
	}
	snap, err := service.NewGovernanceService(st).LoadBacklogSnapshot(ctx, tenantID, project)
	if err != nil {
		return doc, err
	}
	return computeBacklogProjectionFromSnapshot(snap, project, validationResult), nil
}

func computeBacklogProjectionFromRepos(
	ctx context.Context,
	repos store.Repos,
	project string,
	validationResult *openspec.ValidationResult,
) (BacklogProjection, error) {
	snap, err := service.LoadBacklogSnapshotFromRepos(ctx, repos, project)
	if err != nil {
		return EmptyBacklog(project), err
	}
	return computeBacklogProjectionFromSnapshot(snap, project, validationResult), nil
}

func computeBacklogProjectionFromSnapshot(
	snap service.BacklogSnapshot,
	project string,
	validationResult *openspec.ValidationResult,
) BacklogProjection {
	doc := EmptyBacklog(project)

	stories := snap.Stories
	deps := snap.Dependencies
	deliveredKeys := snap.DeliveredPlanKeys
	workstreams := snap.Workstreams

	doc.Offline = len(deliveredKeys) == 0

	// Build active workstream lookup by plan_key.
	activeWS := make(map[string]struct{})
	for _, ws := range workstreams {
		if !domain.IsTerminalWorkstreamStatus(ws.Status) && strings.TrimSpace(ws.PlanKey) != "" {
			activeWS[strings.ToLower(strings.TrimSpace(ws.PlanKey))] = struct{}{}
		}
	}

	// Build story lookup by ID and by plan_key.
	storyByID := make(map[string]domain.Story, len(stories))
	storyByPlanKey := make(map[string]domain.Story, len(stories))
	storiesByChange := make(map[string][]domain.Story)
	for _, s := range stories {
		storyByID[s.ID.String()] = s
		if pk := strings.ToLower(strings.TrimSpace(s.PlanKey)); pk != "" {
			storyByPlanKey[pk] = s
		}
		if s.ChangeName != "" {
			storiesByChange[s.ChangeName] = append(storiesByChange[s.ChangeName], s)
		}
	}

	// Determine delivered, dropped, open, and in-progress story IDs.
	deliveredIDs := make(map[string]struct{})
	droppedIDs := make(map[string]struct{})
	openIDs := make(map[string]struct{})
	inProgressIDs := make(map[string]struct{})
	recordedSet := make(map[string]struct{})

	for _, s := range stories {
		sid := s.ID.String()
		pk := strings.ToLower(strings.TrimSpace(s.PlanKey))
		_, inCNPG := deliveredKeys[pk]
		if inCNPG && pk != "" {
			recordedSet[pk] = struct{}{}
		}
		switch {
		case s.Status == domain.StoryStatusDelivered || len(s.DeliveredBy) > 0 || (pk != "" && inCNPG):
			deliveredIDs[sid] = struct{}{}
		case s.Status == domain.StoryStatusCanceled || s.Status == domain.StoryStatusRejected:
			droppedIDs[sid] = struct{}{}
		default:
			openIDs[sid] = struct{}{}
			if s.Status == domain.StoryStatusRunning || s.Status == domain.StoryStatusQueued {
				inProgressIDs[sid] = struct{}{}
			} else if pk != "" {
				if _, running := activeWS[pk]; running {
					inProgressIDs[sid] = struct{}{}
				}
			}
		}
	}

	// Also include delivered keys not currently mapped to a story in recorded list.
	for pk := range deliveredKeys {
		if _, ok := storyByPlanKey[pk]; ok {
			recordedSet[pk] = struct{}{}
		}
	}
	for pk := range recordedSet {
		doc.DeliveriesRecorded = append(doc.DeliveriesRecorded, pk)
	}
	sort.Strings(doc.DeliveriesRecorded)

	// Build blocker adjacency map for story_dependencies.
	blockersOf := make(map[string][]string)
	epicBlockersOf := make(map[string][]string)
	for _, dep := range deps {
		blockedID := dep.BlockedID.String()
		blockerID := dep.BlockerID.String()
		if dep.Kind == domain.DependencyEpicBlocks {
			epicBlockersOf[blockedID] = append(epicBlockersOf[blockedID], blockerID)
		} else {
			blockersOf[blockedID] = append(blockersOf[blockedID], blockerID)
		}
	}

	// Enrich with OpenSpec validation results when available.
	var nbSet map[string]struct{}
	if validationResult != nil {
		if len(validationResult.Errors) > 0 {
			doc.Errors = append([]openspec.PlanError(nil), validationResult.Errors...)
		}
		if validationResult.Graph != nil {
			doc.SourceDigest = validationResult.Graph.SourceDigest
			for _, edge := range validationResult.Graph.Blocks {
				if !strings.Contains(edge.Blocker, "/") && !strings.Contains(edge.Blocked, "/") {
					epicBlockersOf[edge.Blocked] = append(epicBlockersOf[edge.Blocked], edge.Blocker)
				}
			}
		}
		if validationResult.GoalsDrift != nil {
			doc.GoalsDrift = *validationResult.GoalsDrift
		}

		nbSet = make(map[string]struct{})
		if validationResult.Store != nil {
			plannedSet := make(map[string]struct{})
			if validationResult.Store.Plan != nil {
				for _, ch := range validationResult.Store.Plan.Changes {
					plannedSet[ch.Name] = struct{}{}
				}
			}
			for _, ch := range validationResult.Store.Changes {
				tasks := validationResult.Tasks[ch]
				bd, hasBD := validationResult.Store.Breakdowns[ch]
				delivCount := 0
				if hasBD && bd != nil {
					delivCount = len(bd.Doc.Deliverables)
				}
				unchecked := 0
				for _, t := range tasks {
					if !t.Done {
						unchecked++
					}
				}
				if delivCount == 0 && unchecked > 0 {
					nbSet[ch] = struct{}{}
					_, isPlanned := plannedSet[ch]
					doc.NeedsBreakdown = append(doc.NeedsBreakdown, NeedsBreakdownItem{
						Change:         ch,
						Planned:        isPlanned,
						Milestones:     []string{},
						HasBreakdown:   hasBD,
						UncheckedTasks: unchecked,
						TotalTasks:     len(tasks),
						TaskCounts:     openspec.CountTasks(tasks),
					})
				}
			}
		}
	}

	changeUnfinished := func(changeName string) bool {
		if nbSet != nil {
			if _, needs := nbSet[changeName]; needs {
				return true
			}
		}
		for _, st := range storiesByChange[changeName] {
			if _, isOpen := openIDs[st.ID.String()]; isOpen {
				return true
			}
		}
		return false
	}

	epicAncestorsUnfinished := func(epicID, changeName string) []string {
		visited := make(map[string]struct{})
		var queue []string
		if epicID != "" {
			queue = append(queue, epicBlockersOf[epicID]...)
		}
		if changeName != "" {
			queue = append(queue, epicBlockersOf[changeName]...)
		}
		var blockers []string
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if _, seen := visited[cur]; seen {
				continue
			}
			visited[cur] = struct{}{}
			chName := cur
			if _, after, ok := strings.Cut(cur, ":"); ok {
				chName = after
			}
			if changeUnfinished(chName) {
				blockers = append(blockers, chName)
			}
			queue = append(queue, epicBlockersOf[cur]...)
			if chName != cur {
				queue = append(queue, epicBlockersOf[chName]...)
			}
		}
		sort.Strings(blockers)
		return blockers
	}

	// Partition open stories into in_progress, blocked, and ready.
	for _, s := range stories {
		sid := s.ID.String()
		if _, isOpen := openIDs[sid]; !isOpen {
			continue
		}
		item := backlogItemFromStory(s)

		if _, running := inProgressIDs[sid]; running {
			doc.InProgress = append(doc.InProgress, item)
			continue
		}

		var openBlockers []string
		for _, blockerID := range blockersOf[sid] {
			if _, blockerOpen := openIDs[blockerID]; blockerOpen {
				openBlockers = append(openBlockers, blockerID)
			} else if _, known := storyByID[blockerID]; !known {
				// If a native story declares a blocker ID that hasn't been created/delivered yet,
				// treat it as unresolved unless it's in deliveredKeys.
				if _, deliv := deliveredKeys[strings.ToLower(blockerID)]; !deliv {
					if _, dropped := droppedIDs[blockerID]; !dropped {
						openBlockers = append(openBlockers, blockerID)
					}
				}
			}
		}
		openBlockers = append(openBlockers, epicAncestorsUnfinished(s.EpicID.String(), s.ChangeName)...)
		if len(openBlockers) > 0 {
			item.BlockedBy = dedupSorted(openBlockers)
			doc.Blocked = append(doc.Blocked, item)
			continue
		}

		doc.Ready = append(doc.Ready, item)
	}

	// Collect unblocked [operator] and [metal] tasks from OpenSpec tasks.md.
	if validationResult != nil && validationResult.Store != nil {
		for _, ch := range validationResult.Store.Changes {
			if len(epicAncestorsUnfinished("", ch)) > 0 {
				continue
			}
			for _, t := range validationResult.Tasks[ch] {
				if t.Done || (t.Kind != "operator" && t.Kind != "metal") {
					continue
				}
				entry := BacklogTaskItem{
					ID:         t.ID,
					Change:     t.Change,
					Number:     t.Number,
					Text:       t.Text,
					Kind:       t.Kind,
					Line:       t.Line,
					Milestones: []string{},
				}
				if t.Kind == "operator" {
					doc.OperatorTasks = append(doc.OperatorTasks, entry)
				} else {
					doc.MetalTasks = append(doc.MetalTasks, entry)
				}
			}
		}
	}

	return doc
}

func backlogItemFromStory(s domain.Story) BacklogStoryItem {
	approval := "draft"
	switch s.Status {
	case domain.StoryStatusApproved, domain.StoryStatusQueued, domain.StoryStatusRunning, domain.StoryStatusDelivered:
		approval = "approved"
	case domain.StoryStatusDraft, domain.StoryStatusRejected, domain.StoryStatusCanceled:
	}
	planKey := s.PlanKey
	if planKey == "" {
		planKey = s.ID.String()
	}
	storyKey := s.StoryKey
	if storyKey == "" {
		storyKey = s.ID.String()
	}
	return BacklogStoryItem{
		ID:         storyKey,
		PlanKey:    planKey,
		Project:    s.Project,
		Change:     s.ChangeName,
		Title:      s.Title,
		Kind:       s.DeliverableKind,
		Source:     s.Source,
		Status:     s.Status,
		State:      string(s.Status),
		Approval:   approval,
		HasSpec:    s.HasSpec,
		Review:     s.ReviewMode,
		Repository: s.Repository,
		Milestones: []string{},
	}
}

// ProjectBacklogToAttentionItems converts a project's BacklogProjection into
// attention_items rows ready for store.ReconcileBacklogItems.
func ProjectBacklogToAttentionItems(project string, doc BacklogProjection) []domain.AttentionItem {
	var items []domain.AttentionItem
	proj := strings.TrimSpace(project)

	// 1. goals.yaml <-> changes drift alerts.
	if doc.GoalsDrift.Present && doc.GoalsDrift.HasDrift {
		var parts []string
		if doc.GoalsDrift.Error != "" {
			parts = append(parts, "parse error: "+doc.GoalsDrift.Error)
		}
		if n := len(doc.GoalsDrift.MissingLinkedChanges); n > 0 {
			parts = append(parts, fmt.Sprintf("%d missing linked change(s)", n))
		}
		if n := len(doc.GoalsDrift.DoneGoalActiveChanges); n > 0 {
			parts = append(parts, fmt.Sprintf("%d done goal(s) with active change(s)", n))
		}
		if n := len(doc.GoalsDrift.UnlinkedChanges); n > 0 {
			shown := doc.GoalsDrift.UnlinkedChanges
			if len(shown) > 5 {
				shown = shown[:5]
			}
			parts = append(parts, fmt.Sprintf("%d unlinked active change(s): %s", n, strings.Join(shown, ", ")))
		}
		sev := domain.SeverityMedium
		if doc.GoalsDrift.Error != "" || len(doc.GoalsDrift.MissingLinkedChanges) > 0 || len(doc.GoalsDrift.DoneGoalActiveChanges) > 0 {
			sev = domain.SeverityHigh
		}
		pathLabel := "goals.yaml"
		if doc.GoalsDrift.Path != nil && *doc.GoalsDrift.Path != "" {
			pathLabel = *doc.GoalsDrift.Path
		}
		summary := strings.Join(parts, "; ")
		if summary == "" {
			summary = "goals.yaml does not match active changes"
		}
		items = append(items, domain.AttentionItem{
			ID:           fmt.Sprintf("backlog:%s:goals-drift", proj),
			Kind:         domain.AttentionKindGoalsDrift,
			Category:     domain.AttentionCategoryBacklog,
			Source:       "openspec",
			Severity:     sev,
			Title:        fmt.Sprintf("Goals drift detected in %s", pathLabel),
			Summary:      summary,
			DecisionMode: domain.DecisionModeInformational,
			Project:      proj,
			Metadata: map[string]any{
				"present":                  doc.GoalsDrift.Present,
				"path":                     doc.GoalsDrift.Path,
				"has_drift":                doc.GoalsDrift.HasDrift,
				"error":                    doc.GoalsDrift.Error,
				"missing_linked_changes":   doc.GoalsDrift.MissingLinkedChanges,
				"done_goal_active_changes": doc.GoalsDrift.DoneGoalActiveChanges,
				"unlinked_changes":         doc.GoalsDrift.UnlinkedChanges,
			},
		})
	}

	// 2. Unblocked draft story approval batches.
	draftByChange := make(map[string][]BacklogStoryItem)
	var changeOrder []string
	for _, st := range doc.Ready {
		if st.Status != domain.StoryStatusDraft {
			continue
		}
		ch := st.Change
		if ch == "" {
			ch = "native"
		}
		if _, exists := draftByChange[ch]; !exists {
			changeOrder = append(changeOrder, ch)
		}
		draftByChange[ch] = append(draftByChange[ch], st)
	}
	sort.Strings(changeOrder)
	for _, ch := range changeOrder {
		group := draftByChange[ch]
		keys := make([]string, 0, len(group))
		titles := make(map[string]string, len(group))
		parts := make([]string, 0, len(group))
		for _, s := range group {
			keys = append(keys, s.PlanKey)
			titles[s.PlanKey] = s.Title
			parts = append(parts, fmt.Sprintf("%s: %s", s.PlanKey, s.Title))
		}
		itemID := fmt.Sprintf("backlog:%s:draft-batch:%s", proj, ch)
		items = append(items, domain.AttentionItem{
			ID:              itemID,
			GateID:          itemID,
			Kind:            domain.AttentionKindDraftApprovalBatch,
			Category:        domain.AttentionCategoryBacklog,
			Source:          "openspec",
			Severity:        domain.SeverityMedium,
			Title:           fmt.Sprintf("Approve %d unblocked draft story(s) in %s", len(group), ch),
			Summary:         strings.Join(parts, "; "),
			DecisionMode:    domain.DecisionModeRuntimeHITL,
			DecisionCommand: fmt.Sprintf("ao approve --story %s", keys[0]),
			Project:         proj,
			Metadata: map[string]any{
				"change":       ch,
				"stories":      keys,
				"story_titles": titles,
			},
		})
	}

	// 3. needs_breakdown changes.
	for _, nb := range doc.NeedsBreakdown {
		sev := domain.SeverityMedium
		if nb.Planned {
			sev = domain.SeverityHigh
		}
		items = append(items, domain.AttentionItem{
			ID:           fmt.Sprintf("backlog:%s:needs-breakdown:%s", proj, nb.Change),
			Kind:         domain.AttentionKindNeedsBreakdown,
			Category:     domain.AttentionCategoryBacklog,
			Source:       "openspec",
			Severity:     sev,
			Title:        fmt.Sprintf("Break down change %s (%d unchecked task(s))", nb.Change, nb.UncheckedTasks),
			Summary:      "Zero stories defined in breakdown.yaml",
			DecisionMode: domain.DecisionModeInformational,
			Project:      proj,
			Metadata: map[string]any{
				"change":          nb.Change,
				"planned":         nb.Planned,
				"unchecked_tasks": nb.UncheckedTasks,
				"total_tasks":     nb.TotalTasks,
			},
		})
	}

	// 4. Unblocked [operator] tasks.
	for _, t := range doc.OperatorTasks {
		items = append(items, domain.AttentionItem{
			ID:           fmt.Sprintf("backlog:%s:operator-task:%s", proj, t.ID),
			Kind:         domain.AttentionKindOperatorTask,
			Category:     domain.AttentionCategoryBacklog,
			Source:       "openspec",
			Severity:     domain.SeverityMedium,
			Title:        fmt.Sprintf("[operator] %s: %s", t.ID, t.Text),
			Summary:      fmt.Sprintf("Change %s (tasks.md line %d)", t.Change, t.Line),
			DecisionMode: domain.DecisionModeInformational,
			Project:      proj,
			Metadata: map[string]any{
				"id":     t.ID,
				"change": t.Change,
				"line":   t.Line,
				"kind":   t.Kind,
			},
		})
	}

	// 5. Unblocked [metal] tasks.
	for _, t := range doc.MetalTasks {
		items = append(items, domain.AttentionItem{
			ID:           fmt.Sprintf("backlog:%s:metal-task:%s", proj, t.ID),
			Kind:         domain.AttentionKindMetalTask,
			Category:     domain.AttentionCategoryBacklog,
			Source:       "openspec",
			Severity:     domain.SeverityMedium,
			Title:        fmt.Sprintf("[metal] %s: %s", t.ID, t.Text),
			Summary:      fmt.Sprintf("Change %s (tasks.md line %d)", t.Change, t.Line),
			DecisionMode: domain.DecisionModeInformational,
			Project:      proj,
			Metadata: map[string]any{
				"id":     t.ID,
				"change": t.Change,
				"line":   t.Line,
				"kind":   t.Kind,
			},
		})
	}

	// 6. Unattached changes.
	for _, entry := range doc.UnattachedChanges {
		items = append(items, domain.AttentionItem{
			ID:           fmt.Sprintf("backlog:%s:unattached:%s", proj, entry.Change),
			Kind:         domain.AttentionKindUnattachedChange,
			Category:     domain.AttentionCategoryBacklog,
			Source:       "openspec",
			Severity:     domain.SeverityLow,
			Title:        fmt.Sprintf("Attach change %s to a milestone", entry.Change),
			Summary:      fmt.Sprintf("Active change %s has no milestone attachment", entry.Change),
			DecisionMode: domain.DecisionModeInformational,
			Project:      proj,
			Metadata: map[string]any{
				"change":        entry.Change,
				"has_breakdown": entry.HasBreakdown,
				"stories":       entry.Stories,
			},
		})
	}

	return items
}

// AggregateBacklogs merges per-project BacklogProjections into one top-level
// response matching GET /api/v1/backlog/next.
func AggregateBacklogs(backlogs map[string]BacklogProjection) BacklogProjection {
	if len(backlogs) == 0 {
		out := EmptyBacklog("")
		out.Projects = []BacklogProjection{}
		return out
	}
	if len(backlogs) == 1 {
		for _, only := range backlogs {
			out := only
			out.Projects = []BacklogProjection{only}
			return out
		}
	}

	slugs := make([]string, 0, len(backlogs))
	for slug := range backlogs {
		slugs = append(slugs, slug)
	}
	sort.Strings(slugs)

	out := EmptyBacklog("")
	out.Offline = true
	out.Projects = make([]BacklogProjection, 0, len(slugs))
	delivSet := make(map[string]struct{})
	driftHasErr := false

	for _, slug := range slugs {
		doc := backlogs[slug]
		out.Projects = append(out.Projects, doc)
		if !doc.Offline {
			out.Offline = false
		}
		for _, item := range doc.Ready {
			item.Project = slug
			out.Ready = append(out.Ready, item)
		}
		for _, item := range doc.Blocked {
			item.Project = slug
			out.Blocked = append(out.Blocked, item)
		}
		for _, item := range doc.InProgress {
			item.Project = slug
			out.InProgress = append(out.InProgress, item)
		}
		for _, item := range doc.NeedsBreakdown {
			item.Project = slug
			out.NeedsBreakdown = append(out.NeedsBreakdown, item)
		}
		for _, item := range doc.OperatorTasks {
			item.Project = slug
			out.OperatorTasks = append(out.OperatorTasks, item)
		}
		for _, item := range doc.MetalTasks {
			item.Project = slug
			out.MetalTasks = append(out.MetalTasks, item)
		}
		for _, item := range doc.UnattachedChanges {
			item.Project = slug
			out.UnattachedChanges = append(out.UnattachedChanges, item)
		}
		for _, pk := range doc.DeliveriesRecorded {
			delivSet[pk] = struct{}{}
		}
		if doc.GoalsDrift.Present {
			out.GoalsDrift.Present = true
			if doc.GoalsDrift.Error != "" {
				driftHasErr = true
			}
			out.GoalsDrift.MissingLinkedChanges = append(out.GoalsDrift.MissingLinkedChanges, doc.GoalsDrift.MissingLinkedChanges...)
			out.GoalsDrift.DoneGoalActiveChanges = append(out.GoalsDrift.DoneGoalActiveChanges, doc.GoalsDrift.DoneGoalActiveChanges...)
			for _, u := range doc.GoalsDrift.UnlinkedChanges {
				out.GoalsDrift.UnlinkedChanges = append(out.GoalsDrift.UnlinkedChanges, slug+":"+u)
			}
		}
	}

	out.GoalsDrift.HasDrift = driftHasErr ||
		len(out.GoalsDrift.MissingLinkedChanges) > 0 ||
		len(out.GoalsDrift.DoneGoalActiveChanges) > 0 ||
		len(out.GoalsDrift.UnlinkedChanges) > 0
	for pk := range delivSet {
		out.DeliveriesRecorded = append(out.DeliveriesRecorded, pk)
	}
	sort.Strings(out.DeliveriesRecorded)
	return out
}

func dedupSorted(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, it := range items {
		if _, ok := seen[it]; ok {
			continue
		}
		seen[it] = struct{}{}
		out = append(out, it)
	}
	sort.Strings(out)
	return out
}
