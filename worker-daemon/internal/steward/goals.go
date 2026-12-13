package steward

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// GoalsSchemaVersion is the only supported goals.yaml schema_version.
const GoalsSchemaVersion = 1

// ErrInvalidGoalsYAML indicates a malformed or schema-invalid goals.yaml
// document. It wraps deliverable.ErrGateFailed so Hatchet treats invalid
// operator specs as non-retryable failures.
var ErrInvalidGoalsYAML = fmt.Errorf("%w: invalid goals.yaml", deliverable.ErrGateFailed)

// GoalStatus is the lifecycle state of a goal declared in goals.yaml.
type GoalStatus string

const (
	GoalStatusActive           GoalStatus = "active"
	GoalStatusQueued           GoalStatus = "queued"
	GoalStatusPaused           GoalStatus = "paused"
	GoalStatusDeferredFollowup GoalStatus = "deferred-followup"
	GoalStatusDone             GoalStatus = "done"
)

// Valid reports whether s is one of the five allowed goals.yaml statuses.
func (s GoalStatus) Valid() bool {
	switch s {
	case GoalStatusActive, GoalStatusQueued, GoalStatusPaused, GoalStatusDeferredFollowup, GoalStatusDone:
		return true
	default:
		return false
	}
}

// WorkClass categorizes the autonomy tier and risk boundary of a planned workstream.
type WorkClass string

const (
	WorkClassArchBoundary      WorkClass = workclass.PresetArchBoundary
	WorkClassAutonomousFeature WorkClass = workclass.PresetAutonomousFeature
	WorkClassOpsTriage         WorkClass = workclass.PresetOpsTriage
	WorkClassOpsRepair         WorkClass = workclass.PresetOpsRepair
	WorkClassReleaseSteward    WorkClass = workclass.PresetReleaseSteward
	WorkClassSpecSteward       WorkClass = workclass.PresetSpecSteward
	WorkClassPlannerSteward    WorkClass = workclass.PresetPlannerSteward
	WorkClassResearchSpike     WorkClass = workclass.PresetResearchSpike
	WorkClassUpstreamContrib   WorkClass = workclass.PresetUpstreamContribution
	WorkClassBugfix            WorkClass = workclass.GoalWorkClassBugfix
	WorkClassMaintenance       WorkClass = workclass.GoalWorkClassMaintenance
	WorkClassChore             WorkClass = workclass.GoalWorkClassChore
	WorkClassDocs              WorkClass = workclass.GoalWorkClassDocs
	WorkClassTest              WorkClass = workclass.GoalWorkClassTest
	WorkClassRefactor          WorkClass = workclass.GoalWorkClassRefactor
	WorkClassFeature           WorkClass = workclass.GoalWorkClassFeature
	WorkClassStory             WorkClass = workclass.GoalWorkClassStory
	WorkClassSpecHygiene       WorkClass = workclass.GoalWorkClassSpecHygiene
	WorkClassOps               WorkClass = workclass.GoalWorkClassOps
	WorkClassOpsRemediation    WorkClass = workclass.GoalWorkClassOpsRemediation
	WorkClassDependencyUpdate  WorkClass = workclass.GoalWorkClassDependencyUpdate
)

// Valid reports whether w is a known canonical WorkClass (any pkg/workclass
// preset or goal-planning taxonomy class).
func (w WorkClass) Valid() bool {
	return workclass.IsValidGoalWorkClass(string(w))
}

// DefaultAutonomousWorkClasses returns the default non-boundary work classes
// eligible for autonomous spawning when autonomy_defaults.allowed_work_classes
// is not explicitly restricted. WorkClassArchBoundary is never included.
func DefaultAutonomousWorkClasses() []WorkClass {
	ids := workclass.DefaultAutonomousGoalWorkClasses()
	out := make([]WorkClass, 0, len(ids))
	for _, id := range ids {
		out = append(out, WorkClass(id))
	}
	return out
}

// AutonomyDefaults holds node-wide default guardrails declared in goals.yaml.
type AutonomyDefaults struct {
	DefaultWorkClass    WorkClass   `json:"default_work_class,omitempty"`
	AllowedWorkClasses  []WorkClass `json:"allowed_work_classes,omitempty"`
	RequireApprovalFor  []WorkClass `json:"require_approval_for,omitempty"`
	MaxSpawnsPerTick    *int        `json:"max_spawns_per_tick,omitempty"`
	MaxOpenPRs          *int        `json:"max_open_prs,omitempty"`
	MaxSpawnDepth       *int        `json:"max_spawn_depth,omitempty"`
	FailureCooldown     string      `json:"failure_cooldown,omitempty"`
	RejectionCooldown   string      `json:"rejection_cooldown,omitempty"`
	DryRun              bool        `json:"dry_run,omitempty"`
	ReviewMode          string      `json:"review_mode,omitempty"`
	MainBranchPolicy    string      `json:"main_branch_policy,omitempty"`
	ProdPromotionPolicy string      `json:"prod_promotion_policy,omitempty"`
	ProtectedPathPolicy string      `json:"protected_path_policy,omitempty"`
}

// NodeMetadata holds structured node ownership fields when goals.yaml declares
// `node:` as a mapping (`id`, `role`, `planning_store`, `estate_repo`,
// `upstream_repos`).
type NodeMetadata struct {
	ID            string   `json:"id"`
	Role          string   `json:"role,omitempty"`
	PlanningStore string   `json:"planning_store,omitempty"`
	EstateRepo    string   `json:"estate_repo,omitempty"`
	UpstreamRepos []string `json:"upstream_repos,omitempty"`
}

// Goal represents a single ordered objective declared in goals.yaml.
type Goal struct {
	ID               string     `json:"id"`
	Priority         int        `json:"priority"`
	Status           GoalStatus `json:"status"`
	DefaultWorkClass WorkClass  `json:"default_work_class"`
	Outcome          string     `json:"outcome"`
	LinkedChanges    []string   `json:"linked_changes,omitempty"`
	Title            string     `json:"title,omitempty"`
	Repository       string     `json:"repository,omitempty"`
	Notes            string     `json:"notes,omitempty"`
	MaxSpawns        *int       `json:"max_spawns,omitempty"`
}

// GoalsDocument is the parsed and validated representation of goals.yaml.
type GoalsDocument struct {
	SchemaVersion    int              `json:"schema_version"`
	Node             string           `json:"node"`
	NodeMeta         *NodeMetadata    `json:"node_meta,omitempty"`
	AutonomyDefaults AutonomyDefaults `json:"autonomy_defaults"`
	Goals            []Goal           `json:"goals"`
}

var (
	identifierRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	changeIDRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

// ParseGoalsYAML parses and strictly validates a goals.yaml document using only
// the Go standard library. Unknown fields, duplicate keys, invalid statuses,
// invalid work classes, and schema mismatches return an error wrapping
// ErrInvalidGoalsYAML.
func ParseGoalsYAML(data []byte) (GoalsDocument, error) {
	root, err := parseYAML(data)
	if err != nil {
		return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
	}
	if root.kind != yamlMapping {
		return GoalsDocument{}, fmt.Errorf("%w: root document must be a mapping", ErrInvalidGoalsYAML)
	}

	var doc GoalsDocument
	var sawSchema, sawNode, sawGoals bool

	for _, key := range root.keys {
		node := root.fields[key]
		switch key {
		case "schema_version":
			v, err := node.asInt("schema_version")
			if err != nil {
				return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
			}
			doc.SchemaVersion = v
			sawSchema = true
		case "node":
			if node.kind == yamlMapping {
				meta, err := decodeNodeMetadata(node)
				if err != nil {
					return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
				}
				doc.Node = meta.ID
				doc.NodeMeta = &meta
			} else {
				v, err := node.asString("node")
				if err != nil {
					return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
				}
				doc.Node = strings.TrimSpace(v)
			}
			sawNode = true
		case "autonomy_defaults":
			defaults, err := decodeAutonomyDefaults(node)
			if err != nil {
				return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
			}
			doc.AutonomyDefaults = defaults
		case "goals":
			goals, err := decodeGoals(node)
			if err != nil {
				return GoalsDocument{}, fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
			}
			doc.Goals = goals
			sawGoals = true
		default:
			return GoalsDocument{}, fmt.Errorf("%w: unknown top-level field %q (line %d)", ErrInvalidGoalsYAML, key, node.line)
		}
	}

	if !sawSchema {
		return GoalsDocument{}, fmt.Errorf("%w: schema_version is required", ErrInvalidGoalsYAML)
	}
	if !sawNode {
		return GoalsDocument{}, fmt.Errorf("%w: node is required", ErrInvalidGoalsYAML)
	}
	if !sawGoals {
		return GoalsDocument{}, fmt.Errorf("%w: goals is required", ErrInvalidGoalsYAML)
	}

	// Inherit node default_work_class when a goal omits default_work_class.
	for i := range doc.Goals {
		if doc.Goals[i].DefaultWorkClass == "" && doc.AutonomyDefaults.DefaultWorkClass != "" {
			doc.Goals[i].DefaultWorkClass = doc.AutonomyDefaults.DefaultWorkClass
		}
	}

	if err := doc.Validate(); err != nil {
		return GoalsDocument{}, err
	}
	return doc, nil
}

func decodeAutonomyDefaults(n *yamlNode) (AutonomyDefaults, error) {
	var d AutonomyDefaults
	if n == nil || n.kind == yamlNull {
		return d, nil
	}
	if n.kind != yamlMapping {
		return d, fmt.Errorf("autonomy_defaults (line %d): expected mapping", n.line)
	}
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "default_work_class":
			v, err := f.asString("autonomy_defaults.default_work_class")
			if err != nil {
				return d, err
			}
			d.DefaultWorkClass = WorkClass(strings.TrimSpace(v))
		case "allowed_work_classes":
			items, err := f.asStringSlice("autonomy_defaults.allowed_work_classes")
			if err != nil {
				return d, err
			}
			d.AllowedWorkClasses = make([]WorkClass, 0, len(items))
			for _, it := range items {
				d.AllowedWorkClasses = append(d.AllowedWorkClasses, WorkClass(strings.TrimSpace(it)))
			}
		case "require_approval_for":
			items, err := f.asStringSlice("autonomy_defaults.require_approval_for")
			if err != nil {
				return d, err
			}
			d.RequireApprovalFor = make([]WorkClass, 0, len(items))
			for _, it := range items {
				d.RequireApprovalFor = append(d.RequireApprovalFor, WorkClass(strings.TrimSpace(it)))
			}
		case "max_spawns_per_tick":
			v, err := f.asInt("autonomy_defaults.max_spawns_per_tick")
			if err != nil {
				return d, err
			}
			d.MaxSpawnsPerTick = &v
		case "max_open_prs":
			v, err := f.asInt("autonomy_defaults.max_open_prs")
			if err != nil {
				return d, err
			}
			d.MaxOpenPRs = &v
		case "max_spawn_depth":
			v, err := f.asInt("autonomy_defaults.max_spawn_depth")
			if err != nil {
				return d, err
			}
			d.MaxSpawnDepth = &v
		case "failure_cooldown":
			v, err := f.asString("autonomy_defaults.failure_cooldown")
			if err != nil {
				return d, err
			}
			d.FailureCooldown = strings.TrimSpace(v)
		case "rejection_cooldown":
			v, err := f.asString("autonomy_defaults.rejection_cooldown")
			if err != nil {
				return d, err
			}
			d.RejectionCooldown = strings.TrimSpace(v)
		case "dry_run":
			v, err := f.asBool("autonomy_defaults.dry_run")
			if err != nil {
				return d, err
			}
			d.DryRun = v
		case "review_mode":
			v, err := f.asString("autonomy_defaults.review_mode")
			if err != nil {
				return d, err
			}
			d.ReviewMode = strings.TrimSpace(v)
		case "main_branch_policy":
			v, err := f.asString("autonomy_defaults.main_branch_policy")
			if err != nil {
				return d, err
			}
			d.MainBranchPolicy = strings.TrimSpace(v)
		case "prod_promotion_policy":
			v, err := f.asString("autonomy_defaults.prod_promotion_policy")
			if err != nil {
				return d, err
			}
			d.ProdPromotionPolicy = strings.TrimSpace(v)
		case "protected_path_policy":
			v, err := f.asString("autonomy_defaults.protected_path_policy")
			if err != nil {
				return d, err
			}
			d.ProtectedPathPolicy = strings.TrimSpace(v)
		default:
			return d, fmt.Errorf("autonomy_defaults: unknown field %q (line %d)", key, f.line)
		}
	}
	return d, nil
}

func decodeNodeMetadata(n *yamlNode) (NodeMetadata, error) {
	var m NodeMetadata
	for _, key := range n.keys {
		f := n.fields[key]
		switch key {
		case "id":
			v, err := f.asString("node.id")
			if err != nil {
				return m, err
			}
			m.ID = strings.TrimSpace(v)
		case "role":
			v, err := f.asString("node.role")
			if err != nil {
				return m, err
			}
			m.Role = strings.TrimSpace(v)
		case "planning_store":
			v, err := f.asString("node.planning_store")
			if err != nil {
				return m, err
			}
			m.PlanningStore = strings.TrimSpace(v)
		case "estate_repo":
			v, err := f.asString("node.estate_repo")
			if err != nil {
				return m, err
			}
			m.EstateRepo = strings.TrimSpace(v)
		case "upstream_repos":
			items, err := f.asStringSlice("node.upstream_repos")
			if err != nil {
				return m, err
			}
			m.UpstreamRepos = items
		default:
			return m, fmt.Errorf("node: unknown field %q (line %d)", key, f.line)
		}
	}
	if m.ID == "" {
		return m, fmt.Errorf("node.id is required (line %d)", n.line)
	}
	return m, nil
}

func decodeGoals(n *yamlNode) ([]Goal, error) {
	if n == nil || n.kind == yamlNull {
		return []Goal{}, nil
	}
	if n.kind != yamlSequence {
		return nil, fmt.Errorf("goals (line %d): expected sequence", n.line)
	}
	out := make([]Goal, 0, len(n.items))
	for i, item := range n.items {
		if item == nil || item.kind != yamlMapping {
			line := n.line
			if item != nil {
				line = item.line
			}
			return nil, fmt.Errorf("goals[%d] (line %d): expected mapping", i, line)
		}
		var g Goal
		var sawPriority bool
		for _, key := range item.keys {
			f := item.fields[key]
			fieldPath := fmt.Sprintf("goals[%d].%s", i, key)
			switch key {
			case "id":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.ID = strings.TrimSpace(v)
			case "priority":
				v, err := f.asInt(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Priority = v
				sawPriority = true
			case "status":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Status = GoalStatus(strings.TrimSpace(v))
			case "default_work_class":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.DefaultWorkClass = WorkClass(strings.TrimSpace(v))
			case "outcome":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Outcome = strings.TrimSpace(v)
			case "linked_changes":
				v, err := f.asStringSlice(fieldPath)
				if err != nil {
					return nil, err
				}
				g.LinkedChanges = make([]string, 0, len(v))
				for _, ch := range v {
					g.LinkedChanges = append(g.LinkedChanges, strings.TrimSpace(ch))
				}
			case "title":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Title = strings.TrimSpace(v)
			case "repository":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Repository = strings.TrimSpace(v)
			case "notes":
				v, err := f.asString(fieldPath)
				if err != nil {
					return nil, err
				}
				g.Notes = strings.TrimSpace(v)
			case "max_spawns":
				v, err := f.asInt(fieldPath)
				if err != nil {
					return nil, err
				}
				g.MaxSpawns = &v
			default:
				return nil, fmt.Errorf("goals[%d]: unknown field %q (line %d)", i, key, f.line)
			}
		}
		if !sawPriority {
			return nil, fmt.Errorf("goals[%d] (line %d): priority is required", i, item.line)
		}
		out = append(out, g)
	}
	return out, nil
}

// Validate checks every schema invariant on d.
func (d GoalsDocument) Validate() error {
	if d.SchemaVersion != GoalsSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %d (want %d)", ErrInvalidGoalsYAML, d.SchemaVersion, GoalsSchemaVersion)
	}
	if d.Node == "" || !identifierRE.MatchString(d.Node) {
		return fmt.Errorf("%w: invalid node %q", ErrInvalidGoalsYAML, d.Node)
	}
	if err := d.AutonomyDefaults.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidGoalsYAML, err)
	}

	seenIDs := make(map[string]struct{}, len(d.Goals))
	for i, g := range d.Goals {
		if g.ID == "" || !identifierRE.MatchString(g.ID) {
			return fmt.Errorf("%w: goals[%d]: invalid id %q", ErrInvalidGoalsYAML, i, g.ID)
		}
		if _, dup := seenIDs[g.ID]; dup {
			return fmt.Errorf("%w: goals[%d]: duplicate goal id %q", ErrInvalidGoalsYAML, i, g.ID)
		}
		seenIDs[g.ID] = struct{}{}

		if g.Priority < 0 {
			return fmt.Errorf("%w: goal %q: priority %d must be >= 0", ErrInvalidGoalsYAML, g.ID, g.Priority)
		}
		if !g.Status.Valid() {
			return fmt.Errorf("%w: goal %q: invalid status %q", ErrInvalidGoalsYAML, g.ID, g.Status)
		}
		if g.DefaultWorkClass == "" {
			return fmt.Errorf("%w: goal %q: default_work_class is required", ErrInvalidGoalsYAML, g.ID)
		}
		if !g.DefaultWorkClass.Valid() {
			return fmt.Errorf("%w: goal %q: invalid default_work_class %q", ErrInvalidGoalsYAML, g.ID, g.DefaultWorkClass)
		}
		if strings.TrimSpace(g.Outcome) == "" {
			return fmt.Errorf("%w: goal %q: outcome is required", ErrInvalidGoalsYAML, g.ID)
		}
		if g.MaxSpawns != nil && *g.MaxSpawns < 0 {
			return fmt.Errorf("%w: goal %q: max_spawns %d must be >= 0", ErrInvalidGoalsYAML, g.ID, *g.MaxSpawns)
		}
		seenChanges := make(map[string]struct{}, len(g.LinkedChanges))
		for j, ch := range g.LinkedChanges {
			if ch == "" || strings.Contains(ch, "..") || strings.ContainsAny(ch, "/\\") || !changeIDRE.MatchString(ch) {
				return fmt.Errorf("%w: goal %q: linked_changes[%d] invalid change id %q", ErrInvalidGoalsYAML, g.ID, j, ch)
			}
			if _, dup := seenChanges[ch]; dup {
				return fmt.Errorf("%w: goal %q: duplicate linked_change %q", ErrInvalidGoalsYAML, g.ID, ch)
			}
			seenChanges[ch] = struct{}{}
		}
	}
	return nil
}

// Validate checks every field of AutonomyDefaults.
func (a AutonomyDefaults) Validate() error {
	if a.DefaultWorkClass != "" && !a.DefaultWorkClass.Valid() {
		return fmt.Errorf("autonomy_defaults.default_work_class: invalid work class %q", a.DefaultWorkClass)
	}
	for i, wc := range a.AllowedWorkClasses {
		if !wc.Valid() {
			return fmt.Errorf("autonomy_defaults.allowed_work_classes[%d]: invalid work class %q", i, wc)
		}
	}
	for i, wc := range a.RequireApprovalFor {
		if !wc.Valid() {
			return fmt.Errorf("autonomy_defaults.require_approval_for[%d]: invalid work class %q", i, wc)
		}
	}
	if a.MaxSpawnsPerTick != nil && *a.MaxSpawnsPerTick < 0 {
		return fmt.Errorf("autonomy_defaults.max_spawns_per_tick: %d must be >= 0", *a.MaxSpawnsPerTick)
	}
	if a.MaxOpenPRs != nil && *a.MaxOpenPRs < 0 {
		return fmt.Errorf("autonomy_defaults.max_open_prs: %d must be >= 0", *a.MaxOpenPRs)
	}
	if a.MaxSpawnDepth != nil && *a.MaxSpawnDepth < 0 {
		return fmt.Errorf("autonomy_defaults.max_spawn_depth: %d must be >= 0", *a.MaxSpawnDepth)
	}
	if a.FailureCooldown != "" {
		dur, err := ParseDuration(a.FailureCooldown)
		if err != nil || dur < 0 {
			return fmt.Errorf("autonomy_defaults.failure_cooldown: invalid duration %q", a.FailureCooldown)
		}
	}
	if a.RejectionCooldown != "" {
		dur, err := ParseDuration(a.RejectionCooldown)
		if err != nil || dur < 0 {
			return fmt.Errorf("autonomy_defaults.rejection_cooldown: invalid duration %q", a.RejectionCooldown)
		}
	}
	if a.ReviewMode != "" && a.ReviewMode != "criteria" && a.ReviewMode != "human" {
		return fmt.Errorf("autonomy_defaults.review_mode: unsupported review_mode %q", a.ReviewMode)
	}
	return nil
}

// ParseDuration parses a Go duration string (e.g. "30m", "2h") and also accepts
// day suffixes such as "7d" or "1d12h".
func ParseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty duration")
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("negative duration %q", raw)
	}
	if daysStr, rest, ok := strings.Cut(s, "d"); ok {
		days, err := strconv.Atoi(daysStr)
		if err != nil || days < 0 {
			return 0, fmt.Errorf("invalid day duration %q", raw)
		}
		total := time.Duration(days) * 24 * time.Hour
		if rest != "" {
			extra, err := time.ParseDuration(rest)
			if err != nil || extra < 0 {
				return 0, fmt.Errorf("invalid duration suffix %q", raw)
			}
			total += extra
		}
		return total, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("invalid duration %q", raw)
	}
	return d, nil
}

// ActiveGoalsOrdered returns only goals with status == GoalStatusActive, sorted
// by Priority ascending (lower integer = higher priority) while preserving
// goals.yaml declaration order on ties. Paused, deferred-followup, queued, and
// done goals are excluded.
func (d GoalsDocument) ActiveGoalsOrdered() []Goal {
	active := make([]Goal, 0, len(d.Goals))
	for _, g := range d.Goals {
		if g.Status == GoalStatusActive {
			active = append(active, g)
		}
	}
	slices.SortStableFunc(active, func(a, b Goal) int {
		if a.Priority < b.Priority {
			return -1
		}
		if a.Priority > b.Priority {
			return 1
		}
		return 0
	})
	return active
}
