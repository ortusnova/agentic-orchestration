// Package openspec parses and validates Git-versioned OpenSpec planning stores
// (openspec/plan.yaml, openspec/changes/<name>/breakdown.yaml, Draft 2020-12
// JSON schemas, markdown delta specs, tasks.md, and goals.yaml) in pure Go.
//
// It intentionally excludes SSH-signed Git decision walking and forge HTTP
// scraping, which are owned by ao-control IdP RBAC, CNPG Postgres, and forge
// sync.
package openspec

import (
	"fmt"
)

// PlanError is one structured validation problem collected while validating a
// planning store. Its JSON layout matches the workbench/UI error DTO.
type PlanError struct {
	Code        string   `json:"code"`
	Message     string   `json:"message"`
	File        *string  `json:"file"`
	Change      *string  `json:"change"`
	Deliverable *string  `json:"deliverable"`
	Members     []string `json:"members"`
}

func newPlanError(code, message, file, change, deliverable string, members ...string) PlanError {
	var filePtr, changePtr, delivPtr *string
	if file != "" {
		filePtr = &file
	}
	if change != "" {
		changePtr = &change
	}
	if deliverable != "" {
		delivPtr = &deliverable
	}
	if members == nil {
		members = []string{}
	}
	return PlanError{
		Code:        code,
		Message:     message,
		File:        filePtr,
		Change:      changePtr,
		Deliverable: delivPtr,
		Members:     members,
	}
}

// String renders the error in the canonical human-readable format.
func (e PlanError) String() string {
	where := "-"
	if e.File != nil && *e.File != "" {
		where = *e.File
	}
	subject := ""
	switch {
	case e.Change != nil && *e.Change != "" && e.Deliverable != nil && *e.Deliverable != "":
		subject = fmt.Sprintf(" [%s/%s]", *e.Change, *e.Deliverable)
	case e.Change != nil && *e.Change != "":
		subject = fmt.Sprintf(" [%s]", *e.Change)
	}
	return fmt.Sprintf("%s%s: %s: %s", where, subject, e.Code, e.Message)
}

// LoadError reports a store-level failure that prevents loading or validating
// the store (for example, missing or unsupported planning schemas).
type LoadError struct {
	Message string
	Cause   error
}

func (e *LoadError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

func (e *LoadError) Unwrap() error { return e.Cause }

// ScenarioStep is one GIVEN/WHEN/THEN/AND step inside a requirement scenario.
type ScenarioStep struct {
	Keyword string `json:"keyword"`
	Text    string `json:"text"`
}

// Scenario is one #### Scenario: block inside a requirement.
type Scenario struct {
	Name  string         `json:"name"`
	Steps []ScenarioStep `json:"steps"`
}

// Requirement is one parsed requirement from a delta spec (operation "ADDED"
// or "MODIFIED") or base capability spec (operation nil).
type Requirement struct {
	Name      string     `json:"name"`
	Operation *string    `json:"operation"`
	Text      string     `json:"text"`
	Scenarios []Scenario `json:"scenarios"`
}

// ChangeRequirementsResponse matches GET /api/projects/{slug}/changes/{change}/requirements.
type ChangeRequirementsResponse struct {
	Change       string                   `json:"change"`
	Capabilities map[string][]Requirement `json:"capabilities"`
}

// PlanDoc is the parsed openspec/plan.yaml document.
type PlanDoc struct {
	SchemaVersion int               `json:"schema_version"`
	Changes       []PlanChangeEntry `json:"changes"`
}

// PlanChangeEntry is one epic entry in openspec/plan.yaml.
type PlanChangeEntry struct {
	Name      string   `json:"name"`
	DependsOn []string `json:"depends_on"`
}

// BreakdownDoc is the parsed openspec/changes/<change>/breakdown.yaml document.
type BreakdownDoc struct {
	SchemaVersion  int           `json:"schema_version"`
	Status         string        `json:"status,omitempty"`
	Repository     string        `json:"repository,omitempty"`
	ApprovedDigest string        `json:"approved_digest,omitempty"`
	Deliverables   []Deliverable `json:"deliverables"`
}

// Deliverable is one story or enabler in a change's breakdown.yaml.
type Deliverable struct {
	ID                 string   `json:"id"`
	Title              string   `json:"title"`
	Kind               string   `json:"kind"`
	DependsOn          []string `json:"depends_on"`
	Covers             []string `json:"covers"`
	AcceptanceCriteria []string `json:"acceptance_criteria"`
	Notes              string   `json:"notes,omitempty"`
	Review             string   `json:"review,omitempty"`
	Supersedes         string   `json:"supersedes,omitempty"`
	Repository         string   `json:"repository,omitempty"`
	DeliveredBy        []string `json:"delivered_by,omitempty"`
}

// Breakdown holds one validated change breakdown alongside its raw bytes and
// raw YAML maps (used to compute canonical story content digests).
type Breakdown struct {
	Change          string
	File            string
	Raw             []byte
	Doc             BreakdownDoc
	RawDoc          map[string]any
	RawDeliverables []map[string]any
}

// LoadedStore holds every validated planning file read from a store plus any
// read/YAML/schema errors collected along the way.
type LoadedStore struct {
	Root       string
	Changes    []string
	Plan       *PlanDoc
	PlanRaw    []byte
	Breakdowns map[string]*Breakdown
	Errors     []PlanError
}

// Graph is the canonical validated change/story DAG emitted for ao-control
// Postgres ingestion and openspec-plan graph.
type Graph struct {
	SchemaVersion    int          `json:"schema_version"`
	SourceDigest     string       `json:"source_digest"`
	Nodes            []GraphNode  `json:"nodes"`
	Parents          []ParentEdge `json:"parents"`
	Blocks           []BlockEdge  `json:"blocks"`
	UnplannedChanges []string     `json:"unplanned_changes"`
}

// GraphNode is an epic (change) or story (deliverable) node in Graph.
type GraphNode struct {
	PlanKey            string   `json:"plan_key"`
	Kind               string   `json:"kind"`
	Change             string   `json:"change"`
	Title              string   `json:"title"`
	Body               string   `json:"body"`
	Approval           string   `json:"approval"`
	HasSpec            bool     `json:"has_spec"`
	Depth              int      `json:"depth"`
	DeliverableKind    *string  `json:"deliverable_kind"`
	Covers             []string `json:"covers"`
	AcceptanceCriteria []string `json:"acceptance_criteria"`
	Review             string   `json:"review,omitempty"`
	Repository         string   `json:"repository,omitempty"`
}

// ParentEdge links a story node to its parent epic node.
type ParentEdge struct {
	Child  string `json:"child"`
	Parent string `json:"parent"`
}

// BlockEdge records that Blocker must complete before Blocked.
type BlockEdge struct {
	Blocker string `json:"blocker"`
	Blocked string `json:"blocked"`
}

// StoryMeta carries per-story ingestion metadata (content digest, review gate,
// repository, replacement link, and recorded delivery PRs) alongside Graph.
type StoryMeta struct {
	PlanKey     string   `json:"plan_key"`
	Change      string   `json:"change"`
	ID          string   `json:"id"`
	Digest      string   `json:"digest"`
	Review      string   `json:"review"`
	Repository  string   `json:"repository,omitempty"`
	Supersedes  *string  `json:"supersedes"`
	DeliveredBy []string `json:"delivered_by"`
}

// TaskItem is one checklist item parsed from openspec/changes/<change>/tasks.md.
type TaskItem struct {
	Change string  `json:"change"`
	ID     string  `json:"id"`
	Number *string `json:"number"`
	Text   string  `json:"text"`
	Kind   string  `json:"kind"` // defaults to "agent"; any lowercase [tag] such as "operator" or "manual"
	Done   bool    `json:"done"`
	Line   int     `json:"line"`
}

// TaskCountPair holds done/total counts for one task kind.
type TaskCountPair struct {
	Done  int `json:"done"`
	Total int `json:"total"`
}

// TaskCounts summarizes task completion by kind.
type TaskCounts struct {
	Agent    TaskCountPair            `json:"agent"`
	Operator TaskCountPair            `json:"operator"`
	Metal    TaskCountPair            `json:"metal"`
	ByKind   map[string]TaskCountPair `json:"by_kind,omitempty"`
}

// GoalDriftEntry describes one goal-to-change drift record from goals.yaml.
type GoalDriftEntry struct {
	Goal   string `json:"goal"`
	Status string `json:"status"`
	Change string `json:"change"`
}

// GoalsDrift reports drift between goals.yaml (or openspec/goals.yaml) and the
// store's active changes.
type GoalsDrift struct {
	Present               bool             `json:"present"`
	Path                  *string          `json:"path"`
	HasDrift              bool             `json:"has_drift"`
	Error                 string           `json:"error,omitempty"`
	MissingLinkedChanges  []GoalDriftEntry `json:"missing_linked_changes"`
	DoneGoalActiveChanges []GoalDriftEntry `json:"done_goal_active_changes"`
	UnlinkedChanges       []string         `json:"unlinked_changes"`
}

// ValidationResult is the complete outcome of validating an OpenSpec store.
type ValidationResult struct {
	Errors     []PlanError           `json:"errors"`
	Store      *LoadedStore          `json:"-"`
	Graph      *Graph                `json:"graph,omitempty"`
	Stories    map[string]StoryMeta  `json:"stories,omitempty"`
	Tasks      map[string][]TaskItem `json:"tasks,omitempty"`
	GoalsDrift *GoalsDrift           `json:"goals_drift,omitempty"`
}

// OK reports whether validation passed with zero errors.
func (r *ValidationResult) OK() bool {
	return r != nil && len(r.Errors) == 0
}
