package openspec

import (
	"path/filepath"
)

// Validate loads schemas, parses openspec/plan.yaml and every active change's
// breakdown.yaml, checks DAG acyclicity, cross-change ordering, supersedes
// chains, and pure-Go markdown delta-spec covers references, and builds the
// canonical Graph, per-story metadata, tasks.md items, and goals.yaml drift.
func Validate(root string) (*ValidationResult, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	schemas, err := LoadSchemas(absRoot)
	if err != nil {
		return nil, err
	}
	store, err := LoadStore(absRoot, schemas)
	if err != nil {
		return nil, err
	}
	namesFor := MakeNamesFunc(absRoot)

	errs := make([]PlanError, 0, len(store.Errors))
	errs = append(errs, store.Errors...)
	errs = append(errs, CheckGraph(store, namesFor)...)

	drift := DetectGoalsDrift(absRoot, store.Changes)
	if len(errs) > 0 || store.Plan == nil {
		return &ValidationResult{
			Errors:     errs,
			Store:      store,
			GoalsDrift: &drift,
		}, nil
	}

	graph, stories, graphErrs := BuildGraph(store, namesFor, schemas)
	if len(graphErrs) > 0 {
		return &ValidationResult{
			Errors:     graphErrs,
			Store:      store,
			GoalsDrift: &drift,
		}, nil
	}

	tasks := make(map[string][]TaskItem, len(store.Changes))
	for _, c := range store.Changes {
		items, err := ReadTasks(absRoot, c)
		if err != nil {
			return nil, err
		}
		tasks[c] = items
	}

	return &ValidationResult{
		Errors:     []PlanError{},
		Store:      store,
		Graph:      graph,
		Stories:    stories,
		Tasks:      tasks,
		GoalsDrift: &drift,
	}, nil
}
