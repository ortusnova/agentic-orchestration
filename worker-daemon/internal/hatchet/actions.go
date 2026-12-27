package hatchet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

var errNilRegistry = errors.New("hatchet: a step registry is required")

// Action is the Hatchet action name of a workflow's step, e.g.
// "engineering:execute_session".
func Action(namespace, step string) string { return namespace + ":" + step }

// StepFunc runs one step and returns its output, or an error whose type
// Hatchet uses to decide whether to retry.
type StepFunc func(ctx context.Context, in StepInput) (any, error)

// Step is one action a worker runs.
type Step struct {
	Name        string
	Deliverable string
	Step        string
	Run         StepFunc
}

// Registry maps action names to steps.
type Registry struct {
	mu    sync.RWMutex
	steps map[string]Step
}

// NewRegistry returns an empty step registry.
func NewRegistry() *Registry { return &Registry{steps: map[string]Step{}} }

// Register adds steps, refusing duplicates and nameless steps.
func (r *Registry) Register(steps ...Step) error {
	if r == nil {
		return errNilRegistry
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.steps == nil {
		r.steps = map[string]Step{}
	}
	for _, s := range steps {
		if s.Name == "" || s.Run == nil {
			return errors.New("hatchet: a step needs a name and a handler")
		}
		if _, dup := r.steps[s.Name]; dup {
			return fmt.Errorf("hatchet: step %q already registered", s.Name)
		}
		r.steps[s.Name] = s
	}
	return nil
}

// Get returns the step named name.
func (r *Registry) Get(name string) (Step, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.steps[name]
	return s, ok
}

// Names returns the registered action names, sorted.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.steps))
	for name := range r.steps {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}
