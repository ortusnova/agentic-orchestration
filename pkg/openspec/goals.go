package openspec

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"go.yaml.in/yaml/v4"
)

var goalsCandidates = []string{"goals.yaml", "openspec/goals.yaml"}

// DetectGoalsDrift compares goals.yaml (or openspec/goals.yaml) against the
// store's active changes, reporting missing_linked_changes,
// done_goal_active_changes, and unlinked_changes.
func DetectGoalsDrift(storeRoot string, activeChanges []string) GoalsDrift {
	chosen := ""
	for _, rel := range goalsCandidates {
		info, err := os.Stat(filepath.Join(storeRoot, filepath.FromSlash(rel)))
		if err == nil && !info.IsDir() {
			chosen = rel
			break
		}
	}
	if chosen == "" {
		return GoalsDrift{
			Present:               false,
			Path:                  nil,
			HasDrift:              false,
			MissingLinkedChanges:  []GoalDriftEntry{},
			DoneGoalActiveChanges: []GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		}
	}

	pathCopy := chosen
	raw, err := os.ReadFile(filepath.Join(storeRoot, filepath.FromSlash(chosen))) // #nosec G304 -- store goals.yaml path
	if err != nil {
		return GoalsDrift{
			Present:               true,
			Path:                  &pathCopy,
			HasDrift:              true,
			Error:                 fmt.Sprintf("read error: %v", err),
			MissingLinkedChanges:  []GoalDriftEntry{},
			DoneGoalActiveChanges: []GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		}
	}

	var parsed any
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		return GoalsDrift{
			Present:               true,
			Path:                  &pathCopy,
			HasDrift:              true,
			Error:                 fmt.Sprintf("not valid YAML: %v", err),
			MissingLinkedChanges:  []GoalDriftEntry{},
			DoneGoalActiveChanges: []GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		}
	}
	doc, ok := normalizeYAML(parsed).(map[string]any)
	if !ok || doc == nil {
		return GoalsDrift{
			Present:               true,
			Path:                  &pathCopy,
			HasDrift:              true,
			Error:                 "goals file must hold a mapping",
			MissingLinkedChanges:  []GoalDriftEntry{},
			DoneGoalActiveChanges: []GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		}
	}

	active := make(map[string]struct{}, len(activeChanges))
	for _, c := range activeChanges {
		if isActiveChangeName(c) {
			active[c] = struct{}{}
		}
	}

	missingLinked := []GoalDriftEntry{}
	doneActive := []GoalDriftEntry{}
	linkedAll := make(map[string]struct{})

	goals, _ := doc["goals"].([]any)
	for _, item := range goals {
		g, ok := item.(map[string]any)
		if !ok {
			continue
		}
		gid := ""
		if v := g["id"]; v != nil {
			gid = fmt.Sprint(v)
		}
		status := ""
		if v := g["status"]; v != nil {
			status = strings.ToLower(strings.TrimSpace(fmt.Sprint(v)))
		}
		rawLinked, hasLinked := g["linked_changes"]
		if !hasLinked {
			rawLinked = g["changes"]
		}
		list, _ := rawLinked.([]any)
		for _, elem := range list {
			change, ok := elem.(string)
			if !ok {
				continue
			}
			linkedAll[change] = struct{}{}
			_, isActive := active[change]
			if status == "done" {
				if isActive {
					doneActive = append(doneActive, GoalDriftEntry{Goal: gid, Status: status, Change: change})
				}
			} else if !isActive {
				missingLinked = append(missingLinked, GoalDriftEntry{Goal: gid, Status: status, Change: change})
			}
		}
	}

	unlinked := []string{}
	for c := range active {
		if _, ok := linkedAll[c]; !ok {
			unlinked = append(unlinked, c)
		}
	}
	sort.Strings(unlinked)

	return GoalsDrift{
		Present:               true,
		Path:                  &pathCopy,
		HasDrift:              len(missingLinked) > 0 || len(doneActive) > 0 || len(unlinked) > 0,
		MissingLinkedChanges:  missingLinked,
		DoneGoalActiveChanges: doneActive,
		UnlinkedChanges:       unlinked,
	}
}
