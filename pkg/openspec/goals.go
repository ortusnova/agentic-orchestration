package openspec

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

var goalsCandidates = []string{"goals.yaml", "openspec/goals.yaml"}

func isTerminalNonDoneStatus(status string) bool {
	switch status {
	case "cancelled", "canceled", "deferred", "superseded":
		return true
	default:
		return false
	}
}

// DetectGoalsDrift compares goals.yaml (or openspec/goals.yaml) against the
// store's active changes, reporting missing_linked_changes,
// done_goal_active_changes, and unlinked_changes.
func DetectGoalsDrift(storeRoot string, activeChanges []string) GoalsDrift {
	root, err := openStoreRoot(storeRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return GoalsDrift{
				Present:               false,
				Path:                  nil,
				HasDrift:              false,
				MissingLinkedChanges:  []GoalDriftEntry{},
				DoneGoalActiveChanges: []GoalDriftEntry{},
				UnlinkedChanges:       []string{},
			}
		}
		return GoalsDrift{
			Present:               true,
			Path:                  nil,
			HasDrift:              true,
			Error:                 fmt.Sprintf("open store root: %v", err),
			MissingLinkedChanges:  []GoalDriftEntry{},
			DoneGoalActiveChanges: []GoalDriftEntry{},
			UnlinkedChanges:       []string{},
		}
	}
	defer func() { _ = root.Close() }()

	chosen := ""
	for _, rel := range goalsCandidates {
		info, statErr := root.Stat(filepath.FromSlash(rel))
		if statErr == nil && !info.IsDir() {
			chosen = rel
			break
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			pathCopy := rel
			return GoalsDrift{
				Present:               true,
				Path:                  &pathCopy,
				HasDrift:              true,
				Error:                 fmt.Sprintf("read error: %v", statErr),
				MissingLinkedChanges:  []GoalDriftEntry{},
				DoneGoalActiveChanges: []GoalDriftEntry{},
				UnlinkedChanges:       []string{},
			}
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
	raw, err := readRootFileBounded(root, chosen, maxStoreFileBytes)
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

	parsed, err := unmarshalStrictYAML(raw)
	if err != nil {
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
	doc, ok := parsed.(map[string]any)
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
	seenGoalIDs := make(map[string]struct{})

	goals, _ := doc["goals"].([]any)
	for _, item := range goals {
		g, ok := item.(map[string]any)
		if !ok {
			continue
		}
		gid := ""
		if v := g["id"]; v != nil {
			gid = strings.TrimSpace(fmt.Sprint(v))
		}
		if gid != "" {
			if _, dup := seenGoalIDs[gid]; dup {
				return GoalsDrift{
					Present:               true,
					Path:                  &pathCopy,
					HasDrift:              true,
					Error:                 fmt.Sprintf("duplicate goal id %q", gid),
					MissingLinkedChanges:  []GoalDriftEntry{},
					DoneGoalActiveChanges: []GoalDriftEntry{},
					UnlinkedChanges:       []string{},
				}
			}
			seenGoalIDs[gid] = struct{}{}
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
			switch {
			case status == "done":
				if isActive {
					doneActive = append(doneActive, GoalDriftEntry{Goal: gid, Status: status, Change: change})
				}
			case isTerminalNonDoneStatus(status):
				// Terminal non-done goals (cancelled, deferred, superseded) are not
				// expected to keep linked changes active and are not flagged as drift.
			default:
				if !isActive {
					missingLinked = append(missingLinked, GoalDriftEntry{Goal: gid, Status: status, Change: change})
				}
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
