package openspec

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// TasksFile is the per-change checklist filename.
const TasksFile = "tasks.md"

var (
	reTaskItem        = regexp.MustCompile(`^\s*[-*]\s+\[([ xX])\]\s+(.*?)\s*$`)
	reTaskNumber      = regexp.MustCompile(`^(\d+(?:\.\d+)*)\.?\s+`)
	reTaskTagLeading  = regexp.MustCompile(`^\[(metal|operator)\](?:\s+|$)`)
	reTaskTagTrailing = regexp.MustCompile(`\s*\[(metal|operator)\]\s*$`)
)

// ParseTasks parses markdown checklist items from tasks.md content.
// Items tagged with [operator] or [metal] (leading, after item number, or
// trailing) are classified accordingly; all others default to "agent".
func ParseTasks(text, change string) []TaskItem {
	out := []TaskItem{}
	lineno := 0
	for line := range strings.SplitSeq(text, "\n") {
		lineno++
		line = strings.TrimSuffix(line, "\r")
		m := reTaskItem.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		checked := m[1] != " "
		body := m[2]
		kind := "agent"

		if lead := reTaskTagLeading.FindStringSubmatchIndex(body); lead != nil {
			kind = body[lead[2]:lead[3]]
			body = body[lead[1]:]
		}
		var numPtr *string
		if num := reTaskNumber.FindStringSubmatchIndex(body); num != nil {
			n := body[num[2]:num[3]]
			numPtr = &n
			body = body[num[1]:]
		}
		if kind == "agent" {
			if lead := reTaskTagLeading.FindStringSubmatchIndex(body); lead != nil {
				kind = body[lead[2]:lead[3]]
				body = body[lead[1]:]
			}
		}
		if trail := reTaskTagTrailing.FindStringSubmatchIndex(body); trail != nil {
			if kind == "agent" {
				kind = body[trail[2]:trail[3]]
			}
			body = body[:trail[0]]
		}

		suffix := fmt.Sprintf("L%d", lineno)
		if numPtr != nil {
			suffix = *numPtr
		}
		out = append(out, TaskItem{
			Change: change,
			ID:     change + "#" + suffix,
			Number: numPtr,
			Text:   strings.TrimSpace(body),
			Kind:   kind,
			Done:   checked,
			Line:   lineno,
		})
	}
	return out
}

// ReadTasks reads and parses openspec/changes/<change>/tasks.md. A missing file
// returns an empty slice.
func ReadTasks(storeRoot, change string) ([]TaskItem, error) {
	p := filepath.Join(storeRoot, filepath.FromSlash(ChangesDir), change, TasksFile)
	raw, err := os.ReadFile(p) // #nosec G304 -- change tasks.md path under store root
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []TaskItem{}, nil
		}
		return nil, err
	}
	return ParseTasks(string(raw), change), nil
}

// CountTasks aggregates done/total counts by task kind.
func CountTasks(items []TaskItem) TaskCounts {
	var counts TaskCounts
	for _, t := range items {
		switch t.Kind {
		case "operator":
			counts.Operator.Total++
			if t.Done {
				counts.Operator.Done++
			}
		case "metal":
			counts.Metal.Total++
			if t.Done {
				counts.Metal.Done++
			}
		default:
			counts.Agent.Total++
			if t.Done {
				counts.Agent.Done++
			}
		}
	}
	return counts
}
