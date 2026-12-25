package openspec

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
)

// TasksFile is the per-change checklist filename.
const TasksFile = "tasks.md"

var (
	reTaskItem        = regexp.MustCompile(`^\s*[-*]\s+\[([ xX])\]\s+(.*?)\s*$`)
	reTaskNumber      = regexp.MustCompile(`^(\d+(?:\.\d+)*)\.?\s+`)
	reTaskTagLeading  = regexp.MustCompile(`^\[([a-z][a-z0-9_-]*)\](?:\s+|$)`)
	reTaskTagTrailing = regexp.MustCompile(`\s+\[([a-z][a-z0-9_-]*)\]\s*$`)
)

// ParseTasks parses markdown checklist items from tasks.md content, skipping
// fenced code blocks (``` / ~~~). Items with a leading, post-number, or
// trailing lowercase [tag] (such as [operator], [manual], or [infra]) record
// that tag as Kind; untagged items default to "agent".
func ParseTasks(text, change string) []TaskItem {
	out := []TaskItem{}
	lineno := 0
	inFence := false
	var fenceChar byte
	fenceLen := 0
	for line := range strings.SplitSeq(text, "\n") {
		lineno++
		line = strings.TrimSuffix(line, "\r")
		var matched bool
		matched, inFence, fenceChar, fenceLen = isFenceLine(line, inFence, fenceChar, fenceLen)
		if matched || inFence {
			continue
		}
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
	changeDir, err := safeChangeDir(storeRoot, change)
	if err != nil {
		return nil, err
	}
	p, err := resolveStoreSubpath(changeDir, TasksFile)
	if err != nil {
		return nil, err
	}
	if err := verifyPathWithinBase(storeRoot, p); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(p) // #nosec G304 -- validated change tasks.md path under store root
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
		kind := t.Kind
		if kind == "" {
			kind = "agent"
		}
		if counts.ByKind == nil {
			counts.ByKind = make(map[string]TaskCountPair)
		}
		pair := counts.ByKind[kind]
		pair.Total++
		if t.Done {
			pair.Done++
		}
		counts.ByKind[kind] = pair

		switch kind {
		case "agent":
			counts.Agent.Total++
			if t.Done {
				counts.Agent.Done++
			}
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
		}
	}
	return counts
}
