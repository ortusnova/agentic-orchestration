package openspec

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var (
	reSection     = regexp.MustCompile(`^##\s+(ADDED|MODIFIED|REMOVED|RENAMED)\s+Requirements\s*$`)
	reMainSection = regexp.MustCompile(`^##\s+Requirements\s*$`)
	reRequirement = regexp.MustCompile(`^###\s+Requirement:\s*(.+?)\s*$`)
	reRenameFrom  = regexp.MustCompile("^\\s*-?\\s*FROM:\\s*`?###\\s+Requirement:\\s*(.+?)`?\\s*$")
	reRenameTo    = regexp.MustCompile("^\\s*-?\\s*TO:\\s*`?###\\s+Requirement:\\s*(.+?)`?\\s*$")
	reScenario    = regexp.MustCompile(`^####\s+Scenario:\s*(.+?)\s*$`)
	reStep        = regexp.MustCompile(`^\s*[-*]\s+\*\*([A-Z]+)\*\*\s*(.*?)\s*$`)
	reFence       = regexp.MustCompile("^\\s*(```+|~~~+)")
)

// RenameKey identifies a renamed requirement by capability path and new name.
type RenameKey struct {
	Capability string
	NewName    string
}

// NamesFunc returns the map of capability path -> live requirement names for a change.
type NamesFunc func(change string) (map[string]map[string]struct{}, error)

type deltaHeader struct {
	operation string
	name      string
}

func isFenceLine(line string, inFence bool, fenceChar byte, fenceLen int) (matched bool, nextIn bool, nextChar byte, nextLen int) {
	m := reFence.FindStringSubmatchIndex(line)
	if m == nil {
		return false, inFence, fenceChar, fenceLen
	}
	marker := line[m[2]:m[3]]
	ch := marker[0]
	n := len(marker)
	if !inFence {
		// Per CommonMark, an opening backtick fence's info string cannot contain
		// backticks (e.g. ```inline``` is an inline code span, not a fence).
		if ch == '`' && strings.ContainsRune(line[m[3]:], '`') {
			return false, false, 0, 0
		}
		return true, true, ch, n
	}
	// Closing fence must use the same character and be at least as long, with
	// only optional trailing whitespace.
	trimmed := strings.TrimSpace(line)
	if ch == fenceChar && n >= fenceLen && strings.Trim(trimmed, string(ch)) == "" {
		return true, false, 0, 0
	}
	// Inside a fence, a different fence marker is literal code content.
	return false, true, fenceChar, fenceLen
}

// verifyPathWithinBase verifies that targetPath (including after resolving any
// existing symlinks) stays strictly within baseDir.
func verifyPathWithinBase(baseDir, targetPath string) error {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return fmt.Errorf("resolve base directory: %w", err)
	}
	absBase = filepath.Clean(absBase)
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return fmt.Errorf("resolve target path: %w", err)
	}
	absTarget = filepath.Clean(absTarget)
	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("path escapes store root")
	}

	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("resolve base symlinks: %w", err)
	}
	cur := absTarget
	for {
		realCur, err := filepath.EvalSymlinks(cur)
		if err == nil {
			realRel, relErr := filepath.Rel(realBase, realCur)
			if relErr != nil || realRel == ".." || strings.HasPrefix(realRel, ".."+string(filepath.Separator)) || filepath.IsAbs(realRel) {
				return fmt.Errorf("path escapes store root via symlink")
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("resolve path symlinks: %w", err)
		}
		parent := filepath.Dir(cur)
		if parent == cur || parent == absBase {
			break
		}
		cur = parent
	}
	return nil
}

func collectSpecFiles(storeRoot, specsDir string) ([]string, error) {
	if err := verifyPathWithinBase(storeRoot, specsDir); err != nil {
		return nil, err
	}
	info, err := os.Stat(specsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	if !info.IsDir() {
		return nil, nil
	}
	var files []string
	err = filepath.WalkDir(specsDir, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if !d.IsDir() && d.Name() == "spec.md" {
			if err := verifyPathWithinBase(storeRoot, p); err != nil {
				return err
			}
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func capabilityFromSpecPath(specsDir, specPath string) (string, error) {
	rel, err := filepath.Rel(specsDir, filepath.Dir(specPath))
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

// resolveStoreSubpath joins relParts under baseDir and fails closed if the
// resulting path (or any existing symlink ancestor) escapes baseDir.
func resolveStoreSubpath(baseDir string, relParts ...string) (string, error) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", fmt.Errorf("resolve base directory: %w", err)
	}
	absBase = filepath.Clean(absBase)
	parts := append([]string{absBase}, relParts...)
	target := filepath.Clean(filepath.Join(parts...))
	if err := verifyPathWithinBase(absBase, target); err != nil {
		return "", err
	}
	return target, nil
}

// safeChangeDir validates change as a single relative directory segment (no
// path separators, no "..", no absolute paths) and resolves it under
// <storeRoot>/openspec/changes.
func safeChangeDir(storeRoot, change string) (string, error) {
	if change == "" || change == "." || change == ".." ||
		strings.ContainsAny(change, `/\`+"\x00") ||
		filepath.IsAbs(change) || filepath.VolumeName(change) != "" {
		return "", fmt.Errorf("invalid change name %q: must be a single relative directory name", change)
	}
	changesRoot := filepath.Join(storeRoot, filepath.FromSlash(ChangesDir))
	return resolveStoreSubpath(changesRoot, change)
}

// safeCapabilitySpecPath validates capability as a safe relative capability
// path (rejecting "..", backslashes, absolute paths, empty segments, and
// escapes outside <storeRoot>/openspec/specs) and returns its spec.md path.
func safeCapabilitySpecPath(storeRoot, capability string) (string, error) {
	if capability == "" ||
		strings.ContainsAny(capability, `\`+"\x00") ||
		strings.HasPrefix(capability, "/") ||
		strings.HasSuffix(capability, "/") ||
		filepath.IsAbs(capability) ||
		filepath.VolumeName(capability) != "" {
		return "", fmt.Errorf("invalid capability path %q: must be a relative capability path", capability)
	}
	segments := strings.Split(capability, "/")
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("invalid capability path %q: traversal or empty segment not allowed", capability)
		}
	}
	specsRoot := filepath.Join(storeRoot, "openspec", "specs")
	parts := append(segments, "spec.md")
	return resolveStoreSubpath(specsRoot, parts...)
}

// ParseDeltaHeaders parses live delta requirement headers (ADDED, MODIFIED,
// REMOVED, RENAMED TO: with a preceding FROM:) from markdown text, skipping
// fenced code blocks.
func parseDeltaHeaders(text string) []deltaHeader {
	var out []deltaHeader
	section := ""
	hasRenameFrom := false
	inFence := false
	var fenceChar byte
	fenceLen := 0

	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		var matched bool
		matched, inFence, fenceChar, fenceLen = isFenceLine(line, inFence, fenceChar, fenceLen)
		if matched || inFence {
			continue
		}
		if m := reSection.FindStringSubmatch(line); m != nil {
			section = m[1]
			hasRenameFrom = false
			continue
		}
		if strings.HasPrefix(line, "## ") && !strings.HasPrefix(line, "### ") {
			section = ""
			hasRenameFrom = false
			continue
		}
		if section == "" {
			continue
		}
		if section == "RENAMED" {
			if reRenameFrom.MatchString(line) {
				hasRenameFrom = true
			} else if m := reRenameTo.FindStringSubmatch(line); m != nil && hasRenameFrom {
				out = append(out, deltaHeader{operation: "RENAMED", name: m[1]})
				hasRenameFrom = false
			}
			continue
		}
		if m := reRequirement.FindStringSubmatch(line); m != nil {
			out = append(out, deltaHeader{operation: section, name: m[1]})
		}
	}
	return out
}

// ParseDeltaDetails parses ADDED and MODIFIED requirements (with body text,
// scenarios, and GIVEN/WHEN/THEN/AND steps) from a delta spec.md in file order.
func ParseDeltaDetails(text string) []Requirement {
	return parseDetails(text, false)
}

// ParseMainDetails parses requirements from a base openspec/specs/<cap>/spec.md
// (under ## Requirements) with Operation == nil.
func ParseMainDetails(text string) []Requirement {
	return parseDetails(text, true)
}

func parseDetails(text string, main bool) []Requirement {
	out := []Requirement{}
	section := ""
	var req *Requirement
	var scenario *Scenario
	var body []string
	inFence := false
	var fenceChar byte
	fenceLen := 0

	flush := func() {
		if req != nil {
			req.Text = strings.TrimSpace(strings.Join(body, "\n"))
			out = append(out, *req)
			req = nil
			scenario = nil
			body = nil
		}
	}

	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		var matched bool
		matched, inFence, fenceChar, fenceLen = isFenceLine(line, inFence, fenceChar, fenceLen)
		if matched || inFence {
			if req != nil {
				if scenario == nil {
					body = append(body, line)
				} else if len(scenario.Steps) > 0 {
					last := &scenario.Steps[len(scenario.Steps)-1]
					if last.Text == "" {
						last.Text = line
					} else {
						last.Text += "\n" + line
					}
				}
			}
			continue
		}
		m := reSection.FindStringSubmatch(line)
		if m != nil || (strings.HasPrefix(line, "## ") && !strings.HasPrefix(line, "### ")) {
			flush()
			if main {
				if reMainSection.MatchString(line) {
					section = "MAIN"
				} else {
					section = ""
				}
			} else if m != nil {
				section = m[1]
			} else {
				section = ""
			}
			continue
		}
		if section != "ADDED" && section != "MODIFIED" && section != "MAIN" {
			continue
		}
		if rm := reRequirement.FindStringSubmatch(line); rm != nil {
			flush()
			var op *string
			if section != "MAIN" {
				s := section
				op = &s
			}
			req = &Requirement{
				Name:      rm[1],
				Operation: op,
				Text:      "",
				Scenarios: []Scenario{},
			}
			continue
		}
		if req == nil {
			continue
		}
		if sm := reScenario.FindStringSubmatch(line); sm != nil {
			req.Scenarios = append(req.Scenarios, Scenario{
				Name:  sm[1],
				Steps: []ScenarioStep{},
			})
			scenario = &req.Scenarios[len(req.Scenarios)-1]
			continue
		}
		if scenario == nil {
			body = append(body, line)
			continue
		}
		if stm := reStep.FindStringSubmatch(line); stm != nil {
			scenario.Steps = append(scenario.Steps, ScenarioStep{
				Keyword: stm[1],
				Text:    stm[2],
			})
		} else if trimmed := strings.TrimSpace(line); trimmed != "" && len(scenario.Steps) > 0 {
			last := &scenario.Steps[len(scenario.Steps)-1]
			if last.Text == "" {
				last.Text = trimmed
			} else {
				last.Text += " " + trimmed
			}
		}
	}
	flush()
	return out
}

// RequirementNames maps each capability path in change's delta specs to the
// set of live requirement names (ADDED, MODIFIED, and RENAMED TO:).
func RequirementNames(storeRoot, change string) (map[string]map[string]struct{}, error) {
	changeDir, err := safeChangeDir(storeRoot, change)
	if err != nil {
		return nil, err
	}
	specsDir := filepath.Join(changeDir, "specs")
	files, err := collectSpecFiles(storeRoot, specsDir)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]struct{}, len(files))
	for _, specPath := range files {
		capPath, err := capabilityFromSpecPath(specsDir, specPath)
		if err != nil {
			return nil, err
		}
		raw, err := os.ReadFile(specPath) // #nosec G304 -- walked inside store changes/specs
		if err != nil {
			return nil, err
		}
		live := make(map[string]struct{})
		for _, h := range parseDeltaHeaders(string(raw)) {
			if h.operation == "ADDED" || h.operation == "MODIFIED" || h.operation == "RENAMED" {
				live[h.name] = struct{}{}
			}
		}
		out[capPath] = live
	}
	return out, nil
}

// RequirementDetails returns each capability of change with its ADDED and
// MODIFIED requirements in file order.
func RequirementDetails(storeRoot, change string) (map[string][]Requirement, error) {
	changeDir, err := safeChangeDir(storeRoot, change)
	if err != nil {
		return nil, err
	}
	specsDir := filepath.Join(changeDir, "specs")
	files, err := collectSpecFiles(storeRoot, specsDir)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]Requirement, len(files))
	for _, specPath := range files {
		capPath, err := capabilityFromSpecPath(specsDir, specPath)
		if err != nil {
			return nil, err
		}
		raw, err := os.ReadFile(specPath) // #nosec G304 -- walked inside store changes/specs
		if err != nil {
			return nil, err
		}
		out[capPath] = ParseDeltaDetails(string(raw))
	}
	return out, nil
}

// ChangeRequirements builds the exact JSON DTO for
// GET /api/projects/{slug}/changes/{change}/requirements.
func ChangeRequirements(storeRoot, change string) (ChangeRequirementsResponse, error) {
	caps, err := RequirementDetails(storeRoot, change)
	if err != nil {
		return ChangeRequirementsResponse{}, err
	}
	if caps == nil {
		caps = map[string][]Requirement{}
	}
	return ChangeRequirementsResponse{
		Change:       change,
		Capabilities: caps,
	}, nil
}

// MainRequirementDetails parses requirements from the base capability spec at
// openspec/specs/<capability>/spec.md. A missing file returns an empty slice.
func MainRequirementDetails(storeRoot, capability string) ([]Requirement, error) {
	specPath, err := safeCapabilitySpecPath(storeRoot, capability)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(specPath) // #nosec G304 -- validated store capability spec path
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []Requirement{}, nil
		}
		return nil, err
	}
	return ParseMainDetails(string(raw)), nil
}

// RenamedFrom returns the change's RENAMED pairs mapping (capability, newName)
// to oldName, skipping fenced code blocks.
func RenamedFrom(storeRoot, change string) (map[RenameKey]string, error) {
	changeDir, err := safeChangeDir(storeRoot, change)
	if err != nil {
		return nil, err
	}
	specsDir := filepath.Join(changeDir, "specs")
	files, err := collectSpecFiles(storeRoot, specsDir)
	if err != nil {
		return nil, err
	}
	out := make(map[RenameKey]string)
	for _, specPath := range files {
		capPath, err := capabilityFromSpecPath(specsDir, specPath)
		if err != nil {
			return nil, err
		}
		raw, err := os.ReadFile(specPath) // #nosec G304 -- walked inside store changes/specs
		if err != nil {
			return nil, err
		}
		section := ""
		oldName := ""
		inFence := false
		var fenceChar byte
		fenceLen := 0
		for line := range strings.SplitSeq(string(raw), "\n") {
			line = strings.TrimSuffix(line, "\r")
			var matched bool
			matched, inFence, fenceChar, fenceLen = isFenceLine(line, inFence, fenceChar, fenceLen)
			if matched || inFence {
				continue
			}
			if m := reSection.FindStringSubmatch(line); m != nil {
				section = m[1]
				oldName = ""
				continue
			}
			if strings.HasPrefix(line, "## ") && !strings.HasPrefix(line, "### ") {
				section = ""
				oldName = ""
				continue
			}
			if section != "RENAMED" {
				continue
			}
			if fm := reRenameFrom.FindStringSubmatch(line); fm != nil {
				oldName = fm[1]
			} else if tm := reRenameTo.FindStringSubmatch(line); tm != nil && oldName != "" {
				out[RenameKey{Capability: capPath, NewName: tm[1]}] = oldName
				oldName = ""
			}
		}
	}
	return out, nil
}

// MakeNamesFunc creates a memoized NamesFunc over storeRoot.
func MakeNamesFunc(storeRoot string) NamesFunc {
	cache := make(map[string]map[string]map[string]struct{})
	return func(change string) (map[string]map[string]struct{}, error) {
		if got, ok := cache[change]; ok {
			return got, nil
		}
		names, err := RequirementNames(storeRoot, change)
		if err != nil {
			return nil, err
		}
		cache[change] = names
		return names, nil
	}
}

// RequirementLookup resolves a covers ref (<capability>#<name>) for change,
// checking delta specs first and falling back to openspec/specs/<capability>/spec.md
// (including RENAMED FROM: -> TO: old names).
func RequirementLookup(storeRoot, change string) func(ref string) *Requirement {
	var loaded bool
	var delta map[string][]Requirement
	var renames map[RenameKey]string
	mainCache := make(map[string][]Requirement)

	return func(ref string) *Requirement {
		capability, name, _ := strings.Cut(ref, "#")
		if !loaded {
			loaded = true
			delta, _ = RequirementDetails(storeRoot, change)
			renames, _ = RenamedFrom(storeRoot, change)
		}
		for i := range delta[capability] {
			if delta[capability][i].Name == name {
				r := delta[capability][i]
				return &r
			}
		}
		if _, ok := mainCache[capability]; !ok {
			reqs, _ := MainRequirementDetails(storeRoot, capability)
			mainCache[capability] = reqs
		}
		wanted := []string{name}
		if oldName, ok := renames[RenameKey{Capability: capability, NewName: name}]; ok && oldName != "" {
			wanted = append(wanted, oldName)
		}
		for _, w := range wanted {
			for i := range mainCache[capability] {
				if mainCache[capability][i].Name == w {
					r := mainCache[capability][i]
					return &r
				}
			}
		}
		return nil
	}
}
