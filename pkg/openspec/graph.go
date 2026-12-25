package openspec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

var reWhySection = regexp.MustCompile(`(?ms)^##\s+Why\s*$(.*?)(?:^##\s|\z)`)

// SourceDigest computes the deterministic SHA-256 digest over openspec/plan.yaml
// and every validated breakdown.yaml in store.
func SourceDigest(store *LoadedStore) string {
	type fileEntry struct {
		path string
		raw  []byte
	}
	files := make([]fileEntry, 0, len(store.Breakdowns)+1)
	if store.PlanRaw != nil {
		files = append(files, fileEntry{path: PlanFile, raw: store.PlanRaw})
	}
	for _, bd := range store.Breakdowns {
		files = append(files, fileEntry{path: bd.File, raw: bd.Raw})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].path < files[j].path })

	h := sha256.New()
	for _, f := range files {
		h.Write([]byte(f.path))
		h.Write([]byte{0})
		h.Write([]byte(strconv.Itoa(len(f.raw))))
		h.Write([]byte{0})
		h.Write(f.raw)
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// CanonicalJSON encodes v with lexicographically sorted keys, compact
// separators, and unescaped HTML characters (matching Python json.dumps with
// sort_keys=True, separators=(",", ":"), ensure_ascii=False).
func CanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// StoryDigest computes the SHA-256 content digest of one deliverable, filling
// in the breakdown's default repository when omitted and excluding delivered_by.
func StoryDigest(rawDoc map[string]any, rawDeliverable map[string]any) (string, error) {
	resolved := make(map[string]any, len(rawDeliverable)+1)
	maps.Copy(resolved, rawDeliverable)
	delete(resolved, "delivered_by")
	if docRepo, ok := rawDoc["repository"].(string); ok && docRepo != "" {
		if cur, _ := resolved["repository"].(string); cur == "" {
			resolved["repository"] = docRepo
		}
	}
	raw, err := CanonicalJSON(resolved)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// BuildGraph builds the canonical change/story DAG and per-story metadata map
// from a validated store. Call only after CheckGraph reports zero errors.
func BuildGraph(store *LoadedStore, namesFor NamesFunc, schemas *Schemas) (*Graph, map[string]StoryMeta, []PlanError) {
	if store.Plan == nil {
		return nil, nil, []PlanError{newPlanError("missing_plan", "the store has no plan file", PlanFile, "", "")}
	}
	graphVersion := schemas.Version("plan-graph")
	graphV2 := graphVersion >= 2

	var errs []PlanError
	nodes := []GraphNode{}
	parents := []ParentEdge{}
	blocks := []BlockEdge{}
	stories := make(map[string]StoryMeta)

	planned := make([]string, 0, len(store.Plan.Changes))
	plannedSet := make(map[string]struct{}, len(store.Plan.Changes))
	epicPreds := make(map[string][]string, len(store.Plan.Changes))
	for _, entry := range store.Plan.Changes {
		planned = append(planned, entry.Name)
		plannedSet[entry.Name] = struct{}{}
		if _, ok := epicPreds[entry.Name]; !ok {
			epicPreds[entry.Name] = []string{}
		}
		for _, dep := range entry.DependsOn {
			epicPreds[entry.Name] = append(epicPreds[entry.Name], dep)
			blocks = append(blocks, BlockEdge{Blocker: dep, Blocked: entry.Name})
		}
	}
	epicDepth, epicCycle := dagDepths(planned, epicPreds)
	if len(epicCycle) > 0 {
		return nil, nil, []PlanError{newPlanError(
			"cycle",
			"changes depend on each other in a cycle: "+strings.Join(epicCycle, " -> "),
			PlanFile, epicCycle[0], "", epicCycle...,
		)}
	}
	replacedBy := Replacements(store)

	for _, change := range planned {
		names, err := namesFor(change)
		if err != nil {
			errs = append(errs, newPlanError("openspec", err.Error(), "", change, ""))
			continue
		}
		hasSpec := false
		for _, reqs := range names {
			if len(reqs) > 0 {
				hasSpec = true
				break
			}
		}
		bd := store.Breakdowns[change]
		approval := "unplanned"
		if bd != nil {
			approval = "draft"
		}
		nodes = append(nodes, GraphNode{
			PlanKey:            change,
			Kind:               "epic",
			Change:             change,
			Title:              change,
			Body:               epicBody(store.Root, change),
			Approval:           approval,
			HasSpec:            hasSpec,
			Depth:              epicDepth[change],
			DeliverableKind:    nil,
			Covers:             []string{},
			AcceptanceCriteria: []string{},
		})
		if bd == nil {
			continue
		}

		storyKeys := make([]string, 0, len(bd.Doc.Deliverables))
		storyPreds := make(map[string][]string, len(bd.Doc.Deliverables))
		for _, d := range bd.Doc.Deliverables {
			key := change + "/" + d.ID
			storyKeys = append(storyKeys, key)
			storyPreds[key] = []string{}
			for _, ref := range d.DependsOn {
				blocker := LineageEnd(replacedBy, ResolveRef(change, ref), key)
				blocks = append(blocks, BlockEdge{Blocker: blocker, Blocked: key})
				if blockerChange, _, _ := strings.Cut(blocker, "/"); blockerChange == change {
					storyPreds[key] = append(storyPreds[key], blocker)
				}
			}
		}
		storyDepth, storyCycle := dagDepths(storyKeys, storyPreds)
		if len(storyCycle) > 0 {
			first := storyCycle[0]
			c, did, _ := strings.Cut(first, "/")
			errs = append(errs, newPlanError(
				"cycle",
				"deliverables depend on each other in a cycle: "+strings.Join(storyCycle, " -> "),
				bd.File, c, did, storyCycle...,
			))
			continue
		}
		reqLookup := RequirementLookup(store.Root, change)

		for idx, d := range bd.Doc.Deliverables {
			key := change + "/" + d.ID
			repo := d.Repository
			if repo == "" {
				repo = bd.Doc.Repository
			}
			review := d.Review
			if review == "" {
				review = "human"
			}
			kindCopy := d.Kind
			node := GraphNode{
				PlanKey:            key,
				Kind:               "story",
				Change:             change,
				Title:              d.Title,
				Body:               storyBody(d, reqLookup),
				Approval:           "draft",
				HasSpec:            len(d.Covers) > 0,
				Depth:              storyDepth[key],
				DeliverableKind:    &kindCopy,
				Covers:             slices.Clone(d.Covers),
				AcceptanceCriteria: slices.Clone(d.AcceptanceCriteria),
			}
			if graphV2 {
				node.Review = review
				node.Repository = repo
			}
			nodes = append(nodes, node)

			var digest string
			if idx < len(bd.RawDeliverables) && bd.RawDeliverables[idx] != nil {
				digest, err = StoryDigest(bd.RawDoc, bd.RawDeliverables[idx])
				if err != nil {
					errs = append(errs, newPlanError("digest", err.Error(), bd.File, change, d.ID))
					continue
				}
			}
			var supPtr *string
			if d.Supersedes != "" {
				sup := ResolveRef(change, d.Supersedes)
				supPtr = &sup
			}
			deliveredBy := slices.Clone(d.DeliveredBy)
			if deliveredBy == nil {
				deliveredBy = []string{}
			}
			stories[key] = StoryMeta{
				PlanKey:     key,
				Change:      change,
				ID:          d.ID,
				Digest:      digest,
				Review:      review,
				Repository:  repo,
				Supersedes:  supPtr,
				DeliveredBy: deliveredBy,
			}
			parents = append(parents, ParentEdge{Child: key, Parent: change})
		}
	}

	if len(errs) > 0 {
		return nil, nil, errs
	}

	unplanned := []string{}
	for _, c := range store.Changes {
		if _, ok := plannedSet[c]; !ok {
			unplanned = append(unplanned, c)
		}
	}

	doc := &Graph{
		SchemaVersion:    graphVersion,
		SourceDigest:     SourceDigest(store),
		Nodes:            nodes,
		Parents:          parents,
		Blocks:           blocks,
		UnplannedChanges: unplanned,
	}

	if schemas.Has("plan-graph") {
		var raw map[string]any
		if err := decodeViaJSON(doc, &raw); err != nil {
			return nil, nil, []PlanError{newPlanError("schema", fmt.Sprintf("encode plan-graph: %v", err), "<plan graph>", "", "")}
		}
		if schemaErrs := schemas.Check("plan-graph", raw, "<plan graph>", ""); len(schemaErrs) > 0 {
			return nil, nil, schemaErrs
		}
	}

	return doc, stories, nil
}

// dagDepths computes the generation depth of each node in a DAG: 0 for nodes
// with no blockers, else 1 + max depth of blockers. If a cycle is encountered,
// it fails closed by returning the cycle members instead of masking it.
func dagDepths(nodes []string, preds map[string][]string) (map[string]int, []string) {
	depth := make(map[string]int, len(nodes))
	visiting := make(map[string]bool, len(nodes))
	var stack []string
	var cycle []string
	var compute func(n string) int
	compute = func(n string) int {
		if len(cycle) > 0 {
			return 0
		}
		if d, ok := depth[n]; ok {
			return d
		}
		if visiting[n] {
			for idx, s := range stack {
				if s == n {
					cycle = slices.Clone(stack[idx:])
					return 0
				}
			}
			cycle = []string{n}
			return 0
		}
		visiting[n] = true
		stack = append(stack, n)
		best := -1
		for _, p := range preds[n] {
			pd := compute(p)
			if len(cycle) > 0 {
				return 0
			}
			if pd > best {
				best = pd
			}
		}
		stack = stack[:len(stack)-1]
		visiting[n] = false
		depth[n] = best + 1
		return best + 1
	}
	for _, n := range nodes {
		compute(n)
		if len(cycle) > 0 {
			return nil, cycle
		}
	}
	return depth, nil
}

func epicBody(storeRoot, change string) string {
	body := fmt.Sprintf("OpenSpec change `%s`.", change)
	proposalPath := filepath.Join(storeRoot, filepath.FromSlash(ChangesDir), change, "proposal.md")
	raw, err := os.ReadFile(proposalPath) // #nosec G304 -- change proposal path under store root
	if err != nil {
		return body
	}
	if m := reWhySection.FindStringSubmatch(string(raw)); m != nil {
		if why := strings.TrimSpace(m[1]); why != "" {
			body += "\n\n## Why\n\n" + why
		}
	}
	return body
}

func storyBody(d Deliverable, lookup func(ref string) *Requirement) string {
	var parts []string
	if notes := strings.TrimSpace(d.Notes); notes != "" {
		parts = append(parts, notes)
	}
	var acLines []string
	for _, c := range d.AcceptanceCriteria {
		acLines = append(acLines, "- "+c)
	}
	parts = append(parts, "## Acceptance criteria\n\n"+strings.Join(acLines, "\n"))
	if len(d.Covers) > 0 {
		var coverLines []string
		var reqBlocks []string
		for _, c := range d.Covers {
			coverLines = append(coverLines, fmt.Sprintf("- `%s`", c))
			reqBlocks = append(reqBlocks, formatRequirementText(c, lookup(c)))
		}
		parts = append(parts, "## Covers\n\n"+strings.Join(coverLines, "\n"))
		parts = append(parts, "## Requirements\n\n"+strings.Join(reqBlocks, "\n\n"))
	}
	return strings.Join(parts, "\n\n")
}

func formatRequirementText(ref string, req *Requirement) string {
	capability, name, _ := strings.Cut(ref, "#")
	head := fmt.Sprintf("### %s\n\n`%s`", name, capability)
	if req == nil {
		return head + "\n\nNo spec file in the store holds this requirement's text."
	}
	out := []string{head}
	if req.Text != "" {
		out = append(out, req.Text)
	}
	for _, s := range req.Scenarios {
		var stepLines []string
		for _, st := range s.Steps {
			stepLines = append(stepLines, fmt.Sprintf("- **%s** %s", st.Keyword, st.Text))
		}
		block := "#### Scenario: " + s.Name
		if len(stepLines) > 0 {
			block += "\n\n" + strings.Join(stepLines, "\n")
		}
		out = append(out, block)
	}
	return strings.Join(out, "\n\n")
}
