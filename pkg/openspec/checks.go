package openspec

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// ResolveRef returns the plan key (<change>/<id>) a depends_on or supersedes
// ref names, as seen from change.
func ResolveRef(change, ref string) string {
	if strings.Contains(ref, "/") {
		return ref
	}
	return change + "/" + ref
}

// Replacements maps each superseded story plan key to the story plan key that
// replaces it (one step).
func Replacements(store *LoadedStore) map[string]string {
	out := make(map[string]string)
	for _, change := range sortedKeys(store.Breakdowns) {
		bd := store.Breakdowns[change]
		for _, d := range bd.Doc.Deliverables {
			if d.Supersedes != "" {
				out[ResolveRef(change, d.Supersedes)] = change + "/" + d.ID
			}
		}
	}
	return out
}

// LineageEnd walks a replacement chain starting at key until the latest
// replacement, stopping before stop or upon encountering a cycle.
func LineageEnd(replacedBy map[string]string, key, stop string) string {
	seen := map[string]struct{}{key: {}}
	for {
		next, ok := replacedBy[key]
		if !ok || next == stop {
			return key
		}
		if _, dup := seen[next]; dup {
			return key
		}
		key = next
		seen[key] = struct{}{}
	}
}

func planGraphAdj(store *LoadedStore) map[string][]string {
	adj := make(map[string][]string)
	if store.Plan == nil {
		return adj
	}
	for _, entry := range store.Plan.Changes {
		if _, ok := adj[entry.Name]; !ok {
			adj[entry.Name] = []string{}
		}
		adj[entry.Name] = append(adj[entry.Name], entry.DependsOn...)
	}
	return adj
}

// CheckGraph runs all cross-file graph, dependency, cycle, supersedes, and
// covers checks over store, collecting every problem without short-circuiting.
func CheckGraph(store *LoadedStore, namesFor NamesFunc) []PlanError {
	var errs []PlanError
	errs = append(errs, checkPlan(store)...)
	errs = append(errs, checkDeliverables(store)...)
	errs = append(errs, checkSupersedes(store)...)
	replacedBy := Replacements(store)
	errs = append(errs, checkCycles(store, replacedBy)...)
	errs = append(errs, checkCrossChange(store, replacedBy)...)
	errs = append(errs, checkCovers(store, namesFor)...)
	return errs
}

func checkPlan(store *LoadedStore) []PlanError {
	if store.Plan == nil {
		return nil
	}
	var errs []PlanError
	counts := make(map[string]int)
	for _, e := range store.Plan.Changes {
		counts[e.Name]++
	}
	names := sortedKeys(counts)
	for _, name := range names {
		if n := counts[name]; n > 1 {
			errs = append(errs, newPlanError("duplicate_change", fmt.Sprintf("change '%s' is listed %d times", name, n), PlanFile, name, ""))
		}
	}
	active := make(map[string]struct{}, len(store.Changes))
	for _, c := range store.Changes {
		active[c] = struct{}{}
	}
	for _, entry := range store.Plan.Changes {
		name := entry.Name
		if _, ok := active[name]; !ok {
			errs = append(errs, newPlanError("unknown_change", fmt.Sprintf("change '%s' is not an active change in the store", name), PlanFile, name, ""))
		}
		for _, dep := range entry.DependsOn {
			if _, ok := counts[dep]; !ok {
				errs = append(errs, newPlanError(
					"dangling_change_ref",
					fmt.Sprintf("change '%s' depends on '%s', which the plan does not list", name, dep),
					PlanFile, name, "", name, dep,
				))
			}
		}
	}
	return errs
}

func checkDeliverables(store *LoadedStore) []PlanError {
	var errs []PlanError
	known := knownDeliverables(store)
	for _, change := range sortedKeys(store.Breakdowns) {
		bd := store.Breakdowns[change]
		counts := make(map[string]int)
		for _, d := range bd.Doc.Deliverables {
			counts[d.ID]++
		}
		for _, did := range sortedKeys(counts) {
			if n := counts[did]; n > 1 {
				errs = append(errs, newPlanError("duplicate_id", fmt.Sprintf("id '%s' is used %d times", did, n), bd.File, change, did))
			}
		}
		for _, d := range bd.Doc.Deliverables {
			for _, ref := range d.DependsOn {
				key := ResolveRef(change, ref)
				if _, ok := known[key]; !ok {
					errs = append(errs, newPlanError(
						"dangling_ref",
						fmt.Sprintf("depends on '%s', which is not a deliverable in the store", ref),
						bd.File, change, d.ID, change+"/"+d.ID, key,
					))
				}
			}
		}
	}
	return errs
}

func checkCycles(store *LoadedStore, replacedBy map[string]string) []PlanError {
	var errs []PlanError
	epics := planGraphAdj(store)
	for _, members := range findCycles(epics) {
		errs = append(errs, newPlanError(
			"cycle",
			"changes depend on each other in a cycle: "+strings.Join(members, " -> "),
			PlanFile, members[0], "", members...,
		))
	}

	stories := make(map[string][]string)
	files := make(map[string]string)
	for _, change := range sortedKeys(store.Breakdowns) {
		bd := store.Breakdowns[change]
		for _, d := range bd.Doc.Deliverables {
			key := change + "/" + d.ID
			files[key] = bd.File
			if _, ok := stories[key]; !ok {
				stories[key] = []string{}
			}
			for _, ref := range d.DependsOn {
				effective := LineageEnd(replacedBy, ResolveRef(change, ref), key)
				stories[key] = append(stories[key], effective)
			}
		}
	}
	for _, members := range findCycles(stories) {
		first := members[0]
		change, did, _ := strings.Cut(first, "/")
		errs = append(errs, newPlanError(
			"cycle",
			"deliverables depend on each other in a cycle: "+strings.Join(members, " -> "),
			files[first], change, did, members...,
		))
	}
	return errs
}

func checkCrossChange(store *LoadedStore, replacedBy map[string]string) []PlanError {
	if store.Plan == nil {
		return nil
	}
	epics := planGraphAdj(store)
	var errs []PlanError
	for _, change := range sortedKeys(store.Breakdowns) {
		if _, planned := epics[change]; !planned {
			continue
		}
		bd := store.Breakdowns[change]
		for _, d := range bd.Doc.Deliverables {
			key := change + "/" + d.ID
			for _, ref := range d.DependsOn {
				effective := LineageEnd(replacedBy, ResolveRef(change, ref), key)
				other, _, hasSlash := strings.Cut(effective, "/")
				if !hasSlash || other == change {
					continue
				}
				if _, ok := epics[other]; ok && hasPath(epics, change, other) {
					continue
				}
				errs = append(errs, newPlanError(
					"cross_change_not_in_plan",
					fmt.Sprintf("'%s/%s' depends on '%s', but the plan does not order change '%s' after change '%s'", change, d.ID, effective, change, other),
					bd.File, change, d.ID, change+"/"+d.ID, effective, change, other,
				))
			}
		}
	}
	return errs
}

func checkCovers(store *LoadedStore, namesFor NamesFunc) []PlanError {
	var errs []PlanError
	for _, change := range sortedKeys(store.Breakdowns) {
		bd := store.Breakdowns[change]
		hasCovers := false
		for _, d := range bd.Doc.Deliverables {
			if len(d.Covers) > 0 {
				hasCovers = true
				break
			}
		}
		if !hasCovers {
			continue
		}
		names, err := namesFor(change)
		if err != nil {
			errs = append(errs, newPlanError("openspec", err.Error(), bd.File, change, ""))
			continue
		}
		for _, d := range bd.Doc.Deliverables {
			for _, ref := range d.Covers {
				capability, reqName, _ := strings.Cut(ref, "#")
				reqs, ok := names[capability]
				if !ok {
					errs = append(errs, newPlanError(
						"unknown_requirement",
						fmt.Sprintf("covers '%s', but the change has no spec '%s'", ref, capability),
						bd.File, change, d.ID,
					))
					continue
				}
				if _, exists := reqs[reqName]; !exists {
					errs = append(errs, newPlanError(
						"unknown_requirement",
						fmt.Sprintf("covers '%s', but spec '%s' has no requirement '%s'", ref, capability, reqName),
						bd.File, change, d.ID,
					))
				}
			}
		}
	}
	return errs
}

func checkSupersedes(store *LoadedStore) []PlanError {
	var errs []PlanError
	known := knownDeliverables(store)
	seen := make(map[string]string)
	chains := make(map[string][]string)

	for _, change := range sortedKeys(store.Breakdowns) {
		bd := store.Breakdowns[change]
		for _, d := range bd.Doc.Deliverables {
			if d.Supersedes == "" {
				continue
			}
			key := change + "/" + d.ID
			target := ResolveRef(change, d.Supersedes)
			switch {
			case target == key:
				errs = append(errs, newPlanError("bad_supersedes", "a deliverable cannot supersede itself", bd.File, change, d.ID))
			case !hasKey(known, target):
				errs = append(errs, newPlanError(
					"bad_supersedes",
					fmt.Sprintf("supersedes '%s', which is not a deliverable in the store", d.Supersedes),
					bd.File, change, d.ID, key, target,
				))
			case seen[target] != "":
				errs = append(errs, newPlanError(
					"bad_supersedes",
					fmt.Sprintf("'%s' is already superseded by '%s'", target, seen[target]),
					bd.File, change, d.ID, key, seen[target], target,
				))
			default:
				seen[target] = key
			}
			if key != target {
				chains[key] = append(chains[key], target)
			}
		}
	}
	for _, members := range findCycles(chains) {
		change, did, _ := strings.Cut(members[0], "/")
		file := ""
		if bd, ok := store.Breakdowns[change]; ok {
			file = bd.File
		}
		errs = append(errs, newPlanError(
			"bad_supersedes",
			"stories replace each other in a cycle: "+strings.Join(members, " -> "),
			file, change, did, members...,
		))
	}
	return errs
}

func knownDeliverables(store *LoadedStore) map[string]struct{} {
	known := make(map[string]struct{})
	for change, bd := range store.Breakdowns {
		for _, d := range bd.Doc.Deliverables {
			known[change+"/"+d.ID] = struct{}{}
		}
	}
	return known
}

func hasKey(m map[string]struct{}, k string) bool {
	_, ok := m[k]
	return ok
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func hasPath(adj map[string][]string, start, target string) bool {
	if start == target {
		return true
	}
	visited := map[string]struct{}{start: {}}
	queue := []string{start}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, next := range adj[cur] {
			if next == target {
				return true
			}
			if _, ok := visited[next]; !ok {
				visited[next] = struct{}{}
				queue = append(queue, next)
			}
		}
	}
	return false
}

// findCycles finds all strongly connected components that contain at least one
// cycle (size > 1 or self-loop), ordering each component along a simple cycle
// starting from its lexicographically smallest member.
func findCycles(adj map[string][]string) [][]string {
	// Collect all vertices (sources and targets) deterministically.
	nodeSet := make(map[string]struct{}, len(adj))
	for u, vs := range adj {
		nodeSet[u] = struct{}{}
		for _, v := range vs {
			nodeSet[v] = struct{}{}
		}
	}
	nodes := sortedKeys(nodeSet)

	// Tarjan's strongly connected components algorithm.
	var (
		index   = 0
		indices = make(map[string]int, len(nodes))
		lowlink = make(map[string]int, len(nodes))
		onStack = make(map[string]bool, len(nodes))
		stack   []string
		sccs    [][]string
	)
	var strongConnect func(v string)
	strongConnect = func(v string) {
		index++
		indices[v] = index
		lowlink[v] = index
		stack = append(stack, v)
		onStack[v] = true

		neighbors := slices.Clone(adj[v])
		sort.Strings(neighbors)
		for _, w := range neighbors {
			if indices[w] == 0 {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] {
				if indices[w] < lowlink[v] {
					lowlink[v] = indices[w]
				}
			}
		}

		if lowlink[v] == indices[v] {
			var comp []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			sccs = append(sccs, comp)
		}
	}
	for _, n := range nodes {
		if indices[n] == 0 {
			strongConnect(n)
		}
	}

	var out [][]string
	for _, comp := range sccs {
		if len(comp) == 1 {
			n := comp[0]
			if slices.Contains(adj[n], n) {
				out = append(out, []string{n})
			}
			continue
		}
		sort.Strings(comp)
		compSet := make(map[string]struct{}, len(comp))
		for _, n := range comp {
			compSet[n] = struct{}{}
		}
		cycle := extractSimpleCycle(adj, compSet, comp[0])
		inCycle := make(map[string]struct{}, len(cycle))
		for _, n := range cycle {
			inCycle[n] = struct{}{}
		}
		var rest []string
		for _, n := range comp {
			if _, ok := inCycle[n]; !ok {
				rest = append(rest, n)
			}
		}
		out = append(out, append(cycle, rest...))
	}

	sort.Slice(out, func(i, j int) bool {
		return slices.Compare(out[i], out[j]) < 0
	})
	return out
}

func extractSimpleCycle(adj map[string][]string, comp map[string]struct{}, start string) []string {
	state := make(map[string]int, len(comp)) // 0=unvisited, 1=visiting, 2=done
	var stack []string
	var found []string

	var dfs func(u string) bool
	dfs = func(u string) bool {
		state[u] = 1
		stack = append(stack, u)
		neighbors := slices.Clone(adj[u])
		sort.Strings(neighbors)
		for _, v := range neighbors {
			if _, ok := comp[v]; !ok {
				continue
			}
			if state[v] == 1 {
				for idx, s := range stack {
					if s == v {
						found = slices.Clone(stack[idx:])
						return true
					}
				}
			}
			if state[v] == 0 && dfs(v) {
				return true
			}
		}
		stack = stack[:len(stack)-1]
		state[u] = 2
		return false
	}

	if dfs(start) {
		return found
	}
	return nil
}
