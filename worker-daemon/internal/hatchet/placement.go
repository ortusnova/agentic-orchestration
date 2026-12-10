package hatchet

import (
	"cmp"
	"math"
	"sort"
)

// This file places a step on a host in two deterministic phases
// (adaptive-resource-allocation):
//
//   - Phase 1 hard-filters hosts by capability predicates, an open pressure
//     gate, and all three independent min axes, recording a structured
//     refusal for every host it excludes;
//   - Phase 2 ranks the eligible hosts by scarce-capability preservation and
//     lowest live pressure, with sticky affinity and headroom breaking ties.

// HostPlacement is one host as placement sees it: the labels it advertises,
// its run slots and how many are busy, and how recently it was heard from.
type HostPlacement struct {
	Labels WorkerLabels
	// Slots is how many steps the host runs at once; 0 is unknown.
	Slots int
	// Busy is how many of its slots run a step now.
	Busy int
	// LastSeen is a Unix time, for a liveness tie-break; 0 is unknown.
	LastSeen int64
}

// name is the host's name in a refusal or a decision.
func (h HostPlacement) name() string {
	if h.Labels.WorkerID != "" {
		return h.Labels.WorkerID
	}
	return "an unnamed worker"
}

// freeSlots is how many slots the host has free now. A host that reports
// zero Slots with zero Busy is taken as having one free; negative counts fail
// closed with zero free slots.
func (h HostPlacement) freeSlots() int {
	if h.Slots < 0 || h.Busy < 0 {
		return 0
	}
	if h.Slots == 0 {
		if h.Busy > 0 {
			return 0
		}
		return 1
	}
	return max(0, h.Slots-h.Busy)
}

// FilterEligible is Phase 1: it admits exactly the hosts that satisfy every
// capability predicate of req, whose pressure gate is open, and whose free
// CPU, memory and disk each meet the step's min on that axis. Capability
// and gate refusals never depend on the host's free resources.
func FilterEligible(labels WorkerLabels, req StepRequirements) MatchResult {
	refusals := capabilityRefusals(labels, req)
	refusals = append(refusals, pressureRefusal(labels)...)
	refusals = append(refusals, resourceRefusals(labels, req)...)
	if len(refusals) > 0 {
		return MatchResult{Allowed: false, Refusals: refusals, Reason: refusals[0].Reason}
	}
	return MatchResult{Allowed: true}
}

// FilterHostEligible applies Phase 1 eligibility predicates plus run-slot
// availability for h.
func FilterHostEligible(h HostPlacement, req StepRequirements) MatchResult {
	res := FilterEligible(h.Labels, req)
	if h.freeSlots() <= 0 {
		r := Refusal{
			Kind:   RefusalResource,
			Code:   "run_slots",
			Axis:   "slots",
			Need:   1,
			Have:   0,
			Reason: "worker has no free run slots",
		}
		res.Allowed = false
		res.Refusals = append(res.Refusals, r)
		if res.Reason == "" {
			res.Reason = r.Reason
		}
	}
	return res
}

// CandidateScore is Phase 2's ranking of one eligible host.
type CandidateScore struct {
	// HighPressure is 1 when the host's worst PSI is at or above [PSIHigh]
	// (or invalid), steering all new work away from already-stalled hosts.
	HighPressure int
	// Repurpose is 1 for a host whose scarce capability (nesting, a GPU)
	// a capability-free step can run without, so that capability stays
	// free for the steps that need it; 0 for any other host.
	Repurpose int
	// ScarcityPenalty weights unused scarce capabilities (GPU, nested,
	// KVM) that req does not ask for; lower is better.
	ScarcityPenalty int
	// Pressure is the host's worst live PSI figure, in percent; lower is better.
	Pressure float64
	// Sticky is 1 when the host is the step's preferred worker.
	Sticky int
	// Slots is how many free run slots the host has.
	Slots int
	// Headroom is the tightest ratio of free room to what the step needs,
	// on the axes it sets: a host with more to spare is preferred.
	Headroom float64
}

func sanitizeScorePressure(p float64) float64 {
	if math.IsNaN(p) || math.IsInf(p, 0) || p < 0 {
		return math.Inf(1)
	}
	return p
}

func sanitizeScoreHeadroom(h float64) float64 {
	if math.IsNaN(h) {
		return math.Inf(-1)
	}
	return h
}

// cmpScore compares a and b under Phase 2's strict total priority order:
// non-high-pressure -> scarce-capability preservation -> lowest live PSI ->
// sticky affinity -> free slots -> normalized headroom. Returns -1 if a
// ranks ahead of b, +1 if b ranks ahead of a, or 0 if tied.
func cmpScore(a, b CandidateScore) int {
	if a.HighPressure != b.HighPressure {
		return cmp.Compare(a.HighPressure, b.HighPressure)
	}
	if a.ScarcityPenalty != b.ScarcityPenalty {
		return cmp.Compare(a.ScarcityPenalty, b.ScarcityPenalty)
	}
	if a.Repurpose != b.Repurpose {
		return cmp.Compare(b.Repurpose, a.Repurpose)
	}
	if pa, pb := sanitizeScorePressure(a.Pressure), sanitizeScorePressure(b.Pressure); pa != pb {
		return cmp.Compare(pa, pb)
	}
	if a.Sticky != b.Sticky {
		return cmp.Compare(b.Sticky, a.Sticky)
	}
	if a.Slots != b.Slots {
		return cmp.Compare(b.Slots, a.Slots)
	}
	if ha, hb := sanitizeScoreHeadroom(a.Headroom), sanitizeScoreHeadroom(b.Headroom); ha != hb {
		return cmp.Compare(hb, ha)
	}
	return 0
}

// better reports whether s ranks above o.
func (s CandidateScore) better(o CandidateScore) bool {
	return cmpScore(s, o) < 0
}

func scarcityPenalty(l WorkerLabels, req StepRequirements) int {
	penalty := 0
	if (l.hasGPU() || l.GPUVRAMGiB > 0) && !req.NeedsGPU() {
		penalty += 8
	}
	if l.Nested && !req.NeedsNested() {
		penalty += 4
	}
	if (l.KVM || l.Backend == BackendSmolvm) && !req.NeedsNested() && req.Backend != BackendSmolvm {
		penalty += 2
	}
	return penalty
}

// ScoreCandidate is Phase 2's score of one eligible host for req.
//
// A step prefers hosts that preserve unused scarce capabilities (preferring
// non-nested, non-GPU, Talos gVisor hosts for capability-free work, and
// non-GPU hosts for nested-only work), then lowest live PSI pressure, then
// sticky affinity, free run slots, and normalized headroom.
func ScoreCandidate(h HostPlacement, req StepRequirements) CandidateScore {
	repurpose := 0
	if req.CapabilityFree() && !h.Labels.Nested && !h.Labels.hasGPU() && h.Labels.GPUVRAMGiB <= 0 {
		repurpose = 1
	}
	sticky := 0
	if req.PreferredWorkerID != "" && h.Labels.WorkerID == req.PreferredWorkerID {
		sticky = 1
	}
	pressure := h.Labels.WorstPressure()
	highPressure := 0
	if math.IsNaN(pressure) || math.IsInf(pressure, 0) || pressure >= PSIHigh {
		highPressure = 1
	}
	return CandidateScore{
		HighPressure:    highPressure,
		Repurpose:       repurpose,
		ScarcityPenalty: scarcityPenalty(h.Labels, req),
		Pressure:        pressure,
		Sticky:          sticky,
		Slots:           h.freeSlots(),
		Headroom:        headroomRatio(h.Labels, req),
	}
}

// headroomRatio is the tightest free-over-needed ratio of the axes req
// sets; +Inf when it sets none, so headroom never decides such a step.
func headroomRatio(l WorkerLabels, req StepRequirements) float64 {
	ratio := math.Inf(1)
	for _, a := range []struct{ need, have float64 }{
		{float64(req.MinCPU), float64(l.CPU)},
		{float64(req.MinMemGiB), float64(l.MemGiB)},
		{float64(req.MinDiskGiB), float64(l.DiskGiB)},
	} {
		if a.need > 0 {
			ratio = math.Min(ratio, a.have/a.need)
		}
	}
	return ratio
}

// WorstPressure is the host's highest live PSI figure, in percent: a host
// that measured none is at 0. Out-of-range or infinite values fail high (+Inf)
// so scoring never prefers a corrupt pressure reading.
func (l WorkerLabels) WorstPressure() float64 {
	worst := 0.0
	for _, v := range []float64{l.PSICPUAvg10, l.PSIMemAvg10, l.PSIIOAvg10} {
		if math.IsNaN(v) {
			continue
		}
		if math.IsInf(v, 0) || v < 0 || v > 100 {
			return math.Inf(1)
		}
		worst = math.Max(worst, v)
	}
	return worst
}

// Placement is the outcome of [SelectWorker]. It is deterministic: the same
// hosts and step always give the same decision.
type Placement struct {
	// Step is the normalized requirement the decision was made for.
	Step StepRequirements
	// Eligible are the hosts Phase 1 admitted, by name, sorted.
	Eligible []string
	// Refused are the hosts Phase 1 excluded, by name, sorted, each with
	// its structured refusals.
	Refused []PlacementRefusal
	// Scores are the Phase 2 scores of every eligible host, best first.
	Scores []HostScore
	// Worker is the selected host's name, empty when none is eligible.
	Worker string
	// Reason says why no host was selected, or why the best was.
	Reason string
}

// PlacementRefusal is one host Phase 1 excluded, and why.
type PlacementRefusal struct {
	Worker   string    `json:"worker"`
	Refusals []Refusal `json:"refusals"`
}

// HostScore is one host's Phase 2 score.
type HostScore struct {
	Worker string         `json:"worker"`
	Score  CandidateScore `json:"score"`
}

// SelectWorker places req: Phase 1 hard-filters hosts, Phase 2 ranks every
// eligible one, and the best is selected. The order is total, so the result
// never depends on the order the hosts were given in.
func SelectWorker(hosts []HostPlacement, req StepRequirements) Placement {
	p := Placement{Step: req}
	byName := make(map[string]HostPlacement, len(hosts))
	for _, h := range hosts {
		name := h.name()
		prev, exists := byName[name]
		if !exists || h.LastSeen > prev.LastSeen {
			byName[name] = h
		}
	}
	names := sortedKeys(byName)
	type ranked struct {
		h     HostPlacement
		score CandidateScore
	}
	var best []ranked
	for _, name := range names {
		h := byName[name]
		res := FilterHostEligible(h, req)
		if !res.Allowed {
			p.Refused = append(p.Refused, PlacementRefusal{Worker: name, Refusals: res.Refusals})
			continue
		}
		p.Eligible = append(p.Eligible, name)
		best = append(best, ranked{h: h, score: ScoreCandidate(h, req)})
	}
	sort.Strings(p.Eligible)
	sort.Slice(p.Refused, func(i, j int) bool { return p.Refused[i].Worker < p.Refused[j].Worker })
	sort.Slice(best, func(i, j int) bool {
		a, b := best[i], best[j]
		if c := cmpScore(a.score, b.score); c != 0 {
			return c < 0
		}
		// Liveness, then the name, makes the order total.
		if a.h.LastSeen != b.h.LastSeen {
			return a.h.LastSeen > b.h.LastSeen
		}
		return a.h.name() < b.h.name()
	})
	for _, r := range best {
		p.Scores = append(p.Scores, HostScore{Worker: r.h.name(), Score: r.score})
	}
	if len(best) == 0 {
		p.Reason = "no worker satisfies the step's capability predicates, open pressure gate and min axes"
		return p
	}
	top := best[0]
	p.Worker = top.h.name()
	if req.CapabilityFree() && top.score.Repurpose == 1 {
		p.Reason = "capability-free step placed on a worker without nested or GPU capability, keeping scarce hosts free"
	} else {
		p.Reason = "lowest-pressure eligible worker"
	}
	return p
}
