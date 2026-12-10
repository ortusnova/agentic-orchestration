package hatchet

import (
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
// no slot count is taken as having one free.
func (h HostPlacement) freeSlots() int {
	if h.Slots <= 0 {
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

// CandidateScore is Phase 2's ranking of one eligible host. Higher is
// better.
type CandidateScore struct {
	// Repurpose is 1 for a host whose scarce capability (nesting, a GPU)
	// a capability-free step can run without, so that capability stays
	// free for the steps that need it; 0 for any other host.
	Repurpose int
	// Slots is how many free run slots the host has.
	Slots int
	// Sticky is 1 when the host is the step's preferred worker.
	Sticky int
	// Pressure is the host's worst live PSI figure, in percent.
	Pressure float64
	// Headroom is the tightest ratio of free room to what the step needs,
	// on the axes it sets: a host with more to spare is preferred.
	Headroom float64
}

// better reports whether s ranks above o.
func (s CandidateScore) better(o CandidateScore) bool {
	if s.Repurpose != o.Repurpose {
		return s.Repurpose > o.Repurpose
	}
	if s.Slots != o.Slots {
		return s.Slots > o.Slots
	}
	if s.Sticky != o.Sticky {
		return s.Sticky > o.Sticky
	}
	if s.Pressure != o.Pressure {
		return s.Pressure < o.Pressure
	}
	return s.Headroom > o.Headroom
}

// ScoreCandidate is Phase 2's score of one eligible host for req.
//
// A capability-free step prefers a host whose scarce capability it does not
// need, so that a nested KVM workstation or a GPU host stays free for the
// steps that do: a gVisor host outranks a nested one, and any GPU-free host
// outranks a GPU host. Among hosts whose suitability is equal, the one
// with more free slots, then the step's preferred worker, then the lowest
// live pressure wins, and headroom settles a tie.
func ScoreCandidate(h HostPlacement, req StepRequirements) CandidateScore {
	repurpose := 0
	if req.CapabilityFree() {
		if h.Labels.Nested || h.Labels.hasGPU() || h.Labels.GPUVRAMGiB > 0 {
			repurpose = 0
		} else {
			repurpose = 1
		}
	}
	sticky := 0
	if req.PreferredWorkerID != "" && h.Labels.WorkerID == req.PreferredWorkerID {
		sticky = 1
	}
	return CandidateScore{
		Repurpose: repurpose,
		Slots:     h.freeSlots(),
		Sticky:    sticky,
		Pressure:  h.Labels.WorstPressure(),
		Headroom:  headroomRatio(h.Labels, req),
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
// that measured none is at 0.
func (l WorkerLabels) WorstPressure() float64 {
	worst := 0.0
	for _, v := range []float64{l.PSICPUAvg10, l.PSIMemAvg10, l.PSIIOAvg10} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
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
	seen := map[string]bool{}
	type ranked struct {
		h     HostPlacement
		score CandidateScore
	}
	var best []ranked
	for _, h := range hosts {
		name := h.name()
		if seen[name] {
			continue
		}
		seen[name] = true
		res := FilterEligible(h.Labels, req)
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
		if a.score != b.score {
			return a.score.better(b.score)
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
