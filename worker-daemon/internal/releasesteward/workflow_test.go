package releasesteward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

const (
	digestAPIOld    = "sha256:0000000000000000000000000000000000000000000000000000000000000001"
	digestAPIv1     = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	digestAPIv2     = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	digestWorkerOld = "sha256:0000000000000000000000000000000000000000000000000000000000000002"
	digestWorkerv1  = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	digestBadSig    = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	digestMissing   = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
	digestSigRef1   = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	digestSigRef2   = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	digestSigRef3   = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.sleeps = append(c.sleeps, d)
	c.now = c.now.Add(d)
	c.mu.Unlock()
	return nil
}

type mockFactoryState struct {
	mu          sync.Mutex
	pending     map[string]MergedBuild
	refused     map[string]RefusedBuild
	checks      map[string][]CheckResult // keyed by repo@sha
	promotions  map[string]PromotionRecord
	activeID    string
	escalations []Escalation
	escalateErr error
}

func newMockFactoryState() *mockFactoryState {
	return &mockFactoryState{
		pending:    map[string]MergedBuild{},
		refused:    map[string]RefusedBuild{},
		checks:     map[string][]CheckResult{},
		promotions: map[string]PromotionRecord{},
	}
}

func (m *mockFactoryState) setChecks(repo, sha string, checks ...CheckResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checks[repo+"@"+sha] = checks
}

func (m *mockFactoryState) RecordMergedBuild(_ context.Context, build MergedBuild) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pending[build.BuildID] = build
	return nil
}

func (m *mockFactoryState) ListPendingBuilds(_ context.Context, deployEnv, targetEnv string) ([]MergedBuild, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []MergedBuild
	for _, b := range m.pending {
		if b.DeployEnv == deployEnv && b.TargetEnv == targetEnv {
			out = append(out, b)
		}
	}
	return out, nil
}

func (m *mockFactoryState) GetCheckResults(_ context.Context, repo, commitSHA string) ([]CheckResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.checks[repo+"@"+commitSHA]), nil
}

func (m *mockFactoryState) MarkBuildRefused(_ context.Context, buildID string, code RefusalCode, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.pending[buildID]
	delete(m.pending, buildID)
	m.refused[buildID] = RefusedBuild{
		BuildID:    buildID,
		Repository: b.Repository,
		PRNumber:   b.PRNumber,
		CommitSHA:  b.CommitSHA,
		Code:       code,
		Reason:     reason,
	}
	return nil
}

func (m *mockFactoryState) GetActivePromotion(_ context.Context, deployEnv, targetEnv string) (*PromotionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeID == "" {
		return nil, nil
	}
	rec, ok := m.promotions[m.activeID]
	if !ok || rec.DeployEnv != deployEnv || rec.TargetEnvironment != targetEnv {
		return nil, nil
	}
	cp := rec
	return &cp, nil
}

func (m *mockFactoryState) GetPromotion(_ context.Context, promotionID string) (*PromotionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.promotions[promotionID]
	if !ok {
		return nil, nil
	}
	cp := rec
	return &cp, nil
}

func (m *mockFactoryState) SavePromotion(_ context.Context, rec PromotionRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.promotions[rec.PromotionID] = rec
	if rec.Status == PromotionStatusStaging || rec.Status == PromotionStatusAwaitingApproval || rec.Status == PromotionStatusMergedSoaking {
		m.activeID = rec.PromotionID
	} else if m.activeID == rec.PromotionID {
		m.activeID = ""
	}
	return nil
}

func (m *mockFactoryState) MarkBuildsPromoted(_ context.Context, buildIDs []string, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range buildIDs {
		delete(m.pending, id)
	}
	return nil
}

func (m *mockFactoryState) EmitEscalation(_ context.Context, esc Escalation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.escalateErr != nil {
		return m.escalateErr
	}
	m.escalations = append(m.escalations, esc)
	return nil
}

type mockZot struct {
	mu      sync.Mutex
	digests map[string]DigestVerification // keyed by image+"@"+digest
}

func newMockZot() *mockZot {
	return &mockZot{digests: map[string]DigestVerification{}}
}

func (z *mockZot) set(image, digest string, ver DigestVerification) {
	z.mu.Lock()
	defer z.mu.Unlock()
	ver.Image = image
	ver.Digest = digest
	z.digests[image+"@"+digest] = ver
}

func (z *mockZot) VerifySignedDigest(_ context.Context, registryHost, image, digest string) (DigestVerification, error) {
	z.mu.Lock()
	defer z.mu.Unlock()
	ver, ok := z.digests[image+"@"+digest]
	if !ok {
		return DigestVerification{
			RegistryHost: registryHost,
			Image:        image,
			Digest:       digest,
			Exists:       false,
			Signed:       false,
			Reason:       "digest not found in zot",
		}, nil
	}
	ver.RegistryHost = registryHost
	return ver, nil
}

type mockFleetSCM struct {
	mu               sync.Mutex
	currentPins      map[string]DigestPin
	nextPR           int
	prs              map[int]PullRequestInfo
	promotionReqs    []PromotionPRRequest
	rollbackReqs     []RollbackPRRequest
	rollbackOpenErr  error
	promotionOpenErr error
}

func newMockFleetSCM() *mockFleetSCM {
	return &mockFleetSCM{
		currentPins: map[string]DigestPin{
			"api": {
				Component:    "api",
				ManifestPath: "clusters/prod/apps/api/kustomization.yaml",
				Image:        "zot.example.internal/acme/api",
				Digest:       digestAPIOld,
			},
			"worker": {
				Component:    "worker",
				ManifestPath: "clusters/prod/apps/worker/kustomization.yaml",
				Image:        "zot.example.internal/acme/worker",
				Digest:       digestWorkerOld,
			},
		},
		nextPR: 50,
		prs:    map[int]PullRequestInfo{},
	}
}

func (s *mockFleetSCM) GetCurrentPins(_ context.Context, _, _ string, components []string) (map[string]DigestPin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]DigestPin, len(components))
	for _, c := range components {
		if p, ok := s.currentPins[c]; ok {
			out[c] = p
		}
	}
	return out, nil
}

func (s *mockFleetSCM) UpsertPromotionPR(_ context.Context, req PromotionPRRequest) (PullRequestInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.promotionOpenErr != nil {
		return PullRequestInfo{}, s.promotionOpenErr
	}
	s.promotionReqs = append(s.promotionReqs, req)
	num := req.ExistingPR
	updated := num > 0
	if num == 0 {
		num = s.nextPR
		s.nextPR++
	}
	pr := PullRequestInfo{
		Number:  num,
		URL:     fmt.Sprintf("https://git.example.internal/%s/pulls/%d", req.FleetRepo, num),
		Branch:  req.Branch,
		HeadSHA: fmt.Sprintf("fleet-head-%d", len(s.promotionReqs)),
		State:   "open",
		Merged:  false,
		Updated: updated,
	}
	s.prs[num] = pr
	return pr, nil
}

func (s *mockFleetSCM) GetPullRequest(_ context.Context, _ string, prNumber int) (PullRequestInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr, ok := s.prs[prNumber]
	if !ok {
		return PullRequestInfo{}, fmt.Errorf("PR #%d not found", prNumber)
	}
	return pr, nil
}

func (s *mockFleetSCM) humanMergePR(prNumber int, actor string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr := s.prs[prNumber]
	pr.State = "merged"
	pr.Merged = true
	pr.MergedBy = actor
	pr.MergedAt = at
	pr.MergeCommit = fmt.Sprintf("merge-sha-%d", prNumber)
	s.prs[prNumber] = pr
}

func (s *mockFleetSCM) closePRWithoutMerge(prNumber int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr := s.prs[prNumber]
	pr.State = "closed"
	pr.Merged = false
	s.prs[prNumber] = pr
}

func (s *mockFleetSCM) OpenRollbackPR(_ context.Context, req RollbackPRRequest) (PullRequestInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rollbackOpenErr != nil {
		return PullRequestInfo{}, s.rollbackOpenErr
	}
	s.rollbackReqs = append(s.rollbackReqs, req)
	num := s.nextPR
	s.nextPR++
	pr := PullRequestInfo{
		Number:  num,
		URL:     fmt.Sprintf("https://git.example.internal/%s/pulls/%d", req.FleetRepo, num),
		Branch:  req.Branch,
		HeadSHA: fmt.Sprintf("rollback-head-%d", num),
		State:   "open",
		Merged:  false,
	}
	s.prs[num] = pr
	return pr, nil
}

type soakPollFixture struct {
	errRate ErrorRateSample
	pods    PodHealthSample
	alerts  []ActiveAlert
}

type mockOpenObserve struct {
	mu        sync.Mutex
	polls     []soakPollFixture
	pollIdx   int
	corrLogs  []LogEntry
	corrTrace []TraceSummary
	corrCalls int
	windows   []TimeRange
}

func (o *mockOpenObserve) currentPollLocked() soakPollFixture {
	if len(o.polls) == 0 {
		return soakPollFixture{}
	}
	idx := o.pollIdx
	if idx >= len(o.polls) {
		idx = len(o.polls) - 1
	}
	return o.polls[idx]
}

func (o *mockOpenObserve) QueryErrorRate(_ context.Context, _ string, win TimeRange) (ErrorRateSample, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.windows = append(o.windows, win)
	return o.currentPollLocked().errRate, nil
}

func (o *mockOpenObserve) QueryPodHealth(_ context.Context, _ string, win TimeRange) (PodHealthSample, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.windows = append(o.windows, win)
	return o.currentPollLocked().pods, nil
}

func (o *mockOpenObserve) QueryActiveAlerts(_ context.Context, _ string, win TimeRange) ([]ActiveAlert, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.windows = append(o.windows, win)
	alerts := slices.Clone(o.currentPollLocked().alerts)
	o.pollIdx++
	return alerts, nil
}

func (o *mockOpenObserve) QueryCorrelatedEvidence(_ context.Context, _ string, win TimeRange, _ int) ([]LogEntry, []TraceSummary, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.windows = append(o.windows, win)
	o.corrCalls++
	return slices.Clone(o.corrLogs), slices.Clone(o.corrTrace), nil
}

func testConfig() Config {
	return Config{
		WorkflowName:      "release-steward",
		DeployEnv:         "prod",
		TargetEnvironment: "metal-prod",
		Fleet: FleetConfig{
			Repository:      "acme/fleet",
			BaseBranch:      "main",
			PromotionLabels: []string{"release-steward", "flux-promotion"},
			RollbackLabels:  []string{"release-steward"},
		},
		Zot: ZotConfig{
			RegistryHost:   "zot.example.internal",
			AllowedSigners: []string{"forgejo-buildkit@acme.example"},
		},
		Artifacts: []ArtifactRule{
			{
				Component:    "api",
				SourceRepo:   "acme/platform",
				Image:        "zot.example.internal/acme/api",
				ManifestPath: "clusters/prod/apps/api/kustomization.yaml",
			},
			{
				Component:    "worker",
				SourceRepo:   "acme/platform",
				Image:        "zot.example.internal/acme/worker",
				ManifestPath: "clusters/prod/apps/worker/kustomization.yaml",
			},
		},
		BatchWindow:  15 * time.Minute,
		MaxBatchSize: 10,
		Soak: SoakConfig{
			Duration:          2 * time.Minute,
			PollInterval:      30 * time.Second,
			MaxErrorRatePct:   5.0,
			MaxCrashLoopPods:  1,
			MaxNotReadyPods:   1,
			MaxActiveAlerts:   1,
			ErrorRateQuery:    "SELECT error_rate FROM prod_logs",
			CrashLoopQuery:    "SELECT crashloops FROM k8s_events",
			ActiveAlertsQuery: "SELECT * FROM alerts WHERE state='firing'",
		},
	}
}

func newTestHarness(t *testing.T, cfg Config) (*Workflow, *mockFactoryState, *mockZot, *mockOpenObserve, *mockFleetSCM, *fakeClock) {
	t.Helper()
	fs := newMockFactoryState()
	zot := newMockZot()
	oo := &mockOpenObserve{}
	scm := newMockFleetSCM()
	clk := newFakeClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))

	zot.set("zot.example.internal/acme/api", digestAPIv1, DigestVerification{
		Exists: true, Signed: true, SignatureRef: digestSigRef1, SignerIdentity: "forgejo-buildkit@acme.example", VerifiedAt: clk.Now(),
	})
	zot.set("zot.example.internal/acme/api", digestAPIv2, DigestVerification{
		Exists: true, Signed: true, SignatureRef: digestSigRef2, SignerIdentity: "forgejo-buildkit@acme.example", VerifiedAt: clk.Now(),
	})
	zot.set("zot.example.internal/acme/worker", digestWorkerv1, DigestVerification{
		Exists: true, Signed: true, SignatureRef: digestSigRef3, SignerIdentity: "forgejo-buildkit@acme.example", VerifiedAt: clk.Now(),
	})
	zot.set("zot.example.internal/acme/api", digestBadSig, DigestVerification{
		Exists: true, Signed: false, Reason: "no cosign signature found", VerifiedAt: clk.Now(),
	})

	wf, err := New(cfg, Dependencies{
		FactoryState: fs,
		Zot:          zot,
		OpenObserve:  oo,
		FleetSCM:     scm,
		Clock:        clk,
		Log:          slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("New workflow: %v", err)
	}
	return wf, fs, zot, oo, scm, clk
}

func passingChecks(sha string) []CheckResult {
	return []CheckResult{
		{Name: "dev", Status: "passed", CommitSHA: sha, Summary: "dev suite green", URL: "https://ci.example/dev/" + sha[:7]},
		{Name: "ENV=vm", Status: "passed", CommitSHA: sha, Summary: "ENV=vm smoke passed", URL: "https://ci.example/vm/" + sha[:7]},
	}
}

func TestMultiPRDigestBatchingAndSingleBatchedPromotionPR(t *testing.T) {
	ctx := context.Background()
	wf, fs, _, _, scm, clk := newTestHarness(t, testConfig())

	// PR #101 merges at t=0 -> within 15m batch window, must wait without opening PR.
	b1 := MergedBuild{
		BuildID:    "build-101",
		Repository: "acme/platform",
		PRNumber:   101,
		PRURL:      "https://git.example.internal/acme/platform/pulls/101",
		Title:      "feat(api): add batching endpoint",
		CommitSHA:  "111111111111aaaa",
		Author:     "alice",
		MergedAt:   clk.Now(),
		Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b1.Repository, b1.CommitSHA, passingChecks(b1.CommitSHA)...)

	batch1, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b1})
	if err != nil {
		t.Fatalf("CollectAndVerify b1: %v", err)
	}
	if batch1.Ready || batch1.Status != "waiting_batch_window" {
		t.Fatalf("expected waiting_batch_window, got status=%q ready=%v", batch1.Status, batch1.Ready)
	}
	stagedSkip, err := wf.StagePromotion(ctx, batch1)
	if err != nil || !stagedSkip.Skipped {
		t.Fatalf("expected stage skip while waiting batch window, got %+v err=%v", stagedSkip, err)
	}
	if len(scm.promotionReqs) != 0 {
		t.Fatalf("no fleet PR should open before batch window elapses; got %d", len(scm.promotionReqs))
	}

	// PR #102 merges at t=+5m touching worker, and PR #103 merges at t=+16m updating api.
	clk.Advance(5 * time.Minute)
	b2 := MergedBuild{
		BuildID:    "build-102",
		Repository: "acme/platform",
		PRNumber:   102,
		PRURL:      "https://git.example.internal/acme/platform/pulls/102",
		Title:      "feat(worker): optimize queue polling",
		CommitSHA:  "222222222222bbbb",
		Author:     "bob",
		MergedAt:   clk.Now(),
		Artifacts:  []BuildArtifact{{Component: "worker", Image: "zot.example.internal/acme/worker", Digest: digestWorkerv1}},
	}
	fs.setChecks(b2.Repository, b2.CommitSHA, passingChecks(b2.CommitSHA)...)
	batchMid, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b2})
	if err != nil {
		t.Fatalf("CollectAndVerify b2: %v", err)
	}
	if batchMid.Ready || batchMid.Status != "waiting_batch_window" || len(batchMid.PendingBuildIDs) != 2 {
		t.Fatalf("expected 2 pending builds still waiting batch window, got %+v", batchMid)
	}

	clk.Advance(11 * time.Minute) // t=+16m > 15m batch window
	b3 := MergedBuild{
		BuildID:    "build-103",
		Repository: "acme/platform",
		PRNumber:   103,
		PRURL:      "https://git.example.internal/acme/platform/pulls/103",
		Title:      "fix(api): refine pagination header",
		CommitSHA:  "333333333333cccc",
		Author:     "carol",
		MergedAt:   clk.Now(),
		Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv2}},
	}
	fs.setChecks(b3.Repository, b3.CommitSHA, passingChecks(b3.CommitSHA)...)

	batch2, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b3})
	if err != nil {
		t.Fatalf("CollectAndVerify b3: %v", err)
	}
	if !batch2.Ready || batch2.Status != "ready" {
		t.Fatalf("expected ready batch after window elapsed, got %+v", batch2)
	}
	if len(batch2.IncludedBuilds) != 3 {
		t.Fatalf("expected 3 included builds, got %d", len(batch2.IncludedBuilds))
	}
	if len(batch2.VerifiedPins) != 2 {
		t.Fatalf("expected 2 coalesced component pins, got %d", len(batch2.VerifiedPins))
	}
	// api must coalesce to newer digestAPIv2 while worker gets digestWorkerv1.
	if batch2.VerifiedPins[0].Component != "api" || batch2.VerifiedPins[0].Digest != digestAPIv2 {
		t.Fatalf("expected api pinned to digestAPIv2, got %+v", batch2.VerifiedPins[0])
	}
	if batch2.VerifiedPins[1].Component != "worker" || batch2.VerifiedPins[1].Digest != digestWorkerv1 {
		t.Fatalf("expected worker pinned to digestWorkerv1, got %+v", batch2.VerifiedPins[1])
	}

	staged, err := wf.StagePromotion(ctx, batch2)
	if err != nil {
		t.Fatalf("StagePromotion: %v", err)
	}
	if staged.UpdatedExistingPR || staged.PR.Number != 50 || staged.PR.Merged {
		t.Fatalf("expected new open promotion PR #50 (never auto-merged), got %+v", staged.PR)
	}
	if len(staged.RollbackPins) != 2 || staged.RollbackPins[0].Digest != digestAPIOld || staged.RollbackPins[1].Digest != digestWorkerOld {
		t.Fatalf("expected exact prior rollback digests, got %+v", staged.RollbackPins)
	}
	// Verify Markdown proof bundle contains all required evidence sections.
	for _, want := range []string{
		"# Release Steward Promotion Proof Bundle",
		"#101", "#102", "#103",
		digestAPIv2, digestWorkerv1,
		digestSigRef2, digestSigRef3, "forgejo-buildkit@acme.example",
		"`dev`", "`ENV=vm`",
		digestAPIOld, digestWorkerOld,
		DefaultCanaryPolicyID,
		"Human Approval Required:** `true`",
	} {
		if !strings.Contains(staged.ProofBundle, want) {
			t.Errorf("proof bundle missing %q:\n%s", want, staged.ProofBundle)
		}
	}

	// While PR #50 is still awaiting human approval, PR #104 arrives -> updates PR #50 in place
	// and preserves the original rollback digests (digestAPIOld, digestWorkerOld)!
	clk.Advance(16 * time.Minute)
	b4 := MergedBuild{
		BuildID:    "build-104",
		Repository: "acme/platform",
		PRNumber:   104,
		PRURL:      "https://git.example.internal/acme/platform/pulls/104",
		Title:      "chore(api): tune timeout",
		CommitSHA:  "444444444444dddd",
		Author:     "dave",
		MergedAt:   clk.Now(),
		Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b4.Repository, b4.CommitSHA, passingChecks(b4.CommitSHA)...)

	batch3, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b4, ForceFlush: true})
	if err != nil {
		t.Fatalf("CollectAndVerify b4: %v", err)
	}
	updated, err := wf.StagePromotion(ctx, batch3)
	if err != nil {
		t.Fatalf("StagePromotion update: %v", err)
	}
	if !updated.UpdatedExistingPR || updated.PR.Number != 50 {
		t.Fatalf("expected existing PR #50 to be updated in place, got %+v", updated)
	}
	if updated.RollbackPins[0].Digest != digestAPIOld {
		t.Fatalf("updating an open batched PR must preserve original rollback digest %s, got %s", digestAPIOld, updated.RollbackPins[0].Digest)
	}
	if !strings.Contains(updated.ProofBundle, "#101") || !strings.Contains(updated.ProofBundle, "#104") {
		t.Fatalf("updated proof bundle must include prior and newly merged PRs")
	}
}

func TestUrgentFastPathBypassesBatchWaitForOpsRepair(t *testing.T) {
	ctx := context.Background()
	wf, fs, _, _, scm, clk := newTestHarness(t, testConfig())

	urgentBuild := MergedBuild{
		BuildID:        "build-ops-repair-1",
		Repository:     "acme/platform",
		PRNumber:       201,
		Title:          "fix(api): patch memory leak detected by ops-repair",
		CommitSHA:      "999999999999eeee",
		Author:         "ops-repair-bot",
		MergedAt:       clk.Now(),
		SourceWorkflow: "ops-repair",
		Labels:         []string{"ops-repair", "urgent"},
		Artifacts:      []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(urgentBuild.Repository, urgentBuild.CommitSHA, passingChecks(urgentBuild.CommitSHA)...)

	// Only 10 seconds into 15-minute batch window, urgent fast-path flushes immediately.
	clk.Advance(10 * time.Second)
	batch, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &urgentBuild})
	if err != nil {
		t.Fatalf("CollectAndVerify urgent: %v", err)
	}
	if !batch.Ready || !batch.UrgentFastPath || !batch.BatchWaitBypassed {
		t.Fatalf("expected urgent fast-path bypass, got %+v", batch)
	}

	staged, err := wf.StagePromotion(ctx, batch)
	if err != nil {
		t.Fatalf("StagePromotion urgent: %v", err)
	}
	if !staged.UrgentFastPath || len(scm.promotionReqs) != 1 || !strings.HasPrefix(scm.promotionReqs[0].Title, "[URGENT] ") {
		t.Fatalf("expected [URGENT] fleet promotion PR, got %+v", scm.promotionReqs)
	}
	if !slices.Contains(scm.promotionReqs[0].Labels, "urgent") {
		t.Fatalf("expected urgent label on PR, got %v", scm.promotionReqs[0].Labels)
	}

	// Even on urgent fast-path, metal prod MUST still pause on the human Flux approval gate!
	gate, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatalf("EvaluateHumanGate: %v", err)
	}
	if gate.Approved || !gate.NeedsHuman {
		t.Fatalf("urgent metal prod promotion must still pause for human Flux approval, got %+v", gate)
	}
}

func TestVerificationRefusalsMissingSignatureAndFailedDevChecks(t *testing.T) {
	tests := []struct {
		name     string
		digest   string
		checks   []CheckResult
		signer   string
		wantCode RefusalCode
		extraZot bool
	}{
		{
			name:     "missing signature in zot",
			digest:   digestBadSig,
			checks:   passingChecks("aaaa1111aaaa1111"),
			wantCode: RefusalMissingDigestSignature,
		},
		{
			name:     "digest missing from zot",
			digest:   digestMissing,
			checks:   passingChecks("aaaa1111aaaa1111"),
			wantCode: RefusalDigestNotFoundInZot,
		},
		{
			name:     "mutable tag rejected as invalid digest",
			digest:   "latest",
			checks:   passingChecks("aaaa1111aaaa1111"),
			wantCode: RefusalInvalidDigest,
		},
		{
			name:     "untrusted signer identity",
			digest:   "sha256:6666666666666666666666666666666666666666666666666666666666666666",
			checks:   passingChecks("aaaa1111aaaa1111"),
			signer:   "unknown-signer@evil.example",
			wantCode: RefusalUntrustedSigner,
			extraZot: true,
		},
		{
			name:   "failed dev check",
			digest: digestAPIv1,
			checks: []CheckResult{
				{Name: "dev", Status: "failed", CommitSHA: "aaaa1111aaaa1111", Summary: "unit test panic"},
				{Name: "ENV=vm", Status: "passed", CommitSHA: "aaaa1111aaaa1111"},
			},
			wantCode: RefusalRequiredCheckFailed,
		},
		{
			name:   "missing ENV=vm check",
			digest: digestAPIv1,
			checks: []CheckResult{
				{Name: "dev", Status: "passed", CommitSHA: "aaaa1111aaaa1111"},
			},
			wantCode: RefusalRequiredCheckMissing,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			wf, fs, zot, _, scm, clk := newTestHarness(t, testConfig())
			if tc.extraZot {
				zot.set("zot.example.internal/acme/api", tc.digest, DigestVerification{
					Exists: true, Signed: true, SignatureRef: digestSigRef1, SignerIdentity: tc.signer, VerifiedAt: clk.Now(),
				})
			}

			build := MergedBuild{
				BuildID:    "build-refuse-" + string(tc.wantCode),
				Repository: "acme/platform",
				PRNumber:   301,
				Title:      "test refusal build",
				CommitSHA:  "aaaa1111aaaa1111",
				MergedAt:   clk.Now().Add(-20 * time.Minute),
				Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: tc.digest}},
			}
			fs.setChecks(build.Repository, build.CommitSHA, tc.checks...)

			out, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &build})
			if !errors.Is(err, ErrVerificationRefused) || !errors.Is(err, deliverable.ErrGateFailed) {
				t.Fatalf("expected ErrVerificationRefused (wrapping ErrGateFailed), got err=%v", err)
			}
			if out.Ready || len(out.RefusedBuilds) != 1 || out.RefusedBuilds[0].Code != tc.wantCode {
				t.Fatalf("expected refusal code %q, got out=%+v", tc.wantCode, out)
			}
			if _, ok := fs.refused[build.BuildID]; !ok {
				t.Fatalf("expected build %q marked refused in factory-state", build.BuildID)
			}
			if len(scm.promotionReqs) != 0 {
				t.Fatalf("refused build must never open a fleet promotion PR")
			}
		})
	}
}

func TestStrictBatchVsPartialBatchRefusal(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()
	cfg.StrictBatch = true
	wf, fs, _, _, _, clk := newTestHarness(t, cfg)

	good := MergedBuild{
		BuildID:    "build-good",
		Repository: "acme/platform",
		PRNumber:   401,
		Title:      "good build",
		CommitSHA:  "good1111good1111",
		MergedAt:   clk.Now().Add(-20 * time.Minute),
		Artifacts:  []BuildArtifact{{Component: "worker", Image: "zot.example.internal/acme/worker", Digest: digestWorkerv1}},
	}
	bad := MergedBuild{
		BuildID:    "build-bad",
		Repository: "acme/platform",
		PRNumber:   402,
		Title:      "unsigned build",
		CommitSHA:  "badd2222badd2222",
		MergedAt:   clk.Now().Add(-19 * time.Minute),
		Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestBadSig}},
	}
	fs.setChecks(good.Repository, good.CommitSHA, passingChecks(good.CommitSHA)...)
	fs.setChecks(bad.Repository, bad.CommitSHA, passingChecks(bad.CommitSHA)...)
	_ = fs.RecordMergedBuild(ctx, good)

	out, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &bad})
	if !errors.Is(err, ErrVerificationRefused) || out.Ready {
		t.Fatalf("strict batch must refuse entire batch when any build fails, got out=%+v err=%v", out, err)
	}
}

type stubCanaryEvaluator struct {
	called bool
	allow  bool
}

func (e *stubCanaryEvaluator) Evaluate(_ context.Context, req PromotionPolicyRequest) (PromotionPolicyDecision, error) {
	e.called = true
	return PromotionPolicyDecision{
		PolicyID:         req.Policy.PolicyID,
		AllowAutoPromote: e.allow,
		RequireHumanGate: !e.allow,
		Reason:           "custom canary evaluator",
	}, nil
}

func TestHumanGatePauseAndCanaryAutoPromoteExtensionPoint(t *testing.T) {
	ctx := context.Background()

	// 1. Default V1HumanGatePolicy always enforces human approval even if Enabled=true.
	dec, err := (V1HumanGatePolicy{}).Evaluate(ctx, PromotionPolicyRequest{
		DeployEnv:         "prod",
		TargetEnvironment: "metal-prod",
		Policy:            CanaryAutoPromotePolicy{Enabled: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if dec.AllowAutoPromote || !dec.RequireHumanGate || dec.PolicyID != DefaultCanaryPolicyID {
		t.Fatalf("V1HumanGatePolicy must never allow metal prod auto-promote, got %+v", dec)
	}

	// 2. When CanaryAutoPromote.Enabled is false (default), even an injected evaluator
	// returning allow=true is forced to RequireHumanGate=true by the disabled-by-default guard.
	cfg := testConfig()
	fs := newMockFactoryState()
	zot := newMockZot()
	oo := &mockOpenObserve{}
	scm := newMockFleetSCM()
	clk := newFakeClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	zot.set("zot.example.internal/acme/api", digestAPIv1, DigestVerification{
		Exists: true, Signed: true, SignatureRef: digestSigRef1, SignerIdentity: "forgejo-buildkit@acme.example", VerifiedAt: clk.Now(),
	})
	eval := &stubCanaryEvaluator{allow: true}
	wf, err := New(cfg, Dependencies{
		FactoryState: fs, Zot: zot, OpenObserve: oo, FleetSCM: scm,
		CanaryPolicy: eval, Clock: clk, Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}

	b := MergedBuild{
		BuildID: "b-gate", Repository: "acme/platform", PRNumber: 501,
		Title: "gate test", CommitSHA: "5015015015015015",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)

	batch, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
	if err != nil {
		t.Fatal(err)
	}
	staged, err := wf.StagePromotion(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if !eval.called {
		t.Fatal("expected CanaryAutoPromoteEvaluator extension point to be consulted")
	}
	if staged.PolicyDecision.AllowAutoPromote || !staged.PolicyDecision.RequireHumanGate {
		t.Fatalf("disabled-by-default CanaryAutoPromote must enforce human gate, got %+v", staged.PolicyDecision)
	}

	// Gate pauses while PR is still open.
	gate, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatal(err)
	}
	if gate.Approved || !gate.NeedsHuman {
		t.Fatalf("expected human wait pause while PR is open, got %+v", gate)
	}

	// Soak watch refuses to run before PR is human-merged.
	if _, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID}); !errors.Is(err, ErrPromotionNotMerged) {
		t.Fatalf("expected ErrPromotionNotMerged before human merge, got %v", err)
	}

	// Once human merges PR, gate passes and marks promotion merged_soaking.
	scm.humanMergePR(staged.PR.Number, "operator-alice", clk.Now())
	gate2, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatal(err)
	}
	if !gate2.Approved || gate2.NeedsHuman || gate2.PR.MergedBy != "operator-alice" {
		t.Fatalf("expected gate approval after human merge, got %+v", gate2)
	}

	// Closed without merge fails the gate.
	scm.closePRWithoutMerge(staged.PR.Number)
	if _, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID}); !errors.Is(err, deliverable.ErrGateFailed) {
		t.Fatalf("expected ErrGateFailed when PR closed without merge, got %v", err)
	}
}

func TestHealthySoakCompletion(t *testing.T) {
	ctx := context.Background()
	wf, fs, _, oo, scm, clk := newTestHarness(t, testConfig())

	b := MergedBuild{
		BuildID: "b-healthy", Repository: "acme/platform", PRNumber: 601,
		Title: "healthy release", CommitSHA: "6016016016016016",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)

	batch, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
	if err != nil {
		t.Fatal(err)
	}
	staged, err := wf.StagePromotion(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	scm.humanMergePR(staged.PR.Number, "operator-bob", clk.Now())
	if _, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID}); err != nil {
		t.Fatal(err)
	}

	// All soak polls healthy (including a resolved alert that must not trip firing threshold).
	oo.polls = []soakPollFixture{
		{
			errRate: ErrorRateSample{ErrorRatePct: 0.4, ErrorCount: 2, TotalCount: 500},
			pods:    PodHealthSample{},
			alerts:  []ActiveAlert{{Name: "OldAlert", State: "resolved", Severity: "warning"}},
		},
	}

	soak, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatalf("RunSoakWatch healthy: %v", err)
	}
	if !soak.Healthy || soak.RegressionDetected || soak.Status != PromotionStatusPromoted {
		t.Fatalf("expected healthy soak completion, got %+v", soak)
	}
	if soak.PollsCompleted < 4 {
		t.Fatalf("expected multiple soak polls over 2m/30s window, got %d", soak.PollsCompleted)
	}
	if len(scm.rollbackReqs) != 0 || len(fs.escalations) != 0 {
		t.Fatalf("healthy soak must not open rollback PR or emit escalation; rollbacks=%d escalations=%d", len(scm.rollbackReqs), len(fs.escalations))
	}
	rec, _ := fs.GetPromotion(ctx, staged.PromotionID)
	if rec.Status != PromotionStatusPromoted {
		t.Fatalf("expected factory-state status promoted, got %q", rec.Status)
	}
}

func TestPostRolloutRegressionOpensCleanRollbackPRAndUrgentEscalation(t *testing.T) {
	tests := []struct {
		name       string
		poll       soakPollFixture
		wantMetric string
	}{
		{
			name: "error rate spike",
			poll: soakPollFixture{
				errRate: ErrorRateSample{ErrorRatePct: 14.5, ErrorCount: 29, TotalCount: 200},
			},
			wantMetric: "error_rate",
		},
		{
			name: "pod crashloop regression",
			poll: soakPollFixture{
				pods: PodHealthSample{
					CrashLoopPods: []PodStatus{{
						Namespace: "prod", Pod: "api-7f8b9-xyz", Container: "api",
						Reason: "CrashLoopBackOff", RestartCount: 5, Message: "panic: nil pointer",
					}},
				},
			},
			wantMetric: "pod_crashloop",
		},
		{
			name: "pod readiness regression",
			poll: soakPollFixture{
				pods: PodHealthSample{
					NotReadyPods: []PodStatus{{
						Namespace: "prod", Pod: "worker-4a2b-abc", Container: "worker",
						Reason: "ReadinessProbeFailed", RestartCount: 0, Message: "HTTP 503 on /readyz",
					}},
				},
			},
			wantMetric: "pod_not_ready",
		},
		{
			name: "active firing alert spike",
			poll: soakPollFixture{
				alerts: []ActiveAlert{{
					Name: "High5xxRate", Severity: "critical", State: "firing",
					Summary: "5xx rate above SLO on metal-prod", StartsAt: time.Date(2026, 12, 10, 12, 1, 0, 0, time.UTC),
				}},
			},
			wantMetric: "active_alerts",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			wf, fs, _, oo, scm, clk := newTestHarness(t, testConfig())

			b := MergedBuild{
				BuildID: "b-regress", Repository: "acme/platform", PRNumber: 701,
				Title: "release causing regression", CommitSHA: "7017017017017017",
				MergedAt: clk.Now().Add(-20 * time.Minute),
				Artifacts: []BuildArtifact{
					{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv2},
					{Component: "worker", Image: "zot.example.internal/acme/worker", Digest: digestWorkerv1},
				},
			}
			fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)

			batch, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
			if err != nil {
				t.Fatal(err)
			}
			staged, err := wf.StagePromotion(ctx, batch)
			if err != nil {
				t.Fatal(err)
			}
			scm.humanMergePR(staged.PR.Number, "operator-carol", clk.Now())
			if _, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID}); err != nil {
				t.Fatal(err)
			}

			oo.polls = []soakPollFixture{
				{errRate: ErrorRateSample{ErrorRatePct: 0.1, TotalCount: 100}}, // poll 1 healthy
				tc.poll, // poll 2 regresses
			}
			oo.corrLogs = []LogEntry{{
				Timestamp: clk.Now().Add(30 * time.Second),
				Service:   "api",
				Level:     "ERROR",
				TraceID:   "trace-deadbeef-1",
				Message:   "database pool exhausted after schema change",
			}}
			oo.corrTrace = []TraceSummary{{
				TraceID:    "trace-deadbeef-1",
				Service:    "api",
				Operation:  "POST /v1/orders",
				Status:     "ERROR",
				DurationMs: 1420.5,
				ErrorMsg:   "pq: connection refused",
				Timestamp:  clk.Now().Add(30 * time.Second),
			}}

			soak, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
			if err != nil {
				t.Fatalf("RunSoakWatch regression: %v", err)
			}
			if soak.Healthy || !soak.RegressionDetected || soak.Status != PromotionStatusRolledBack {
				t.Fatalf("expected rolled_back regression output, got %+v", soak)
			}
			if len(soak.Breaches) == 0 || soak.Breaches[0].Metric != tc.wantMetric {
				t.Fatalf("expected breach metric %q, got %+v", tc.wantMetric, soak.Breaches)
			}
			if oo.corrCalls != 1 {
				t.Fatalf("expected correlated evidence query once, got %d", oo.corrCalls)
			}
			if len(scm.rollbackReqs) != 1 {
				t.Fatalf("expected 1 automatic rollback PR, got %d", len(scm.rollbackReqs))
			}

			rb := scm.rollbackReqs[0]
			// Exact prior pinned digests must be restored.
			if len(rb.RestorePins) != 2 || rb.RestorePins[0].Digest != digestAPIOld || rb.RestorePins[1].Digest != digestWorkerOld {
				t.Fatalf("rollback PR must restore exact prior pinned digests, got %+v", rb.RestorePins)
			}
			for _, want := range []string{
				digestAPIOld, digestWorkerOld,
				"trace-deadbeef-1",
				"database pool exhausted after schema change",
				"pq: connection refused",
				tc.wantMetric,
			} {
				if !strings.Contains(rb.Body, want) {
					t.Errorf("rollback PR body missing %q:\n%s", want, rb.Body)
				}
			}

			// Urgent operator escalation must be emitted.
			if !soak.EscalationEmitted || len(fs.escalations) != 1 {
				t.Fatalf("expected 1 urgent operator escalation, got %+v", fs.escalations)
			}
			esc := fs.escalations[0]
			if esc.Severity != "urgent" || esc.Category != "post_rollout_regression" || esc.RollbackPRURL != soak.RollbackPR.URL {
				t.Fatalf("unexpected escalation payload: %+v", esc)
			}
			if len(esc.CorrelatedLogs) != 1 || len(esc.CorrelatedTraces) != 1 {
				t.Fatalf("escalation must include correlated logs and traces: %+v", esc)
			}

			// Idempotency: re-running soak watch must not open a second rollback PR.
			again, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
			if err != nil {
				t.Fatalf("idempotent soak rerun: %v", err)
			}
			if len(scm.rollbackReqs) != 1 || again.RollbackPR == nil || again.RollbackPR.Number != soak.RollbackPR.Number {
				t.Fatalf("rerun opened duplicate rollback PR: %d", len(scm.rollbackReqs))
			}
		})
	}
}

func TestConsecutiveBreachesThreshold(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()
	cfg.Soak.ConsecutiveBreaches = 2
	wf, fs, _, oo, scm, clk := newTestHarness(t, cfg)

	b := MergedBuild{
		BuildID: "b-consec", Repository: "acme/platform", PRNumber: 801,
		Title: "transient blip test", CommitSHA: "8018018018018018",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)
	batch, _ := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
	staged, _ := wf.StagePromotion(ctx, batch)
	scm.humanMergePR(staged.PR.Number, "operator", clk.Now())
	_, _ = wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID})

	// Single transient error spike followed by healthy polls recovers without rolling back.
	oo.polls = []soakPollFixture{
		{errRate: ErrorRateSample{ErrorRatePct: 9.0, ErrorCount: 9, TotalCount: 100}},
		{errRate: ErrorRateSample{ErrorRatePct: 0.2, ErrorCount: 1, TotalCount: 500}},
		{errRate: ErrorRateSample{ErrorRatePct: 0.1, ErrorCount: 1, TotalCount: 500}},
	}

	soak, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatal(err)
	}
	if !soak.Healthy || len(scm.rollbackReqs) != 0 {
		t.Fatalf("transient single blip with ConsecutiveBreaches=2 should recover cleanly, got %+v", soak)
	}
}

func TestConfigValidationAndZeroHardcodedRepoNames(t *testing.T) {
	raw := []byte(`{
		"deploy_env": "prod",
		"target_environment": "metal-prod",
		"batch_window": "10m",
		"fleet": {"repository": "example-org/gitops-fleet"},
		"zot": {"base_url": "https://zot.example.internal", "registry_host": "zot.example.internal"},
		"factory_state": {"url": "https://factory-state.example.internal/mcp", "timeout": "15s"},
		"openobserve": {"url": "https://openobserve-ro.example.internal/mcp", "timeout": "20s"},
		"artifacts": [
			{"component": "svc-a", "source_repo": "example-org/svc-a", "image": "zot.example.internal/svc-a", "manifest_path": "env/prod/svc-a.yaml"}
		],
		"soak": {"duration": "20m", "poll_interval": "45s"}
	}`)
	cfg, err := LoadConfig(raw)
	if err != nil {
		t.Fatalf("LoadConfig valid: %v", err)
	}
	if cfg.BatchWindow != 10*time.Minute || cfg.Soak.Duration != 20*time.Minute || cfg.Soak.PollInterval != 45*time.Second {
		t.Fatalf("durations not parsed: batch=%v soak=%v poll=%v", cfg.BatchWindow, cfg.Soak.Duration, cfg.Soak.PollInterval)
	}
	if cfg.CanaryAutoPromote.Enabled {
		t.Fatal("CanaryAutoPromote must be disabled by default")
	}
	if !cfg.RequireSignatures() {
		t.Fatal("RequireSignatures must default to true")
	}

	// Ensure WorkflowDefinition and defaults contain zero hardcoded Ortus-Nova repo names.
	def, err := WorkflowDefinition(cfg)
	if err != nil {
		t.Fatalf("WorkflowDefinition: %v", err)
	}
	blob := fmt.Sprintf("%+v %+v", cfg, def)
	for _, forbidden := range []string{"ortusnova/", "ortus-nova-specs", "homelab/fleet", "homelab-" + "estate"} {
		if strings.Contains(strings.ToLower(blob), forbidden) {
			t.Fatalf("found hardcoded repo reference %q in config/workflow definition", forbidden)
		}
	}

	// Invalid config cases must fail closed.
	badConfigs := []struct {
		name string
		json string
	}{
		{"missing fleet repo", `{"deploy_env":"prod","target_environment":"metal-prod"}`},
		{"bad fleet repo", `{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"not-a-repo"}}`},
		{"traversal manifest path", `{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"a/b"},"artifacts":[{"component":"x","source_repo":"a/c","image":"reg/x","manifest_path":"../secrets.yaml"}]}`},
		{"relative token file", `{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"a/b"},"zot":{"token_file":"rel/tok"}}`},
		{"userinfo in url", `{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"a/b"},"factory_state":{"url":"https://user:pass@mcp.example/mcp"}}`},
	}
	for _, tc := range badConfigs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadConfig([]byte(tc.json)); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestArtifactRuleCannotBeOverriddenByEventPayload(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		art  BuildArtifact
	}{
		{
			name: "mismatched manifest_path",
			art: BuildArtifact{
				Component:    "api",
				Image:        "zot.example.internal/acme/api",
				Digest:       digestAPIv1,
				ManifestPath: "clusters/prod/rbac/admin.yaml",
			},
		},
		{
			name: "mismatched image",
			art: BuildArtifact{
				Component: "api",
				Image:     "evil.example/acme/api",
				Digest:    digestAPIv1,
			},
		},
		{
			name: "mismatched registry_host",
			art: BuildArtifact{
				Component:    "api",
				Image:        "zot.example.internal/acme/api",
				Digest:       digestAPIv1,
				RegistryHost: "evil.example",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wf, fs, _, _, scm, clk := newTestHarness(t, testConfig())
			b := MergedBuild{
				BuildID:    "b-override",
				Repository: "acme/platform",
				PRNumber:   910,
				Title:      "override attempt",
				CommitSHA:  "9109109109109109",
				MergedAt:   clk.Now().Add(-20 * time.Minute),
				Artifacts:  []BuildArtifact{tc.art},
			}
			fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)
			out, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
			if !errors.Is(err, ErrVerificationRefused) {
				t.Fatalf("expected ErrVerificationRefused, got err=%v", err)
			}
			if len(out.RefusedBuilds) != 1 || out.RefusedBuilds[0].Code != RefusalUnmappedArtifact {
				t.Fatalf("expected RefusalUnmappedArtifact, got %+v", out.RefusedBuilds)
			}
			if len(scm.promotionReqs) != 0 {
				t.Fatal("refused build must not open promotion PR")
			}
		})
	}
}

func TestCrossEnvAuthorizationRefusedAcrossAllSteps(t *testing.T) {
	ctx := context.Background()
	wf, _, _, _, _, _ := newTestHarness(t, testConfig())

	if _, err := wf.StagePromotion(ctx, BatchVerificationOutput{
		DeployEnv: "dev", TargetEnvironment: "metal-prod", Ready: true,
		VerifiedPins: []DigestPin{{Component: "api", Digest: digestAPIv1}},
	}); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("StagePromotion must refuse mismatched deploy_env, got %v", err)
	}
	if _, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "dev", PromotionID: "promo-1"}); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("EvaluateHumanGate must refuse mismatched deploy_env, got %v", err)
	}
	if _, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "dev", PromotionID: "promo-1"}); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("RunSoakWatch must refuse mismatched deploy_env, got %v", err)
	}
}

func TestStagePromotionOpensNewPRWhenActivePRClosedExternally(t *testing.T) {
	ctx := context.Background()
	wf, fs, _, _, scm, clk := newTestHarness(t, testConfig())

	b1 := MergedBuild{
		BuildID: "b-ext-1", Repository: "acme/platform", PRNumber: 920,
		Title: "first", CommitSHA: "9209209209209209",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b1.Repository, b1.CommitSHA, passingChecks(b1.CommitSHA)...)
	batch1, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b1})
	if err != nil {
		t.Fatal(err)
	}
	staged1, err := wf.StagePromotion(ctx, batch1)
	if err != nil {
		t.Fatal(err)
	}
	// Operator closes PR #50 externally before next batch arrives.
	scm.closePRWithoutMerge(staged1.PR.Number)

	clk.Advance(time.Minute)
	b2 := MergedBuild{
		BuildID: "b-ext-2", Repository: "acme/platform", PRNumber: 921,
		Title: "second", CommitSHA: "9219219219219219",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv2}},
	}
	fs.setChecks(b2.Repository, b2.CommitSHA, passingChecks(b2.CommitSHA)...)
	batch2, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b2})
	if err != nil {
		t.Fatal(err)
	}
	staged2, err := wf.StagePromotion(ctx, batch2)
	if err != nil {
		t.Fatal(err)
	}
	if staged2.UpdatedExistingPR || staged2.PR.Number == staged1.PR.Number {
		t.Fatalf("expected fresh promotion PR when prior PR was closed externally; got %+v vs %+v", staged2.PR, staged1.PR)
	}
}

func TestSoakWatchNonZeroQueryWindowsAndEscalationRetry(t *testing.T) {
	ctx := context.Background()
	wf, fs, _, oo, scm, clk := newTestHarness(t, testConfig())

	b := MergedBuild{
		BuildID: "b-win", Repository: "acme/platform", PRNumber: 930,
		Title: "regression on poll 1", CommitSHA: "9309309309309309",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)
	batch, err := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
	if err != nil {
		t.Fatal(err)
	}
	staged, err := wf.StagePromotion(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	scm.humanMergePR(staged.PR.Number, "operator", clk.Now())
	if _, err := wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID}); err != nil {
		t.Fatal(err)
	}

	// Regression trips immediately on poll 1 AND escalation transiently fails.
	oo.polls = []soakPollFixture{{
		errRate: ErrorRateSample{ErrorRatePct: 25.0, ErrorCount: 25, TotalCount: 100},
	}}
	fs.escalateErr = errors.New("transient inbox unavailable")

	firstOut, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err == nil {
		t.Fatal("expected escalation error on first attempt")
	}
	if firstOut.RollbackPR == nil || len(scm.rollbackReqs) != 1 {
		t.Fatalf("expected rollback PR opened once before escalation failure, got %d", len(scm.rollbackReqs))
	}
	for i, w := range oo.windows {
		if !w.Start.Before(w.End) {
			t.Fatalf("OpenObserve query window[%d] must have Start < End, got %+v", i, w)
		}
	}

	// Retry after escalation recovers: must emit escalation WITHOUT opening a duplicate rollback PR.
	fs.escalateErr = nil
	retryOut, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatalf("retry RunSoakWatch: %v", err)
	}
	if !retryOut.EscalationEmitted || len(fs.escalations) != 1 {
		t.Fatalf("expected escalation emitted on retry, got %+v (count=%d)", retryOut, len(fs.escalations))
	}
	if len(scm.rollbackReqs) != 1 {
		t.Fatalf("retry must not open duplicate rollback PR, got %d", len(scm.rollbackReqs))
	}
}

func TestSoakWatchAutoRollbackDisabledMarksFailed(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()
	f := false
	cfg.Soak.AutoRollback = &f
	wf, fs, _, oo, scm, clk := newTestHarness(t, cfg)

	b := MergedBuild{
		BuildID: "b-no-rb", Repository: "acme/platform", PRNumber: 940,
		Title: "no auto rollback", CommitSHA: "9409409409409409",
		MergedAt:  clk.Now().Add(-20 * time.Minute),
		Artifacts: []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)
	batch, _ := wf.CollectAndVerify(ctx, CollectAndVerifyInput{DeployEnv: "prod", Build: &b})
	staged, _ := wf.StagePromotion(ctx, batch)
	scm.humanMergePR(staged.PR.Number, "operator", clk.Now())
	_, _ = wf.EvaluateHumanGate(ctx, HumanGateInput{DeployEnv: "prod", PromotionID: staged.PromotionID})

	oo.polls = []soakPollFixture{{errRate: ErrorRateSample{ErrorRatePct: 20.0, ErrorCount: 20, TotalCount: 100}}}
	out, err := wf.RunSoakWatch(ctx, SoakWatchInput{DeployEnv: "prod", PromotionID: staged.PromotionID})
	if err != nil {
		t.Fatalf("RunSoakWatch: %v", err)
	}
	if out.Status != PromotionStatusFailed || out.RollbackPR != nil || len(scm.rollbackReqs) != 0 || !out.EscalationEmitted {
		t.Fatalf("expected failed status without rollback PR and with escalation, got %+v", out)
	}
}
