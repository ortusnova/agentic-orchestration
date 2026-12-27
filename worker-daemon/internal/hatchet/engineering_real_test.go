package hatchet_test

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

// TestEngineeringDeliverableRunsEndToEndThroughTheRealAdapter drives the
// concrete engineering adapter — RBAC approval attestation, the Git bundle
// workspace, and the sandbox executor — through the worker's four Hatchet
// steps over Pomerium mTLS. It proves the adapter, not a stand-in, completes
// prepare_workspace, execute_session, verify_gate and ship_deliverable and
// opens the pull request.
func TestEngineeringDeliverableRunsEndToEndThroughTheRealAdapter(t *testing.T) {
	f, e := hatchet.ExportNewFixtures(t, "worker-prod")
	e.SetDeployEnv("prod")
	cfg := f.Config(e)

	scm := &realSCM{}
	adapter := &engineering.Adapter{
		Workspaces: &engineering.GitWorkspaces{Root: t.TempDir(), Bundles: seedBundle(t)},
		Sessions:   &engineering.SandboxExecutor{},
		Gates:      passingGate{},
		SCM:        scm,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config: cfg, Registry: hatchet.ExportMustRegistry(t, steps...),
		Probe: hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()), Log: hatchet.ExportDiscardLogger(), TLS: f.TLSConfig(t), DialOptions: f.DialFor(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchet.ExportBackoffShort(t)
	stop := hatchet.ExportRunWorker(t, w)
	hatchet.ExportWaitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	input := `{"story_id":"ONS-501","repository":"ortusnova/agentic-orchestration","base_branch":"main","branch":"sortie/ONS-501","title":"Ship it","require_ci":true,"auto_merge":true,"approval":{"approved_by":"reviewer@example.com","roles":["approver"],"auth_method":"oidc","audit_id":"audit-501","status":"approved"}}`

	// The durable wrapper threads each step's output into the next step.
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepPrepareWorkspace), envelopeF(t, input)))
	hatchet.ExportWaitFor(t, "prepare_workspace", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1 })
	space := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[0].GetEventPayload()
	assertWorkspace(t, space)

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepExecuteSession), envelopeF(t, withKey(input, "workspace", space))))
	hatchet.ExportWaitFor(t, "execute_session", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2 })
	session := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[1].GetEventPayload()
	if !strings.Contains(session, `"head_sha"`) {
		t.Fatalf("the session committed a head: %s", session)
	}

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepVerifyGate), envelopeF(t, withKey(withKey(input, "workspace", space), "session", session))))
	hatchet.ExportWaitFor(t, "verify_gate", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3 })
	gate := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[2].GetEventPayload()

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepShipDeliverable), envelopeF(t, withKey(withKey(withKey(input, "workspace", space), "session", session), "gate", gate))))
	hatchet.ExportWaitFor(t, "ship_deliverable", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4 })

	if failed := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); len(failed) != 0 {
		t.Fatalf("no step failed: %+v", failed)
	}
	shipped := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[3].GetEventPayload()
	if !strings.Contains(shipped, `"shipped":true`) || !strings.Contains(shipped, `"merged":"true"`) {
		t.Fatalf("the adapter shipped and merged: %s", shipped)
	}
	scm.mu.Lock()
	defer scm.mu.Unlock()
	if scm.opened != 1 || scm.merged != 1 {
		t.Fatalf("the adapter opened and merged one PR: opened=%d merged=%d", scm.opened, scm.merged)
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

// TestEngineeringDeliverableV1StepRunDataDAG drives the real engineering adapter
// with Hatchet v1's actual V1StepRunData wire payload format ({"input":...,
// "parents":{"prepare_workspace":..., "execute_session":..., "verify_gate":...}}).
func TestEngineeringDeliverableV1StepRunDataDAG(t *testing.T) {
	f, e := hatchet.ExportNewFixtures(t, "worker-prod")
	e.SetDeployEnv("prod")
	cfg := f.Config(e)

	scm := &realSCM{}
	adapter := &engineering.Adapter{
		Workspaces: &engineering.GitWorkspaces{Root: t.TempDir(), Bundles: seedBundle(t)},
		Sessions:   &engineering.SandboxExecutor{},
		Gates:      passingGate{},
		SCM:        scm,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config: cfg, Registry: hatchet.ExportMustRegistry(t, steps...),
		Probe: hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()), Log: hatchet.ExportDiscardLogger(), TLS: f.TLSConfig(t), DialOptions: f.DialFor(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchet.ExportBackoffShort(t)
	stop := hatchet.ExportRunWorker(t, w)
	hatchet.ExportWaitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	baseInput := `{"deploy_env":"prod","workstream_id":"ws-dag-1","story_id":"ONS-501","repository":"ortusnova/agentic-orchestration","base_branch":"main","branch":"sortie/ONS-501","title":"Ship via V1StepRunData","require_ci":true,"auto_merge":true,"approval":{"approved_by":"reviewer@example.com","roles":["approver"],"auth_method":"oidc","audit_id":"audit-501","status":"approved"}}`

	// Step 1: prepare_workspace receives {"input": <workflow input>, "parents": {}}.
	p1 := `{"input":` + baseInput + `,"parents":{}}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepPrepareWorkspace), p1))
	hatchet.ExportWaitFor(t, "prepare_workspace", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1 })
	space := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[0].GetEventPayload()
	assertWorkspace(t, space)

	// Step 2: execute_session receives workspace under parents.prepare_workspace.
	p2 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `}}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepExecuteSession), p2))
	hatchet.ExportWaitFor(t, "execute_session", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2 })
	session := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[1].GetEventPayload()

	// Step 3: verify_gate receives workspace and session under parents.
	p3 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `,"execute_session":` + session + `}}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepVerifyGate), p3))
	hatchet.ExportWaitFor(t, "verify_gate", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3 })
	gate := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[2].GetEventPayload()

	// Step 4: ship_deliverable receives all three parent outputs under parents.
	p4 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `,"execute_session":` + session + `,"verify_gate":` + gate + `}}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepShipDeliverable), p4))
	hatchet.ExportWaitFor(t, "ship_deliverable", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4 })

	if failed := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); len(failed) != 0 {
		t.Fatalf("no step failed: %+v", failed)
	}
	scm.mu.Lock()
	defer scm.mu.Unlock()
	if scm.opened != 1 || scm.merged != 1 {
		t.Fatalf("expected 1 PR opened and merged via V1StepRunData, got opened=%d merged=%d", scm.opened, scm.merged)
	}
	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

func assertWorkspace(t *testing.T, payload string) {
	t.Helper()
	var ws deliverable.Workspace
	if err := json.Unmarshal([]byte(payload), &ws); err != nil {
		t.Fatalf("the workspace output decodes: %s: %v", payload, err)
	}
	if ws.RootDir == "" || ws.Metadata["base_sha"] == "" || ws.Metadata["approval_audit_id"] != "audit-501" {
		t.Fatalf("the adapter seeded the workspace with RBAC approval metadata: %+v", ws)
	}
}

// gitRun runs git in dir for a test, failing on error.
func gitRun(t *testing.T, dir string, argv ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "gc.auto=0", "-C", dir}, argv...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", argv, err, out)
	}
}

func writeFileIn(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// seedBundle is a bundle store serving a repository with the story's branch
// and a committed agent turn that reports "done".
func seedBundle(t *testing.T) engineering.BundleFetcher {
	t.Helper()
	src := t.TempDir()
	gitRun(t, src, "init", "--quiet", "-b", "main")
	writeFileIn(t, filepath.Join(src, "README.md"), "hello\n")
	gitRun(t, src, "add", "-A")
	gitRun(t, src, "commit", "--quiet", "-m", "initial")
	gitRun(t, src, "checkout", "--quiet", "-b", "sortie/ONS-501")
	writeFileIn(t, filepath.Join(src, "story.md"), "the story\n")
	writeFileIn(t, filepath.Join(src, ".ao", "status"), "done\n")
	gitRun(t, src, "add", "-A")
	gitRun(t, src, "commit", "--quiet", "-m", "story")
	bundle := filepath.Join(t.TempDir(), "seed.bundle")
	gitRun(t, src, "bundle", "create", "--quiet", bundle, "refs/heads/main", "refs/heads/sortie/ONS-501")
	raw, err := os.ReadFile(bundle) // #nosec G304 -- a test's own bundle
	if err != nil {
		t.Fatal(err)
	}
	return bundleBytes(raw)
}

type bundleBytes []byte

func (b bundleBytes) FetchBundle(_ context.Context, _ engineering.WorkstreamKey, _ string, w io.Writer) error {
	_, err := w.Write(b)
	return err
}

// passingGate passes CI and the criteria review on every head.
type passingGate struct{}

func (passingGate) Evaluate(context.Context, deliverable.WorkstreamContext, engineering.StorySpec, string) (engineering.GateEvidence, error) {
	return engineering.GateEvidence{CIStatus: "passed", CriteriaPassed: true}, nil
}

// realSCM records the PR the adapter ships.
type realSCM struct {
	mu     sync.Mutex
	opened int
	merged int
}

func (s *realSCM) EnsurePullRequest(_ context.Context, spec engineering.StorySpec, headSHA, _ string) (engineering.PullRequest, error) {
	s.mu.Lock()
	s.opened++
	s.mu.Unlock()
	return engineering.PullRequest{Number: 7, URL: "https://github.com/" + spec.Repository + "/pull/7", HeadSHA: headSHA}, nil
}

func (s *realSCM) MergePullRequest(context.Context, engineering.StorySpec, engineering.PullRequest, string) (string, error) {
	s.mu.Lock()
	s.merged++
	s.mu.Unlock()
	return "merge-sha-7", nil
}

var _ = time.Second
