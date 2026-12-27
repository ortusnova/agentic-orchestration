package cirehearsal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

type recordingBackend struct {
	mu           sync.Mutex
	createdSpecs []machine.Spec
	execs        []machine.Exec
	exitCode     int
	execErr      error
	stderr       string
	stopped      int
	deleted      int
}

func (b *recordingBackend) Name() string                    { return "smolvm" }
func (b *recordingBackend) Available(context.Context) error { return nil }

func (b *recordingBackend) Create(_ context.Context, spec machine.Spec) (machine.Machine, error) {
	b.mu.Lock()
	b.createdSpecs = append(b.createdSpecs, spec)
	b.mu.Unlock()
	return &recordingMachine{backend: b, name: spec.Name}, nil
}

type recordingMachine struct {
	backend *recordingBackend
	name    string
}

func (m *recordingMachine) Name() string            { return m.name }
func (m *recordingMachine) GuestAddr(string) string { return "" }
func (m *recordingMachine) Exec(_ context.Context, e machine.Exec) (int, error) {
	m.backend.mu.Lock()
	m.backend.execs = append(m.backend.execs, e)
	code := m.backend.exitCode
	err := m.backend.execErr
	stderr := m.backend.stderr
	m.backend.mu.Unlock()
	if e.Stderr != nil && stderr != "" {
		_, _ = e.Stderr.Write([]byte(stderr))
	}
	return code, err
}

func (m *recordingMachine) Stop(context.Context) error {
	m.backend.mu.Lock()
	m.backend.stopped++
	m.backend.mu.Unlock()
	return nil
}

func (m *recordingMachine) Delete(context.Context) error {
	m.backend.mu.Lock()
	m.backend.deleted++
	m.backend.mu.Unlock()
	return nil
}

type fakeTokenAcquirer struct {
	reqs []AttemptTokenRequest
}

func (a *fakeTokenAcquirer) AcquireAttemptToken(_ context.Context, req AttemptTokenRequest) (AttemptToken, error) {
	a.reqs = append(a.reqs, req)
	return AttemptToken{Token: secret.New("ao_tok_rehearsal_test"), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

type fakeEgressResolver struct {
	repos []string
	net   *machine.Network
}

func (r *fakeEgressResolver) ResolveRepoEgress(_ context.Context, repo string) (*machine.Network, error) {
	r.repos = append(r.repos, repo)
	return r.net, nil
}

type fakeReporter struct {
	results []RehearsalResult
	ctxErrs []error
}

func (r *fakeReporter) ReportCheckRun(ctx context.Context, result RehearsalResult) error {
	r.ctxErrs = append(r.ctxErrs, ctx.Err())
	if err := ctx.Err(); err != nil {
		return err
	}
	r.results = append(r.results, result)
	return nil
}

func capableWorkerLabels(compatHash string) hatchet.WorkerLabels {
	return hatchet.WorkerLabels{
		DeployEnv:        "prod",
		WorkerID:         "worker-nested-01",
		OS:               "linux",
		Arch:             "amd64",
		Nested:           true,
		Backend:          hatchet.BackendSmolvm,
		KVM:              true,
		Packs:            []string{DefaultPack},
		Baselines:        map[string]string{DefaultBaseline: compatHash},
		CPU:              16,
		MemGiB:           64,
		DiskGiB:          200,
		Pressure:         hatchet.PressureOK,
		PressureGateOpen: true,
	}
}

func TestWorkerLackingPackOrBaselineIsRefusedFailClosed(t *testing.T) {
	req := StepRequirements("prod", DefaultPack, DefaultBaseline, "compat-v1")

	t.Run("missing sandbox.smolmachine pack refused with pack:sandbox.smolmachine", func(t *testing.T) {
		worker := capableWorkerLabels("compat-v1")
		worker.Packs = []string{"agent.smolmachine"}

		res := hatchet.Match(worker, req)
		if res.Allowed {
			t.Fatal("worker without sandbox.smolmachine must be refused")
		}
		foundCode := false
		for _, r := range res.Refusals {
			if r.Code == "pack:sandbox.smolmachine" {
				foundCode = true
				break
			}
		}
		if !foundCode {
			t.Fatalf("expected refusal code pack:sandbox.smolmachine, got %+v", res.Refusals)
		}

		backend := &recordingBackend{}
		runner, err := NewRunner(RunnerConfig{
			WorkerID:  worker.WorkerID,
			DeployEnv: "prod",
			Labels:    func() hatchet.WorkerLabels { return worker },
			Backend:   backend,
			PackPaths: map[string]string{DefaultPack: "/var/lib/packs/sandbox.smolmachine"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), RehearsalInput{
			DeployEnv:          "prod",
			Repository:         "acme/infra",
			PRNumber:           12,
			HeadSHA:            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			BaselineCompatHash: "compat-v1",
		})
		if !errors.Is(execErr, hatchet.ErrStepRefused) {
			t.Fatalf("Execute error = %v, want ErrStepRefused", execErr)
		}
		if !strings.Contains(execErr.Error(), "sandbox.smolmachine") {
			t.Fatalf("refusal error = %q, want pack mention", execErr.Error())
		}
		if len(backend.createdSpecs) != 0 {
			t.Fatalf("expected 0 sandboxes created on refusal, got %d", len(backend.createdSpecs))
		}
	})

	t.Run("missing ci-base baseline refused with baseline:ci-base", func(t *testing.T) {
		worker := capableWorkerLabels("compat-v1")
		worker.Baselines = nil

		res := hatchet.Match(worker, req)
		if res.Allowed {
			t.Fatal("worker without ci-base baseline must be refused")
		}
		foundCode := false
		for _, r := range res.Refusals {
			if r.Code == "baseline:ci-base" {
				foundCode = true
				break
			}
		}
		if !foundCode {
			t.Fatalf("expected refusal code baseline:ci-base, got %+v", res.Refusals)
		}

		backend := &recordingBackend{}
		runner, err := NewRunner(RunnerConfig{
			WorkerID:  worker.WorkerID,
			DeployEnv: "prod",
			Labels:    func() hatchet.WorkerLabels { return worker },
			Backend:   backend,
			PackPaths: map[string]string{DefaultPack: "/var/lib/packs/sandbox.smolmachine"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), RehearsalInput{
			DeployEnv:          "prod",
			Repository:         "acme/infra",
			PRNumber:           13,
			HeadSHA:            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			BaselineCompatHash: "compat-v1",
		})
		if !errors.Is(execErr, hatchet.ErrStepRefused) {
			t.Fatalf("Execute error = %v, want ErrStepRefused", execErr)
		}
		if len(backend.createdSpecs) != 0 {
			t.Fatalf("expected 0 sandboxes created on baseline refusal, got %d", len(backend.createdSpecs))
		}
	})

	t.Run("workflow definition carries exact scalar DesiredWorkerLabels", func(t *testing.T) {
		def, err := WorkflowDefinition("prod", DefaultPack, DefaultBaseline, "compat-v2")
		if err != nil {
			t.Fatal(err)
		}
		if def.Name != WorkflowName || len(def.Tasks) != 1 {
			t.Fatalf("unexpected workflow definition: %+v", def)
		}
		lbls := def.Tasks[0].WorkerLabels
		check := func(key, wantVal string, wantComp hatchet.LabelComparator) {
			t.Helper()
			got, ok := lbls[key]
			if !ok || !got.Required || got.StringVal() != wantVal || got.Comparator != wantComp {
				t.Fatalf("WorkerLabels[%q] = %+v, want required str=%q comp=%v", key, got, wantVal, wantComp)
			}
		}
		check("deploy_env", "prod", hatchet.LabelEqual)
		check("nested", "true", hatchet.LabelEqual)
		check("backend", hatchet.BackendSmolvm, hatchet.LabelEqual)
		check("pack_sandbox_smolmachine", "true", hatchet.LabelEqual)
		check("baseline_ci_base", "compat-v2", hatchet.LabelEqual)
		check("baseline_ci_base_state", hatchet.BaselineStateFresh, hatchet.LabelEqual)
		check("pressure_gate_open", "true", hatchet.LabelEqual)
		if def.Tasks[0].ScheduleTimeout != "30m" {
			t.Fatalf("ScheduleTimeout = %q, want 30m", def.Tasks[0].ScheduleTimeout)
		}

		checkSoftInt := func(key string, wantVal, wantWeight int32) {
			t.Helper()
			got, ok := lbls[key]
			if !ok || got.Required || got.IntValue == nil || *got.IntValue != wantVal ||
				got.Comparator != hatchet.LabelGreaterThanOrEqual ||
				got.Weight != wantWeight {
				t.Fatalf("WorkerLabels[%q] = %+v, want soft required=false int=%d comp=GTE weight=%d", key, got, wantVal, wantWeight)
			}
		}
		checkSoftInt("cpu", PreferredMinCPU, PreferredMinCPUWeight)
		checkSoftInt("mem_gib", PreferredMinMemGiB, PreferredMinMemWeight)

		// Smaller nested worker still passes hard admission (allows overflow when larger worker is saturated).
		smallWorker := capableWorkerLabels("compat-v2")
		smallWorker.WorkerID = "worker-nested-small"
		smallWorker.CPU = 7
		smallWorker.MemGiB = 17
		if res := hatchet.Match(smallWorker, StepRequirements("prod", DefaultPack, DefaultBaseline, "compat-v2")); !res.Allowed {
			t.Fatalf("smaller nested worker must remain eligible for overflow: %+v", res)
		}
		if def.Tasks[0].Timeout != "75m" {
			t.Fatalf("Timeout = %q, want 75m", def.Tasks[0].Timeout)
		}
		if def.Tasks[0].ScheduleTimeout != DefaultScheduleTimeout {
			t.Fatalf("ScheduleTimeout = %q, want %s", def.Tasks[0].ScheduleTimeout, DefaultScheduleTimeout)
		}
		if def.Tasks[0].Retries != DefaultRetries {
			t.Fatalf("Retries = %d, want %d", def.Tasks[0].Retries, DefaultRetries)
		}
		if def.Tasks[0].BackoffFactor != DefaultBackoffFactor || def.Tasks[0].BackoffMaxSeconds != DefaultBackoffMaxSeconds {
			t.Fatalf("Backoff = (%v, %d), want (%v, %d)",
				def.Tasks[0].BackoffFactor, def.Tasks[0].BackoffMaxSeconds,
				DefaultBackoffFactor, DefaultBackoffMaxSeconds)
		}
		if len(def.Concurrency) != 1 || def.Concurrency[0].Expression != "'prod:' + input.repository + ':' + input.head_sha" ||
			def.Concurrency[0].LimitStrategy != hatchet.ConcurrencyCancelNewest {
			t.Fatalf("unexpected Concurrency: %+v", def.Concurrency)
		}
	})
}

func TestCapableWorkerExecutesAllFiveFastVMSandboxesLeversAndReportsResult(t *testing.T) {
	tmp := t.TempDir()
	vmhostCache := filepath.Join(tmp, "ao-vmhost")
	baselinesDir := filepath.Join(tmp, "ao-sandbox", "baselines")
	baselineDir := filepath.Join(baselinesDir, DefaultBaseline)
	if err := os.MkdirAll(baselineDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baselineDir, "baseline.json"), []byte(`{"storage_compat_hash":"hash-ci-42"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 13, 22, 0, 0, 0, time.UTC)
	ticks := 0
	clock := func() time.Time {
		ticks++
		return now.Add(time.Duration(ticks) * time.Second)
	}

	backend := &recordingBackend{exitCode: 0}
	tokens := &fakeTokenAcquirer{}
	egress := &fakeEgressResolver{
		net: &machine.Network{
			Hosts: []string{"github.com", "cache.nixos.org"},
			Deny:  []string{"10.0.0.0/8", "192.168.0.0/16"},
		},
	}
	reporter := &fakeReporter{}
	worker := capableWorkerLabels("hash-ci-42")

	runner, err := NewRunner(RunnerConfig{
		WorkerID:   worker.WorkerID,
		DeployEnv:  "prod",
		Labels:     func() hatchet.WorkerLabels { return worker },
		Backend:    backend,
		PackPaths:  map[string]string{DefaultPack: "/var/lib/smolvm/sandbox.smolmachine"},
		Tokens:     tokens,
		Egress:     egress,
		Reporter:   reporter,
		RunURLBase: "https://hatchet.internal",
		CPUs:       8,
		MemMiB:     16384,
		DiskGiB:    80,
		Cache: CacheConfig{
			VMHostCacheDir: vmhostCache,
			BaselinesDir:   baselinesDir,
			RegistryCache:  "http://registry-cache.internal:5000",
		},
		Now: clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Register Steps via hatchet.Registry and invoke the Hatchet StepFunc directly.
	steps, err := Steps(runner)
	if err != nil {
		t.Fatal(err)
	}
	reg := hatchet.NewRegistry()
	if err := reg.Register(steps...); err != nil {
		t.Fatal(err)
	}
	step, ok := reg.Get("ci-rehearsal:run_rehearsal")
	if !ok {
		t.Fatal("expected ci-rehearsal:run_rehearsal step to be registered")
	}

	rawRes, err := step.Run(t.Context(), hatchet.StepInput{
		WorkerID:      worker.WorkerID,
		WorkflowRunID: "wf-run-999",
		Requirements:  StepRequirements("prod", DefaultPack, DefaultBaseline, "hash-ci-42"),
		Payload: map[string]any{
			"repository":           "acme/infra",
			"pr_number":            88,
			"head_sha":             "0123456789abcdef0123456789abcdef01234567",
			"base_ref":             "main",
			"head_ref":             "feat/vm-cache",
			"check_run_id":         501,
			"changed_files":        []string{"cluster/talos/machine.yaml"},
			"baseline_compat_hash": "hash-ci-42",
		},
	})
	if err != nil {
		t.Fatalf("step.Run failed: %v", err)
	}

	res, ok := rawRes.(RehearsalResult)
	if !ok {
		t.Fatalf("expected RehearsalResult, got %T", rawRes)
	}
	if res.Conclusion != ConclusionSuccess || res.WorkerID != "worker-nested-01" || res.BaselineHash != "hash-ci-42" || res.ExitCode != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.RunURL != "https://hatchet.internal/workflow-runs/wf-run-999" {
		t.Fatalf("RunURL = %q", res.RunURL)
	}
	if len(res.CacheLevers) != 5 {
		t.Fatalf("expected all 5 fast-vm-sandboxes levers, got %v", res.CacheLevers)
	}

	// Verify machine Spec mounts, nesting, cgroup accounting, and egress network.
	if len(backend.createdSpecs) != 1 || len(backend.execs) != 1 {
		t.Fatalf("expected 1 sandbox create + 1 exec, got (%d, %d)", len(backend.createdSpecs), len(backend.execs))
	}
	if backend.stopped != 1 || backend.deleted != 1 {
		t.Fatalf("expected sandbox Stop+Delete cleanup, got stop=%d delete=%d", backend.stopped, backend.deleted)
	}
	spec := backend.createdSpecs[0]
	if !spec.Nested || spec.Pack != "/var/lib/smolvm/sandbox.smolmachine" || spec.Network == nil || spec.Cgroup == nil {
		t.Fatalf("unexpected machine spec: %+v", spec)
	}
	mountByGuest := map[string]machine.Mount{}
	for _, m := range spec.Mounts {
		mountByGuest[m.Guest] = m
	}
	if m, ok := mountByGuest[GuestBaselinesDir]; !ok || !m.ReadOnly || m.Host != baselinesDir {
		t.Fatalf("missing/invalid Lever 1 baselines RO mount: %+v", spec.Mounts)
	}
	if m, ok := mountByGuest[GuestSeedGoldenDir]; !ok || m.Host != filepath.Join(vmhostCache, "seed-golden") {
		t.Fatalf("missing/invalid Lever 2 seed-golden mount: %+v", spec.Mounts)
	}
	if m, ok := mountByGuest[GuestNixBinaryCache]; !ok || m.Host != filepath.Join(vmhostCache, "nix-binary-cache") {
		t.Fatalf("missing/invalid Lever 4 nix-binary-cache mount: %+v", spec.Mounts)
	}

	// Verify all 5 lever env vars + strict ENV=vm + attempt token.
	envMap := map[string]string{}
	for _, kv := range backend.execs[0].Env {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}
	wantEnv := map[string]string{
		"ENV":                         "vm",
		"VMHOST_BASELINE":             DefaultBaseline,
		"VMHOST_BASELINE_COMPAT_HASH": "hash-ci-42",
		"VMHOST_SEED_GOLDEN_DIR":      GuestSeedGoldenDir,
		"VMHOST_DISK_FORMAT":          "raw",
		"VMHOST_QEMU_CACHE":           "unsafe",
		"VMHOST_NESTED_SPARSE_RAW":    "1",
		"VMHOST_NIX_BINARY_CACHE":     GuestNixBinaryCache,
		"VMHOST_NIX_CACHE_FLOCK":      "1",
		"SANDBOX_REGISTRY_CACHE":      "http://registry-cache.internal:5000",
		"VMHOST_REGISTRY_CACHE":       "http://registry-cache.internal:5000",
		"ORTUS_ATTEMPT_TOKEN":         "ao_tok_rehearsal_test",
	}
	for k, want := range wantEnv {
		if envMap[k] != want {
			t.Fatalf("guest env[%q] = %q, want %q", k, envMap[k], want)
		}
	}
	if !slices.Contains(backend.execs[0].Argv, "--from-baseline="+DefaultBaseline) || !slices.Contains(backend.execs[0].Argv, "--env=vm") {
		t.Fatalf("unexpected guest rehearsal argv: %v", backend.execs[0].Argv)
	}
	if len(tokens.reqs) != 1 || len(egress.repos) != 1 || len(reporter.results) != 1 {
		t.Fatalf("expected token/egress/reporter hooks once each, got (%d, %d, %d)",
			len(tokens.reqs), len(egress.repos), len(reporter.results))
	}
}

func TestRefusesEnvMetalAndMetalSopsFailClosed(t *testing.T) {
	backend := &recordingBackend{}
	worker := capableWorkerLabels("hash-1")
	runner, err := NewRunner(RunnerConfig{
		WorkerID:  worker.WorkerID,
		DeployEnv: "prod",
		Labels:    func() hatchet.WorkerLabels { return worker },
		Backend:   backend,
		PackPaths: map[string]string{DefaultPack: "/packs/sandbox.smolmachine"},
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		in   RehearsalInput
	}{
		{
			name: "target_env metal",
			in: RehearsalInput{
				DeployEnv:  "prod",
				Repository: "acme/infra",
				PRNumber:   1,
				HeadSHA:    "1111111111111111111111111111111111111111",
				TargetEnv:  "metal",
			},
		},
		{
			name: "extra_env ENV=metal",
			in: RehearsalInput{
				DeployEnv:  "prod",
				Repository: "acme/infra",
				PRNumber:   2,
				HeadSHA:    "2222222222222222222222222222222222222222",
				ExtraEnv:   map[string]string{"ENV": "metal"},
			},
		},
		{
			name: "extra_env metal-sops credential",
			in: RehearsalInput{
				DeployEnv:  "prod",
				Repository: "acme/infra",
				PRNumber:   3,
				HeadSHA:    "3333333333333333333333333333333333333333",
				ExtraEnv:   map[string]string{"SOPS_AGE_KEY_FILE": "/secrets/metal-sops/keys.txt"},
			},
		},
		{
			name: "extra_env METAL_SOPS_KEY",
			in: RehearsalInput{
				DeployEnv:  "prod",
				Repository: "acme/infra",
				PRNumber:   4,
				HeadSHA:    "4444444444444444444444444444444444444444",
				ExtraEnv:   map[string]string{"METAL_SOPS_KEY": "age-secret"},
			},
		},
		{
			name: "command arg targeting ENV=metal",
			in: RehearsalInput{
				DeployEnv:        "prod",
				Repository:       "acme/infra",
				PRNumber:         5,
				HeadSHA:          "5555555555555555555555555555555555555555",
				RehearsalCommand: []string{"make", "deploy", "ENV=metal"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runner.Execute(t.Context(), tc.in)
			if !errors.Is(err, ErrForbiddenMetalAccess) {
				t.Fatalf("Execute(%s) err = %v, want ErrForbiddenMetalAccess", tc.name, err)
			}
		})
	}
	if len(backend.createdSpecs) != 0 {
		t.Fatalf("expected 0 sandboxes created on forbidden metal attempts, got %d", len(backend.createdSpecs))
	}

	// CacheConfig referencing metal-sops fails closed at construction time too.
	if _, err := NewRunner(RunnerConfig{
		WorkerID:  "w1",
		DeployEnv: "prod",
		Backend:   backend,
		Cache:     CacheConfig{VMHostCacheDir: "/etc/metal-sops"},
	}); !errors.Is(err, ErrForbiddenMetalAccess) {
		t.Fatalf("NewRunner with metal-sops cache path err = %v, want ErrForbiddenMetalAccess", err)
	}
}

func TestDefenseInDepthDocsOnlyAndFailureReporting(t *testing.T) {
	worker := capableWorkerLabels("hash-9")
	backend := &recordingBackend{exitCode: 2, stderr: "rehearsal probe failed"}
	reporter := &fakeReporter{}

	runner, err := NewRunner(RunnerConfig{
		WorkerID:  worker.WorkerID,
		DeployEnv: "prod",
		Labels:    func() hatchet.WorkerLabels { return worker },
		Backend:   backend,
		PackPaths: map[string]string{DefaultPack: "/packs/sandbox.smolmachine"},
		Reporter:  reporter,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Docs-only skips sandbox launch entirely and reports success.
	docsRes, err := runner.Execute(t.Context(), RehearsalInput{
		DeployEnv:    "prod",
		Repository:   "acme/infra",
		PRNumber:     70,
		HeadSHA:      "7777777777777777777777777777777777777777",
		ChangedFiles: []string{"docs/runbook.md", "openspec/changes/demo/tasks.md"},
	})
	if err != nil {
		t.Fatalf("docs-only Execute error = %v", err)
	}
	if !docsRes.SkippedDocsOnly || docsRes.Conclusion != ConclusionSuccess {
		t.Fatalf("unexpected docs-only result: %+v", docsRes)
	}
	if len(backend.createdSpecs) != 0 {
		t.Fatalf("docs-only must create 0 sandboxes, got %d", len(backend.createdSpecs))
	}

	// Empty ChangedFiles fails closed and executes the sandbox (returning failure on exit 2).
	failRes, err := runner.Execute(t.Context(), RehearsalInput{
		DeployEnv:  "prod",
		Repository: "acme/infra",
		PRNumber:   71,
		HeadSHA:    "8888888888888888888888888888888888888888",
	})
	if err != nil {
		t.Fatalf("non-zero exit should return structured failure result without step error, got %v", err)
	}
	if failRes.Conclusion != ConclusionFailure || failRes.ExitCode != 2 || !strings.Contains(failRes.Summary, "rehearsal probe failed") {
		t.Fatalf("unexpected failure result: %+v", failRes)
	}
	if len(backend.createdSpecs) != 1 {
		t.Fatalf("empty changed_files must fail closed and launch sandbox, got %d", len(backend.createdSpecs))
	}
	if len(reporter.results) != 2 || reporter.results[1].Conclusion != ConclusionFailure {
		t.Fatalf("expected reporter to receive failure outcome, got %+v", reporter.results)
	}
}

func TestRunnerHostCommandSanitizesEnvAndReturnsStructuredResult(t *testing.T) {
	t.Setenv("METAL_SOPS_IDENTITY", "/secret/metal-sops.txt")
	t.Setenv("SOPS_AGE_KEY_FILE", "/secret/metal-sops-key.txt")
	t.Setenv("HOMELAB_YUBIKEY_STAND_IN", "1")
	t.Setenv("ENV", "metal")

	var gotArgv []string
	var gotEnv []string
	exitCode := 0
	stderrOut := ""

	runner, err := NewRunner(RunnerConfig{
		WorkerID:    "worker-nested-01",
		DeployEnv:   "prod",
		Labels:      func() hatchet.WorkerLabels { return capableWorkerLabels("compat123") },
		HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh", "--flag"},
		HostExec: func(_ context.Context, argv, env []string) (string, string, int, error) {
			gotArgv = slices.Clone(argv)
			gotEnv = slices.Clone(env)
			return "ok\n", stderrOut, exitCode, nil
		},
	})
	if err != nil {
		t.Fatalf("NewRunner(HostCommand): %v", err)
	}

	res, err := runner.Execute(t.Context(), RehearsalInput{
		DeployEnv:    "prod",
		Repository:   "acme/infra",
		PRNumber:     42,
		HeadSHA:      "1234567890abcdef1234567890abcdef12345678",
		BaseRef:      "master",
		HeadRef:      "feat/test",
		ChangedFiles: []string{"lib/foo.py"},
	})
	if err != nil {
		t.Fatalf("Execute(HostCommand) error = %v", err)
	}
	if res.Conclusion != ConclusionSuccess || res.ExitCode != 0 || res.BaselineHash != "compat123" {
		t.Fatalf("unexpected success result: %+v", res)
	}
	if !slices.Equal(gotArgv, []string{"/opt/ci/hatchet-ci-rehearsal.sh", "--flag"}) {
		t.Fatalf("argv = %v", gotArgv)
	}
	envMap := make(map[string]string, len(gotEnv))
	for _, entry := range gotEnv {
		k, v, ok := strings.Cut(entry, "=")
		if ok {
			envMap[k] = v
		}
	}
	if envMap["ENV"] != "vm" {
		t.Fatalf("ENV = %q, want vm", envMap["ENV"])
	}
	for _, forbidden := range []string{"METAL_SOPS_IDENTITY", "SOPS_AGE_KEY_FILE", "HOMELAB_YUBIKEY_STAND_IN"} {
		if _, present := envMap[forbidden]; present {
			t.Fatalf("forbidden metal env %s leaked into host rehearsal env", forbidden)
		}
	}
	if envMap["CI_REPOSITORY"] != "acme/infra" || envMap["CI_PR_NUMBER"] != "42" || envMap["VMHOST_BASELINE"] != DefaultBaseline {
		t.Fatalf("missing CI env vars: %+v", envMap)
	}

	// Non-zero exit returns structured failure without step crash.
	exitCode = 1
	stderrOut = "rehearsal step failed: probe timeout\n"
	failRes, err := runner.Execute(t.Context(), RehearsalInput{
		DeployEnv:    "prod",
		Repository:   "acme/infra",
		PRNumber:     43,
		HeadSHA:      "abcdef1234567890abcdef1234567890abcdef12",
		ChangedFiles: []string{"lib/bar.py"},
	})
	if err != nil {
		t.Fatalf("Execute(HostCommand fail) error = %v", err)
	}
	if failRes.Conclusion != ConclusionFailure || failRes.ExitCode != 1 || !strings.Contains(failRes.Summary, "probe timeout") {
		t.Fatalf("unexpected failure result: %+v", failRes)
	}
}

func TestRunnerReportsFailureWithDetachedContextOnStepTimeout(t *testing.T) {
	reporter := &fakeReporter{}
	stepCtx, stepCancel := context.WithCancel(t.Context())
	runner, err := NewRunner(RunnerConfig{
		WorkerID:    "worker-nested-01",
		DeployEnv:   "prod",
		Labels:      func() hatchet.WorkerLabels { return capableWorkerLabels("compat123") },
		Reporter:    reporter,
		HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
		HostExec: func(runCtx context.Context, _, _ []string) (string, string, int, error) {
			// Simulate Hatchet step timeout canceling the parent ctx and
			// killing the host script with SIGTERM (exit 143).
			stepCancel()
			<-runCtx.Done()
			return "", "", 143, nil
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := runner.Execute(stepCtx, RehearsalInput{
		DeployEnv:      "prod",
		Repository:     "acme/infra",
		PRNumber:       125,
		HeadSHA:        "98d29eb410fd98d29eb410fd98d29eb410fd98d2",
		ChangedFiles:   []string{"environments/vm.yml"},
		TimeoutSeconds: 10,
	})
	if err != nil {
		t.Fatalf("Execute should report failure cleanly even when step ctx is canceled, got err: %v", err)
	}
	if res.Conclusion != ConclusionFailure || res.ExitCode != 143 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if len(reporter.results) != 1 || reporter.results[0].Conclusion != ConclusionFailure {
		t.Fatalf("expected reporter to record failure outcome despite canceled step ctx, got %+v", reporter.results)
	}
	if len(reporter.ctxErrs) != 1 || reporter.ctxErrs[0] != nil {
		t.Fatalf("reporter must receive a live detached ctx, got ctxErrs=%v", reporter.ctxErrs)
	}
}

func TestRunnerBouncesBackToHatchetOnImmediateCapacityShortfallWithoutQueueing(t *testing.T) {
	baseInput := RehearsalInput{
		DeployEnv:    "prod",
		Repository:   "acme/infra",
		PRNumber:     140,
		HeadSHA:      "1111222233334444555566667777888899990000",
		ChangedFiles: []string{"cluster/apps/demo.yaml"},
	}

	assertBounce := func(t *testing.T, err error, hostCalls int, reporter *fakeReporter) {
		t.Helper()
		if !errors.Is(err, hatchet.ErrCapacityUnavailable) {
			t.Fatalf("err = %v, want ErrCapacityUnavailable", err)
		}
		kind := hatchet.Classify(err)
		if kind != hatchet.ErrorKindRetry || hatchet.ShouldNotRetry(kind) {
			t.Fatalf("Classify = %q (ShouldNotRetry=%v), want retryable", kind, hatchet.ShouldNotRetry(kind))
		}
		if after, ok := hatchet.RetryAfter(err); !ok || after != DefaultCapacityRetryAfter {
			t.Fatalf("RetryAfter = (%v, %v), want (%v, true)", after, ok, DefaultCapacityRetryAfter)
		}
		if hostCalls != 0 {
			t.Fatalf("expected 0 host invocations on pre-flight rejection, got %d", hostCalls)
		}
		if len(reporter.results) != 0 {
			t.Fatalf("capacity bounce must NOT finalize GitHub Check Run as failed, got %+v", reporter.results)
		}
	}

	t.Run("closed pressure gate bounces back to Hatchet", func(t *testing.T) {
		worker := capableWorkerLabels("compat-1")
		worker.PressureGateOpen = false
		worker.Pressure = hatchet.PressureCritical
		worker.DeferralReason = hatchet.DeferralPSIMem
		reporter := &fakeReporter{}
		hostCalls := 0

		runner, err := NewRunner(RunnerConfig{
			WorkerID:    worker.WorkerID,
			DeployEnv:   "prod",
			Labels:      func() hatchet.WorkerLabels { return worker },
			Reporter:    reporter,
			HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
			HostExec: func(context.Context, []string, []string) (string, string, int, error) {
				hostCalls++
				return "", "", 0, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), baseInput)
		assertBounce(t, execErr, hostCalls, reporter)
	})

	t.Run("insufficient free memory headroom bounces before launching host script", func(t *testing.T) {
		worker := capableWorkerLabels("compat-1")
		worker.MemGiB = 17
		reporter := &fakeReporter{}
		hostCalls := 0

		runner, err := NewRunner(RunnerConfig{
			WorkerID:    worker.WorkerID,
			DeployEnv:   "prod",
			Labels:      func() hatchet.WorkerLabels { return worker },
			Reporter:    reporter,
			MinMemGiB:   28,
			HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
			HostExec: func(context.Context, []string, []string) (string, string, int, error) {
				hostCalls++
				return "", "", 0, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), baseInput)
		assertBounce(t, execErr, hostCalls, reporter)
	})

	t.Run("custom CapacityCheck failure bounces before launching host script", func(t *testing.T) {
		worker := capableWorkerLabels("compat-1")
		reporter := &fakeReporter{}
		hostCalls := 0

		runner, err := NewRunner(RunnerConfig{
			WorkerID:  worker.WorkerID,
			DeployEnv: "prod",
			Labels:    func() hatchet.WorkerLabels { return worker },
			Reporter:  reporter,
			CapacityCheck: func(context.Context) error {
				return errors.New("sandbox capacity: not enough memory")
			},
			HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
			HostExec: func(context.Context, []string, []string) (string, string, int, error) {
				hostCalls++
				return "", "", 0, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), baseInput)
		assertBounce(t, execErr, hostCalls, reporter)
	})

	t.Run("host script exit 75 (EX_TEMPFAIL) bounces without failing Check Run", func(t *testing.T) {
		worker := capableWorkerLabels("compat-1")
		reporter := &fakeReporter{}

		runner, err := NewRunner(RunnerConfig{
			WorkerID:    worker.WorkerID,
			DeployEnv:   "prod",
			Labels:      func() hatchet.WorkerLabels { return worker },
			Reporter:    reporter,
			HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
			HostExec: func(context.Context, []string, []string) (string, string, int, error) {
				return "", "sandbox: not enough memory for one more sandbox\n", ExitCodeCapacityUnavailable, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), baseInput)
		assertBounce(t, execErr, 0, reporter)
	})

	t.Run("permanent errors classify as ShouldNotRetry=true", func(t *testing.T) {
		worker := capableWorkerLabels("compat-1")
		runner, err := NewRunner(RunnerConfig{
			WorkerID:    worker.WorkerID,
			DeployEnv:   "prod",
			Labels:      func() hatchet.WorkerLabels { return worker },
			HostCommand: []string{"/opt/ci/hatchet-ci-rehearsal.sh"},
		})
		if err != nil {
			t.Fatal(err)
		}
		badIn := baseInput
		badIn.TargetEnv = "metal"
		_, execErr := runner.Execute(t.Context(), badIn)
		if !errors.Is(execErr, ErrForbiddenMetalAccess) {
			t.Fatalf("err = %v, want ErrForbiddenMetalAccess", execErr)
		}
		if kind := hatchet.Classify(execErr); !hatchet.ShouldNotRetry(kind) {
			t.Fatalf("forbidden metal error must be non-retryable, got kind=%q", kind)
		}
	})
}

func TestFormatLogDetailsAndTailOutput(t *testing.T) {
	t.Parallel()

	details := formatLogDetails("step 1\nratchet-guard: FAIL\n", "hatchet-ci-rehearsal: purging sandbox in /tmp/wt (rc=1)\n")
	if !strings.Contains(details, "### stdout (tail)") || !strings.Contains(details, "ratchet-guard: FAIL") {
		t.Fatalf("expected stdout tail in details, got: %q", details)
	}
	if !strings.Contains(details, "### stderr (tail)") || !strings.Contains(details, "purging sandbox") {
		t.Fatalf("expected stderr tail in details, got: %q", details)
	}

	tail := tailOutput("hatchet-ci-rehearsal: purging sandbox in /tmp/wt (rc=1)\n", "real failure line\n")
	if !strings.Contains(tail, "real failure line") {
		t.Fatalf("expected tailOutput to prefer stdout over single-line purging stderr, got: %q", tail)
	}
}

func TestRunnerStreamsLiveLogsToSink(t *testing.T) {
	t.Parallel()

	worker := capableWorkerLabels("compat-1")
	script := filepath.Join(t.TempDir(), "rehearse.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho 'phase1: waking vm'\necho 'phase2: k8s-verify ok' >&2\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		taskIDs  []string
		messages []string
	)
	runner, err := NewRunner(RunnerConfig{
		WorkerID:    worker.WorkerID,
		DeployEnv:   "prod",
		Labels:      func() hatchet.WorkerLabels { return worker },
		HostCommand: []string{script},
		LogSink: func(_ context.Context, taskID, msg string) {
			mu.Lock()
			defer mu.Unlock()
			taskIDs = append(taskIDs, taskID)
			messages = append(messages, msg)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	in := RehearsalInput{
		DeployEnv:         "prod",
		Repository:        "acme/infra",
		PRNumber:          483,
		HeadSHA:           "abcdef1234567890abcdef1234567890abcdef12",
		Pack:              "sandbox.smolmachine",
		Baseline:          DefaultBaseline,
		TaskRunExternalID: "task-stream-42",
	}
	res, err := runner.Execute(t.Context(), in)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Conclusion != ConclusionSuccess {
		t.Fatalf("Conclusion = %q, want success", res.Conclusion)
	}

	mu.Lock()
	joined := strings.Join(messages, "\n")
	gotIDs := slices.Clone(taskIDs)
	mu.Unlock()
	if len(gotIDs) == 0 || gotIDs[0] != "task-stream-42" {
		t.Fatalf("taskIDs = %v, want [task-stream-42...]", gotIDs)
	}
	if !strings.Contains(joined, "phase1: waking vm") || !strings.Contains(joined, "phase2: k8s-verify ok") {
		t.Fatalf("streamed logs missing expected lines: %q", joined)
	}

	// Verify Hatchet StepInput decodes TaskRunExternalID cleanly.
	decoded, err := decodeStepInput(hatchet.StepInput{
		TaskRunExternalID: "task-from-step-99",
		WorkflowRunID:     "wf-99",
		Payload: map[string]any{
			"repository": "acme/infra",
			"pr_number":  483,
			"head_sha":   "abcdef1234567890abcdef1234567890abcdef12",
		},
	}, "prod")
	if err != nil {
		t.Fatalf("decodeStepInput: %v", err)
	}
	if decoded.TaskRunExternalID != "task-from-step-99" {
		t.Fatalf("decoded.TaskRunExternalID = %q, want task-from-step-99", decoded.TaskRunExternalID)
	}
}

type stubFabricJobClient struct {
	mu        sync.Mutex
	submitted []fabric.ComputeJobSpec
}

func (s *stubFabricJobClient) SubmitJob(_ context.Context, spec fabric.ComputeJobSpec) (fabric.JobReceipt, error) {
	s.mu.Lock()
	s.submitted = append(s.submitted, spec)
	s.mu.Unlock()
	return fabric.JobReceipt{JobID: "fab-ci-1", State: fabric.JobStateRunning, Backend: string(fabric.BackendSmolVM)}, nil
}

func (s *stubFabricJobClient) GetJobStatus(_ context.Context, jobID string) (fabric.JobStatus, error) {
	return fabric.JobStatus{
		JobID:      jobID,
		State:      fabric.JobStateSucceeded,
		Backend:    string(fabric.BackendSmolVM),
		ExitCode:   0,
		StdoutTail: "rehearsal passed via fabric",
	}, nil
}

func (s *stubFabricJobClient) CancelJob(_ context.Context, _ string, _ string) error { return nil }

func TestCIRehearsalExecutesViaFabricExecutor(t *testing.T) {
	t.Parallel()

	client := &stubFabricJobClient{}
	exec, err := deliverable.NewFabricExecutor(client, time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}
	runner, err := NewRunner(RunnerConfig{
		WorkerID:       "worker-fab-1",
		DeployEnv:      "prod",
		Labels:         func() hatchet.WorkerLabels { return capableWorkerLabels("compat-fab") },
		FabricExecutor: exec,
		PackPaths:      map[string]string{DefaultPack: "/packs/sandbox.smolmachine"},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	res, err := runner.Execute(t.Context(), RehearsalInput{
		DeployEnv:          "prod",
		TenantID:           "tenant-a",
		Repository:         "acme/infra",
		PRNumber:           12,
		HeadSHA:            "1234567890abcdef1234567890abcdef12345678",
		Pack:               DefaultPack,
		Baseline:           DefaultBaseline,
		BaselineCompatHash: "compat-fab",
	})
	if err != nil {
		t.Fatalf("Execute via fabric: %v", err)
	}
	if res.Conclusion != ConclusionSuccess || !slices.Contains(res.CacheLevers, "compute_fabric") {
		t.Fatalf("unexpected fabric rehearsal result: %+v", res)
	}
	if len(client.submitted) != 1 || client.submitted[0].TenantID != "tenant-a" || client.submitted[0].Env["ENV"] != TargetEnvVM {
		t.Fatalf("unexpected ComputeJobSpec submitted: %+v", client.submitted)
	}
}
