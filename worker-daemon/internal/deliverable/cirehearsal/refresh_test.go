package cirehearsal

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

func TestRefreshWorkflowDefinitionConcurrencyAndLabels(t *testing.T) {
	def, err := RefreshWorkflowDefinition("prod")
	if err != nil {
		t.Fatalf("RefreshWorkflowDefinition: %v", err)
	}
	if def.Name != RefreshWorkflowName {
		t.Fatalf("Name = %q, want %q", def.Name, RefreshWorkflowName)
	}
	if len(def.ConcurrencyArr) != 1 {
		t.Fatalf("ConcurrencyArr len = %d, want 1", len(def.ConcurrencyArr))
	}
	conc := def.ConcurrencyArr[0]
	if conc.GetMaxRuns() != 1 || conc.GetLimitStrategy() != v1.ConcurrencyLimitStrategy_CANCEL_NEWEST {
		t.Fatalf("unexpected concurrency settings: %+v", conc)
	}
	wantExpr := "'prod:' + input.worker_id + ':' + input.target_os_layer_hash"
	if conc.Expression != wantExpr {
		t.Fatalf("Concurrency expression = %q, want %q", conc.Expression, wantExpr)
	}
	if len(def.Tasks) != 1 {
		t.Fatalf("Tasks len = %d, want 1", len(def.Tasks))
	}
	task := def.Tasks[0]
	if task.Action != RefreshActionName(StepRefreshBaseline) {
		t.Fatalf("Action = %q", task.Action)
	}
	if task.GetScheduleTimeout() != "30m" {
		t.Fatalf("ScheduleTimeout = %q, want 30m", task.GetScheduleTimeout())
	}
	for k, want := range map[string]string{
		"deploy_env":         "prod",
		"nested":             "true",
		"backend":            hatchet.BackendSmolvm,
		"pressure_gate_open": "true",
	} {
		got := task.WorkerLabels[k]
		if got == nil || !got.GetRequired() || got.GetStrValue() != want {
			t.Fatalf("WorkerLabels[%q] = %+v, want required=%q", k, got, want)
		}
	}
}

func TestRefreshRunnerFlipsWarmingImmediatelyChecksRAMAndRefreshes(t *testing.T) {
	var stateTransitions []string
	var capturedEnv []string
	workerLabels := capableWorkerLabels("compat-a1b2c3d4")
	workerLabels.MemGiB = 48
	workerLabels.BaselineOSHashes = map[string]string{DefaultBaseline: "oldhash000000000"}

	runner, err := NewRefreshRunner(RefreshRunnerConfig{
		WorkerID:     "worker-nested-01",
		DeployEnv:    "prod",
		BaselineName: DefaultBaseline,
		Command:      []string{"/opt/scripts/refresh-baseline.sh", "--non-interactive"},
		Labels:       func() hatchet.WorkerLabels { return workerLabels },
		SetBaselineState: func(_ context.Context, name, state string) error {
			stateTransitions = append(stateTransitions, name+":"+state)
			return nil
		},
		RefreshAndUpsert: func(_ context.Context) (hatchet.WorkerLabels, error) {
			workerLabels.BaselineOSHashes[DefaultBaseline] = "1122334455667788"
			workerLabels.Baselines[DefaultBaseline] = "compat-a1b2c3d4"
			return workerLabels, nil
		},
		Exec: func(_ context.Context, argv, env []string) (string, string, int, error) {
			// Verify warming state was flipped BEFORE command execution started.
			if len(stateTransitions) == 0 || stateTransitions[0] != "ci-base:warming" {
				t.Errorf("expected immediate warming transition before exec, got %v", stateTransitions)
			}
			capturedEnv = slices.Clone(env)
			return "refreshed ok\n", "", 0, nil
		},
	})
	if err != nil {
		t.Fatalf("NewRefreshRunner: %v", err)
	}

	t.Setenv("METAL_SOPS_IDENTITY", "/secret/metal/identity.txt")
	t.Setenv("ENV", "metal")

	res, err := runner.Execute(t.Context(), RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "worker-nested-01",
		TargetOSLayerHash: "1122334455667788",
		Mode:              RefreshModeBuild,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !res.Success || res.OSLayerHash != "1122334455667788" || res.StorageCompatHash != "compat-a1b2c3d4" {
		t.Fatalf("unexpected RefreshResult: %+v", res)
	}
	if len(stateTransitions) < 2 || stateTransitions[0] != "ci-base:warming" || stateTransitions[len(stateTransitions)-1] != "ci-base:" {
		t.Fatalf("expected warming -> clear transitions, got %v", stateTransitions)
	}
	envMap := make(map[string]string, len(capturedEnv))
	for _, kv := range capturedEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	if envMap["ENV"] != TargetEnvVM {
		t.Fatalf("ENV = %q, want vm", envMap["ENV"])
	}
	if _, leaked := envMap["METAL_SOPS_IDENTITY"]; leaked {
		t.Fatal("METAL_SOPS_IDENTITY must be stripped from refresh env")
	}
	if envMap["TARGET_OS_LAYER_HASH"] != "1122334455667788" || envMap["VMHOST_BASELINE"] != DefaultBaseline || envMap["BASELINE_REFRESH_MODE"] != RefreshModeBuild {
		t.Fatalf("unexpected refresh env: %v", envMap)
	}
}

func TestRefreshRunnerRAMHeadroomAndWorkerBounce(t *testing.T) {
	lowRAMLabels := capableWorkerLabels("compat-1")
	lowRAMLabels.MemGiB = 16 // below RefreshDefaultMinMemGiB (28 GiB)

	execCalled := false
	runner, err := NewRefreshRunner(RefreshRunnerConfig{
		WorkerID:  "worker-nested-01",
		DeployEnv: "prod",
		Command:   []string{"/opt/scripts/refresh-baseline.sh"},
		Labels:    func() hatchet.WorkerLabels { return lowRAMLabels },
		Exec: func(_ context.Context, _, _ []string) (string, string, int, error) {
			execCalled = true
			return "ok", "", 0, nil
		},
	})
	if err != nil {
		t.Fatalf("NewRefreshRunner: %v", err)
	}

	// Build refresh on low-RAM host must bounce with retryable ErrCapacityUnavailable.
	_, err = runner.Execute(t.Context(), RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "worker-nested-01",
		TargetOSLayerHash: "aabbccddeeff0011",
		Mode:              RefreshModeBuild,
	})
	if !errors.Is(err, hatchet.ErrCapacityUnavailable) {
		t.Fatalf("low-RAM build refresh err = %v, want ErrCapacityUnavailable", err)
	}
	if execCalled {
		t.Fatal("refresh command must not execute when RAM headroom check fails")
	}

	// Pull-only refresh does not boot a 28 GiB VM, so it succeeds even at 16 GiB RAM.
	res, err := runner.Execute(t.Context(), RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "worker-nested-01",
		TargetOSLayerHash: "aabbccddeeff0011",
		Mode:              RefreshModePull,
	})
	if err != nil || !res.Success || !execCalled {
		t.Fatalf("pull refresh should succeed: res=%+v err=%v execCalled=%v", res, err, execCalled)
	}

	// Targeting another worker_id bounces with retryable ErrCapacityUnavailable.
	_, err = runner.Execute(t.Context(), RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "other-worker",
		TargetOSLayerHash: "aabbccddeeff0011",
	})
	if !errors.Is(err, hatchet.ErrCapacityUnavailable) {
		t.Fatalf("wrong worker_id err = %v, want ErrCapacityUnavailable", err)
	}
}

func TestCIRehearsalBouncesOSHashMismatchAndWarmingStateWithRetryableCapacityError(t *testing.T) {
	t.Run("target_os_layer_hash mismatch bounces with retryable ErrCapacityUnavailable", func(t *testing.T) {
		worker := capableWorkerLabels("compat-v1")
		worker.BaselineOSHashes = map[string]string{DefaultBaseline: "0000111122223333"}
		worker.BaselineStates = map[string]string{DefaultBaseline: hatchet.BaselineStateFresh}

		backend := &recordingBackend{}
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

		_, execErr := runner.Execute(t.Context(), RehearsalInput{
			DeployEnv:         "prod",
			Repository:        "acme/infra",
			PRNumber:          99,
			HeadSHA:           "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			TargetOSLayerHash: "9999888877776666",
		})
		if !errors.Is(execErr, hatchet.ErrCapacityUnavailable) {
			t.Fatalf("os_layer_hash mismatch err = %v, want ErrCapacityUnavailable", execErr)
		}
		if errors.Is(execErr, hatchet.ErrStepRefused) || errors.Is(execErr, hatchet.ErrNonRetryable) {
			t.Fatalf("os_layer_hash mismatch must NEVER be permanent/non-retryable: %v", execErr)
		}
		var retryErr *deliverable.RetryAfterError
		if !errors.As(execErr, &retryErr) || retryErr.After <= 0 {
			t.Fatalf("expected RetryAfterError with positive backoff, got %v", execErr)
		}
		if len(backend.createdSpecs) != 0 {
			t.Fatalf("expected 0 VMs launched on os_layer_hash mismatch")
		}
	})

	t.Run("warming baseline state bounces with retryable ErrCapacityUnavailable", func(t *testing.T) {
		worker := capableWorkerLabels("compat-v1")
		worker.BaselineStates = map[string]string{DefaultBaseline: hatchet.BaselineStateWarming}

		backend := &recordingBackend{}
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

		_, execErr := runner.Execute(t.Context(), RehearsalInput{
			DeployEnv:  "prod",
			Repository: "acme/infra",
			PRNumber:   100,
			HeadSHA:    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		})
		if !errors.Is(execErr, hatchet.ErrCapacityUnavailable) {
			t.Fatalf("warming baseline err = %v, want ErrCapacityUnavailable", execErr)
		}
		if errors.Is(execErr, hatchet.ErrStepRefused) {
			t.Fatalf("warming baseline must NEVER return permanent ErrStepRefused: %v", execErr)
		}
	})

	t.Run("exit 75 triggers OnRefreshLabels callback before bouncing", func(t *testing.T) {
		worker := capableWorkerLabels("compat-v1")
		refreshed := false
		runner, err := NewRunner(RunnerConfig{
			WorkerID:    worker.WorkerID,
			DeployEnv:   "prod",
			Labels:      func() hatchet.WorkerLabels { return worker },
			HostCommand: []string{"/opt/scripts/rehearse.sh"},
			HostExec: func(_ context.Context, _, _ []string) (string, string, int, error) {
				return "", "baseline evicted; bouncing", ExitCodeCapacityUnavailable, nil
			},
			OnRefreshLabels: func(_ context.Context) { refreshed = true },
			Now:             func() time.Time { return time.Unix(1700000000, 0) },
		})
		if err != nil {
			t.Fatal(err)
		}
		_, execErr := runner.Execute(t.Context(), RehearsalInput{
			DeployEnv:  "prod",
			Repository: "acme/infra",
			PRNumber:   101,
			HeadSHA:    "cccccccccccccccccccccccccccccccccccccccc",
		})
		if !errors.Is(execErr, hatchet.ErrCapacityUnavailable) {
			t.Fatalf("exit 75 err = %v, want ErrCapacityUnavailable", execErr)
		}
		if !refreshed {
			t.Fatal("expected OnRefreshLabels callback to run on exit 75 bounce")
		}
	})
}

func TestRefreshRunnerInProcessSingleFlightPreservesWarmingLabel(t *testing.T) {
	var mu sync.Mutex
	var transitions []string
	started := make(chan struct{})
	release := make(chan struct{})

	labels := capableWorkerLabels("compat-1")
	labels.MemGiB = 64

	runner, err := NewRefreshRunner(RefreshRunnerConfig{
		WorkerID:     "worker-2slot",
		DeployEnv:    "prod",
		BaselineName: DefaultBaseline,
		Command:      []string{"/opt/scripts/refresh-baseline.sh"},
		Labels:       func() hatchet.WorkerLabels { return labels },
		SetBaselineState: func(_ context.Context, name, state string) error {
			mu.Lock()
			transitions = append(transitions, name+":"+state)
			mu.Unlock()
			return nil
		},
		RefreshAndUpsert: func(_ context.Context) (hatchet.WorkerLabels, error) {
			labels.BaselineOSHashes = map[string]string{DefaultBaseline: "0123456789abcdef"}
			return labels, nil
		},
		Exec: func(_ context.Context, _, _ []string) (string, string, int, error) {
			close(started)
			<-release
			return "ok", "", 0, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	in := RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "worker-2slot",
		TargetOSLayerHash: "0123456789abcdef",
		Mode:              RefreshModeBuild,
	}

	errCh := make(chan error, 1)
	go func() {
		_, err := runner.Execute(t.Context(), in)
		errCh <- err
	}()

	<-started

	// Second concurrent refresh on slot 2 MUST bounce with ErrCapacityUnavailable
	// WITHOUT touching or clearing slot 1's warming label!
	_, err2 := runner.Execute(t.Context(), in)
	if !errors.Is(err2, hatchet.ErrCapacityUnavailable) {
		close(release)
		t.Fatalf("concurrent slot 2 err = %v, want ErrCapacityUnavailable", err2)
	}
	mu.Lock()
	midTransitions := slices.Clone(transitions)
	mu.Unlock()
	if !slices.Equal(midTransitions, []string{"ci-base:warming"}) {
		close(release)
		t.Fatalf("concurrent bounce must not touch warming state; transitions=%v", midTransitions)
	}

	close(release)
	if err1 := <-errCh; err1 != nil {
		t.Fatalf("slot 1 Execute err = %v", err1)
	}
}

func TestRefreshRunnerFailsClosedWhenExitZeroLeavesOSHashEmpty(t *testing.T) {
	labels := capableWorkerLabels("compat-1")
	labels.MemGiB = 64

	runner, err := NewRefreshRunner(RefreshRunnerConfig{
		WorkerID:     "worker-nested-01",
		DeployEnv:    "prod",
		BaselineName: DefaultBaseline,
		Command:      []string{"/opt/scripts/refresh-baseline.sh"},
		Labels:       func() hatchet.WorkerLabels { return labels },
		RefreshAndUpsert: func(_ context.Context) (hatchet.WorkerLabels, error) {
			// Baseline still missing os_layer_hash after exit 0.
			return labels, nil
		},
		Exec: func(_ context.Context, _, _ []string) (string, string, int, error) {
			return "skipped\n", "", 0, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	res, execErr := runner.Execute(t.Context(), RefreshInput{
		DeployEnv:         "prod",
		WorkerID:          "worker-nested-01",
		TargetOSLayerHash: "0123456789abcdef",
		Mode:              RefreshModeBuild,
	})
	if execErr == nil || res.Success {
		t.Fatalf("expected failure when os_layer_hash remains empty after exit 0, got res=%+v err=%v", res, execErr)
	}
}
