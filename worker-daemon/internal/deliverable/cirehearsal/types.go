// Package cirehearsal implements the worker-daemon side of Hatchet's
// "ci-rehearsal" workflow for PR warm-vm verification inside isolated CoW
// smolvm sandboxes using all five fast-vm-sandboxes acceleration levers.
package cirehearsal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

const (
	// WorkflowName is the Hatchet workflow registered for PR warm-vm CI.
	WorkflowName = "ci-rehearsal"

	// CheckRunName is the exact GitHub Check Run name reported for warm-vm CI.
	CheckRunName = "warm-vm"

	// StepRunRehearsal is the single Hatchet task readable ID for ci-rehearsal.
	StepRunRehearsal = "run_rehearsal"

	// DefaultPack is the default smolvm pack image required for warm-vm CI rehearsals.
	DefaultPack = "sandbox.smolmachine"

	// DefaultBaseline is the warm baseline name required for warm-vm CI rehearsals.
	DefaultBaseline = "ci-base"

	// DefaultScheduleTimeout gives queued ci-rehearsal runs ample headroom while
	// workers complete rare OS-layer ci-base refreshes.
	DefaultScheduleTimeout = "30m"

	// TargetEnvVM is the sole target environment permitted for PR CI rehearsals.
	TargetEnvVM = "vm"

	// DefaultGuestUser is the non-root guest user inside the rehearsal sandbox.
	DefaultGuestUser = "builder"

	// DefaultTimeout bounds one CoW smolvm warm-vm rehearsal execution (sized
	// so a full 3-app cold build + queue/retry headroom completes cleanly).
	DefaultTimeout = 75 * time.Minute

	// Bounded Hatchet retry & backoff settings for ci-rehearsal:run_rehearsal.
	// Genuine CI test/build failures return (RehearsalResult{Conclusion:"failure"}, nil)
	// with 0 retries, and permanent errors set ShouldNotRetry=true; only
	// worker-side capacity rejections (ErrCapacityUnavailable) bounce back to
	// Hatchet for re-routing onto another eligible worker.
	DefaultRetries           int32   = 5
	DefaultBackoffFactor     float32 = 2.0
	DefaultBackoffMaxSeconds int32   = 60

	// DefaultCapacityRetryAfter asks Hatchet to re-queue a capacity-rejected
	// rehearsal shortly so another eligible worker can claim it without
	// hot-looping on the same saturated worker.
	DefaultCapacityRetryAfter = 10 * time.Second

	// ExitCodeCapacityUnavailable (POSIX EX_TEMPFAIL = 75) is returned by
	// non-waiting host rehearsal scripts (`sandbox create --no-wait`) when the
	// host cannot fit a VM right this moment.
	ExitCodeCapacityUnavailable = 75

	// ConclusionSuccess and ConclusionFailure match GitHub Check Run conclusions.
	ConclusionSuccess = "success"
	ConclusionFailure = "failure"

	// Soft Hatchet scheduling preference thresholds and weights for
	// ci-rehearsal so larger nested hosts are preferred whenever they have open
	// slots, while still permitting overflow onto smaller eligible nested
	// workers when larger hosts are saturated.
	PreferredMinCPU       int32 = 16
	PreferredMinCPUWeight int32 = 100
	PreferredMinMemGiB    int32 = 32
	PreferredMinMemWeight int32 = 50

	// Guest warm-VM cache mount paths inside the rehearsal sandbox.
	GuestVMHostCacheDir   = "/home/builder/.cache/ao-vmhost"
	GuestBaselinesDir     = "/home/builder/.cache/ao-sandbox/baselines"
	GuestSeedGoldenDir    = "/home/builder/.cache/ao-vmhost/seed-golden"
	GuestNixBinaryCache   = "/home/builder/.cache/ao-vmhost/nix-binary-cache"
	GuestRegistryCacheDir = "/home/builder/.cache/ao-vmhost/registry-cache"
)

var (
	// ErrInvalidInput indicates a malformed or policy-invalid ci-rehearsal input.
	ErrInvalidInput = errors.New("cirehearsal: invalid input")
	// ErrForbiddenMetalAccess indicates a fail-closed refusal of production
	// environment targets or production secret credentials inside PR CI rehearsal.
	ErrForbiddenMetalAccess = errors.New("cirehearsal: production environment targets and production secret credentials are forbidden in warm-vm CI rehearsal")
	// ErrMissingPack indicates the configured smolvm pack path is missing on the worker host.
	ErrMissingPack = errors.New("cirehearsal: required smolvm pack path not configured")
	// ErrBaselineMismatch indicates the worker's cached baseline does not match
	// the required baseline name or storage_compat_hash.
	ErrBaselineMismatch = errors.New("cirehearsal: warm baseline requirement not satisfied")
)

var (
	repoSlugRe  = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})/[A-Za-z0-9._-]{1,100}$`)
	commitSHARe = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)
	envKeyRe    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// RehearsalInput is the Hatchet step payload for ci-rehearsal:run_rehearsal.
type RehearsalInput struct {
	TenantID           string            `json:"tenant_id,omitempty"`
	DeployEnv          string            `json:"deploy_env"`
	WorkstreamID       string            `json:"workstream_id,omitempty"`
	Repository         string            `json:"repository"`
	PRNumber           int               `json:"pr_number"`
	HeadSHA            string            `json:"head_sha"`
	BaseRef            string            `json:"base_ref,omitempty"`
	HeadRef            string            `json:"head_ref,omitempty"`
	CheckRunID         int64             `json:"check_run_id,omitempty"`
	ChangedFiles       []string          `json:"changed_files,omitempty"`
	TargetEnv          string            `json:"target_env,omitempty"`
	Pack               string            `json:"pack,omitempty"`
	Baseline           string            `json:"baseline,omitempty"`
	BaselineCompatHash string            `json:"baseline_compat_hash,omitempty"`
	TargetOSLayerHash  string            `json:"target_os_layer_hash,omitempty"`
	AttemptToken       secret.Secret     `json:"attempt_token,omitempty"`
	EgressHosts        []string          `json:"egress_hosts,omitempty"`
	ExtraEnv           map[string]string `json:"extra_env,omitempty"`
	RehearsalCommand   []string          `json:"rehearsal_command,omitempty"`
	RunURL             string            `json:"run_url,omitempty"`
	TimeoutSeconds     int               `json:"timeout_seconds,omitempty"`
	TaskRunExternalID  string            `json:"task_run_external_id,omitempty"`
}

// RehearsalResult is the structured outcome returned by ci-rehearsal so the
// control plane can finalize the PR's warm-vm GitHub Check Run end-to-end.
type RehearsalResult struct {
	Conclusion      string        `json:"conclusion"`
	Summary         string        `json:"summary"`
	DetailsText     string        `json:"details_text,omitempty"`
	RunURL          string        `json:"run_url,omitempty"`
	Duration        time.Duration `json:"duration"`
	DurationMS      int64         `json:"duration_ms"`
	WorkerID        string        `json:"worker_id"`
	BaselineHash    string        `json:"baseline_hash,omitempty"`
	SkippedDocsOnly bool          `json:"skipped_docs_only,omitempty"`
	CheckRunID      int64         `json:"check_run_id,omitempty"`
	Repository      string        `json:"repository"`
	PRNumber        int           `json:"pr_number"`
	HeadSHA         string        `json:"head_sha"`
	ExitCode        int           `json:"exit_code"`
	CacheLevers     []string      `json:"cache_levers,omitempty"`
	Error           string        `json:"error,omitempty"`
}

// CacheConfig configures the five fast-vm-sandboxes acceleration levers mounted
// and exported into the isolated CoW smolvm rehearsal sandbox:
//  1. Warm baseline CoW (--from-baseline=ci-master + storage_compat_hash)
//  2. Golden seed-vm CoW disk cache ($VMHOST_CACHE/seed-golden)
//  3. Sparse raw + cache=unsafe nested VM disks
//  4. flock-serialized Nix binary cache ($VMHOST_CACHE/nix-binary-cache)
//  5. SANDBOX_REGISTRY_CACHE registry mirror/cache
type CacheConfig struct {
	// VMHostCacheDir is the host $VMHOST_CACHE directory (defaults to
	// $VMHOST_CACHE or $HOME/.cache/ao-vmhost).
	VMHostCacheDir string
	// BaselinesDir is the host directory containing <baseline>/baseline.json
	// (defaults to $AO_SANDBOX_CACHE/baselines, $VMHOST_CACHE/baselines, or
	// $HOME/.cache/ao-sandbox/baselines).
	BaselinesDir string
	// SeedGoldenDir overrides $VMHOST_CACHE/seed-golden.
	SeedGoldenDir string
	// NixBinaryCacheDir overrides $VMHOST_CACHE/nix-binary-cache.
	NixBinaryCacheDir string
	// RegistryCache is the SANDBOX_REGISTRY_CACHE URL or local directory path.
	RegistryCache string
	// DisableSparseRawUnsafeCache opts out of Lever 3 only when explicitly set.
	DisableSparseRawUnsafeCache bool
	// DisableNixCacheFlock opts out of Lever 4 flock serialization only when explicitly set.
	DisableNixCacheFlock bool
}

// ResolvedCacheConfig returns a normalized CacheConfig with all five
// fast-vm-sandboxes paths resolved consistently.
func (c CacheConfig) Resolve() CacheConfig {
	out := c
	if strings.TrimSpace(out.VMHostCacheDir) == "" {
		if envDir := strings.TrimSpace(os.Getenv("VMHOST_CACHE")); envDir != "" {
			out.VMHostCacheDir = filepath.Clean(envDir)
		} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			out.VMHostCacheDir = filepath.Join(home, ".cache", "ao-vmhost")
		}
	} else {
		out.VMHostCacheDir = filepath.Clean(out.VMHostCacheDir)
	}

	if strings.TrimSpace(out.BaselinesDir) == "" {
		if sandboxCache := strings.TrimSpace(os.Getenv("AO_SANDBOX_CACHE")); sandboxCache != "" {
			out.BaselinesDir = filepath.Join(filepath.Clean(sandboxCache), "baselines")
		} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			out.BaselinesDir = filepath.Join(home, ".cache", "ao-sandbox", "baselines")
		} else if out.VMHostCacheDir != "" {
			out.BaselinesDir = filepath.Join(out.VMHostCacheDir, "baselines")
		}
	} else {
		out.BaselinesDir = filepath.Clean(out.BaselinesDir)
	}

	if strings.TrimSpace(out.SeedGoldenDir) == "" && out.VMHostCacheDir != "" {
		out.SeedGoldenDir = filepath.Join(out.VMHostCacheDir, "seed-golden")
	} else if strings.TrimSpace(out.SeedGoldenDir) != "" {
		out.SeedGoldenDir = filepath.Clean(out.SeedGoldenDir)
	}

	if strings.TrimSpace(out.NixBinaryCacheDir) == "" && out.VMHostCacheDir != "" {
		out.NixBinaryCacheDir = filepath.Join(out.VMHostCacheDir, "nix-binary-cache")
	} else if strings.TrimSpace(out.NixBinaryCacheDir) != "" {
		out.NixBinaryCacheDir = filepath.Clean(out.NixBinaryCacheDir)
	}

	if strings.TrimSpace(out.RegistryCache) == "" {
		out.RegistryCache = strings.TrimSpace(os.Getenv("SANDBOX_REGISTRY_CACHE"))
	} else {
		out.RegistryCache = strings.TrimSpace(out.RegistryCache)
	}
	return out
}

// StepRequirements returns the exact Hatchet StepRequirements for a warm-vm
// ci-rehearsal step, enforcing nested=true, backend=smolvm, required pack
// ("homelab.smolmachine"), and required warm baseline ("ci-master" or
// "ci-master=<compat_hash>"), plus soft weighted preferences favoring larger
// nested workers (cpu>=16 weight 100, mem_gib>=32 weight 50) without
// disqualifying smaller eligible overflow workers.
func StepRequirements(deployEnv, pack, baseline, compatHash string) hatchet.StepRequirements {
	p := strings.TrimSpace(pack)
	if p == "" {
		p = DefaultPack
	}
	b := strings.TrimSpace(baseline)
	if b == "" {
		b = DefaultBaseline
	}
	if h := strings.TrimSpace(compatHash); h != "" {
		b = b + "=" + h
	}
	return hatchet.StepRequirements{
		DeployEnv:             strings.TrimSpace(deployEnv),
		Nested:                true,
		Backend:               hatchet.BackendSmolvm,
		RequiredPacks:         []string{p},
		RequiredBaselines:     []string{b},
		RequiredBaselineState: hatchet.BaselineStateFresh,
		PreferredIntLabels: []hatchet.PreferredIntLabel{
			{Key: "cpu", Value: PreferredMinCPU, Weight: PreferredMinCPUWeight},
			{Key: "mem_gib", Value: PreferredMinMemGiB, Weight: PreferredMinMemWeight},
		},
	}
}

// Validate checks input fields and enforces fail-closed ENV=vm isolation
// (rejecting any ENV=metal or metal-sops credential reference).
func (in *RehearsalInput) Validate() error {
	if in == nil {
		return fmt.Errorf("%w: input is nil", ErrInvalidInput)
	}
	in.DeployEnv = strings.TrimSpace(in.DeployEnv)
	if in.DeployEnv == "" {
		return fmt.Errorf("%w: deploy_env is required", ErrInvalidInput)
	}
	in.Repository = strings.TrimSpace(in.Repository)
	if !repoSlugRe.MatchString(in.Repository) || strings.HasSuffix(strings.ToLower(in.Repository), ".git") || strings.Contains(in.Repository, "..") {
		return fmt.Errorf("%w: invalid repository %q", ErrInvalidInput, in.Repository)
	}
	if in.PRNumber <= 0 {
		return fmt.Errorf("%w: pr_number must be positive", ErrInvalidInput)
	}
	in.HeadSHA = strings.ToLower(strings.TrimSpace(in.HeadSHA))
	if !commitSHARe.MatchString(in.HeadSHA) {
		return fmt.Errorf("%w: invalid head_sha %q", ErrInvalidInput, in.HeadSHA)
	}

	targetEnv := strings.ToLower(strings.TrimSpace(in.TargetEnv))
	if targetEnv == "" {
		targetEnv = TargetEnvVM
	}
	if targetEnv != TargetEnvVM {
		return fmt.Errorf("%w: target_env=%q (only %q is allowed)", ErrForbiddenMetalAccess, in.TargetEnv, TargetEnvVM)
	}
	in.TargetEnv = TargetEnvVM

	if strings.TrimSpace(in.Pack) == "" {
		in.Pack = DefaultPack
	}
	if hatchet.PackLabelKey(in.Pack) == "" {
		return fmt.Errorf("%w: invalid pack %q", ErrInvalidInput, in.Pack)
	}
	if strings.TrimSpace(in.Baseline) == "" {
		in.Baseline = DefaultBaseline
	}
	if hatchet.BaselineLabelKey(in.Baseline) == "" {
		return fmt.Errorf("%w: invalid baseline %q", ErrInvalidInput, in.Baseline)
	}
	in.BaselineCompatHash = strings.TrimSpace(in.BaselineCompatHash)
	in.TargetOSLayerHash = strings.TrimSpace(in.TargetOSLayerHash)

	for k, v := range in.ExtraEnv {
		if !envKeyRe.MatchString(k) {
			return fmt.Errorf("%w: invalid extra_env key %q", ErrInvalidInput, k)
		}
		if err := guardAgainstMetal(k, v); err != nil {
			return err
		}
	}
	for _, arg := range in.RehearsalCommand {
		if err := guardAgainstMetalArg(arg); err != nil {
			return err
		}
	}
	return nil
}

func guardAgainstMetal(key, val string) error {
	lk := strings.ToLower(strings.TrimSpace(key))
	lv := strings.ToLower(strings.TrimSpace(val))

	if lk == "env" && lv != TargetEnvVM {
		return fmt.Errorf("%w: extra_env %s=%q", ErrForbiddenMetalAccess, key, val)
	}
	if strings.Contains(lk, "metal") || strings.Contains(lv, "metal-sops") || strings.Contains(lv, "metal_sops") {
		return fmt.Errorf("%w: forbidden env key/value %s", ErrForbiddenMetalAccess, key)
	}
	if strings.Contains(lk, "sops") && (strings.Contains(lv, "metal") || strings.Contains(lk, "metal")) {
		return fmt.Errorf("%w: forbidden sops metal reference in %s", ErrForbiddenMetalAccess, key)
	}
	if strings.Contains(lk, "age_key") && strings.Contains(lv, "metal") {
		return fmt.Errorf("%w: forbidden metal age key in %s", ErrForbiddenMetalAccess, key)
	}
	return nil
}

func guardAgainstMetalArg(arg string) error {
	la := strings.ToLower(strings.TrimSpace(arg))
	if la == "" {
		return nil
	}
	forbidden := []string{
		"env=metal",
		"--env=metal",
		"metal-sops",
		"metal_sops",
		"environments/metal",
	}
	for _, tok := range forbidden {
		if strings.Contains(la, tok) {
			return fmt.Errorf("%w: forbidden command argument referencing %q", ErrForbiddenMetalAccess, tok)
		}
	}
	return nil
}
