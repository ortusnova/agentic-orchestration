package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

const (
	defaultSmallestJobMemGiB = 18
	defaultGuestCADir        = "/etc/ortus-ca"
	defaultGuestCACertPath   = "/usr/local/share/ca-certificates/ortus-egress.crt"
)

// ConfigureOptions declares the deployment-provided inputs used by
// `worker-daemon configure` to generate or idempotently update a host's
// worker.json while keeping the schema, defaults, migrations, and validation
// strictly owned by worker-daemon.
type ConfigureOptions struct {
	WorkerID               string
	DeployEnv              string
	StateRoot              string
	ControlPlaneURL        string
	HatchetTenantID        string
	SmolvmBinary           string
	BaselineName           string
	BaselineCompatHash     string
	CIRehearsalCommand     []string
	BaselineRefreshCommand []string
	OrphanGCCommand        []string
	RunSlots               *int
	SmallestJobMemGiB      *int
}

// ConfigureJSON builds or idempotently merges a canonical worker.json document
// from existing bytes (optional) and opts, migrates legacy config fields onto
// the current fail-closed schema, and validates the output with Parse before
// returning.
func ConfigureJSON(existing []byte, opts ConfigureOptions) ([]byte, error) {
	if strings.TrimSpace(opts.WorkerID) == "" {
		return nil, errors.New("configure: worker_id is required")
	}
	if strings.TrimSpace(opts.DeployEnv) == "" {
		return nil, errors.New("configure: deploy_env is required")
	}
	stateRoot := strings.TrimRight(strings.TrimSpace(opts.StateRoot), "/")
	if stateRoot == "" || !filepath.IsAbs(stateRoot) {
		return nil, fmt.Errorf("configure: state_root must be an absolute path, got %q", opts.StateRoot)
	}
	cpURL := strings.TrimRight(strings.TrimSpace(opts.ControlPlaneURL), "/")
	if cpURL == "" {
		return nil, errors.New("configure: control_plane_url is required")
	}
	if opts.RunSlots != nil && *opts.RunSlots < 0 {
		return nil, fmt.Errorf("configure: run_slots must be >= 0, got %d", *opts.RunSlots)
	}
	if opts.SmallestJobMemGiB != nil && *opts.SmallestJobMemGiB < 1 {
		return nil, fmt.Errorf("configure: smallest_job_mem_gib must be >= 1, got %d", *opts.SmallestJobMemGiB)
	}

	managed := buildManagedMap(stateRoot, cpURL, opts)

	var merged map[string]any
	if len(bytes.TrimSpace(existing)) == 0 {
		merged = managed
	} else {
		var cur map[string]any
		if err := json.Unmarshal(existing, &cur); err != nil {
			return nil, fmt.Errorf("configure: parse existing config JSON: %w", err)
		}
		if cur == nil {
			cur = map[string]any{}
		}
		merged = mergeConfigMap(cur, managed, stateRoot, opts)
	}

	rendered, err := json.MarshalIndent(merged, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("configure: marshal merged config: %w", err)
	}
	rendered = append(rendered, '\n')

	if _, err := Parse(rendered); err != nil {
		return nil, fmt.Errorf("configure: merged config failed validation: %w", err)
	}
	return rendered, nil
}

func buildManagedMap(stateRoot, cpURL string, opts ConfigureOptions) map[string]any {
	smolBin := strings.TrimSpace(opts.SmolvmBinary)
	if smolBin == "" {
		smolBin = "smolvm"
	}
	baselineName := strings.TrimSpace(opts.BaselineName)
	if baselineName == "" {
		baselineName = "ci-base"
	}
	runSlots := 0
	if opts.RunSlots != nil {
		runSlots = *opts.RunSlots
	}
	memGiB := defaultSmallestJobMemGiB
	if opts.SmallestJobMemGiB != nil {
		memGiB = *opts.SmallestJobMemGiB
	}

	hatchetBlock := map[string]any{
		"url":                cpURL,
		"token_file":         stateRoot + "/secrets/hatchet-api-token",
		"control_token_file": stateRoot + "/secrets/control-token",
		"sticky":             true,
		"backend":            BackendSmolvm,
		"baseline_name":      baselineName,
	}
	if tid := strings.TrimSpace(opts.HatchetTenantID); tid != "" {
		hatchetBlock["tenant_id"] = tid
	}
	if hash := strings.TrimSpace(opts.BaselineCompatHash); hash != "" {
		hatchetBlock["baseline_compat_hash"] = hash
	}
	if len(opts.CIRehearsalCommand) > 0 {
		hatchetBlock["ci_rehearsal_command"] = cloneStrings(opts.CIRehearsalCommand)
	}
	if len(opts.BaselineRefreshCommand) > 0 {
		hatchetBlock["baseline_refresh_command"] = cloneStrings(opts.BaselineRefreshCommand)
	}
	if len(opts.OrphanGCCommand) > 0 {
		hatchetBlock["orphan_gc_command"] = cloneStrings(opts.OrphanGCCommand)
	}

	return map[string]any{
		"worker_id":      strings.TrimSpace(opts.WorkerID),
		"deploy_env":     strings.TrimSpace(opts.DeployEnv),
		"machine_prefix": fmt.Sprintf("wd-%s-", strings.TrimSpace(opts.DeployEnv)),
		"machine_label":  fmt.Sprintf("ortus-nova.worker=%s/%s", strings.TrimSpace(opts.DeployEnv), strings.TrimSpace(opts.WorkerID)),
		"control_plane": map[string]any{
			"url":             cpURL,
			"identity_header": protocol.DefaultIdentityHeader,
			"tls": map[string]any{
				"cert_file": stateRoot + "/certs/worker.crt",
				"key_file":  stateRoot + "/certs/worker.key",
				"ca_file":   stateRoot + "/certs/ca.crt",
			},
		},
		"hatchet":   hatchetBlock,
		"run_slots": runSlots,
		"reserve": map[string]any{
			"cpu":     2,
			"mem_gib": 8,
			"cpu_pct": 10,
			"mem_pct": 10,
		},
		"floor": map[string]any{
			"disk_gib": 50,
			"disk_pct": 5,
		},
		"smallest_job": map[string]any{
			"cpu":      2,
			"mem_gib":  memGiB,
			"disk_gib": 10,
		},
		"state_dir": stateRoot + "/worker",
		"backend":   BackendSmolvm,
		"smolvm": map[string]any{
			"binary":   smolBin,
			"pack_dir": stateRoot + "/packs",
		},
		"log_level": DefaultLogLevel,
	}
}

func mergeConfigMap(existing, managed map[string]any, stateRoot string, opts ConfigureOptions) map[string]any {
	merged := maps.Clone(existing)

	// Identity fields owned by enrollment/configuration.
	merged["worker_id"] = managed["worker_id"]
	merged["deploy_env"] = managed["deploy_env"]
	if _, ok := merged["machine_prefix"]; !ok {
		merged["machine_prefix"] = managed["machine_prefix"]
	}
	if _, ok := merged["machine_label"]; !ok {
		merged["machine_label"] = managed["machine_label"]
	}

	// Control plane connection, canonical identity header, and mTLS paths.
	cpCfg := asMap(merged["control_plane"])
	managedCP := asMap(managed["control_plane"])
	cpCfg["url"] = managedCP["url"]
	cpCfg["identity_header"] = managedCP["identity_header"]
	tlsCfg := asMap(cpCfg["tls"])
	managedTLS := asMap(managedCP["tls"])
	for _, k := range []string{"cert_file", "key_file", "ca_file"} {
		tlsCfg[k] = managedTLS[k]
	}
	cpCfg["tls"] = tlsCfg
	merged["control_plane"] = cpCfg

	// Hatchet connection & 0600 token paths (preserve user GPU/extra_labels/acp_gateway/stewards).
	hatchetCfg := asMap(merged["hatchet"])
	managedHatchet := asMap(managed["hatchet"])
	for _, k := range []string{"url", "token_file", "control_token_file", "tenant_id", "baseline_name", "baseline_compat_hash"} {
		if v, ok := managedHatchet[k]; ok {
			hatchetCfg[k] = v
		}
	}
	for _, k := range []string{"sticky", "backend"} {
		if _, ok := hatchetCfg[k]; !ok {
			hatchetCfg[k] = managedHatchet[k]
		}
	}
	for _, k := range []string{"ci_rehearsal_command", "baseline_refresh_command", "orphan_gc_command"} {
		if newCmd, ok := managedHatchet[k]; ok {
			if cur, exists := hatchetCfg[k]; !exists || isEmptyList(cur) {
				hatchetCfg[k] = newCmd
			}
		}
	}
	for _, deprecated := range []string{"bundles_url", "egress_url", "webdav_url"} {
		delete(hatchetCfg, deprecated)
	}
	merged["hatchet"] = hatchetCfg

	// Host-customizable top-level defaults (filled when absent, unless explicitly overridden).
	for _, k := range []string{"run_slots", "reserve", "floor", "smallest_job", "state_dir", "backend", "log_level"} {
		if _, ok := merged[k]; !ok {
			merged[k] = managed[k]
		}
	}
	if opts.RunSlots != nil {
		merged["run_slots"] = *opts.RunSlots
	}
	if opts.SmallestJobMemGiB != nil {
		sj := asMap(merged["smallest_job"])
		if len(sj) == 0 {
			sj = asMap(managed["smallest_job"])
		}
		sj["mem_gib"] = *opts.SmallestJobMemGiB
		merged["smallest_job"] = sj
	}

	// Smolvm block: preserve packs/images/nested/user; migrate legacy env_files onto
	// read-only public CA directory mount so guests never receive raw host secret files.
	smolCfg := asMap(merged["smolvm"])
	managedSmol := asMap(managed["smolvm"])
	existingBin, _ := smolCfg["binary"].(string)
	managedBin, _ := managedSmol["binary"].(string)
	if existingBin == "" || (existingBin == "smolvm" && strings.HasPrefix(managedBin, "/")) {
		smolCfg["binary"] = managedBin
	}
	if _, hasPackDir := smolCfg["pack_dir"]; !hasPackDir {
		if _, hasPacks := smolCfg["packs"]; !hasPacks {
			smolCfg["pack_dir"] = managedSmol["pack_dir"]
		}
	}
	if imgs, ok := smolCfg["images"].(map[string]any); ok {
		migrateSmolvmImages(imgs, stateRoot)
		smolCfg["images"] = imgs
	}
	merged["smolvm"] = smolCfg

	return merged
}

func migrateSmolvmImages(images map[string]any, stateRoot string) {
	publicCADir := stateRoot + "/public-ca"
	caMount := map[string]any{
		"host":      publicCADir,
		"guest":     defaultGuestCADir,
		"read_only": true,
	}
	caSetup := strings.Join([]string{
		"set -eu",
		`s=; [ "$(id -u)" = 0 ] || s=sudo`,
		fmt.Sprintf("$s cp %s/ortus-egress.crt %s", defaultGuestCADir, defaultGuestCACertPath),
		"$s update-ca-certificates > /dev/null",
	}, "\n")

	for _, rawImg := range images {
		img, ok := rawImg.(map[string]any)
		if !ok {
			continue
		}
		hadEgressCA := false
		if envFiles, ok := img["env_files"].(map[string]any); ok {
			if _, exists := envFiles["ORTUS_EGRESS_CA"]; exists {
				hadEgressCA = true
			}
		}
		delete(img, "env_files")

		if hadEgressCA {
			mounts, _ := img["mounts"].([]any)
			hasMount := false
			for _, m := range mounts {
				if mm, ok := m.(map[string]any); ok && mm["guest"] == defaultGuestCADir {
					hasMount = true
					break
				}
			}
			if !hasMount {
				mounts = append(mounts, caMount)
			}
			img["mounts"] = mounts
		}

		if rawSteps, ok := img["setup"].([]any); ok {
			migrated := make([]any, 0, len(rawSteps))
			for _, rawStep := range rawSteps {
				step, ok := rawStep.(string)
				if !ok {
					migrated = append(migrated, rawStep)
					continue
				}
				switch {
				case strings.Contains(step, "ORTUS_EGRESS_CA"):
					migrated = append(migrated, caSetup)
				case strings.Contains(step, "HOMELAB_VM_AGE_KEY"):
					kept := make([]string, 0)
					for line := range strings.SplitSeq(step, "\n") {
						if !strings.Contains(line, "HOMELAB_VM_AGE_KEY") {
							kept = append(kept, line)
						}
					}
					if cleaned := strings.TrimSpace(strings.Join(kept, "\n")); cleaned != "" {
						migrated = append(migrated, cleaned)
					}
				default:
					migrated = append(migrated, step)
				}
			}
			img["setup"] = migrated
		}
	}
}

// RenderSystemdUnit renders the canonical systemd user service unit for a
// worker-daemon host deployment.
func RenderSystemdUnit(deployEnv, binDir, binaryPath, configPath string) string {
	return strings.Join([]string{
		"[Unit]",
		fmt.Sprintf("Description=Ortus Nova %s: the worker daemon, which runs the control plane's jobs on this host", deployEnv),
		"After=network-online.target",
		"",
		"[Service]",
		"Type=exec",
		fmt.Sprintf("Environment=PATH=/run/current-system/sw/bin:%s:%%h/.local/bin:/usr/local/bin:/usr/bin:/bin", binDir),
		fmt.Sprintf("ExecStart=%s run -config %s", binaryPath, configPath),
		"Restart=on-failure",
		"RestartSec=10",
		"# The daemon leaves its running jobs to its next start, which adopts them.",
		"TimeoutStopSec=150",
		"# The jobs' machines run in this unit's control group: a stop signals the",
		"# daemon only, so they outlive it.",
		"KillMode=process",
		"",
		"[Install]",
		"WantedBy=default.target",
		"",
	}, "\n")
}

// WriteConfigAtomic validates data with Parse, writes a 0600 temp file beside
// path, preserves path+".prev" if path already exists, and atomically replaces path.
func WriteConfigAtomic(path string, data []byte) error {
	if _, err := Parse(data); err != nil {
		return fmt.Errorf("write config: validation failed: %w", err)
	}
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	base := filepath.Base(cleanPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("write config: create parent dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".worker.json.new.*")
	if err != nil {
		return fmt.Errorf("write config: create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write config: chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write config: write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write config: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write config: close temp file: %w", err)
	}
	if root, rerr := os.OpenRoot(dir); rerr == nil {
		if prevBytes, err := root.ReadFile(base); err == nil {
			_ = root.WriteFile(base+".prev", prevBytes, 0o600)
		}
		_ = root.Close()
	}
	if err := os.Rename(tmpPath, cleanPath); err != nil {
		return fmt.Errorf("write config: atomic rename: %w", err)
	}
	cleanup = false
	return nil
}

func asMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok && m != nil {
		return maps.Clone(m)
	}
	return map[string]any{}
}

func isEmptyList(v any) bool {
	s, ok := v.([]any)
	return !ok || len(s) == 0
}

func cloneStrings(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}
