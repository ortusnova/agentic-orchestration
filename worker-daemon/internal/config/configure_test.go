package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestConfigureJSON_FreshAndIdempotentMerge(t *testing.T) {
	t.Parallel()

	opts := ConfigureOptions{
		WorkerID:        "worker-alpha",
		DeployEnv:       "prod",
		StateRoot:       "/var/lib/ao-worker/prod",
		ControlPlaneURL: "https://cp.example.invalid:31443",
		HatchetTenantID: "11111111-2222-3333-4444-555555555555",
		SmolvmBinary:    "/usr/local/bin/smolvm",
	}

	fresh, err := ConfigureJSON(nil, opts)
	if err != nil {
		t.Fatalf("ConfigureJSON(fresh): %v", err)
	}
	cfg, err := Parse(fresh)
	if err != nil {
		t.Fatalf("Parse(fresh): %v", err)
	}
	if cfg.WorkerID != "worker-alpha" || cfg.DeployEnv != "prod" {
		t.Fatalf("unexpected identity: %+v", cfg)
	}
	if cfg.ControlPlane.IdentityHeader != protocol.DefaultIdentityHeader {
		t.Fatalf("identity_header = %q, want %q", cfg.ControlPlane.IdentityHeader, protocol.DefaultIdentityHeader)
	}
	if cfg.Hatchet == nil || cfg.Hatchet.ControlTokenFile != "/var/lib/ao-worker/prod/secrets/control-token" {
		t.Fatalf("hatchet.control_token_file = %+v", cfg.Hatchet)
	}

	// Second pass must be strictly idempotent.
	second, err := ConfigureJSON(fresh, opts)
	if err != nil {
		t.Fatalf("ConfigureJSON(second): %v", err)
	}
	if string(second) != string(fresh) {
		t.Fatalf("ConfigureJSON is not idempotent:\nfirst:\n%s\nsecond:\n%s", fresh, second)
	}
}

func TestConfigureJSON_MigratesLegacyHeaderDeprecatedFieldsAndEnvFiles(t *testing.T) {
	t.Parallel()

	legacy := `{
  "worker_id": "worker-legacy",
  "deploy_env": "prod",
  "control_plane": {
    "url": "https://old.example.invalid:31443",
    "identity_header": "X-Legacy-Worker-Identity",
    "tls": {
      "cert_file": "/old/worker.crt",
      "key_file": "/old/worker.key",
      "ca_file": "/old/ca.crt",
      "server_name": "cp.example.invalid"
    }
  },
  "run_slots": 4,
  "reserve": {"mem_gib": 16, "cpu": 4},
  "floor": {"disk_gib": 80},
  "hatchet": {
    "gpu": "rtx-4090",
    "gpu_vram_gib": 24,
    "extra_labels": {"rack": "r1"},
    "bundles_url": "https://deprecated.invalid",
    "egress_url": "https://deprecated.invalid",
    "webdav_url": "https://deprecated.invalid/webdav"
  },
  "smolvm": {
    "packs": {"agent.smolmachine": "/var/lib/ao-worker/prod/agent.smolmachine"},
    "nested": true,
    "images": {
      "agent.smolmachine": {
        "env": {"NODE_EXTRA_CA_CERTS": "/usr/local/share/ca-certificates/ortus-egress.crt"},
        "env_files": {"ORTUS_EGRESS_CA": "/etc/legacy/egress-ca.crt"},
        "setup": ["set -eu\nprintf '%s\\n' \"$ORTUS_EGRESS_CA\" | sudo tee /usr/local/share/ca-certificates/ortus-egress.crt > /dev/null\nsudo update-ca-certificates > /dev/null"]
      },
      "builder.smolmachine": {
        "env_files": {
          "HOMELAB_VM_AGE_KEY": "/etc/legacy/keys.txt",
          "ORTUS_EGRESS_CA": "/etc/legacy/egress-ca.crt"
        },
        "setup": [
          "set -eu\nprintf '%s\\n' \"$ORTUS_EGRESS_CA\" | sudo tee /usr/local/share/ca-certificates/ortus-egress.crt > /dev/null",
          "set -eu\nprintf '%s\\n' \"$HOMELAB_VM_AGE_KEY\" > /tmp/k\necho ok"
        ]
      }
    }
  }
}`

	opts := ConfigureOptions{
		WorkerID:        "worker-legacy",
		DeployEnv:       "prod",
		StateRoot:       "/var/lib/ao-worker/prod",
		ControlPlaneURL: "https://cp.example.invalid:31443",
		HatchetTenantID: "22222222-3333-4444-5555-666666666666",
		SmolvmBinary:    "/usr/local/bin/smolvm",
	}

	merged, err := ConfigureJSON([]byte(legacy), opts)
	if err != nil {
		t.Fatalf("ConfigureJSON(legacy): %v", err)
	}
	cfg, err := Parse(merged)
	if err != nil {
		t.Fatalf("Parse(merged): %v", err)
	}
	if cfg.ControlPlane.IdentityHeader != protocol.DefaultIdentityHeader {
		t.Fatalf("identity_header = %q, want %q", cfg.ControlPlane.IdentityHeader, protocol.DefaultIdentityHeader)
	}
	if cfg.ControlPlane.TLS.ServerName != "cp.example.invalid" {
		t.Fatalf("preserved tls.server_name lost: %q", cfg.ControlPlane.TLS.ServerName)
	}
	if cfg.RunSlots != 4 {
		t.Fatalf("preserved run_slots = %d, want 4", cfg.RunSlots)
	}
	if cfg.Hatchet == nil || cfg.Hatchet.GPU != "rtx-4090" || cfg.Hatchet.ControlTokenFile != "/var/lib/ao-worker/prod/secrets/control-token" {
		t.Fatalf("unexpected hatchet block: %+v", cfg.Hatchet)
	}

	var raw map[string]any
	if err := json.Unmarshal(merged, &raw); err != nil {
		t.Fatalf("unmarshal merged: %v", err)
	}
	hatchetRaw := raw["hatchet"].(map[string]any)
	for _, dep := range []string{"bundles_url", "egress_url", "webdav_url"} {
		if _, exists := hatchetRaw[dep]; exists {
			t.Fatalf("deprecated key %q should be removed from hatchet", dep)
		}
	}
	for name, img := range cfg.Smolvm.Images {
		if len(img.EnvFiles) > 0 {
			t.Fatalf("image %s still has env_files: %+v", name, img.EnvFiles)
		}
		foundMount := false
		for _, m := range img.Mounts {
			if m.Guest == defaultGuestCADir && m.Host == "/var/lib/ao-worker/prod/public-ca" && m.ReadOnly {
				foundMount = true
			}
		}
		if !foundMount {
			t.Fatalf("image %s missing migrated read-only public-ca mount: %+v", name, img.Mounts)
		}
		for _, step := range img.Setup {
			if strings.Contains(step, "ORTUS_EGRESS_CA") || strings.Contains(step, "HOMELAB_VM_AGE_KEY") {
				t.Fatalf("image %s setup still references legacy env_files variable: %s", name, step)
			}
		}
	}
}

func TestWriteConfigAtomicAndRenderSystemdUnit(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "worker.json")
	opts := ConfigureOptions{
		WorkerID:        "worker-atomic",
		DeployEnv:       "prod",
		StateRoot:       dir,
		ControlPlaneURL: "https://cp.example.invalid:31443",
		SmolvmBinary:    "/usr/local/bin/smolvm",
	}
	first, err := ConfigureJSON(nil, opts)
	if err != nil {
		t.Fatalf("ConfigureJSON: %v", err)
	}
	if err := WriteConfigAtomic(cfgPath, first); err != nil {
		t.Fatalf("WriteConfigAtomic(first): %v", err)
	}
	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat worker.json: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("worker.json mode = %o, want 0600", info.Mode().Perm())
	}

	slots := 2
	opts.RunSlots = &slots
	second, err := ConfigureJSON(first, opts)
	if err != nil {
		t.Fatalf("ConfigureJSON(second): %v", err)
	}
	if err := WriteConfigAtomic(cfgPath, second); err != nil {
		t.Fatalf("WriteConfigAtomic(second): %v", err)
	}
	prev, err := os.ReadFile(cfgPath + ".prev")
	if err != nil {
		t.Fatalf("expected .prev backup: %v", err)
	}
	if string(prev) != string(first) {
		t.Fatalf(".prev backup did not match prior worker.json")
	}

	unit := RenderSystemdUnit("prod", dir+"/bin", dir+"/bin/worker-daemon", cfgPath)
	if !strings.Contains(unit, "ExecStart="+dir+"/bin/worker-daemon run -config "+cfgPath) {
		t.Fatalf("unexpected systemd unit:\n%s", unit)
	}
}
