package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLocalCoWConfigValidation(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Valid smolvm local_cow config normalizes allowed_roots and host_id.
	cfgPath := filepath.Join(dir, "valid.json")
	validJSON := `{
		"worker_id": "ws-1",
		"deploy_env": "dev",
		"backend": "smolvm",
		"control_plane": {"url": "http://ao.localhost:8793"},
		"state_dir": "` + dir + `",
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 1},
		"local_cow": {
			"allowed_roots": ["` + dir + `"],
			"host_id": "Workstation-01"
		}
	}`
	if err := os.WriteFile(cfgPath, []byte(validJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(valid local_cow): %v", err)
	}
	if cfg.LocalCoW == nil || cfg.LocalCoW.HostID != "workstation-01" || len(cfg.LocalCoW.AllowedRoots) != 1 {
		t.Fatalf("unexpected normalized LocalCoW: %+v", cfg.LocalCoW)
	}

	// k8s-sandbox backend must reject local_cow fail-closed.
	badBackendPath := filepath.Join(dir, "bad-backend.json")
	badBackendJSON := `{
		"worker_id": "ws-2",
		"deploy_env": "dev",
		"backend": "k8s-sandbox",
		"control_plane": {"url": "http://ao.localhost:8793"},
		"state_dir": "` + dir + `",
		"reserve": {"mem_gib": 1},
		"floor": {"disk_gib": 1},
		"local_cow": {
			"allowed_roots": ["` + dir + `"]
		}
	}`
	if err := os.WriteFile(badBackendPath, []byte(badBackendJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(badBackendPath); err == nil {
		t.Fatal("expected k8s-sandbox with local_cow.allowed_roots to fail closed")
	}

	// Root '/' or relative paths in allowed_roots must fail closed.
	for name, root := range map[string]string{
		"root":     "/",
		"relative": "relative/path",
		"traverse": "/tmp/../etc",
	} {
		p := filepath.Join(dir, "bad-"+name+".json")
		raw := `{
			"worker_id": "ws-3",
			"deploy_env": "dev",
			"backend": "smolvm",
			"control_plane": {"url": "http://ao.localhost:8793"},
			"state_dir": "` + dir + `",
			"reserve": {"mem_gib": 1},
			"floor": {"disk_gib": 1},
			"local_cow": {"allowed_roots": ["` + root + `"]}
		}`
		if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(p); err == nil {
			t.Fatalf("expected allowed_roots=%q (%s) to fail closed", root, name)
		}
	}
}
