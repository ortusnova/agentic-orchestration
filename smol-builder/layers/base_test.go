package layers_test

import (
	"encoding/json"
	"io/fs"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/smol-builder/layers"
)

func TestBaseLayerIsProviderBlind(t *testing.T) {
	rawCfg, err := fs.ReadFile(layers.FS, "base/opencode.json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg map[string]any
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		t.Fatal(err)
	}
	if _, ok := cfg["model"]; ok {
		t.Errorf("base/opencode.json must not hardcode a model: %s", rawCfg)
	}
	if _, ok := cfg["providers"]; ok {
		t.Errorf("base/opencode.json must not hardcode providers: %s", rawCfg)
	}
	plugins, ok := cfg["plugins"].([]any)
	if !ok || len(plugins) != 0 {
		t.Errorf("base/opencode.json plugins = %v, want empty []", cfg["plugins"])
	}
	for _, needle := range []string{"anthropic", "openai", "deepinfra", "claude"} {
		if strings.Contains(strings.ToLower(string(rawCfg)), needle) {
			t.Errorf("base/opencode.json contains provider reference %q", needle)
		}
	}

	rawDF, err := fs.ReadFile(layers.FS, "base/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	df := string(rawDF)
	for _, want := range []string{"OPENCODE_DISABLE_MODELS_FETCH=1", "OPENCODE_DISABLE_AUTOUPDATE=1"} {
		if !strings.Contains(df, want) {
			t.Errorf("base/Dockerfile lacks %s", want)
		}
	}
}
