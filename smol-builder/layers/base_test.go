package layers_test

import (
	"io/fs"
	"path"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/smol-builder/layers"
)

func TestLayersAreMultiArchNonRootAndHarnessAgnostic(t *testing.T) {
	// Ensure no hardcoded harness/vendor config remains in base/.
	if _, err := fs.Stat(layers.FS, "base/opencode.json"); err == nil {
		t.Fatal("base/opencode.json must not exist in harness-agnostic base layer")
	}

	dirs, err := fs.ReadDir(layers.FS, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		raw, err := fs.ReadFile(layers.FS, path.Join(d.Name(), "Dockerfile"))
		if err != nil {
			t.Fatal(err)
		}
		df := string(raw)
		lower := strings.ToLower(df)

		for _, forbidden := range []string{
			"opencode",
			"firecrawl",
			"sor" + "tie_stack_layers",
			"/root/",
			"anthropic",
			"openai",
		} {
			if strings.Contains(lower, forbidden) {
				t.Errorf("layer %s/Dockerfile must not contain %q", d.Name(), forbidden)
			}
		}
		for _, required := range []string{
			"ARG TARGETARCH=amd64",
			"USER 1000:1000",
			"AO_STACK_LAYERS",
		} {
			if !strings.Contains(df, required) {
				t.Errorf("layer %s/Dockerfile must declare %q for multi-arch non-root parity", d.Name(), required)
			}
		}
	}
}
