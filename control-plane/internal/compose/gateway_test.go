package compose

import (
	"os"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
)

// The gateway configuration the compose project mounts is one the egress
// gate accepts, and it declares no real credential: a nono backend's header
// is the placeholder nono replaces.
func TestGatewayConfigComposeMountsIsValid(t *testing.T) {
	const file = "../../egress/llm-gateway.json"
	cfg, err := egress.LoadLLMGatewayConfig(file)
	if err != nil {
		t.Fatalf("LoadLLMGatewayConfig(%s): %v", file, err)
	}
	if cfg == nil || len(cfg.Aliases()) == 0 {
		t.Fatalf("%s declares no aliases", file)
	}
	b, err := os.ReadFile(file) // #nosec G304 -- the repository's file
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	for _, name := range []string{"sk-", "Bearer ", "xoxb-", "api_key"} {
		if strings.Contains(text, name) {
			t.Errorf("%s names %q: a gateway config carries only placeholders", file, name)
		}
	}
	if _, err := egress.LoadPricing("../../egress/pricing.json"); err != nil {
		t.Fatalf("LoadPricing: %v", err)
	}
	services, err := Services(composeFile)
	if err != nil {
		t.Fatal(err)
	}
	compose, err := os.ReadFile(composeFile) // #nosec G304 -- the repository's file
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"-llm-gateway-config=/etc/cp-egress/llm-gateway.json",
		"./egress/llm-gateway.json:/etc/cp-egress/llm-gateway.json:ro,z",
		"./egress/pricing.json:/etc/cp-egress/pricing.json:ro,z",
	} {
		if !strings.Contains(string(compose), want) {
			t.Errorf("the compose project does not have %q", want)
		}
	}
	if services["egress-gate"] == nil {
		t.Error("no egress-gate service")
	}
}

// networksOf returns the networks a service joins, from the compose file's
// one-line `networks: [...]` list.
func networksOf(t *testing.T, name string) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(composeFile) // #nosec G304 -- the repository's file
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	inService := false
	for line := range strings.SplitSeq(string(b), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, name+":") && !strings.HasPrefix(line, "    ") && !strings.HasPrefix(line, "      ") {
			inService = true
			continue
		}
		if inService {
			if list, ok := strings.CutPrefix(trimmed, "networks:"); ok {
				list = strings.Trim(strings.TrimSpace(list), "[]")
				for n := range strings.SplitSeq(list, ",") {
					out[strings.TrimSpace(n)] = true
				}
				return out
			}
			if line != "" && !strings.HasPrefix(line, " ") {
				break
			}
		}
	}
	return out
}

// Spec store control-plane-llm-gateway: public LLM egress belongs to nono.
// Of the services on the project's `outside` network, which is the only one
// with a route out, nono is the only one that runs a model API client: the
// egress gate reaches public model APIs only through nono, its
// OpenAI-compatible gateway dialing a nono backend through it.
func TestOnlyNonoHasPublicLLMEgress(t *testing.T) {
	if !networksOf(t, "nono")["outside"] {
		t.Fatal("nono is not on the outside network: it is where public model API egress belongs")
	}
	gate := networksOf(t, "egress-gate")
	if gate["outside"] {
		t.Error("the egress gate is on the outside network: its gateway must reach a public backend only through nono")
	}
	if !gate["internal"] {
		t.Error("the egress gate is not on the internal network")
	}
}
