package compose

import (
	"encoding/json"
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
	for _, name := range []string{"sk-", "xoxb-", "api_key", "sk-ant-"} {
		if strings.Contains(text, name) {
			t.Errorf("%s names %q: a gateway config carries only placeholders", file, name)
		}
	}
	// No Authorization header may carry anything but the non-secret
	// placeholder: a real external key stays in nono.
	for line := range strings.SplitSeq(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, `"Authorization"`) && !strings.Contains(trimmed, "cp-egress-placeholder") {
			t.Errorf("%s declares an Authorization header that is not the placeholder: %s", file, trimmed)
		}
	}
	// The vendor-neutral default backend is every alias's last ordered
	// target, so a worker can reach the system model without naming it.
	system, ok := cfg.Lookup("system")
	if !ok {
		t.Fatalf("%s declares no %q default backend", file, "system")
	}
	for _, alias := range cfg.Aliases() {
		targets := alias.Targets
		if len(targets) == 0 || targets[len(targets)-1].Backend != "system" {
			t.Errorf("alias %q does not end with the default backend: %+v", alias.Name, targets)
		}
	}
	// No alias is declared in the file under the reserved name: "system" is
	// the default backend's, added to the catalog. A declared alias would be
	// `"system": [ {...} ]`, unlike the `"system": {"model": ...}` object.
	var raw struct {
		Aliases map[string]json.RawMessage `json:"aliases"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw.Aliases["system"]; ok {
		t.Errorf("%s declares the reserved alias system itself", file)
	}
	if system.BaseURL == "" {
		t.Error("the default backend has no base URL")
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
		"-llm-pricing-file=/etc/cp-egress/pricing.json",
		"-llm-ca-cert=/run/secrets/cp-egress-ca-cert",
		"./egress/llm-gateway.json:/etc/cp-egress/llm-gateway.json:ro,z",
		"./egress/pricing.json:/etc/cp-egress/pricing.json:ro,z",
	} {
		if !strings.Contains(string(compose), want) {
			t.Errorf("the compose project does not have %q", want)
		}
	}
	if services["egress-gate"] == nil {
		t.Fatal("no egress-gate service")
	}
	if !services["egress-gate"].SecretFiles["cp-egress-ca-cert"] {
		t.Error("egress-gate does not mount cp-egress-ca-cert")
	}
	if services["egress-gate"].SecretFiles["cp-egress-ca-key"] {
		t.Error("egress-gate must not hold cp-egress-ca-key in gateway-only mode")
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
