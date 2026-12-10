package workflow

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v4"
)

// The egress policies the kit and this repository declare (spec store
// credential-egress, design D19), checked against a copy of Sortie's
// docs/egress.schema.json, the format of environment.remote.egress and of a
// repository's .sortie/egress.yaml.

// schemaCopy is the copy of Sortie's schema; TestTheSchemaIsSorties keeps
// it Sortie's.
const schemaCopy = "testdata/egress.schema.json"

// egressPolicy is an egress policy as Sortie reads it.
type egressPolicy struct {
	Version int `json:"version"`
	Hosts   []struct {
		Host   string `json:"host"`
		Reason string `json:"reason"`
	} `json:"hosts"`
}

// validatePolicy checks doc, a policy as YAML, against the schema, and for
// what Sortie refuses beyond it: a host twice. It returns the policy.
func validatePolicy(t *testing.T, name string, doc []byte) egressPolicy {
	t.Helper()
	var v any
	if err := yaml.Unmarshal(doc, &v); err != nil {
		t.Fatalf("%s is not YAML: %v", name, err)
	}
	asJSON, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(schemaCopy)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	schemaDoc, err := jsonschema.UnmarshalJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("egress.schema.json", schemaDoc); err != nil {
		t.Fatal(err)
	}
	schema, err := c.Compile("egress.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(inst); err != nil {
		t.Errorf("%s is not a policy of Sortie's docs/egress.schema.json: %v", name, err)
	}
	var p egressPolicy
	if err := json.Unmarshal(asJSON, &p); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	seen := map[string]bool{}
	for _, h := range p.Hosts {
		if seen[h.Host] {
			t.Errorf("%s declares %s twice, which Sortie refuses", name, h.Host)
		}
		seen[h.Host] = true
	}
	return p
}

// harnessEgress is environment.remote.egress of WORKFLOW.md, as YAML.
func harnessEgress(t *testing.T) []byte {
	t.Helper()
	var block []string
	in, remote := false, false
	for _, line := range workflowFrontMatter(t) {
		switch {
		case line == "  remote:":
			remote = true
			continue
		case remote && !strings.HasPrefix(line, "    "):
			remote = false
		}
		if !remote {
			continue
		}
		if strings.HasPrefix(line, "    ") && !strings.HasPrefix(line, "     ") {
			in = line == "    egress:"
			continue
		}
		if in {
			block = append(block, strings.TrimPrefix(line, "      "))
		}
	}
	if len(block) == 0 {
		t.Fatal("WORKFLOW.md has no environment.remote.egress")
	}
	return []byte(strings.Join(block, "\n") + "\n")
}

// harnessHosts is the harness's hosts, each with its reason.
func harnessHosts(t *testing.T) map[string]string {
	t.Helper()
	hosts := map[string]string{}
	for _, h := range validatePolicy(t, "environment.remote.egress", harnessEgress(t)).Hosts {
		hosts[h.Host] = h.Reason
	}
	return hosts
}

// covers says whether pattern, an exact host or *.domain, covers host.
func covers(pattern, host string) bool {
	if d, ok := strings.CutPrefix(pattern, "*."); ok {
		return strings.HasSuffix(host, "."+d)
	}
	return pattern == host
}

// The harness hosts are declared once, in environment.remote.egress, each
// with its reason, in Sortie's format: opencode's models, npm and GitHub's
// downloads, and Firecrawl's search for opencode's websearch (design D19).
// None is a credential host or GitHub's, or covers one: the worker would
// withhold it, and a job would reach it with no credential and no token.
func TestTheHarnessHostsAreDeclaredOnce(t *testing.T) {
	hosts := harnessHosts(t)
	for _, want := range []string{"models.opencode.ai", "registry.npmjs.org", "codeload.github.com", "*.githubusercontent.com", "mcp.firecrawl.dev"} {
		if _, ok := hosts[want]; !ok {
			t.Errorf("environment.remote.egress does not declare %s", want)
		}
	}
	kept := append(credentialHosts(workflowCredentials(t)), forgeHosts...)
	for h := range hosts {
		for _, c := range kept {
			if covers(h, c) || covers(c, h) {
				t.Errorf("the harness host %s is, or covers, %s, which the egress flow serves", h, c)
			}
		}
	}
	b, err := os.ReadFile("../WORKFLOW.md")
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(b), "\n    egress:\n"); n != 1 {
		t.Errorf("WORKFLOW.md declares environment.remote.egress %d times", n)
	}
}

// agentic-orchestration declares the hosts its own builds and tests reach
// in its .sortie/egress.yaml, each with its reason, as every repository
// does: Go's module proxy and checksum database, PyPI for the workbench.
// None is a harness host (declared once, in the workflow), a credential
// host or GitHub's.
func TestThisRepositoryDeclaresItsOwnHosts(t *testing.T) {
	b, err := os.ReadFile("../../.sortie/egress.yaml")
	if err != nil {
		t.Fatal(err)
	}
	p := validatePolicy(t, ".sortie/egress.yaml", b)
	var hosts []string
	for _, h := range p.Hosts {
		hosts = append(hosts, h.Host)
	}
	for _, want := range []string{"proxy.golang.org", "sum.golang.org", "storage.googleapis.com", "pypi.org", "files.pythonhosted.org"} {
		if !slices.Contains(hosts, want) {
			t.Errorf(".sortie/egress.yaml does not declare %s", want)
		}
	}
	harness := harnessHosts(t)
	kept := append(credentialHosts(workflowCredentials(t)), forgeHosts...)
	for _, h := range hosts {
		if _, ok := harness[h]; ok {
			t.Errorf(".sortie/egress.yaml declares %s, a harness host every job has already", h)
		}
		for _, c := range kept {
			if covers(h, c) || covers(c, h) {
				t.Errorf(".sortie/egress.yaml declares %s, which is, or covers, %s, which the egress flow serves", h, c)
			}
		}
	}
}

// The schema the tests read is Sortie's: the sortie/ submodule's
// docs/egress.schema.json, when it is checked out (as in CI, where
// ORTUS_NOVA_TEST_NO_SKIP=1 makes a missing checkout a failure).
func TestTheSchemaIsSorties(t *testing.T) {
	src := os.Getenv("SORTIE_SRC")
	if src == "" {
		src = "../../sortie"
	}
	want, err := os.ReadFile(filepath.Join(src, "docs", "egress.schema.json"))
	if err != nil {
		if os.Getenv("ORTUS_NOVA_TEST_NO_SKIP") == "1" {
			t.Fatalf("no Sortie checkout at %s: %v", src, err)
		}
		t.Skipf("no Sortie checkout at %s: run git submodule update --init", src)
	}
	got, err := os.ReadFile(schemaCopy)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s is not Sortie's docs/egress.schema.json: copy it again from %s", schemaCopy, src)
	}
}
