package workflow

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v4"
)

const schemaCopy = "testdata/egress.schema.json"

type egressPolicy struct {
	Version int `json:"version"`
	Hosts   []struct {
		Host   string `json:"host"`
		Reason string `json:"reason"`
	} `json:"hosts"`
}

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
		t.Errorf("%s does not match egress.schema.json: %v", name, err)
	}
	var p egressPolicy
	if err := json.Unmarshal(asJSON, &p); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	seen := map[string]bool{}
	for _, h := range p.Hosts {
		if seen[h.Host] {
			t.Errorf("%s declares %s twice", name, h.Host)
		}
		seen[h.Host] = true
	}
	return p
}

func covers(pattern, host string) bool {
	if d, ok := strings.CutPrefix(pattern, "*."); ok {
		return strings.HasSuffix(host, "."+d)
	}
	return pattern == host
}

// TestThisRepositoryDeclaresItsOwnHosts checks .sandbox/egress.yaml against the
// egress schema and ensures it never declares credential or forge hosts.
func TestThisRepositoryDeclaresItsOwnHosts(t *testing.T) {
	b, err := os.ReadFile("../../.sandbox/egress.yaml")
	if err != nil {
		t.Fatal(err)
	}
	p := validatePolicy(t, ".sandbox/egress.yaml", b)
	var hosts []string
	for _, h := range p.Hosts {
		hosts = append(hosts, h.Host)
	}
	for _, want := range []string{"proxy.golang.org", "sum.golang.org", "storage.googleapis.com", "pypi.org", "files.pythonhosted.org"} {
		if !slices.Contains(hosts, want) {
			t.Errorf(".sandbox/egress.yaml does not declare %s", want)
		}
	}
	profile := readProfile(t)
	kept := append(slices.Clone(profile.Network.AllowDomain), forgeHosts...)
	for _, h := range hosts {
		for _, c := range kept {
			if covers(h, c) || covers(c, h) {
				t.Errorf(".sandbox/egress.yaml declares %s, which is, or covers, %s, which the egress flow serves", h, c)
			}
		}
	}
}
