package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const environments = "../environments"

const valid = `version: 2
hosts:
  alpha: {runs: [control, egress, acp, worker]}
  beta:  {runs: [worker]}
control:
  role: control
  front_port: 9443
  multi_tenant: true
ports:
  control: 9793
  egress: 9691
  acp: 9692
  nono: 9690
  previews_from: 9800
database:
  kind: postgres
  url: postgres://ao_app@127.0.0.1:5432/ao_test?sslmode=disable
orchestrator:
  kind: hatchet
  api_url: http://127.0.0.1:9088
  grpc_url: 127.0.0.1:9070
idp:
  issuer: http://dex.localhost:5556/dex
  client_id: ao-workbench
  device_client_id: ao-cli
local_names:
  control: ao.test-a.example
`

func throwaway(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	schema, err := os.ReadFile(filepath.Join(environments, SchemaFile))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, SchemaFile), schema, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func values(t *testing.T, args ...string) map[string]string {
	t.Helper()
	var out bytes.Buffer
	if err := run(append([]string{"values"}, args...), &out); err != nil {
		t.Fatal(err)
	}
	script := out.String() + "\nset | grep '^AO_ENV'"
	got, err := exec.Command("bash", "-c", script).Output()
	if err != nil {
		t.Fatalf("bash refused the assignments: %v\n%s", err, out.String())
	}
	vars := map[string]string{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(got)), "\n") {
		k, v, _ := strings.Cut(line, "=")
		vars[k] = strings.Trim(v, "'")
	}
	return vars
}

func TestDev(t *testing.T) {
	v := values(t, "-host", "control", filepath.Join(environments, "dev.yml"))
	want := map[string]string{
		"AO_ENV":                    "dev",
		"AO_ENV_HOSTS":              "control worker",
		"AO_ENV_CONTROL_HOST":       "control",
		"AO_ENV_WORKER_HOSTS":       "control worker",
		"AO_ENV_HOST_RUNS":          "all worker",
		"AO_ENV_CONTROL_ROLE":       "all",
		"AO_ENV_CONTROL_PORT":       "8793",
		"AO_ENV_EGRESS_PORT":        "7691",
		"AO_ENV_ACP_PORT":           "7692",
		"AO_ENV_NONO_PORT":          "7690",
		"AO_ENV_FRONT_PORT":         "8443",
		"AO_ENV_CONTROL_URL":        "https://control:8443",
		"AO_ENV_MULTI_TENANT":       "true",
		"AO_ENV_DATABASE_KIND":      "postgres",
		"AO_ENV_ORCHESTRATOR_KIND":  "hatchet",
		"AO_ENV_OIDC_CLIENT_ID":     "ao-workbench",
		"AO_ENV_CONTROL_LOCAL_NAME": "ao.localhost",
	}
	for k, w := range want {
		if v[k] != w {
			t.Errorf("%s = %q, want %q", k, v[k], w)
		}
	}
	if v := values(t, "-host", "worker", filepath.Join(environments, "dev.yml")); v["AO_ENV_HOST_RUNS"] != "worker" {
		t.Errorf("worker runs %q, want worker", v["AO_ENV_HOST_RUNS"])
	}
}

func TestKitEnvironments(t *testing.T) {
	if _, err := CheckDir(environments); err != nil {
		t.Fatal(err)
	}
}

func TestValuesAndSQLiteMode(t *testing.T) {
	dir := throwaway(t, map[string]string{"test-a.yml": valid})
	v := values(t, filepath.Join(dir, "test-a.yml"))
	if v["AO_ENV"] != "test-a" || v["AO_ENV_CONTROL_LOCAL_NAME"] != "ao.test-a.example" ||
		v["AO_ENV_PREVIEW_FIRST_PORT"] != "9800" || v["AO_ENV_HATCHET_API_URL"] != "http://127.0.0.1:9088" {
		t.Errorf("values: %v", v)
	}
	if _, ok := v["AO_ENV_HOST_RUNS"]; ok {
		t.Error("no -host, yet the host's runs were printed")
	}

	sqliteEnv := strings.Replace(valid,
		"database:\n  kind: postgres\n  url: postgres://ao_app@127.0.0.1:5432/ao_test?sslmode=disable",
		"database:\n  kind: sqlite\n  sqlite_path: /var/lib/ao-control/ao.db", 1)
	sqliteEnv = strings.Replace(sqliteEnv, "local_names:\n  control: ao.test-a.example\n", "", 1)
	dir = throwaway(t, map[string]string{"selfhosted.yml": sqliteEnv})
	sv := values(t, filepath.Join(dir, "selfhosted.yml"))
	if sv["AO_ENV_DATABASE_KIND"] != "sqlite" || sv["AO_ENV_SQLITE_PATH"] != "/var/lib/ao-control/ao.db" || sv["AO_ENV_CONTROL_LOCAL_NAME"] != "" {
		t.Errorf("sqlite values: %v", sv)
	}
}

func TestDestinations(t *testing.T) {
	body := strings.Replace(valid, "beta:  {runs: [worker]}", "beta:  {runs: [worker], ssh: user@example.test}", 1)
	dir := throwaway(t, map[string]string{"test-a.yml": body})
	if v := values(t, filepath.Join(dir, "test-a.yml")); v["AO_ENV_HOST_SSH"] != "alpha=alpha beta=user@example.test" {
		t.Errorf("destinations: %q", v["AO_ENV_HOST_SSH"])
	}
	bad := strings.Replace(valid, "beta:  {runs: [worker]}", "beta:  {runs: [worker], ssh: 'beta; rm -rf /'}", 1)
	dir = throwaway(t, map[string]string{"test-a.yml": bad})
	if _, err := Load(filepath.Join(dir, "test-a.yml")); err == nil || !strings.Contains(err.Error(), "/hosts/beta/ssh") {
		t.Errorf("a destination that is not one: %v", err)
	}
}

func TestUndeclaredHost(t *testing.T) {
	dir := throwaway(t, map[string]string{"test-a.yml": valid})
	err := run([]string{"values", "-host", "mini", filepath.Join(dir, "test-a.yml")}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("an undeclared host was accepted")
	}
	for _, want := range []string{"mini", "test-a", "alpha beta"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not name %q", err, want)
		}
	}
}

func TestRefusals(t *testing.T) {
	cases := []struct {
		name, from, to string
		want           []string
	}{
		{"two control hosts", "beta:  {runs: [worker]}", "beta:  {runs: [control]}", []string{"/hosts", "alpha", "beta"}},
		{"no control host", "alpha: {runs: [control, egress, acp, worker]}", "alpha: {runs: [worker]}", []string{"/hosts", "control"}},
		{"mixed all and control", "beta:  {runs: [worker]}", "beta:  {runs: [all]}", []string{"/hosts", "mix"}},
		{"unknown runs value", "beta:  {runs: [worker]}", "beta:  {runs: [sortie]}", []string{"/hosts/beta/runs/0"}},
		{"empty runs", "beta:  {runs: [worker]}", "beta:  {runs: []}", []string{"/hosts/beta/runs"}},
		{"non DNS label host", "beta:  {runs: [worker]}", "Beta_1:  {runs: [worker]}", []string{"/hosts/Beta_1: "}},
		{"missing nono port", "  nono: 9690\n", "", []string{"/ports/nono"}},
		{"port out of range", "control: 9793", "control: 80", []string{"/ports/control"}},
		{"port used twice", "acp: 9692", "acp: 9691", []string{"/ports/acp", "9691", "/ports/egress"}},
		{"retired sortie port rejected", "  nono: 9690\n", "  nono: 9690\n  sortie: 7680\n", []string{"/ports/sortie"}},
		{"retired tracker rejected", "version: 2\n", "version: 2\ntracker: {}\n", []string{"/tracker"}},
		{"retired plan rejected", "version: 2\n", "version: 2\nplan: {}\n", []string{"/plan"}},
		{"old version 1 rejected", "version: 2\n", "version: 1\n", []string{"/version"}},
		{"postgres missing url", "  url: postgres://ao_app@127.0.0.1:5432/ao_test?sslmode=disable\n", "", []string{"/database/url"}},
		{"sqlite missing path", "  kind: postgres\n  url: postgres://ao_app@127.0.0.1:5432/ao_test?sslmode=disable", "  kind: sqlite", []string{"/database/sqlite_path"}},
		{"non-hatchet orchestrator", "  kind: hatchet", "  kind: sortie", []string{"/orchestrator/kind"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := strings.Replace(valid, c.from, c.to, 1)
			if body == valid {
				t.Fatalf("the case changed nothing: %q", c.from)
			}
			dir := throwaway(t, map[string]string{"test-a.yml": body})
			_, err := Load(filepath.Join(dir, "test-a.yml"))
			if err == nil {
				t.Fatal("accepted")
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("the refusal does not name %q:\n%s", w, err)
				}
			}
		})
	}
}

func TestEnvironmentName(t *testing.T) {
	dir := throwaway(t, map[string]string{"Test_A.yml": valid, "test-a.yaml": valid})
	for _, f := range []string{"Test_A.yml", "test-a.yaml"} {
		if _, err := Load(filepath.Join(dir, f)); err == nil || !strings.Contains(err.Error(), f) {
			t.Errorf("%s: want a refusal naming the file, got %v", f, err)
		}
	}
}

func TestSharedPort(t *testing.T) {
	b := strings.NewReplacer("9", "6", "test-a", "test-b").Replace(valid)
	b = strings.Replace(b, "control: 6763", "control: 9793", 1)
	dir := throwaway(t, map[string]string{"test-a.yml": valid, "test-b.yml": b})
	_, err := CheckDir(dir)
	if err == nil {
		t.Fatal("two files that share a port were accepted")
	}
	for _, w := range []string{"9793", "test-a.yml", "test-b.yml"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("the refusal does not name %q:\n%s", w, err)
		}
	}
}

func TestSharedLocalName(t *testing.T) {
	b := strings.NewReplacer("9", "6").Replace(valid)
	dir := throwaway(t, map[string]string{"test-a.yml": valid, "test-b.yml": b})
	_, err := CheckDir(dir)
	if err == nil {
		t.Fatal("two files that share a local name were accepted")
	}
	for _, w := range []string{"ao.test-a.example", "test-a.yml", "test-b.yml"} {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("the refusal does not name %q:\n%s", w, err)
		}
	}
}

func TestCoexisting(t *testing.T) {
	b := strings.NewReplacer("9", "6", "test-a", "test-b").Replace(valid)
	dir := throwaway(t, map[string]string{"test-a.yml": valid, "test-b.yml": b})
	envs, err := CheckDir(dir)
	if err != nil || len(envs) != 2 {
		t.Fatalf("two files that share nothing: %v (%d loaded)", err, len(envs))
	}
}

func TestShellQuote(t *testing.T) {
	for _, s := range []string{"", "a b", "it's", "$(touch /nonexistent)", "`x`", "a\nb"} {
		out, err := exec.Command("bash", "-c", "v="+shellQuote(s)+"; printf %s \"$v\"").Output()
		if err != nil || string(out) != s {
			t.Errorf("%q came back as %q (%v)", s, out, err)
		}
	}
}
