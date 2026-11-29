package workflow

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// credential-egress#The kit keeps no repository's hosts: the kit declares
// only the harness's hosts and the credential hosts, reads no repository's
// checkout for an egress list, and holds no host only one repository's
// jobs need.

// homelabHosts is the fixture: the hosts control-plane/nono/egress-profile.json
// allowed before credential-egress that only homelab's jobs need (its
// images, charts and Debian's installer), none a harness host, a
// credential host, GitHub's, or one of this repository's
// (.sortie/egress.yaml). They are homelab's to declare, in its own
// .sortie/egress.yaml.
var homelabHosts = []string{
	"*.pkg.dev", "*.quay.io", "quay.io", "auth.docker.io", "registry-1.docker.io",
	"production.cloudflare.docker.com", "production.cloudfront.docker.com", "ghcr.io",
	"registry.k8s.io", "storage.googleapis.com", "charts.jetstack.io", "charts.longhorn.io",
	"cloudnative-pg.github.io", "kubernetes.github.io", "security.debian.org", "cdimage.debian.org",
}

// kitFiles is every file of the deploy kit (deploy/) and of
// control-plane/nono/, without the tests, which name hosts only to refuse
// them, and without the smolvm packs' and live-proofs' build caches.
func kitFiles(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, root := range []string{"..", "../../control-plane/nono"} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "node_modules" || d.Name() == "testdata" || d.Name() == "sortie-test" || d.Name() == "usage-test" {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(path, "_test.go") || strings.HasPrefix(d.Name(), "test-") {
				return nil
			}
			b, err := os.ReadFile(path) // #nosec G304 -- the kit's own files
			if err != nil {
				return err
			}
			files[path] = string(b)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return files
}

// mentionsHost says whether text names host as a host, not as the start
// of an image reference or a path (ghcr.io/nolabs-ai/nono is nono's image,
// not a host a job reaches).
func mentionsHost(text, host string) bool {
	re := regexp.MustCompile(`(^|[^A-Za-z0-9.*-])` + regexp.QuoteMeta(host) + `([^A-Za-z0-9./-]|$)`)
	return re.MatchString(text)
}

func isScript(path string) bool {
	for _, ext := range []string{".sh", ".py", ".go", ".service", ".timer"} {
		if strings.HasSuffix(path, ext) {
			return true
		}
	}
	return false
}

// No file of the kit, nono's profile among them, holds a host that only
// homelab's jobs need; nono allows only credential hosts, and the
// live-proof profile adds only hosts no job reaches otherwise.
func TestTheKitKeepsNoRepositorysHosts(t *testing.T) {
	files := kitFiles(t)
	if _, ok := files["../../control-plane/nono/egress-profile.json"]; !ok {
		t.Fatal("the kit's files do not include nono's profile")
	}
	for path, text := range files {
		for _, h := range homelabHosts {
			if mentionsHost(text, h) {
				t.Errorf("%s holds %s, a host only homelab's jobs need: it belongs in homelab's .sortie/egress.yaml", path, h)
			}
		}
	}
	creds := credentialHosts(workflowCredentials(t))
	for _, h := range readProfile(t).Network.AllowDomain {
		if !slices.Contains(creds, h) {
			t.Errorf("nono allows %s, which is no credential host", h)
		}
	}
	var live struct {
		AllowDomain []string `json:"allow_domain"`
	}
	b, err := os.ReadFile("../egress-live-proof.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &live); err != nil {
		t.Fatal(err)
	}
	harness := harnessHosts(t)
	for _, h := range live.AllowDomain {
		if _, ok := harness[h]; ok || slices.Contains(creds, h) {
			t.Errorf("egress-live-proof.json allows %s, which every job reaches already", h)
		}
		for _, hl := range homelabHosts {
			if h == hl {
				t.Errorf("egress-live-proof.json allows %s, one of homelab's hosts", h)
			}
		}
	}
}

// No kit script reads a repository's checkout, or ORTUS_NOVA_HOMELAB_SRC,
// for an egress list: none reads an egress file (Sortie alone reads a
// repository's .sortie/egress.yaml, from its base branch); the scripts and
// units that run nono and the egress gate, and render their profiles,
// never name homelab; and homelab's inputs (homelab-inputs.sh,
// dev-host-apply.sh), which read its checkout, touch no egress.
func TestNoKitScriptReadsARepositoryForEgress(t *testing.T) {
	egressFile := regexp.MustCompile(`egress-hosts\.ya?ml|\.sortie/egress\.ya?ml|HOMELAB_SRC[^\n]*(egress|allow_domain|nono)|(egress|allow_domain|nono)[^\n]*HOMELAB_SRC`)
	for path, text := range kitFiles(t) {
		if !isScript(path) {
			continue
		}
		for line := range strings.SplitSeq(text, "\n") {
			code := strings.TrimSpace(line)
			if strings.HasPrefix(code, "#") || strings.HasPrefix(code, "//") {
				continue
			}
			if m := egressFile.FindString(code); m != "" {
				t.Errorf("%s reads a repository's egress (%q): Sortie gives each job its repository's policy", path, m)
			}
		}
	}
	egress := []string{"run-nono.sh", "nono-rollout.sh", "egress-credentials.sh", "run-egress-gate.sh", "front-config.sh",
		"egress-live-proof.json", "live-proofs/main.go", "live-proofs/profile.go",
		"units/ortus-nova-nono.service", "units/ortus-nova-nono-live-proof.service", "units/ortus-nova-egress-gate.service"}
	for _, name := range egress {
		b, err := os.ReadFile(filepath.Join("..", name))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(strings.ToLower(string(b)), "homelab") {
			t.Errorf("%s, which runs the egress or renders its profile, names homelab", name)
		}
	}
	for _, name := range []string{"homelab-inputs.sh", "dev-host-apply.sh"} {
		b, err := os.ReadFile(filepath.Join("..", name))
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range []string{"allow_domain", "egress-profile", "nono", "allow-host", "egress.yaml", "egress-hosts"} {
			if strings.Contains(string(b), w) {
				t.Errorf("%s, which reads homelab's checkout, touches the egress (%s)", name, w)
			}
		}
	}
	// deploy.sh renders the workflow and nono's profile from the kit alone:
	// homelab's inputs are read only on a worker host, behind its
	// ORTUS_NOVA_HOMELAB_SRC check, and nono's inputs name no homelab
	// file. deploy/test-nono-rollout.sh runs the control host's step with
	// ORTUS_NOVA_HOMELAB_SRC unset.
	b, err := os.ReadFile("../deploy.sh")
	if err != nil {
		t.Fatal(err)
	}
	deploy := string(b)
	guard := regexp.MustCompile(`if \[\[ -n \$\{ORTUS_NOVA_HOMELAB_SRC:-\} && -d \$ORTUS_NOVA_HOMELAB_SRC \]\]; then\n(\s+[^\n]*\n)*?\s+\. "\$KIT/homelab-inputs\.sh"`)
	if n, all := len(guard.FindAllString(deploy, -1)), strings.Count(deploy, `. "$KIT/homelab-inputs.sh"`); n != all || all == 0 {
		t.Errorf("deploy.sh reads homelab's inputs %d times, %d of them behind the ORTUS_NOVA_HOMELAB_SRC check", all, n)
	}
	nono := regexp.MustCompile(`(?s)nono_inputs=\(([^)]*)\)`).FindStringSubmatch(deploy)
	if nono == nil {
		t.Fatal("deploy.sh lists no inputs of nono")
	}
	if strings.Contains(strings.ToLower(nono[1]), "homelab") {
		t.Errorf("nono's inputs name homelab: %s", nono[1])
	}
	wf, err := os.ReadFile("../WORKFLOW.md")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wf), "HOMELAB_SRC") {
		t.Error("WORKFLOW.md needs ORTUS_NOVA_HOMELAB_SRC to render")
	}
}
