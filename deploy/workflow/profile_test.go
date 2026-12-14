package workflow

import (
	"encoding/json"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// GitHub's hosts, git over HTTPS and the API: each attempt's GitHub requests go
// through per-attempt scoped nono proxies, never the shared nono profile.
var forgeHosts = []string{"github.com", "api.github.com"}

type egressProfile struct {
	Network struct {
		AllowDomain       []string `json:"allow_domain"`
		Credentials       []string `json:"credentials"`
		CustomCredentials map[string]struct {
			Upstream      string `json:"upstream"`
			CredentialKey string `json:"credential_key"`
		} `json:"custom_credentials"`
	} `json:"network"`
}

func readProfile(t *testing.T) egressProfile {
	t.Helper()
	b, err := os.ReadFile("../../control-plane/nono/egress-profile.json")
	if err != nil {
		t.Fatal(err)
	}
	var p egressProfile
	if err := json.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestEgressProfileServesOnlyCredentialHosts verifies control-plane/nono/egress-profile.json
// allows only valid credential upstreams backed by env://CP_EGRESS_* secrets.
func TestEgressProfileServesOnlyCredentialHosts(t *testing.T) {
	p := readProfile(t)
	host := regexp.MustCompile(`^(\*\.)?[a-z0-9-]+(\.[a-z0-9-]+)+$`)
	for _, h := range p.Network.AllowDomain {
		if !host.MatchString(h) {
			t.Errorf("nono allows %q, which is neither a host nor a *.domain pattern", h)
		}
	}
	for _, h := range forgeHosts {
		if slices.Contains(p.Network.AllowDomain, h) {
			t.Errorf("nono allows %s: GitHub goes through the attempt's nono, never the shared one", h)
		}
	}
	for name, c := range p.Network.CustomCredentials {
		if !strings.HasPrefix(c.CredentialKey, "env://CP_EGRESS_") {
			t.Errorf("%s reads its credential from %q, want env://CP_EGRESS_*", name, c.CredentialKey)
		}
		u, err := url.Parse(c.Upstream)
		if err != nil || u.Scheme != "https" {
			t.Errorf("%s upstream %q must be an https URL", name, c.Upstream)
			continue
		}
		if !slices.Contains(p.Network.AllowDomain, u.Hostname()) {
			t.Errorf("%s's host %s is not allowed", name, u.Hostname())
		}
	}
	for _, name := range p.Network.Credentials {
		if _, ok := p.Network.CustomCredentials[name]; !ok {
			t.Errorf("nono lists %s among its credentials but has no route for it", name)
		}
	}
}

// TestNoJobGetsTheOperatorsGitHubToken ensures the shared nono egress profile
// holds no GitHub credential.
func TestNoJobGetsTheOperatorsGitHubToken(t *testing.T) {
	p := readProfile(t)
	for name, c := range p.Network.CustomCredentials {
		u, err := url.Parse(c.Upstream)
		if err == nil && slices.Contains(forgeHosts, u.Hostname()) {
			t.Errorf("nono holds %s for %s: a GitHub credential is back on the job path", name, u.Hostname())
		}
		if strings.Contains(c.CredentialKey, "GITHUB") {
			t.Errorf("nono's %s reads %s, a GitHub credential", name, c.CredentialKey)
		}
	}
	for _, name := range p.Network.Credentials {
		if strings.HasPrefix(name, "github") {
			t.Errorf("nono serves the credential %s", name)
		}
	}
}
