// The kit's egress (spec store credential-egress, design D19), checked
// against Sortie itself: the harness's hosts the kit declares once, in
// WORKFLOW.md's environment.remote.egress, are what Sortie puts in every
// job's offer (run.egress.harness), loaded with Sortie's own loader and
// validation; the credential hosts beside them are the anthropic
// binding's alone, which nono serves; and GitHub's hosts, which the egress
// gate serves through the attempt's own nono, are no harness host.
// deploy/test-review-gate.sh compiles this file into Sortie's
// orchestrator package, beside kit_review_test.go.

package orchestrator

import (
	"slices"
	"testing"
)

func TestStage0_EveryOfferCarriesTheHarnessHosts(t *testing.T) {
	cfg := loadStage0(t, "WORKFLOW.md")
	e := jobEgress(cfg.Environment.Remote)
	var hosts []string
	for _, h := range e.Harness.Hosts {
		if h.Reason == "" {
			t.Errorf("the harness host %s has no reason", h.Host)
		}
		hosts = append(hosts, h.Host)
	}
	for _, want := range []string{"models.opencode.ai", "registry.npmjs.org", "codeload.github.com", "*.githubusercontent.com", "mcp.firecrawl.dev"} {
		if !slices.Contains(hosts, want) {
			t.Errorf("the offer's run.egress.harness lacks %s: %v", want, hosts)
		}
	}
	for _, h := range forgeCredentialHosts {
		if slices.Contains(hosts, h) {
			t.Errorf("the harness's hosts hold %s, which the attempt's nono serves", h)
		}
	}
	if !slices.Equal(e.CredentialHosts, []string{"api.anthropic.com"}) {
		t.Errorf("the offer's credential hosts are %v, want nono's api.anthropic.com alone", e.CredentialHosts)
	}
}
