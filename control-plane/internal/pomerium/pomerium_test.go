package pomerium

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workers"
)

var (
	fpP1     = strings.Repeat("a", 64)
	fpTaichi = strings.Repeat("b", 64)
)

func settings() Settings {
	s := Defaults
	s.PublicURL = "https://cp.example.org:8443"
	return s
}

func list() *workers.List {
	return &workers.List{Workers: []workers.Worker{
		{Name: "p1", Fingerprint: fpP1, NotAfter: time.Now(), Flows: workers.Flows},
		{Name: "taichi", Fingerprint: fpTaichi, NotAfter: time.Now(), Flows: []string{"control", "egress"}},
	}}
}

// allowed returns the fingerprints a route's policy allows.
func allowed(t *testing.T, r Route) []string {
	t.Helper()
	b, _ := json.Marshal(r.Policy)
	var p []struct {
		Allow *struct {
			Or []struct {
				ClientCertificate struct {
					Fingerprint []string `json:"fingerprint"`
				} `json:"client_certificate"`
			} `json:"or"`
		} `json:"allow"`
		Deny any `json:"deny"`
	}
	if err := json.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	if len(p) != 1 {
		t.Fatalf("route %s: want one policy block, got %s", r.Name, b)
	}
	if p[0].Allow == nil {
		if p[0].Deny == nil {
			t.Fatalf("route %s neither allows nor denies: %s", r.Name, b)
		}
		return nil
	}
	if len(p[0].Allow.Or) != 1 {
		t.Fatalf("route %s: want one criterion, got %s", r.Name, b)
	}
	return p[0].Allow.Or[0].ClientCertificate.Fingerprint
}

func routes(t *testing.T, l *workers.List) map[string]Route {
	t.Helper()
	cfg, err := Build(settings(), l)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]Route{}
	for _, r := range cfg.Routes {
		if _, dup := out[r.Name]; dup {
			t.Fatalf("route %s twice", r.Name)
		}
		out[r.Name] = r
	}
	return out
}

func TestEveryConnectionNeedsTheCA(t *testing.T) {
	cfg, err := Build(settings(), list())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DownstreamMTLS["enforcement"] != "reject_connection" || cfg.DownstreamMTLS["ca_file"] != Defaults.CAFile {
		t.Fatalf("downstream_mtls = %v, want the CA and enforcement reject_connection", cfg.DownstreamMTLS)
	}
}

func TestEachFlowIsItsOwnRoute(t *testing.T) {
	rs := routes(t, list())
	if len(rs) != len(workers.Flows) {
		t.Fatalf("got routes %v, want one per flow %v", rs, workers.Flows)
	}
	for _, f := range workers.Flows {
		r, ok := rs[f]
		if !ok {
			t.Fatalf("no route for %s", f)
		}
		want := []string{fpP1}
		if f == "control" || f == "egress" {
			want = []string{fpP1, fpTaichi}
		}
		if got := allowed(t, r); !slices.Equal(got, want) {
			t.Errorf("route %s allows %v, want %v", f, got, want)
		}
	}
}

func TestPathsReachSortiesFlows(t *testing.T) {
	rs := routes(t, list())
	for flow, want := range map[string][2]string{
		"control": {"/api/v1/workers/", ""},
		"stdio":   {"/stdio/", "/api/v1/flows/stdio/"},
		"bundles": {"/bundles/", "/api/v1/flows/bundles/"},
		"usage":   {"/usage/", "/api/v1/flows/usage/"},
	} {
		r := rs[flow]
		if r.From != "https://cp.example.org:8443" || r.To != "http://10.89.71.10:7680" || r.Prefix != want[0] || r.PrefixRewrite != want[1] {
			t.Errorf("route %s = from %s to %s prefix %s rewrite %s; want %s to Sortie, %v", flow, r.From, r.To, r.Prefix, r.PrefixRewrite, r.From, want)
		}
	}
	if up := rs["stdio"].AllowUpgrades; !slices.Equal(up, []string{"sortie-stdio/2", "sortie-stdio/1"}) {
		t.Errorf("stdio upgrades = %v, want sortie-stdio/2 and sortie-stdio/1, which the worker daemon asks for", up)
	}
	mcp := rs["mcp"]
	if mcp.Prefix != "/mcp/jobs/" || mcp.To != "http://10.89.71.10:7680" {
		t.Errorf("mcp route = %+v", mcp)
	}
	eg := rs["egress"]
	if eg.From != "tcp+https://*" || eg.To != "http://egress-gate:7691" || !eg.PreserveHostHeader {
		t.Errorf("egress route = from %s to %s preserve host %v; want every CONNECT to the gate with its host", eg.From, eg.To, eg.PreserveHostHeader)
	}
}

func TestEveryRouteAssertsTheIdentity(t *testing.T) {
	for name, r := range routes(t, list()) {
		if got := r.SetRequestHeaders["X-Sortie-Worker-Identity"]; got != "${pomerium.client_cert_san_dns}" || len(r.SetRequestHeaders) != 1 {
			t.Errorf("route %s sets %v, want the identity header from the certificate's DNS name", name, r.SetRequestHeaders)
		}
		if r.PassIdentityHeaders {
			t.Errorf("route %s passes Pomerium's identity headers", name)
		}
	}
}

func TestRemovedWorkerReachesNoRoute(t *testing.T) {
	l := list()
	l.Remove("taichi")
	for name, r := range routes(t, l) {
		if slices.Contains(allowed(t, r), fpTaichi) {
			t.Errorf("route %s still allows taichi's certificate", name)
		}
	}
	l.Remove("p1")
	for name, r := range routes(t, l) {
		if got := allowed(t, r); got != nil {
			t.Errorf("route %s allows %v with no worker listed", name, got)
		}
	}
}

func TestMCPRewrite(t *testing.T) {
	r := routes(t, list())["mcp"]
	// Envoy's RE2 substitution, checked here with Go's regexp, which
	// writes the groups as ${1}.
	sub := strings.NewReplacer(`\1`, "${1}", `\2`, "${2}").Replace(r.RegexRewriteSubstitution)
	re := mustRegexp(t, r.RegexRewritePattern)
	for in, want := range map[string]string{
		"/mcp/jobs/ONS-7/attempts/1/mcp":  "/api/v1/flows/mcp/jobs/ONS-7/attempts/1",
		"/mcp/jobs/ONS-8/attempts/12":     "/api/v1/flows/mcp/jobs/ONS-8/attempts/12",
		"/mcp/jobs/ONS-8/attempts/2/a/b/": "/api/v1/flows/mcp/jobs/ONS-8/attempts/2",
	} {
		if !re.MatchString(in) {
			t.Errorf("%s does not match the rewrite", in)
			continue
		}
		if got := re.ReplaceAllString(in, sub); got != want {
			t.Errorf("%s rewrites to %s, want %s", in, got, want)
		}
	}
	if re.MatchString("/mcp/jobs/ONS-7/attempts/x") {
		t.Error("a non-numeric attempt matches")
	}
}

func TestRenderRefusesABadPublicURL(t *testing.T) {
	for _, u := range []string{"", "http://cp.example.org", "https://", "https://u:p@cp.example.org", "https://cp.example.org/x"} {
		s := settings()
		s.PublicURL = u
		if _, err := Build(s, list()); err == nil {
			t.Errorf("public URL %q accepted", u)
		}
	}
}

func TestRenderIsYAMLHeadedJSON(t *testing.T) {
	b, err := Render(settings(), list())
	if err != nil {
		t.Fatal(err)
	}
	head, body, ok := strings.Cut(string(b), "\n")
	if !ok || !strings.HasPrefix(head, "# ") {
		t.Fatalf("no comment line: %q", head)
	}
	var cfg Config
	if err := json.Unmarshal([]byte(body), &cfg); err != nil {
		t.Fatal(err)
	}
}

// A revoked worker is refused by Pomerium, before the egress gate, so
// Pomerium's journal is the record of its refusal: its "authorize check"
// line names the host and the job the request names, and its
// "http-request" line, with the same request-id, adds the client
// certificate, whose subject is the worker's name.
func TestRefusalsAreLoggedWithTheWorkerTheJobAndTheHost(t *testing.T) {
	cfg, err := Build(settings(), list())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"request-id", "host", "headers.X-Sortie-Job"} {
		if !slices.Contains(cfg.AuthorizeLogFields, want) {
			t.Errorf("authorize_log_fields = %v, want %s", cfg.AuthorizeLogFields, want)
		}
	}
	for _, want := range []string{"request-id", "authority", "response-code", "response-code-details", "client-certificate", "headers.X-Sortie-Job"} {
		if !slices.Contains(cfg.AccessLogFields, want) {
			t.Errorf("access_log_fields = %v, want %s", cfg.AccessLogFields, want)
		}
	}
	b, err := Render(settings(), list())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"authorize_log_fields": [`, `"access_log_fields": [`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("rendered configuration lacks %s", want)
		}
	}
}

func TestReadOnlyMCPRouteIsOptInAndAuthenticated(t *testing.T) {
	// Default (ReadOnlyMCP == "") leaves existing routes unchanged.
	baseCfg, err := Build(settings(), list())
	if err != nil {
		t.Fatal(err)
	}
	if len(baseCfg.Routes) != len(workers.Flows) {
		t.Fatalf("default route count = %d, want %d", len(baseCfg.Routes), len(workers.Flows))
	}

	// Opt-in ReadOnlyMCP adds the authenticated /mcp/ro/ route scoped to mcp flow workers.
	s := settings()
	s.ReadOnlyMCP = "http://egress-gate:7691"
	cfg, err := Build(s, list())
	if err != nil {
		t.Fatalf("Build with ReadOnlyMCP: %v", err)
	}
	if len(cfg.Routes) != len(workers.Flows)+1 {
		t.Fatalf("opt-in route count = %d, want %d", len(cfg.Routes), len(workers.Flows)+1)
	}
	var ro *Route
	for i := range cfg.Routes {
		if cfg.Routes[i].Name == "mcp-ro" {
			ro = &cfg.Routes[i]
			break
		}
	}
	if ro == nil {
		t.Fatal("missing mcp-ro route when ReadOnlyMCP is set")
	}
	if ro.Prefix != "/mcp/ro/" || ro.To != "http://egress-gate:7691" {
		t.Errorf("mcp-ro route = %+v, want prefix /mcp/ro/ to http://egress-gate:7691", *ro)
	}
	if ro.SetRequestHeaders[Defaults.IdentityHeader] != IdentityValue || ro.PassIdentityHeaders {
		t.Errorf("mcp-ro identity headers = %v pass=%v", ro.SetRequestHeaders, ro.PassIdentityHeaders)
	}
	// Only p1 has the "mcp" flow in list(); taichi does not.
	if got := allowed(t, *ro); !slices.Equal(got, []string{fpP1}) {
		t.Errorf("mcp-ro allows %v, want [%s]", got, fpP1)
	}

	// Invalid ReadOnlyMCP URL is rejected.
	bad := settings()
	bad.ReadOnlyMCP = "http://user:pass@egress-gate:7691"
	if _, err := Build(bad, list()); err == nil {
		t.Error("expected error for ReadOnlyMCP URL with embedded credentials")
	}
}

func TestWorkstreamMCPRouteIsOptInAndAuthenticated(t *testing.T) {
	s := settings()
	s.WorkstreamMCP = "http://egress-gate:7691"
	cfg, err := Build(s, list())
	if err != nil {
		t.Fatalf("Build with WorkstreamMCP: %v", err)
	}
	if len(cfg.Routes) != len(workers.Flows)+1 {
		t.Fatalf("opt-in route count = %d, want %d", len(cfg.Routes), len(workers.Flows)+1)
	}
	var ws *Route
	for i := range cfg.Routes {
		if cfg.Routes[i].Name == "mcp-workstream" {
			ws = &cfg.Routes[i]
			break
		}
	}
	if ws == nil {
		t.Fatal("missing mcp-workstream route when WorkstreamMCP is set")
	}
	if ws.Prefix != "/mcp/workstream/" || ws.To != "http://egress-gate:7691" {
		t.Errorf("mcp-workstream route = %+v, want prefix /mcp/workstream/ to http://egress-gate:7691", *ws)
	}
	if got := allowed(t, *ws); !slices.Equal(got, []string{fpP1}) {
		t.Errorf("mcp-workstream allows %v, want [%s]", got, fpP1)
	}

	bad := settings()
	bad.WorkstreamMCP = "http://user:pass@egress-gate:7691"
	if _, err := Build(bad, list()); err == nil {
		t.Error("expected error for WorkstreamMCP URL with embedded credentials")
	}
}

func TestHatchetGRPCRoutesAreOptInAndMTLSGated(t *testing.T) {
	s := settings()
	s.Hatchet = "h2c://127.0.0.1:7077"
	l := &workers.List{Workers: []workers.Worker{
		{Name: "worker-a", Fingerprint: fpP1, NotAfter: time.Now(), Flows: workers.Flows},
		{Name: "worker-b", Fingerprint: fpTaichi, NotAfter: time.Now(), Flows: []string{"control", "egress"}},
	}}
	cfg, err := Build(s, l)
	if err != nil {
		t.Fatalf("Build with Hatchet: %v", err)
	}
	if len(cfg.Routes) != len(workers.Flows)+len(HatchetServicePrefixes) {
		t.Fatalf("route count = %d, want %d", len(cfg.Routes), len(workers.Flows)+len(HatchetServicePrefixes))
	}
	byName := map[string]Route{}
	for _, r := range cfg.Routes {
		byName[r.Name] = r
	}
	for _, svc := range HatchetServicePrefixes {
		r, ok := byName[svc.Name]
		if !ok {
			t.Fatalf("missing Hatchet route %q", svc.Name)
		}
		if r.Prefix != svc.Prefix || r.To != "h2c://127.0.0.1:7077" || r.Timeout != "0s" || r.IdleTimeout != "0s" {
			t.Errorf("route %s = %+v", svc.Name, r)
		}
		if r.SetRequestHeaders[Defaults.IdentityHeader] != IdentityValue || r.SetRequestHeaders[HatchetIdentityHeader] != IdentityValue {
			t.Errorf("route %s identity headers = %v", svc.Name, r.SetRequestHeaders)
		}
		if got := allowed(t, r); !slices.Equal(got, []string{fpP1, fpTaichi}) {
			t.Errorf("route %s allows %v, want both control workers", svc.Name, got)
		}
	}

	// Revoking worker-b removes its fingerprint from every Hatchet route.
	l.Remove("worker-b")
	cfgAfter, err := Build(s, l)
	if err != nil {
		t.Fatalf("Build after revoke: %v", err)
	}
	for _, r := range cfgAfter.Routes {
		if strings.HasPrefix(r.Name, "hatchet-") {
			if got := allowed(t, r); !slices.Equal(got, []string{fpP1}) {
				t.Errorf("after revoke, route %s allows %v, want [%s]", r.Name, got, fpP1)
			}
		}
	}

	for _, badURL := range []string{"ftp://hatchet:7077", "h2c://user:pass@127.0.0.1:7077", "h2c://127.0.0.1:7077/path"} {
		bad := settings()
		bad.Hatchet = badURL
		if _, err := Build(bad, l); err == nil {
			t.Errorf("expected error for invalid Hatchet URL %q", badURL)
		}
	}
}
