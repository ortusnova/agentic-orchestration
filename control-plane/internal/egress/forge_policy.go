package egress

import (
	"bufio"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type forgeRepoRule struct {
	Repository  string            `json:"repository"`
	Access      string            `json:"access"`
	Permissions map[string]string `json:"permissions,omitempty"`
}

type forgePolicy struct {
	repos map[string]forgeRepoRule // lower-cased "owner/repo" -> rule
}

type forgeDecision struct {
	Allowed    bool
	Repository string
	Reason     string
	Code       string
}

func splitGitHubRepo(full string) (owner, repo string, err error) {
	o, r, ok := strings.Cut(full, "/")
	if !ok || o == "" || r == "" || strings.Contains(r, "/") {
		return "", "", fmt.Errorf("invalid repository %q (want owner/name)", full)
	}
	if !ownerName.MatchString(o) {
		return "", "", fmt.Errorf("invalid repository owner %q in %q", o, full)
	}
	if !repoPart.MatchString(r) || r == "." || r == ".." || strings.HasPrefix(r, "-") || strings.HasSuffix(strings.ToLower(r), ".git") {
		return "", "", fmt.Errorf("invalid repository name %q in %q", r, full)
	}
	return strings.ToLower(o), strings.ToLower(r), nil
}

func normalizeForgeRepo(r ForgeRepository) (forgeRepoRule, error) {
	owner, repo, err := splitGitHubRepo(r.Repository)
	if err != nil {
		return forgeRepoRule{}, err
	}
	perms := map[string]string{}
	hasWritePerm := false
	for k, v := range r.Permissions {
		lk := strings.ToLower(strings.TrimSpace(k))
		lv := strings.ToLower(strings.TrimSpace(v))
		if !permName.MatchString(lk) {
			return forgeRepoRule{}, fmt.Errorf("invalid permission name %q on %s/%s", k, owner, repo)
		}
		switch lv {
		case "read", "write", "none":
		default:
			return forgeRepoRule{}, fmt.Errorf("invalid permission level %q for %s on %s/%s (want read, write, or none)", v, lk, owner, repo)
		}
		if lv == "write" {
			hasWritePerm = true
		}
		perms[lk] = lv
	}

	access := strings.ToLower(strings.TrimSpace(r.Access))
	switch access {
	case "":
		if hasWritePerm {
			access = ForgeAccessWrite
		} else {
			access = ForgeAccessRead
		}
	case ForgeAccessRead:
		if hasWritePerm {
			return forgeRepoRule{}, fmt.Errorf("repository %s/%s declares access=read but grants write permissions", owner, repo)
		}
	case ForgeAccessWrite:
		if len(perms) > 0 && !hasWritePerm {
			return forgeRepoRule{}, fmt.Errorf("repository %s/%s declares access=write but permissions grant no write scope", owner, repo)
		}
	default:
		return forgeRepoRule{}, fmt.Errorf("invalid access %q on %s/%s (want %q or %q)", r.Access, owner, repo, ForgeAccessRead, ForgeAccessWrite)
	}

	var outPerms map[string]string
	if len(perms) > 0 {
		outPerms = perms
	}
	return forgeRepoRule{
		Repository:  owner + "/" + repo,
		Access:      access,
		Permissions: outPerms,
	}, nil
}

func buildForgePolicy(repos []ForgeRepository) (*forgePolicy, error) {
	if len(repos) == 0 {
		return nil, nil
	}
	rules := make(map[string]forgeRepoRule, len(repos))
	for i, r := range repos {
		norm, err := normalizeForgeRepo(r)
		if err != nil {
			return nil, fmt.Errorf("repositories[%d]: %w", i, err)
		}
		if _, dup := rules[norm.Repository]; dup {
			return nil, fmt.Errorf("repositories[%d]: duplicate repository %q", i, norm.Repository)
		}
		rules[norm.Repository] = norm
	}
	return &forgePolicy{repos: rules}, nil
}

type persistedForgePolicy struct {
	Repositories []forgeRepoRule `json:"repositories"`
}

func (p *forgePolicy) marshalJSON() ([]byte, error) {
	if p == nil {
		return nil, nil
	}
	keys := slices.Sorted(maps.Keys(p.repos))
	out := persistedForgePolicy{Repositories: make([]forgeRepoRule, 0, len(keys))}
	for _, k := range keys {
		out.Repositories = append(out.Repositories, p.repos[k])
	}
	return json.Marshal(out)
}

func loadForgePolicy(dir string) (*forgePolicy, error) {
	b, err := os.ReadFile(filepath.Join(dir, "policy.json")) // #nosec G304 -- the gate's own attempt directory
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var persisted persistedForgePolicy
	if err := json.Unmarshal(b, &persisted); err != nil {
		return nil, fmt.Errorf("policy.json: %w", err)
	}
	if len(persisted.Repositories) == 0 {
		return nil, errors.New("policy.json holds no repositories")
	}
	rules := make(map[string]forgeRepoRule, len(persisted.Repositories))
	for _, r := range persisted.Repositories {
		norm, err := normalizeForgeRepo(ForgeRepository{
			Repository:  r.Repository,
			Access:      r.Access,
			Permissions: r.Permissions,
		})
		if err != nil {
			return nil, fmt.Errorf("policy.json: %w", err)
		}
		if _, dup := rules[norm.Repository]; dup {
			return nil, fmt.Errorf("policy.json: duplicate repository %q", norm.Repository)
		}
		rules[norm.Repository] = norm
	}
	return &forgePolicy{repos: rules}, nil
}

func (r forgeRepoRule) canWrite(scopes ...string) bool {
	if r.Access != ForgeAccessWrite {
		return false
	}
	if len(r.Permissions) == 0 {
		return true
	}
	if len(scopes) == 0 {
		return false
	}
	for _, s := range scopes {
		if r.Permissions[s] != "write" {
			return false
		}
	}
	return true
}

// rejectSuspiciousPath fails closed on any path traversal, double slash,
// percent-encoded slash/dot/backslash, or control character so path confusion
// cannot bypass per-repository enforcement.
func rejectSuspiciousPath(u *url.URL) error {
	if u == nil {
		return errors.New("missing URL")
	}
	raw := u.EscapedPath()
	lower := strings.ToLower(raw)
	if !strings.HasPrefix(raw, "/") || strings.Contains(raw, "//") || strings.Contains(raw, `\`) ||
		strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c") || strings.Contains(lower, "%2e") ||
		strings.Contains(lower, "%00") {
		return errors.New("request path contains forbidden traversal or encoding")
	}
	for _, c := range u.Path {
		if c < 0x20 || c == 0x7f {
			return errors.New("request path contains control characters")
		}
	}
	for seg := range strings.SplitSeq(u.Path, "/") {
		if seg == "." || seg == ".." {
			return errors.New("request path contains dot traversal segment")
		}
	}
	return nil
}

func (p *forgePolicy) check(hostKind string, req *http.Request) forgeDecision {
	if p == nil {
		return forgeDecision{Allowed: false, Code: "no_policy", Reason: "no repository policy registered"}
	}
	if err := rejectSuspiciousPath(req.URL); err != nil {
		return forgeDecision{Allowed: false, Code: "invalid_path", Reason: err.Error()}
	}
	switch hostKind {
	case "git":
		return p.checkGit(req)
	case "api":
		return p.checkAPI(req)
	default:
		return forgeDecision{Allowed: false, Code: "unsupported_host", Reason: "host is not a recognized forge endpoint"}
	}
}

func (p *forgePolicy) checkGit(req *http.Request) forgeDecision {
	trimmed := strings.TrimPrefix(req.URL.Path, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 2 {
		return forgeDecision{Allowed: false, Code: "undeclared_repository", Reason: "git request does not name an owner/repository"}
	}
	owner := strings.ToLower(parts[0])
	repo := strings.ToLower(strings.TrimSuffix(parts[1], ".git"))
	if !ownerName.MatchString(owner) || !repoPart.MatchString(repo) || repo == "." || repo == ".." {
		return forgeDecision{Allowed: false, Code: "undeclared_repository", Reason: "git request names an invalid owner/repository"}
	}
	repoKey := owner + "/" + repo
	rule, ok := p.repos[repoKey]
	if !ok {
		return forgeDecision{
			Allowed:    false,
			Repository: repoKey,
			Code:       "undeclared_repository",
			Reason:     fmt.Sprintf("repository %s is not declared for this attempt", repoKey),
		}
	}
	subPath := ""
	if len(parts) > 2 {
		subPath = "/" + strings.Join(parts[2:], "/")
	}

	isPush, pushWhy := isGitPushOrMutation(req, subPath)
	if !isPush {
		return forgeDecision{Allowed: true, Repository: repoKey}
	}
	if !rule.canWrite("contents") {
		return forgeDecision{
			Allowed:    false,
			Repository: repoKey,
			Code:       "read_only_repository",
			Reason:     fmt.Sprintf("%s refused on read-only repository %s", pushWhy, repoKey),
		}
	}
	return forgeDecision{Allowed: true, Repository: repoKey}
}

func isGitPushOrMutation(req *http.Request, subPath string) (bool, string) {
	lowerSub := strings.ToLower(subPath)
	if lowerSub == "/git-receive-pack" || strings.HasSuffix(lowerSub, "/git-receive-pack") {
		return true, "git-receive-pack"
	}
	if req.URL.RawQuery != "" {
		if strings.Contains(req.URL.RawQuery, ";") {
			return true, "git-receive-pack"
		}
		unescaped, err := url.QueryUnescape(req.URL.RawQuery)
		if err != nil {
			return true, "git-receive-pack"
		}
		if strings.Contains(strings.ToLower(req.URL.RawQuery), "git-receive-pack") ||
			strings.Contains(strings.ToLower(unescaped), "git-receive-pack") {
			return true, "git-receive-pack"
		}
		q, err := url.ParseQuery(req.URL.RawQuery)
		if err != nil {
			return true, "git-receive-pack"
		}
		for k, vals := range q {
			if strings.EqualFold(k, "service") {
				for _, svc := range vals {
					if !strings.EqualFold(strings.TrimSpace(svc), "git-upload-pack") {
						return true, "git-receive-pack"
					}
				}
			}
		}
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead:
		return false, ""
	case http.MethodPost:
		if lowerSub == "/git-upload-pack" {
			return false, ""
		}
		return true, "git " + req.Method + " " + subPath
	default:
		return true, "git " + req.Method
	}
}

func (p *forgePolicy) checkAPI(req *http.Request) forgeDecision {
	trimmed := strings.TrimPrefix(req.URL.Path, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) < 3 || parts[0] != "repos" {
		return forgeDecision{
			Allowed: false,
			Code:    "undeclared_repository",
			Reason:  fmt.Sprintf("API path %q is outside declared /repos/<owner>/<repo> scope", req.URL.Path),
		}
	}
	owner := strings.ToLower(parts[1])
	repo := strings.ToLower(parts[2])
	if !ownerName.MatchString(owner) || !repoPart.MatchString(repo) || repo == "." || repo == ".." {
		return forgeDecision{Allowed: false, Code: "undeclared_repository", Reason: "API path names an invalid owner/repository"}
	}
	repoKey := owner + "/" + repo
	rule, ok := p.repos[repoKey]
	if !ok {
		return forgeDecision{
			Allowed:    false,
			Repository: repoKey,
			Code:       "undeclared_repository",
			Reason:     fmt.Sprintf("repository %s is not declared for this attempt", repoKey),
		}
	}
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return forgeDecision{Allowed: true, Repository: repoKey}
	}
	if rule.Access != ForgeAccessWrite {
		return forgeDecision{
			Allowed:    false,
			Repository: repoKey,
			Code:       "read_only_repository",
			Reason:     fmt.Sprintf("API %s mutation refused on read-only repository %s", req.Method, repoKey),
		}
	}
	subParts := parts[3:]
	needed := requiredAPIPermissions(subParts)
	if !rule.canWrite(needed...) {
		return forgeDecision{
			Allowed:    false,
			Repository: repoKey,
			Code:       "insufficient_permission",
			Reason:     fmt.Sprintf("API %s on %s requires write permission (%s)", req.Method, repoKey, strings.Join(needed, "|")),
		}
	}
	return forgeDecision{Allowed: true, Repository: repoKey}
}

func requiredAPIPermissions(subParts []string) []string {
	if len(subParts) == 0 {
		return []string{"administration"}
	}
	switch strings.ToLower(subParts[0]) {
	case "contents", "git", "merges", "releases", "tags", "tarball", "zipball", "comments":
		return []string{"contents"}
	case "branches":
		if len(subParts) >= 3 && strings.EqualFold(subParts[2], "protection") {
			return []string{"administration"}
		}
		return []string{"contents"}
	case "pulls":
		if len(subParts) >= 3 && strings.EqualFold(subParts[2], "merge") {
			return []string{"contents", "pull_requests"}
		}
		return []string{"pull_requests"}
	case "issues", "labels", "milestones":
		return []string{"issues"}
	case "actions":
		if len(subParts) >= 2 && strings.EqualFold(subParts[1], "secrets") {
			return []string{"secrets"}
		}
		return []string{"actions"}
	case "statuses":
		return []string{"statuses"}
	case "check-runs", "check-suites":
		return []string{"checks"}
	case "deployments":
		return []string{"deployments"}
	case "environments":
		return []string{"environments"}
	case "pages":
		return []string{"pages"}
	default:
		return []string{"administration"}
	}
}

func (f *forge) enforcesPolicy(tenantID, job string, attempt uint64) bool {
	return f.policyFor(tenantID, job, attempt) != nil
}

func (f *forge) policyFor(tenantID, job string, attempt uint64) *forgePolicy {
	if f == nil {
		return nil
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	a, ok := f.reg[attemptKey(tenantID, job, attempt)]
	if !ok {
		return nil
	}
	return a.policy
}

func (f *forge) hostKind(host string) string {
	h := strings.ToLower(host)
	switch h {
	case hostport(f.upstreams.Git):
		return "git"
	case hostport(f.upstreams.API):
		return "api"
	default:
		return ""
	}
}

// forgeCA signs per-host TLS leaf certificates for cp-egress's per-repository
// forge policy gate and verifies upstream nono's TLS certificate.
type forgeCA struct {
	caCert  *x509.Certificate
	caKey   crypto.Signer
	rootCAs *x509.CertPool

	leafMu sync.Mutex
	leaves map[string]*cachedLeaf
}

func (f *forge) loadCA() (*forgeCA, error) {
	f.caMu.Lock()
	defer f.caMu.Unlock()
	if f.ca != nil {
		return f.ca, nil
	}
	pair, err := tls.LoadX509KeyPair(f.cfg.CACert, f.cfg.CAKey)
	if err != nil {
		return nil, fmt.Errorf("forge policy CA: %w", err)
	}
	caCert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("forge policy CA cert: %w", err)
	}
	signer, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("forge policy CA key does not implement crypto.Signer")
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	pool.AddCert(caCert)
	f.ca = &forgeCA{
		caCert:  caCert,
		caKey:   signer,
		rootCAs: pool,
		leaves:  map[string]*cachedLeaf{},
	}
	return f.ca, nil
}

func (ca *forgeCA) leafFor(host string) (*tls.Certificate, error) {
	name := strings.ToLower(strings.TrimSpace(host))
	if h, _, err := net.SplitHostPort(name); err == nil && h != "" {
		name = h
	}
	now := time.Now()
	ca.leafMu.Lock()
	if cached, ok := ca.leaves[name]; ok && cached.notAfter.Sub(now) > time.Hour {
		ca.leafMu.Unlock()
		return cached.cert, nil
	}
	ca.leafMu.Unlock()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	notAfter := now.Add(24 * time.Hour)
	if notAfter.After(ca.caCert.NotAfter) {
		notAfter = ca.caCert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(name); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.caCert, &key.PublicKey, ca.caKey)
	if err != nil {
		return nil, err
	}
	tlsCert := &tls.Certificate{
		Certificate: [][]byte{der, ca.caCert.Raw},
		PrivateKey:  key,
	}
	ca.leafMu.Lock()
	ca.leaves[name] = &cachedLeaf{cert: tlsCert, notAfter: notAfter}
	ca.leafMu.Unlock()
	return tlsCert, nil
}

func (f *forge) dropTransport(nonoAddr string) {
	if f == nil || nonoAddr == "" {
		return
	}
	f.trMu.Lock()
	if tr, ok := f.transports[nonoAddr]; ok {
		tr.CloseIdleConnections()
		delete(f.transports, nonoAddr)
	}
	f.trMu.Unlock()
}

func (g *Gate) forgeTransportFor(nonoAddr string, rootCAs *x509.CertPool) *http.Transport {
	f := g.forge
	f.trMu.Lock()
	defer f.trMu.Unlock()
	if tr, ok := f.transports[nonoAddr]; ok {
		return tr
	}
	tr := &http.Transport{
		DisableCompression:  true,
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     60 * time.Second,
		MaxIdleConnsPerHost: 16,
		DialTLSContext: func(ctx context.Context, _ string, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", nonoAddr)
			if err != nil {
				return nil, err
			}
			deadline := time.Now().Add(30 * time.Second)
			if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
				deadline = d
			}
			_ = raw.SetDeadline(deadline)
			_, err = fmt.Fprintf(raw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: %s\r\n\r\n", addr, addr, g.nonoAuth.Expose())
			br := bufio.NewReader(raw)
			var resp *http.Response
			if err == nil {
				resp, err = http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
			}
			if err != nil {
				_ = raw.Close()
				return nil, err
			}
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
				_ = resp.Body.Close()
				_ = raw.Close()
				return nil, &nonoConnectError{
					status:      resp.StatusCode,
					contentType: resp.Header.Get("Content-Type"),
					body:        body,
				}
			}
			_ = resp.Body.Close()
			_ = raw.SetDeadline(time.Time{})

			serverName := addr
			if h, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				serverName = h
			}
			tlsConn := tls.Client(&bufConn{Conn: raw, r: br}, &tls.Config{
				ServerName: serverName,
				RootCAs:    rootCAs,
				MinVersion: tls.VersionTLS12,
				NextProtos: []string{"http/1.1"},
			})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	f.transports[nonoAddr] = tr
	return tr
}

// serveForgeProxy handles a CONNECT targeting GitHub for an attempt with
// declared per-repository policy: terminates client TLS using ForgeTokens' CA,
// enforces strict per-repository RO/RW access before dialing unmodified nono
// (refusing git-receive-pack pushes, API write mutations on read-only repos,
// and any request to undeclared repos fail-closed), and forwards authorized
// requests through the attempt's nono without exposing raw tokens to the guest.
func (g *Gate) serveForgeProxy(w http.ResponseWriter, r *http.Request, worker, rawToken string, grant Grant, host, nono, profile string) {
	ca, err := g.forge.loadCA()
	if err != nil {
		g.log.Warn("forge policy proxy CA unavailable; refusing tunnel fail-closed",
			slog.String("worker", worker), slog.String("job", grant.Job), slog.Uint64("attempt", grant.Attempt),
			slog.String("host", host), slog.String("error", err.Error()))
		http.Error(w, "forge policy proxy is not ready", http.StatusBadGateway)
		return
	}
	hostKind := g.forge.hostKind(host)
	if hostKind == "" {
		http.Error(w, "unsupported forge host", http.StatusForbidden)
		return
	}

	client, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "the connection cannot be tunnelled", http.StatusInternalServerError)
		return
	}
	attrs := []any{
		slog.String("worker", worker),
		slog.String("job", grant.Job),
		slog.Uint64("attempt", grant.Attempt),
		slog.String("host", host),
		slog.String("profile", profile),
	}
	g.log.Info("egress forge policy tunnel", attrs...)
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		_ = client.Close()
		return
	}

	targetHost := host
	if h, _, splitErr := net.SplitHostPort(host); splitErr == nil && h != "" {
		targetHost = h
	}
	tlsConn := tls.Server(&bufConn{Conn: client, r: buf.Reader}, &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetCertificate: func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
			name := targetHost
			if chi != nil && strings.TrimSpace(chi.ServerName) != "" {
				name = chi.ServerName
			}
			return ca.leafFor(name)
		},
	})
	if err := tlsConn.HandshakeContext(r.Context()); err != nil {
		_ = client.Close()
		g.log.Warn("egress forge client tls handshake failed", append(attrs, slog.String("error", err.Error()))...)
		return
	}

	targetHostPort := host
	if _, _, splitErr := net.SplitHostPort(targetHostPort); splitErr != nil {
		targetHostPort = net.JoinHostPort(targetHostPort, "443")
	}

	handler := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		g.handleForgeHTTP(rw, req, rawToken, grant, hostKind, targetHostPort, nono, ca.rootCAs, attrs)
	})
	serveConn(tlsConn, handler)
}

func (g *Gate) handleForgeHTTP(
	w http.ResponseWriter,
	r *http.Request,
	rawToken string,
	grant Grant,
	hostKind, targetHostPort, nono string,
	rootCAs *x509.CertPool,
	attrs []any,
) {
	if err := g.ensureForgeHydrated(r.Context(), rawToken, grant); err != nil {
		if errors.Is(err, errForgeTokenRevoked) {
			g.log.Warn("forge egress refused",
				append(attrs,
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.String("code", "token_revoked"),
					slog.String("reason", "attempt token revoked or expired"),
				)...)
			writeForgeForbidden(w, "token_revoked", "attempt token revoked or expired", "")
			return
		}
		g.log.Warn("forge token refresh failed", append(attrs, slog.String("error", err.Error()))...)
		unavailable(w)
		return
	}
	if r.Host != "" && !hostMatchesTarget(r.Host, targetHostPort) {
		g.log.Warn("forge egress refused",
			append(attrs,
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.String("req_host", r.Host),
				slog.String("code", "invalid_host"),
				slog.String("reason", "request Host header does not match CONNECT target"),
			)...)
		writeForgeForbidden(w, "invalid_host", "request Host header does not match CONNECT target", "")
		return
	}
	for _, hdr := range []string{"X-HTTP-Method-Override", "X-Method-Override", "X-HTTP-Method"} {
		if strings.TrimSpace(r.Header.Get(hdr)) != "" {
			g.log.Warn("forge egress refused",
				append(attrs,
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.String("code", "method_override_forbidden"),
					slog.String("reason", "HTTP method override headers are forbidden"),
				)...)
			writeForgeForbidden(w, "method_override_forbidden", "HTTP method override headers are forbidden", "")
			return
		}
	}

	policy := g.forge.policyFor(grant.TenantID, grant.Job, grant.Attempt)
	decision := policy.check(hostKind, r)
	if !decision.Allowed {
		g.log.Warn("forge egress refused",
			append(attrs,
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.String("repository", decision.Repository),
				slog.String("code", decision.Code),
				slog.String("reason", decision.Reason),
			)...)
		writeForgeForbidden(w, decision.Code, decision.Reason, decision.Repository)
		return
	}

	outURL := &url.URL{
		Scheme:   "https",
		Host:     targetHostPort,
		Path:     r.URL.Path,
		RawPath:  r.URL.RawPath,
		RawQuery: r.URL.RawQuery,
	}
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
	if err != nil {
		http.Error(w, "invalid upstream request", http.StatusBadRequest)
		return
	}
	copyHeaders(outReq.Header, r.Header)
	outReq.Header.Del("Proxy-Authorization")
	outReq.Header.Del("Proxy-Connection")
	outReq.ContentLength = r.ContentLength
	if r.Host != "" {
		outReq.Host = r.Host
	}

	resp, err := g.forgeTransportFor(nono, rootCAs).RoundTrip(outReq)
	if err != nil {
		if nce, ok := errors.AsType[*nonoConnectError](err); ok {
			g.log.Info("egress refused", append(attrs, slog.Int("status", nce.status), slog.String("reason", "nono refused"))...)
			if nce.contentType != "" {
				w.Header().Set("Content-Type", nce.contentType)
			}
			w.WriteHeader(nce.status)
			_, _ = w.Write(nce.body)
			return
		}
		g.log.Warn("egress forge upstream unreachable", append(attrs, slog.String("error", err.Error()))...)
		http.Error(w, "egress is unreachable", http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func writeForgeForbidden(w http.ResponseWriter, code, reason, repo string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusForbidden)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":      code,
		"message":    reason,
		"repository": repo,
	})
}

func hostMatchesTarget(reqHost, targetHostPort string) bool {
	rh := strings.ToLower(strings.TrimSpace(reqHost))
	th := strings.ToLower(strings.TrimSpace(targetHostPort))
	if rh == th {
		return true
	}
	rHost, rPort, rErr := net.SplitHostPort(rh)
	if rErr != nil {
		rHost, rPort = rh, "443"
	}
	tHost, tPort, tErr := net.SplitHostPort(th)
	if tErr != nil {
		tHost, tPort = th, "443"
	}
	return rHost != "" && rHost == tHost && rPort == tPort
}
