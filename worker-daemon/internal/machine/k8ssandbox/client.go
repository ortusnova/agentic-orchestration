package k8ssandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Default in-cluster Kubernetes service account file paths.
const (
	DefaultServiceAccountTokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token" // #nosec G101 -- path, not a credential
	DefaultServiceAccountCAFile        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	DefaultServiceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// DefaultAPITimeout bounds non-streaming Kubernetes API requests.
const DefaultAPITimeout = 30 * time.Second

// InClusterPaths allows tests to override the standard in-cluster env/paths.
type InClusterPaths struct {
	Host          string
	Port          string
	TokenFile     string
	CAFile        string
	NamespaceFile string
}

// ClientConfig configures a Go-stdlib HTTPS Kubernetes API client.
type ClientConfig struct {
	// APIServer is the https:// base URL of the Kubernetes API server.
	APIServer string
	// CAFile or CAData supplies the PEM root CA bundle for TLS verification.
	CAFile string
	CAData []byte
	// CertFile/KeyFile or CertData/KeyData supply optional mTLS client credentials.
	CertFile string
	CertData []byte
	KeyFile  string
	KeyData  []byte
	// BearerToken or BearerTokenFile supplies optional bearer token authentication.
	// BearerTokenFile is re-read on each request to pick up projected token rotations.
	BearerToken     secret.Secret
	BearerTokenFile string
	// ServerName optionally overrides the TLS SNI / verification server name.
	ServerName string
	// Namespace is the default namespace discovered from kubeconfig or in-cluster.
	Namespace string
	// Timeout bounds non-streaming REST requests. Default: [DefaultAPITimeout].
	Timeout time.Duration
}

// LoadInClusterConfig builds a [ClientConfig] from standard Kubernetes
// in-cluster environment variables and service account files.
func LoadInClusterConfig() (ClientConfig, error) {
	return LoadInClusterConfigFrom(InClusterPaths{})
}

// LoadInClusterConfigFrom builds a [ClientConfig] from explicit or default
// in-cluster service account paths.
func LoadInClusterConfigFrom(p InClusterPaths) (ClientConfig, error) {
	host := p.Host
	if host == "" {
		host = os.Getenv("KUBERNETES_SERVICE_HOST")
	}
	port := p.Port
	if port == "" {
		port = os.Getenv("KUBERNETES_SERVICE_PORT")
	}
	if host == "" || port == "" {
		return ClientConfig{}, errors.New("k8s-sandbox: in-cluster config requires KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT")
	}
	tokenFile := p.TokenFile
	if tokenFile == "" {
		tokenFile = DefaultServiceAccountTokenFile
	}
	caFile := p.CAFile
	if caFile == "" {
		caFile = DefaultServiceAccountCAFile
	}
	nsFile := p.NamespaceFile
	if nsFile == "" {
		nsFile = DefaultServiceAccountNamespaceFile
	}
	// Verify token and CA files are readable up front.
	tokBytes, err := os.ReadFile(tokenFile) // #nosec G304 -- operator/in-cluster service account token path
	if err != nil {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: read service account token: %w", err)
	}
	if strings.TrimSpace(string(tokBytes)) == "" {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: service account token file %s is empty", tokenFile)
	}
	caBytes, err := os.ReadFile(caFile) // #nosec G304 -- operator/in-cluster service account CA path
	if err != nil {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: read service account CA: %w", err)
	}
	ns := DefaultNamespace
	if b, err := os.ReadFile(nsFile); err == nil { // #nosec G304 -- operator/in-cluster namespace path
		if trimmed := strings.TrimSpace(string(b)); trimmed != "" {
			ns = trimmed
		}
	}
	return ClientConfig{
		APIServer:       "https://" + net.JoinHostPort(host, port),
		CAData:          caBytes,
		BearerTokenFile: tokenFile,
		Namespace:       ns,
	}, nil
}

// LoadKubeconfig reads and parses a kubeconfig file (JSON or standard YAML).
func LoadKubeconfig(path string) (ClientConfig, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- operator-configured kubeconfig path
	if err != nil {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: read kubeconfig: %w", err)
	}
	return ParseKubeconfig(b, filepath.Dir(path))
}

type kubeconfigDoc struct {
	CurrentContext string               `json:"current-context"`
	Clusters       []kubeconfigCluster  `json:"clusters"`
	Contexts       []kubeconfigContext  `json:"contexts"`
	Users          []kubeconfigAuthInfo `json:"users"`
}

type kubeconfigCluster struct {
	Name    string `json:"name"`
	Cluster struct {
		Server                   string `json:"server"`
		CertificateAuthority     string `json:"certificate-authority"`
		CertificateAuthorityData string `json:"certificate-authority-data"`
		TLSServerName            string `json:"tls-server-name"`
		InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
	} `json:"cluster"`
}

type kubeconfigContext struct {
	Name    string `json:"name"`
	Context struct {
		Cluster   string `json:"cluster"`
		User      string `json:"user"`
		Namespace string `json:"namespace"`
	} `json:"context"`
}

type kubeconfigAuthInfo struct {
	Name string `json:"name"`
	User struct {
		Token                 secret.Secret `json:"token"`
		TokenFile             string        `json:"tokenFile"`
		ClientCertificate     string        `json:"client-certificate"`
		ClientCertificateData string        `json:"client-certificate-data"`
		ClientKey             string        `json:"client-key"`
		ClientKeyData         string        `json:"client-key-data"`
	} `json:"user"`
}

// ParseKubeconfig parses a kubeconfig document in JSON or standard Kubernetes
// YAML format without external dependencies. Insecure TLS bypasses and
// non-HTTPS servers are refused fail-closed.
func ParseKubeconfig(data []byte, baseDir string) (ClientConfig, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return ClientConfig{}, errors.New("k8s-sandbox: kubeconfig is empty")
	}
	var doc kubeconfigDoc
	if trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &doc); err != nil {
			return ClientConfig{}, fmt.Errorf("k8s-sandbox: parse JSON kubeconfig: %w", err)
		}
	} else {
		doc = parseKubeconfigYAML(string(trimmed))
	}
	ctxName := doc.CurrentContext
	if ctxName == "" && len(doc.Contexts) == 1 {
		ctxName = doc.Contexts[0].Name
	}
	if ctxName == "" {
		return ClientConfig{}, errors.New("k8s-sandbox: kubeconfig has no current-context")
	}
	var chosenCtx *kubeconfigContext
	for i := range doc.Contexts {
		if doc.Contexts[i].Name == ctxName {
			chosenCtx = &doc.Contexts[i]
			break
		}
	}
	if chosenCtx == nil {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig context %q not found", ctxName)
	}
	var chosenCluster *kubeconfigCluster
	for i := range doc.Clusters {
		if doc.Clusters[i].Name == chosenCtx.Context.Cluster {
			chosenCluster = &doc.Clusters[i]
			break
		}
	}
	if chosenCluster == nil {
		return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig cluster %q not found", chosenCtx.Context.Cluster)
	}
	if chosenCluster.Cluster.InsecureSkipTLSVerify {
		return ClientConfig{}, errors.New("k8s-sandbox: kubeconfig sets insecure-skip-tls-verify=true, which is refused")
	}
	resolvePath := func(p string) string {
		if p == "" || filepath.IsAbs(p) || baseDir == "" {
			return p
		}
		return filepath.Join(baseDir, p)
	}
	cfg := ClientConfig{
		APIServer:  chosenCluster.Cluster.Server,
		CAFile:     resolvePath(chosenCluster.Cluster.CertificateAuthority),
		ServerName: chosenCluster.Cluster.TLSServerName,
		Namespace:  chosenCtx.Context.Namespace,
	}
	if chosenCluster.Cluster.CertificateAuthorityData != "" {
		b, err := base64.StdEncoding.DecodeString(chosenCluster.Cluster.CertificateAuthorityData)
		if err != nil {
			return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig certificate-authority-data: %w", err)
		}
		cfg.CAData = b
	}
	if chosenCtx.Context.User != "" {
		var chosenUser *kubeconfigAuthInfo
		for i := range doc.Users {
			if doc.Users[i].Name == chosenCtx.Context.User {
				chosenUser = &doc.Users[i]
				break
			}
		}
		if chosenUser == nil {
			return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig user %q not found", chosenCtx.Context.User)
		}
		cfg.BearerToken = chosenUser.User.Token
		cfg.BearerTokenFile = resolvePath(chosenUser.User.TokenFile)
		cfg.CertFile = resolvePath(chosenUser.User.ClientCertificate)
		cfg.KeyFile = resolvePath(chosenUser.User.ClientKey)
		if chosenUser.User.ClientCertificateData != "" {
			b, err := base64.StdEncoding.DecodeString(chosenUser.User.ClientCertificateData)
			if err != nil {
				return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig client-certificate-data: %w", err)
			}
			cfg.CertData = b
		}
		if chosenUser.User.ClientKeyData != "" {
			b, err := base64.StdEncoding.DecodeString(chosenUser.User.ClientKeyData)
			if err != nil {
				return ClientConfig{}, fmt.Errorf("k8s-sandbox: kubeconfig client-key-data: %w", err)
			}
			cfg.KeyData = b
		}
	}
	return cfg, nil
}

// parseKubeconfigYAML parses standard Kubernetes kubeconfig YAML documents
// (top-level scalars plus clusters/contexts/users lists of mappings, supporting
// both zero-indented and indented sequence items and any field order).
func parseKubeconfigYAML(text string) kubeconfigDoc {
	var doc kubeconfigDoc
	var section string
	var subSection string
	subIndent := -1
	for rawLine := range strings.SplitSeq(text, "\n") {
		line := stripYAMLComment(rawLine)
		if strings.TrimSpace(line) == "" {
			continue
		}
		indent := countLeadingSpaces(line)
		trimmed := strings.TrimSpace(line)
		isItem := strings.HasPrefix(trimmed, "- ") || trimmed == "-"
		if indent == 0 && !isItem {
			subSection = ""
			subIndent = -1
			k, v, ok := splitYAMLKeyVal(trimmed)
			if !ok {
				continue
			}
			switch k {
			case "current-context":
				doc.CurrentContext = unquoteYAML(v)
				section = ""
			case "clusters", "contexts", "users":
				section = k
			default:
				section = ""
			}
			continue
		}
		keyIndent := indent
		if isItem {
			trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
			keyIndent = indent + 2
			subSection = ""
			subIndent = -1
			switch section {
			case "clusters":
				doc.Clusters = append(doc.Clusters, kubeconfigCluster{})
			case "contexts":
				doc.Contexts = append(doc.Contexts, kubeconfigContext{})
			case "users":
				doc.Users = append(doc.Users, kubeconfigAuthInfo{})
			default:
				continue
			}
			if trimmed == "" {
				continue
			}
		} else if subSection != "" && keyIndent <= subIndent {
			subSection = ""
			subIndent = -1
		}
		k, v, ok := splitYAMLKeyVal(trimmed)
		if !ok {
			continue
		}
		val := unquoteYAML(v)
		switch section {
		case "clusters":
			if len(doc.Clusters) == 0 {
				continue
			}
			cur := &doc.Clusters[len(doc.Clusters)-1]
			if k == "name" && subSection == "" {
				cur.Name = val
			} else if k == "cluster" && val == "" {
				subSection = "cluster"
				subIndent = keyIndent
			} else if subSection == "cluster" {
				switch k {
				case "server":
					cur.Cluster.Server = val
				case "certificate-authority":
					cur.Cluster.CertificateAuthority = val
				case "certificate-authority-data":
					cur.Cluster.CertificateAuthorityData = val
				case "tls-server-name":
					cur.Cluster.TLSServerName = val
				case "insecure-skip-tls-verify":
					cur.Cluster.InsecureSkipTLSVerify = strings.EqualFold(val, "true")
				}
			}
		case "contexts":
			if len(doc.Contexts) == 0 {
				continue
			}
			cur := &doc.Contexts[len(doc.Contexts)-1]
			if k == "name" && subSection == "" {
				cur.Name = val
			} else if k == "context" && val == "" {
				subSection = "context"
				subIndent = keyIndent
			} else if subSection == "context" {
				switch k {
				case "cluster":
					cur.Context.Cluster = val
				case "user":
					cur.Context.User = val
				case "namespace":
					cur.Context.Namespace = val
				}
			}
		case "users":
			if len(doc.Users) == 0 {
				continue
			}
			cur := &doc.Users[len(doc.Users)-1]
			if k == "name" && subSection == "" {
				cur.Name = val
			} else if k == "user" && val == "" {
				subSection = "user"
				subIndent = keyIndent
			} else if subSection == "user" {
				switch k {
				case "token":
					cur.User.Token = secret.New(val)
				case "tokenFile":
					cur.User.TokenFile = val
				case "client-certificate":
					cur.User.ClientCertificate = val
				case "client-certificate-data":
					cur.User.ClientCertificateData = val
				case "client-key":
					cur.User.ClientKey = val
				case "client-key-data":
					cur.User.ClientKeyData = val
				}
			}
		}
	}
	return doc
}

func stripYAMLComment(line string) string {
	inSingle, inDouble := false, false
	for i := range len(line) {
		c := line[i]
		switch {
		case c == '\'' && !inDouble:
			inSingle = !inSingle
		case c == '"' && !inSingle:
			inDouble = !inDouble
		case c == '#' && !inSingle && !inDouble && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t'):
			return line[:i]
		}
	}
	return line
}

func countLeadingSpaces(s string) int {
	n := 0
	for n < len(s) && s[n] == ' ' {
		n++
	}
	return n
}

func splitYAMLKeyVal(s string) (key, val string, ok bool) {
	k, v, found := strings.Cut(s, ":")
	if !found {
		return "", "", false
	}
	return strings.TrimSpace(k), strings.TrimSpace(v), true
}

func unquoteYAML(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

// APIError is a non-2xx Kubernetes API response.
type APIError struct {
	Method     string
	Path       string
	StatusCode int
	Reason     string
	Message    string
}

func (e *APIError) Error() string {
	if e.Reason != "" || e.Message != "" {
		return fmt.Sprintf("k8s-sandbox: %s %s: HTTP %d (%s): %s", e.Method, e.Path, e.StatusCode, e.Reason, e.Message)
	}
	return fmt.Sprintf("k8s-sandbox: %s %s: HTTP %d", e.Method, e.Path, e.StatusCode)
}

// IsNotFound reports whether err represents a Kubernetes 404 Not Found error.
func IsNotFound(err error) bool {
	if ae, ok := errors.AsType[*APIError](err); ok {
		return ae.StatusCode == http.StatusNotFound
	}
	return false
}

// Client speaks HTTPS with strict TLS verification to a Kubernetes API server.
type Client struct {
	baseURL         *url.URL
	tlsConfig       *tls.Config
	httpClient      *http.Client
	bearerToken     secret.Secret
	bearerTokenFile string
	timeout         time.Duration
}

// NewClient constructs a validated HTTPS Kubernetes API client.
// Plain HTTP URLs and insecure TLS settings are refused fail-closed.
func NewClient(cfg ClientConfig) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(cfg.APIServer, "/"))
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("k8s-sandbox: api_server must be an https URL without user info, got %q", cfg.APIServer)
	}
	tlsCfg, err := buildTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultAPITimeout
	}
	tr := &http.Transport{
		Proxy:               nil,
		TLSClientConfig:     tlsCfg.Clone(),
		ForceAttemptHTTP2:   true,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
	return &Client{
		baseURL:         u,
		tlsConfig:       tlsCfg,
		httpClient:      &http.Client{Transport: tr},
		bearerToken:     secret.New(strings.TrimSpace(cfg.BearerToken.Expose())),
		bearerTokenFile: cfg.BearerTokenFile,
		timeout:         timeout,
	}, nil
}

func buildTLSConfig(cfg ClientConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: cfg.ServerName,
	}
	caPEM := cfg.CAData
	if len(caPEM) == 0 && cfg.CAFile != "" {
		b, err := os.ReadFile(cfg.CAFile) // #nosec G304 -- operator-configured CA path
		if err != nil {
			return nil, fmt.Errorf("k8s-sandbox: read CA file: %w", err)
		}
		caPEM = b
	}
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, errors.New("k8s-sandbox: CA bundle contains no valid PEM certificate")
		}
		tlsCfg.RootCAs = pool
	}
	hasCert := len(cfg.CertData) > 0 || cfg.CertFile != ""
	hasKey := len(cfg.KeyData) > 0 || cfg.KeyFile != ""
	if hasCert != hasKey {
		return nil, errors.New("k8s-sandbox: client certificate and key must both be provided")
	}
	if hasCert {
		certPEM := cfg.CertData
		if len(certPEM) == 0 {
			b, err := os.ReadFile(cfg.CertFile) // #nosec G304 -- operator-configured client cert path
			if err != nil {
				return nil, fmt.Errorf("k8s-sandbox: read client cert: %w", err)
			}
			certPEM = b
		}
		keyPEM := cfg.KeyData
		if len(keyPEM) == 0 {
			b, err := os.ReadFile(cfg.KeyFile) // #nosec G304 -- operator-configured client key path
			if err != nil {
				return nil, fmt.Errorf("k8s-sandbox: read client key: %w", err)
			}
			keyPEM = b
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("k8s-sandbox: load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func (c *Client) authToken() (string, error) {
	if c.bearerTokenFile != "" {
		b, err := os.ReadFile(c.bearerTokenFile) // #nosec G304 -- configured token file path
		if err != nil {
			return "", fmt.Errorf("k8s-sandbox: read bearer token file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return "", fmt.Errorf("k8s-sandbox: bearer token file %s is empty", c.bearerTokenFile)
		}
		return tok, nil
	}
	return c.bearerToken.Expose(), nil
}

func (c *Client) doJSON(ctx context.Context, method, path, contentType string, reqBody, respOut any) error {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("k8s-sandbox: marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL.String()+path, bodyReader)
	if err != nil {
		return fmt.Errorf("k8s-sandbox: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	} else if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	tok, err := c.authToken()
	if err != nil {
		return err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("k8s-sandbox: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return fmt.Errorf("k8s-sandbox: read response %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var st Status
		_ = json.Unmarshal(data, &st)
		msg := st.Message
		if msg == "" {
			msg = strings.TrimSpace(string(data))
		}
		return &APIError{
			Method:     method,
			Path:       path,
			StatusCode: resp.StatusCode,
			Reason:     st.Reason,
			Message:    msg,
		}
	}
	if respOut != nil && len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, respOut); err != nil {
			return fmt.Errorf("k8s-sandbox: decode response %s %s: %w", method, path, err)
		}
	}
	return nil
}

// DiscoverAgentSandbox verifies that the cluster serves agents.x-k8s.io/v1beta1
// with sandboxes, and when requireClaims is true, extensions.agents.x-k8s.io/v1beta1
// with sandboxclaims.
func (c *Client) DiscoverAgentSandbox(ctx context.Context, requireClaims bool) error {
	var list APIResourceList
	if err := c.doJSON(ctx, http.MethodGet, "/apis/"+GroupVersion, "", nil, &list); err != nil {
		return err
	}
	hasSandboxes := slices.ContainsFunc(list.Resources, func(r APIResource) bool {
		return r.Name == "sandboxes"
	})
	if !hasSandboxes {
		return fmt.Errorf("k8s-sandbox: API %s does not expose sandboxes resource", GroupVersion)
	}
	if requireClaims {
		var extList APIResourceList
		if err := c.doJSON(ctx, http.MethodGet, "/apis/"+ExtensionsGroupVersion, "", nil, &extList); err != nil {
			return err
		}
		hasClaims := slices.ContainsFunc(extList.Resources, func(r APIResource) bool {
			return r.Name == "sandboxclaims"
		})
		if !hasClaims {
			return fmt.Errorf("k8s-sandbox: API %s does not expose sandboxclaims resource", ExtensionsGroupVersion)
		}
	}
	return nil
}

func sandboxCollectionPath(ns string) string {
	return "/apis/" + GroupVersion + "/namespaces/" + url.PathEscape(ns) + "/sandboxes"
}

func sandboxItemPath(ns, name string) string {
	return sandboxCollectionPath(ns) + "/" + url.PathEscape(name)
}

func claimCollectionPath(ns string) string {
	return "/apis/" + ExtensionsGroupVersion + "/namespaces/" + url.PathEscape(ns) + "/sandboxclaims"
}

func claimItemPath(ns, name string) string {
	return claimCollectionPath(ns) + "/" + url.PathEscape(name)
}

func warmPoolCollectionPath(ns string) string {
	return "/apis/" + ExtensionsGroupVersion + "/namespaces/" + url.PathEscape(ns) + "/sandboxwarmpools"
}

// CreateSandbox creates a Sandbox resource in namespace ns.
func (c *Client) CreateSandbox(ctx context.Context, ns string, sb *Sandbox) (*Sandbox, error) {
	var out Sandbox
	if err := c.doJSON(ctx, http.MethodPost, sandboxCollectionPath(ns), "application/json", sb, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetSandbox fetches a Sandbox by name in namespace ns.
func (c *Client) GetSandbox(ctx context.Context, ns, name string) (*Sandbox, error) {
	var out Sandbox
	if err := c.doJSON(ctx, http.MethodGet, sandboxItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSandboxes lists all Sandboxes in namespace ns.
func (c *Client) ListSandboxes(ctx context.Context, ns string) (*SandboxList, error) {
	var out SandboxList
	if err := c.doJSON(ctx, http.MethodGet, sandboxCollectionPath(ns), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PatchSandboxOperatingMode patches spec.operatingMode on a Sandbox using JSON merge patch.
func (c *Client) PatchSandboxOperatingMode(ctx context.Context, ns, name, mode string) error {
	patch := map[string]any{
		"spec": map[string]any{
			"operatingMode": mode,
		},
	}
	return c.doJSON(ctx, http.MethodPatch, sandboxItemPath(ns, name), "application/merge-patch+json", patch, nil)
}

// DeleteSandbox deletes a Sandbox in namespace ns.
func (c *Client) DeleteSandbox(ctx context.Context, ns, name string) error {
	return c.doJSON(ctx, http.MethodDelete, sandboxItemPath(ns, name), "", nil, nil)
}

// CreateSandboxClaim creates a SandboxClaim resource in namespace ns.
func (c *Client) CreateSandboxClaim(ctx context.Context, ns string, claim *SandboxClaim) (*SandboxClaim, error) {
	var out SandboxClaim
	if err := c.doJSON(ctx, http.MethodPost, claimCollectionPath(ns), "application/json", claim, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetSandboxClaim fetches a SandboxClaim by name in namespace ns.
func (c *Client) GetSandboxClaim(ctx context.Context, ns, name string) (*SandboxClaim, error) {
	var out SandboxClaim
	if err := c.doJSON(ctx, http.MethodGet, claimItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSandboxClaims lists all SandboxClaims in namespace ns.
func (c *Client) ListSandboxClaims(ctx context.Context, ns string) (*SandboxClaimList, error) {
	var out SandboxClaimList
	if err := c.doJSON(ctx, http.MethodGet, claimCollectionPath(ns), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListSandboxWarmPools lists all SandboxWarmPools in namespace ns.
func (c *Client) ListSandboxWarmPools(ctx context.Context, ns string) (*SandboxWarmPoolList, error) {
	var out SandboxWarmPoolList
	if err := c.doJSON(ctx, http.MethodGet, warmPoolCollectionPath(ns), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteSandboxClaim deletes a SandboxClaim in namespace ns.
func (c *Client) DeleteSandboxClaim(ctx context.Context, ns, name string) error {
	return c.doJSON(ctx, http.MethodDelete, claimItemPath(ns, name), "", nil, nil)
}

// GetPodIP fetches core/v1 Pod status.podIP for podName in namespace ns.
func (c *Client) GetPodIP(ctx context.Context, ns, podName string) (string, error) {
	if strings.TrimSpace(podName) == "" {
		return "", errors.New("k8s-sandbox: pod name is required")
	}
	var pod struct {
		Status struct {
			PodIP string `json:"podIP"`
		} `json:"status"`
	}
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(ns), url.PathEscape(podName))
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &pod); err != nil {
		return "", err
	}
	return strings.TrimSpace(pod.Status.PodIP), nil
}
