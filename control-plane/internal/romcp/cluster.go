package romcp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

// ServerNameCluster is the canonical MCP server name for read-only Kubernetes cluster tools.
const ServerNameCluster = "cluster-ro"

// ClusterConfig configures the cluster-ro MCP server.
type ClusterConfig struct {
	APIServerURL     string              `json:"api_server_url,omitempty"`
	Token            string              `json:"-"`
	TokenFile        string              `json:"token_file,omitempty"`
	CAFile           string              `json:"ca_file,omitempty"`
	DefaultNamespace string              `json:"default_namespace,omitempty"`
	TenantNamespaces map[string][]string `json:"tenant_namespaces,omitempty"`
	MaxRequestBytes  int64               `json:"-"`
	MaxResponseBytes int                 `json:"-"`
	RequestTimeout   time.Duration
	Authenticator    Authenticator
	MultiTenant      bool   `json:"-"`
	DefaultTenantID  string `json:"-"`
	Logger           *slog.Logger
	HTTPClient       *http.Client
	allowLoopback    bool
}

type clusterClient struct {
	baseURL          *url.URL
	defaultNamespace string
	multiTenant      bool
	tenantNamespaces map[string][]string
	bearerToken      string
	httpClient       *http.Client
	redactor         *Redactor
	maxReadBytes     int64
	maxLogBytes      int
}

var reK8sName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

// k8sGuardTransport enforces at the HTTP transport layer that cluster-ro:
//  1. issues strictly HTTP GET requests against the Kubernetes API, and
//  2. NEVER accesses any Secret resource path or Secret fieldSelector.
type k8sGuardTransport struct {
	base http.RoundTripper
}

func (t *k8sGuardTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := validateK8sHTTPRequest(req.Method, req.URL); err != nil {
		return nil, err
	}
	base := t.base
	if base == nil {
		base = defaultROTransport
	}
	return base.RoundTrip(req)
}

func validateK8sHTTPRequest(method string, u *url.URL) error {
	if strings.ToUpper(method) != http.MethodGet {
		return fmt.Errorf("%w: cluster-ro permits strictly HTTP GET against Kubernetes API (got %s)", ErrForbidden, method)
	}
	if u == nil {
		return fmt.Errorf("%w: empty Kubernetes request URL", ErrForbidden)
	}
	rawPath := u.EscapedPath()
	decoded, err := url.PathUnescape(rawPath)
	if err != nil {
		return fmt.Errorf("%w: malformed Kubernetes API path", ErrForbidden)
	}
	if strings.Contains(decoded, "..") || strings.Contains(rawPath, "..") {
		return fmt.Errorf("%w: path traversal is forbidden on cluster-ro", ErrForbidden)
	}
	segs := splitNonEmpty(decoded)
	if err := checkK8sPathSegments(segs); err != nil {
		return err
	}
	if fs := u.Query().Get("fieldSelector"); fs != "" && referencesSecret(fs) {
		return fmt.Errorf("%w: querying Kubernetes Secret objects via fieldSelector is strictly prohibited", ErrForbidden)
	}
	return nil
}

// checkK8sPathSegments rejects any Kubernetes API group, resource, or
// subresource matching Secret/Secrets (case-insensitive) while permitting
// non-Secret resources inside namespaces whose names happen to contain
// "secret" (for example pods in the external-secrets namespace).
func checkK8sPathSegments(segs []string) error {
	rejectSeg := func(seg string) error {
		if isSecretKindOrResource(seg) {
			return fmt.Errorf("%w: Kubernetes Secret access (%q) is strictly prohibited on cluster-ro", ErrForbidden, seg)
		}
		return nil
	}
	rejectRange := func(start int) error {
		for i := start; i < len(segs); i++ {
			if err := rejectSeg(segs[i]); err != nil {
				return err
			}
		}
		return nil
	}
	if len(segs) >= 3 && segs[0] == "api" {
		if err := rejectSeg(segs[1]); err != nil {
			return err
		}
		if segs[2] == "namespaces" && len(segs) >= 5 {
			if err := rejectSeg(segs[4]); err != nil {
				return err
			}
			return rejectRange(6)
		}
		if err := rejectSeg(segs[2]); err != nil {
			return err
		}
		return rejectRange(4)
	}
	if len(segs) >= 4 && segs[0] == "apis" {
		if err := rejectSeg(segs[1]); err != nil {
			return err
		}
		if err := rejectSeg(segs[2]); err != nil {
			return err
		}
		if segs[3] == "namespaces" && len(segs) >= 6 {
			if err := rejectSeg(segs[5]); err != nil {
				return err
			}
			return rejectRange(7)
		}
		if err := rejectSeg(segs[3]); err != nil {
			return err
		}
		return rejectRange(5)
	}
	return rejectRange(0)
}

// isSecretKindOrResource reports whether s names Kubernetes Secret objects
// (case-insensitive, singular or plural, or secret-bearing CRDs).
func isSecretKindOrResource(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return false
	}
	return lower == "secret" || lower == "secrets" || strings.Contains(lower, "secret")
}

func referencesSecret(expr string) bool {
	lower := strings.ToLower(expr)
	return strings.Contains(lower, "secret")
}

// rejectClusterPolicyArgs checks common arguments across all cluster-ro tools
// for forbidden Secret resource kinds or non-GET HTTP verbs before dialing upstream.
func rejectClusterPolicyArgs(args map[string]any) error {
	if err := rejectMutatingMethodArg(args, http.MethodGet); err != nil {
		return err
	}
	for _, key := range []string{"kind", "resource", "involved_kind", "api_resource"} {
		val, err := optString(args, key)
		if err != nil {
			return err
		}
		if isSecretKindOrResource(val) {
			return fmt.Errorf("%w: resource kind %q is strictly prohibited on cluster-ro (Secret reads are forbidden)", ErrForbidden, val)
		}
	}
	if fs, err := optString(args, "field_selector"); err != nil {
		return err
	} else if fs != "" && referencesSecret(fs) {
		return fmt.Errorf("%w: field_selector referencing Secret objects is strictly prohibited on cluster-ro", ErrForbidden)
	}
	return nil
}

func validateK8sObjectName(val, label string) error {
	if val == "" {
		return nil
	}
	if strings.Contains(val, "..") || strings.ContainsAny(val, `/\?#%`+" \t\r\n") {
		return fmt.Errorf("%w: invalid %s %q", ErrForbidden, label, val)
	}
	if isSecretKindOrResource(val) && (label == "kind" || label == "resource") {
		return fmt.Errorf("%w: Secret access is prohibited", ErrForbidden)
	}
	if !reK8sName.MatchString(val) {
		return fmt.Errorf("%w: invalid Kubernetes %s %q", ErrBadArgs, label, val)
	}
	return nil
}

// NewClusterServer constructs the read-only cluster-ro MCP server.
func NewClusterServer(cfg ClusterConfig) (*Server, error) {
	token, err := resolveSecret(cfg.Token, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("kubernetes token: %w", err)
	}
	var baseURL *url.URL
	if strings.TrimSpace(cfg.APIServerURL) != "" {
		u, err := parseHTTPURL(cfg.APIServerURL)
		if err != nil {
			return nil, fmt.Errorf("kubernetes api_server_url: %w", err)
		}
		baseURL = u
	}

	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}

	var baseTransport http.RoundTripper
	if cfg.HTTPClient != nil && cfg.HTTPClient.Transport != nil {
		baseTransport = cfg.HTTPClient.Transport
	} else if strings.TrimSpace(cfg.CAFile) != "" {
		pemBytes, err := os.ReadFile(strings.TrimSpace(cfg.CAFile)) // #nosec G304 -- operator-configured CA bundle
		if err != nil {
			return nil, fmt.Errorf("kubernetes ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("kubernetes ca_file %q: no valid PEM certificates", cfg.CAFile)
		}
		baseTransport = httpx.NewOutboundTransport(httpx.OutboundPolicy{
			AllowPrivateNetworks:  true,
			AllowLoopback:         cfg.allowLoopback,
			ProxyFromEnv:          true,
			DialTimeout:           30 * time.Second,
			KeepAlive:             30 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			IdleConnTimeout:       90 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			MaxIdleConns:          100,
			TLSConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    pool,
			},
		})
	}

	httpClient := &http.Client{
		Timeout:       timeout,
		Transport:     &k8sGuardTransport{base: baseTransport},
		CheckRedirect: sameOriginCheckRedirect,
	}

	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxResponseBytes
	}
	maxRead := max(int64(maxResp)*4, 512<<10)

	redactor := NewRedactor(token)
	cc := &clusterClient{
		baseURL:          baseURL,
		defaultNamespace: strings.TrimSpace(cfg.DefaultNamespace),
		multiTenant:      cfg.MultiTenant,
		tenantNamespaces: cloneStringSliceMap(cfg.TenantNamespaces),
		bearerToken:      token,
		httpClient:       httpClient,
		redactor:         redactor,
		maxReadBytes:     maxRead,
		maxLogBytes:      maxResp,
	}

	tools := []Tool{
		{
			Descriptor: ToolDescriptor{
				Name:        "list_pods",
				Description: "List Kubernetes pods and their readiness/container statuses (read-only; never exposes Secret values).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"namespace":      map[string]any{"type": "string", "description": "Optional Kubernetes namespace; omit for all namespaces or configured default."},
						"all_namespaces": map[string]any{"type": "boolean", "description": "List pods across all namespaces even when default_namespace is configured."},
						"label_selector": map[string]any{"type": "string", "description": "Optional Kubernetes label selector (e.g. app=ao-control)."},
						"field_selector": map[string]any{"type": "string", "description": "Optional Kubernetes field selector (e.g. status.phase=Running)."},
						"limit":          map[string]any{"type": "integer", "description": "Maximum pods to return (default 100, max 500)."},
					},
				},
			},
			Handler: cc.listPods,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "get_pod_logs",
				Description: "Read bounded, redacted logs from a Kubernetes pod container (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"namespace":     map[string]any{"type": "string", "description": "Pod namespace (uses default_namespace if configured)."},
						"pod":           map[string]any{"type": "string", "description": "Pod name."},
						"container":     map[string]any{"type": "string", "description": "Optional container name."},
						"tail_lines":    map[string]any{"type": "integer", "description": "Number of trailing log lines (default 200, max 2000)."},
						"since_seconds": map[string]any{"type": "integer", "description": "Optional relative lookback window in seconds."},
						"previous":      map[string]any{"type": "boolean", "description": "Read logs from previous terminated container instance."},
						"timestamps":    map[string]any{"type": "boolean", "description": "Include RFC3339 timestamps on each log line."},
					},
					"required": []string{"pod"},
				},
			},
			Handler: cc.getPodLogs,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_events",
				Description: "List non-Secret Kubernetes cluster events (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"namespace":      map[string]any{"type": "string", "description": "Optional namespace filter."},
						"all_namespaces": map[string]any{"type": "boolean", "description": "List events across all namespaces."},
						"involved_kind":  map[string]any{"type": "string", "description": "Optional involvedObject.kind filter (Secret is strictly prohibited)."},
						"involved_name":  map[string]any{"type": "string", "description": "Optional involvedObject.name filter."},
						"field_selector": map[string]any{"type": "string", "description": "Optional Kubernetes fieldSelector."},
						"limit":          map[string]any{"type": "integer", "description": "Maximum events to return (default 100, max 500)."},
					},
				},
			},
			Handler: cc.listEvents,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "list_kustomizations",
				Description: "List Flux Kustomization reconciliation status objects (read-only).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"namespace":      map[string]any{"type": "string", "description": "Optional namespace filter."},
						"all_namespaces": map[string]any{"type": "boolean", "description": "List Kustomizations across all namespaces."},
						"label_selector": map[string]any{"type": "string", "description": "Optional Kubernetes label selector."},
						"limit":          map[string]any{"type": "integer", "description": "Maximum Kustomizations to return (default 100, max 500)."},
					},
				},
			},
			Handler: cc.listKustomizations,
		},
		{
			Descriptor: ToolDescriptor{
				Name:        "get_workload_health",
				Description: "Inspect readiness and health of allowlisted non-Secret Kubernetes workloads (Deployment, StatefulSet, DaemonSet, Job, CronJob, ReplicaSet, Pod).",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"kind":           map[string]any{"type": "string", "description": "Workload kind: deployment, statefulset, daemonset, job, cronjob, replicaset, or pod. Secret is strictly prohibited."},
						"namespace":      map[string]any{"type": "string", "description": "Optional namespace filter."},
						"all_namespaces": map[string]any{"type": "boolean", "description": "Inspect across all namespaces."},
						"name":           map[string]any{"type": "string", "description": "Optional workload name to inspect a single object."},
						"label_selector": map[string]any{"type": "string", "description": "Optional Kubernetes label selector."},
						"limit":          map[string]any{"type": "integer", "description": "Maximum workloads to return when listing (default 100, max 500)."},
					},
					"required": []string{"kind"},
				},
			},
			Handler: cc.getWorkloadHealth,
		},
	}

	return NewServer(ServerOptions{
		Name:             ServerNameCluster,
		Version:          "1",
		Instructions:     "Read-only Kubernetes cluster observability server. Strictly HTTP GET only; Kubernetes Secret resources are unconditionally refused.",
		Authenticator:    cfg.Authenticator,
		MultiTenant:      cfg.MultiTenant,
		DefaultTenantID:  cfg.DefaultTenantID,
		Redactor:         redactor,
		MaxRequestBytes:  cfg.MaxRequestBytes,
		MaxResponseBytes: maxResp,
		RequestTimeout:   timeout,
		Logger:           cfg.Logger,
	}, tools), nil
}

func (c *clusterClient) unconfiguredResult() map[string]any {
	return map[string]any{
		"configured": false,
		"available":  false,
		"backend":    "kubernetes",
		"message":    "kubernetes API server is not configured",
	}
}

func (c *clusterClient) resolveNamespace(id Identity, args map[string]any, required bool) (string, error) {
	ns, err := optString(args, "namespace")
	if err != nil {
		return "", err
	}
	allNS, err := optBool(args, "all_namespaces")
	if err != nil {
		return "", err
	}
	if c.multiTenant {
		tid := strings.TrimSpace(id.TenantID)
		if tid == "" {
			return "", fmt.Errorf("%w: verified tenant_id is required on cluster-ro in multi-tenant mode", ErrForbidden)
		}
		allowed := c.tenantNamespaces[tid]
		if len(allowed) == 0 {
			return "", fmt.Errorf("%w: no Kubernetes namespaces configured for tenant %q", ErrForbidden, tid)
		}
		if allNS {
			return "", fmt.Errorf("%w: all_namespaces is forbidden in multi-tenant mode", ErrForbidden)
		}
		if ns == "" {
			ns = allowed[0]
		} else if !containsCaseFold(allowed, ns) {
			return "", fmt.Errorf("%w: namespace %q is not allowed for tenant %q", ErrForbidden, ns, tid)
		}
	} else if ns == "" && !allNS {
		ns = c.defaultNamespace
	}
	if required && ns == "" {
		return "", fmt.Errorf("%w: missing required %q", ErrBadArgs, "namespace")
	}
	if err := validateK8sObjectName(ns, "namespace"); err != nil {
		return "", err
	}
	return ns, nil
}

func (c *clusterClient) doGetRaw(ctx context.Context, apiPath string, query url.Values, maxBytes int64) ([]byte, bool, error) {
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + apiPath
	u.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Accept", "application/json, text/plain")
	if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			return nil, false, err
		}
		return nil, false, fmt.Errorf("kubernetes API request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, truncated, err := readBoundedBody(resp.Body, maxBytes)
	if err != nil {
		return nil, false, fmt.Errorf("read kubernetes response: %w", err)
	}
	if resp.StatusCode >= 400 {
		snippet := strings.TrimSpace(string(raw))
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return nil, false, fmt.Errorf("kubernetes API returned HTTP %d: %s", resp.StatusCode, c.redactor.String(snippet))
	}
	return raw, truncated, nil
}

func (c *clusterClient) doGetJSON(ctx context.Context, apiPath string, query url.Values, dst any) error {
	raw, _, err := c.doGetRaw(ctx, apiPath, query, c.maxReadBytes)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("kubernetes API returned invalid JSON: %w", err)
	}
	return nil
}

type k8sObjectMeta struct {
	Name              string            `json:"name"`
	Namespace         string            `json:"namespace"`
	CreationTimestamp string            `json:"creationTimestamp"`
	Labels            map[string]string `json:"labels"`
}

type k8sPod struct {
	Metadata k8sObjectMeta `json:"metadata"`
	Spec     struct {
		NodeName string `json:"nodeName"`
	} `json:"spec"`
	Status struct {
		Phase             string `json:"phase"`
		PodIP             string `json:"podIP"`
		StartTime         string `json:"startTime"`
		Reason            string `json:"reason"`
		Message           string `json:"message"`
		ContainerStatuses []struct {
			Name         string         `json:"name"`
			Image        string         `json:"image"`
			Ready        bool           `json:"ready"`
			RestartCount int            `json:"restartCount"`
			State        map[string]any `json:"state"`
		} `json:"containerStatuses"`
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
	} `json:"status"`
}

type k8sPodList struct {
	Items []k8sPod `json:"items"`
}

func (c *clusterClient) listPods(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectClusterPolicyArgs(args); err != nil {
		return nil, err
	}
	ns, err := c.resolveNamespace(id, args, false)
	if err != nil {
		return nil, err
	}
	labelSel, err := optString(args, "label_selector")
	if err != nil {
		return nil, err
	}
	fieldSel, err := optString(args, "field_selector")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	apiPath := "/api/v1/pods"
	if ns != "" {
		apiPath = "/api/v1/namespaces/" + url.PathEscape(ns) + "/pods"
	}
	q := url.Values{}
	if labelSel != "" {
		q.Set("labelSelector", labelSel)
	}
	if fieldSel != "" {
		q.Set("fieldSelector", fieldSel)
	}
	q.Set("limit", strconv.Itoa(limit))

	var list k8sPodList
	if err := c.doGetJSON(ctx, apiPath, q, &list); err != nil {
		return nil, err
	}

	pods := make([]map[string]any, 0, len(list.Items))
	for _, p := range list.Items {
		if len(pods) >= limit {
			break
		}
		pods = append(pods, summarizePod(p))
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"namespace":  ns,
		"pods":       pods,
		"total":      len(list.Items),
		"truncated":  len(list.Items) > len(pods),
	}, nil
}

func summarizePod(p k8sPod) map[string]any {
	readyCount := 0
	restarts := 0
	containers := make([]map[string]any, 0, len(p.Status.ContainerStatuses))
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Ready {
			readyCount++
		}
		restarts += cs.RestartCount
		containers = append(containers, map[string]any{
			"name":          cs.Name,
			"image":         cs.Image,
			"ready":         cs.Ready,
			"restart_count": cs.RestartCount,
			"state":         cs.State,
		})
	}
	return map[string]any{
		"name":       p.Metadata.Name,
		"namespace":  p.Metadata.Namespace,
		"phase":      p.Status.Phase,
		"node_name":  p.Spec.NodeName,
		"pod_ip":     p.Status.PodIP,
		"start_time": p.Status.StartTime,
		"ready":      fmt.Sprintf("%d/%d", readyCount, len(p.Status.ContainerStatuses)),
		"restarts":   restarts,
		"containers": containers,
		"labels":     p.Metadata.Labels,
	}
}

func (c *clusterClient) getPodLogs(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectClusterPolicyArgs(args); err != nil {
		return nil, err
	}
	pod, err := reqString(args, "pod")
	if err != nil {
		return nil, err
	}
	if err := validateK8sObjectName(pod, "pod"); err != nil {
		return nil, err
	}
	ns, err := c.resolveNamespace(id, args, true)
	if err != nil {
		return nil, err
	}
	container, err := optString(args, "container")
	if err != nil {
		return nil, err
	}
	if err := validateK8sObjectName(container, "container"); err != nil {
		return nil, err
	}
	tailLines, err := optInt(args, "tail_lines", 200, 1, 2000)
	if err != nil {
		return nil, err
	}
	sinceSec, err := optInt(args, "since_seconds", 0, 0, 86400*7)
	if err != nil {
		return nil, err
	}
	previous, err := optBool(args, "previous")
	if err != nil {
		return nil, err
	}
	timestamps, err := optBool(args, "timestamps")
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	apiPath := "/api/v1/namespaces/" + url.PathEscape(ns) + "/pods/" + url.PathEscape(pod) + "/log"
	q := url.Values{}
	q.Set("tailLines", strconv.Itoa(tailLines))
	q.Set("limitBytes", strconv.Itoa(c.maxLogBytes))
	if container != "" {
		q.Set("container", container)
	}
	if sinceSec > 0 {
		q.Set("sinceSeconds", strconv.Itoa(sinceSec))
	}
	if previous {
		q.Set("previous", "true")
	}
	if timestamps {
		q.Set("timestamps", "true")
	}

	raw, truncated, err := c.doGetRaw(ctx, apiPath, q, int64(c.maxLogBytes))
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"namespace":  ns,
		"pod":        pod,
		"container":  container,
		"logs":       string(raw),
		"truncated":  truncated,
	}, nil
}

type k8sEventList struct {
	Items []struct {
		Metadata       k8sObjectMeta `json:"metadata"`
		Type           string        `json:"type"`
		Reason         string        `json:"reason"`
		Message        string        `json:"message"`
		Count          int           `json:"count"`
		FirstTimestamp string        `json:"firstTimestamp"`
		LastTimestamp  string        `json:"lastTimestamp"`
		InvolvedObject struct {
			Kind      string `json:"kind"`
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"involvedObject"`
	} `json:"items"`
}

func (c *clusterClient) listEvents(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectClusterPolicyArgs(args); err != nil {
		return nil, err
	}
	ns, err := c.resolveNamespace(id, args, false)
	if err != nil {
		return nil, err
	}
	involvedKind, err := optString(args, "involved_kind")
	if err != nil {
		return nil, err
	}
	involvedName, err := optString(args, "involved_name")
	if err != nil {
		return nil, err
	}
	fieldSel, err := optString(args, "field_selector")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	var selectors []string
	if fieldSel != "" {
		selectors = append(selectors, fieldSel)
	}
	if involvedKind != "" {
		selectors = append(selectors, "involvedObject.kind="+involvedKind)
	}
	if involvedName != "" {
		selectors = append(selectors, "involvedObject.name="+involvedName)
	}

	apiPath := "/api/v1/events"
	if ns != "" {
		apiPath = "/api/v1/namespaces/" + url.PathEscape(ns) + "/events"
	}
	q := url.Values{}
	if len(selectors) > 0 {
		q.Set("fieldSelector", strings.Join(selectors, ","))
	}
	q.Set("limit", strconv.Itoa(limit))

	var list k8sEventList
	if err := c.doGetJSON(ctx, apiPath, q, &list); err != nil {
		return nil, err
	}

	events := make([]map[string]any, 0, len(list.Items))
	filteredSecrets := 0
	for _, ev := range list.Items {
		// Defense in depth: never return events referencing Secret objects.
		if isSecretKindOrResource(ev.InvolvedObject.Kind) {
			filteredSecrets++
			continue
		}
		if len(events) >= limit {
			break
		}
		events = append(events, map[string]any{
			"name":            ev.Metadata.Name,
			"namespace":       ev.Metadata.Namespace,
			"type":            ev.Type,
			"reason":          ev.Reason,
			"message":         ev.Message,
			"count":           ev.Count,
			"first_timestamp": ev.FirstTimestamp,
			"last_timestamp":  ev.LastTimestamp,
			"involved_object": map[string]any{
				"kind":      ev.InvolvedObject.Kind,
				"name":      ev.InvolvedObject.Name,
				"namespace": ev.InvolvedObject.Namespace,
			},
		})
	}
	return map[string]any{
		"configured":       true,
		"available":        true,
		"namespace":        ns,
		"events":           events,
		"total":            len(list.Items) - filteredSecrets,
		"filtered_secrets": filteredSecrets,
		"truncated":        (len(list.Items) - filteredSecrets) > len(events),
	}, nil
}

type k8sKustomizationList struct {
	Items []struct {
		Metadata k8sObjectMeta `json:"metadata"`
		Spec     struct {
			Path      string `json:"path"`
			Interval  string `json:"interval"`
			Prune     bool   `json:"prune"`
			Suspend   bool   `json:"suspend"`
			SourceRef struct {
				Kind      string `json:"kind"`
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"sourceRef"`
		} `json:"spec"`
		Status struct {
			LastAppliedRevision   string `json:"lastAppliedRevision"`
			LastAttemptedRevision string `json:"lastAttemptedRevision"`
			Conditions            []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

func (c *clusterClient) listKustomizations(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectClusterPolicyArgs(args); err != nil {
		return nil, err
	}
	ns, err := c.resolveNamespace(id, args, false)
	if err != nil {
		return nil, err
	}
	labelSel, err := optString(args, "label_selector")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	apiPath := "/apis/kustomize.toolkit.fluxcd.io/v1/kustomizations"
	if ns != "" {
		apiPath = "/apis/kustomize.toolkit.fluxcd.io/v1/namespaces/" + url.PathEscape(ns) + "/kustomizations"
	}
	q := url.Values{}
	if labelSel != "" {
		q.Set("labelSelector", labelSel)
	}
	q.Set("limit", strconv.Itoa(limit))

	var list k8sKustomizationList
	if err := c.doGetJSON(ctx, apiPath, q, &list); err != nil {
		return nil, err
	}

	items := make([]map[string]any, 0, len(list.Items))
	for _, ks := range list.Items {
		if len(items) >= limit {
			break
		}
		readyStatus, readyReason, readyMsg := "Unknown", "", ""
		for _, cond := range ks.Status.Conditions {
			if cond.Type == "Ready" {
				readyStatus = cond.Status
				readyReason = cond.Reason
				readyMsg = cond.Message
				break
			}
		}
		items = append(items, map[string]any{
			"name":                    ks.Metadata.Name,
			"namespace":               ks.Metadata.Namespace,
			"path":                    ks.Spec.Path,
			"interval":                ks.Spec.Interval,
			"prune":                   ks.Spec.Prune,
			"suspend":                 ks.Spec.Suspend,
			"ready":                   readyStatus,
			"reason":                  readyReason,
			"message":                 readyMsg,
			"last_applied_revision":   ks.Status.LastAppliedRevision,
			"last_attempted_revision": ks.Status.LastAttemptedRevision,
			"source_ref": map[string]any{
				"kind":      ks.Spec.SourceRef.Kind,
				"name":      ks.Spec.SourceRef.Name,
				"namespace": ks.Spec.SourceRef.Namespace,
			},
		})
	}
	return map[string]any{
		"configured":     true,
		"available":      true,
		"namespace":      ns,
		"kustomizations": items,
		"total":          len(list.Items),
		"truncated":      len(list.Items) > len(items),
	}, nil
}

type workloadRoute struct {
	canonicalKind string
	apiPrefix     string
	plural        string
}

var allowedWorkloadRoutes = map[string]workloadRoute{
	"deployment":   {canonicalKind: "Deployment", apiPrefix: "/apis/apps/v1", plural: "deployments"},
	"deployments":  {canonicalKind: "Deployment", apiPrefix: "/apis/apps/v1", plural: "deployments"},
	"statefulset":  {canonicalKind: "StatefulSet", apiPrefix: "/apis/apps/v1", plural: "statefulsets"},
	"statefulsets": {canonicalKind: "StatefulSet", apiPrefix: "/apis/apps/v1", plural: "statefulsets"},
	"daemonset":    {canonicalKind: "DaemonSet", apiPrefix: "/apis/apps/v1", plural: "daemonsets"},
	"daemonsets":   {canonicalKind: "DaemonSet", apiPrefix: "/apis/apps/v1", plural: "daemonsets"},
	"replicaset":   {canonicalKind: "ReplicaSet", apiPrefix: "/apis/apps/v1", plural: "replicasets"},
	"replicasets":  {canonicalKind: "ReplicaSet", apiPrefix: "/apis/apps/v1", plural: "replicasets"},
	"job":          {canonicalKind: "Job", apiPrefix: "/apis/batch/v1", plural: "jobs"},
	"jobs":         {canonicalKind: "Job", apiPrefix: "/apis/batch/v1", plural: "jobs"},
	"cronjob":      {canonicalKind: "CronJob", apiPrefix: "/apis/batch/v1", plural: "cronjobs"},
	"cronjobs":     {canonicalKind: "CronJob", apiPrefix: "/apis/batch/v1", plural: "cronjobs"},
	"pod":          {canonicalKind: "Pod", apiPrefix: "/api/v1", plural: "pods"},
	"pods":         {canonicalKind: "Pod", apiPrefix: "/api/v1", plural: "pods"},
}

type k8sWorkloadObj struct {
	Kind     string        `json:"kind"`
	Metadata k8sObjectMeta `json:"metadata"`
	Spec     struct {
		Replicas *int `json:"replicas"`
		Suspend  bool `json:"suspend"`
	} `json:"spec"`
	Status struct {
		Phase                  string `json:"phase"`
		Replicas               int    `json:"replicas"`
		ReadyReplicas          int    `json:"readyReplicas"`
		AvailableReplicas      int    `json:"availableReplicas"`
		UnavailableReplicas    int    `json:"unavailableReplicas"`
		UpdatedReplicas        int    `json:"updatedReplicas"`
		DesiredNumberScheduled int    `json:"desiredNumberScheduled"`
		NumberReady            int    `json:"numberReady"`
		NumberAvailable        int    `json:"numberAvailable"`
		NumberUnavailable      int    `json:"numberUnavailable"`
		Active                 int    `json:"active"`
		Succeeded              int    `json:"succeeded"`
		Failed                 int    `json:"failed"`
		Conditions             []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
	} `json:"status"`
}

func (c *clusterClient) getWorkloadHealth(ctx context.Context, id Identity, args map[string]any) (any, error) {
	if err := rejectClusterPolicyArgs(args); err != nil {
		return nil, err
	}
	rawKind, err := reqString(args, "kind")
	if err != nil {
		return nil, err
	}
	if isSecretKindOrResource(rawKind) {
		return nil, fmt.Errorf("%w: resource kind %q is strictly prohibited on cluster-ro", ErrForbidden, rawKind)
	}
	route, ok := allowedWorkloadRoutes[strings.ToLower(rawKind)]
	if !ok {
		return nil, fmt.Errorf("%w: unsupported workload kind %q (allowed: deployment, statefulset, daemonset, replicaset, job, cronjob, pod)", ErrBadArgs, rawKind)
	}
	name, err := optString(args, "name")
	if err != nil {
		return nil, err
	}
	if err := validateK8sObjectName(name, "name"); err != nil {
		return nil, err
	}
	ns, err := c.resolveNamespace(id, args, name != "")
	if err != nil {
		return nil, err
	}
	labelSel, err := optString(args, "label_selector")
	if err != nil {
		return nil, err
	}
	limit, err := optInt(args, "limit", 100, 1, 500)
	if err != nil {
		return nil, err
	}
	if c.baseURL == nil {
		return c.unconfiguredResult(), nil
	}

	var apiPath string
	if ns != "" {
		apiPath = route.apiPrefix + "/namespaces/" + url.PathEscape(ns) + "/" + route.plural
		if name != "" {
			apiPath += "/" + url.PathEscape(name)
		}
	} else {
		apiPath = route.apiPrefix + "/" + route.plural
	}

	q := url.Values{}
	if name == "" {
		if labelSel != "" {
			q.Set("labelSelector", labelSel)
		}
		q.Set("limit", strconv.Itoa(limit))
	}

	if name != "" {
		var obj k8sWorkloadObj
		if err := c.doGetJSON(ctx, apiPath, q, &obj); err != nil {
			return nil, err
		}
		return map[string]any{
			"configured": true,
			"available":  true,
			"kind":       route.canonicalKind,
			"namespace":  ns,
			"workloads":  []map[string]any{summarizeWorkload(route.canonicalKind, obj)},
			"total":      1,
			"truncated":  false,
		}, nil
	}

	var list struct {
		Items []k8sWorkloadObj `json:"items"`
	}
	if err := c.doGetJSON(ctx, apiPath, q, &list); err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(list.Items))
	for _, obj := range list.Items {
		if len(items) >= limit {
			break
		}
		items = append(items, summarizeWorkload(route.canonicalKind, obj))
	}
	return map[string]any{
		"configured": true,
		"available":  true,
		"kind":       route.canonicalKind,
		"namespace":  ns,
		"workloads":  items,
		"total":      len(list.Items),
		"truncated":  len(list.Items) > len(items),
	}, nil
}

func summarizeWorkload(kind string, obj k8sWorkloadObj) map[string]any {
	desired := obj.Status.Replicas
	if obj.Spec.Replicas != nil {
		desired = *obj.Spec.Replicas
	}
	ready := obj.Status.ReadyReplicas
	available := obj.Status.AvailableReplicas
	unavailable := obj.Status.UnavailableReplicas

	var healthy bool
	switch kind {
	case "DaemonSet":
		desired = obj.Status.DesiredNumberScheduled
		ready = obj.Status.NumberReady
		available = obj.Status.NumberAvailable
		unavailable = obj.Status.NumberUnavailable
		healthy = desired == 0 || (ready >= desired && unavailable == 0)
	case "Job":
		healthy = obj.Status.Failed == 0 && (obj.Status.Succeeded > 0 || obj.Status.Active > 0)
	case "CronJob":
		healthy = !obj.Spec.Suspend
	case "Pod":
		healthy = obj.Status.Phase == "Running" || obj.Status.Phase == "Succeeded"
	default:
		healthy = desired == 0 || (ready >= desired && unavailable == 0)
	}

	conds := make([]map[string]any, 0, len(obj.Status.Conditions))
	for _, cond := range obj.Status.Conditions {
		conds = append(conds, map[string]any{
			"type":    cond.Type,
			"status":  cond.Status,
			"reason":  cond.Reason,
			"message": cond.Message,
		})
	}
	return map[string]any{
		"kind":        kind,
		"name":        obj.Metadata.Name,
		"namespace":   obj.Metadata.Namespace,
		"healthy":     healthy,
		"desired":     desired,
		"ready":       ready,
		"available":   available,
		"unavailable": unavailable,
		"updated":     obj.Status.UpdatedReplicas,
		"active":      obj.Status.Active,
		"succeeded":   obj.Status.Succeeded,
		"failed":      obj.Status.Failed,
		"phase":       obj.Status.Phase,
		"conditions":  conds,
	}
}
