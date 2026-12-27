package romcp

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestClusterRO_MCPFlowAndAllTools(t *testing.T) {
	const k8sToken = "k8s-sa-bearer-secret-token-777"
	var mu sync.Mutex
	var methods []string
	var lastAuth string

	fakeK8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		methods = append(methods, r.Method)
		lastAuth = r.Header.Get("Authorization")
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/namespaces/factory/pods":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "ao-control-0", "namespace": "factory", "labels": map[string]any{"app": "ao-control"}},
						"spec": map[string]any{
							"nodeName": "talos-w1",
							// Ensure raw container env secrets are never projected into output.
							"containers": []any{
								map[string]any{
									"name": "ao-control",
									"env":  []any{map[string]any{"name": "DB_PASSWORD", "value": "raw-pod-env-secret"}},
								},
							},
						},
						"status": map[string]any{
							"phase": "Running",
							"podIP": "10.244.1.12",
							"containerStatuses": []any{
								map[string]any{"name": "ao-control", "image": "zot/ao-control:v1", "ready": true, "restartCount": 1},
							},
						},
					},
				},
			})
		case "/api/v1/namespaces/factory/pods/ao-control-0/log":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("line1 ok\nline2 Authorization: Bearer super-secret-jwt-token\nline3 leaked=" + k8sToken + "\nline4 api_key=sk-ant-998877665544\n"))
		case "/api/v1/namespaces/external-secrets/pods":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "external-secrets-0", "namespace": "external-secrets"},
						"status":   map[string]any{"phase": "Running"},
					},
				},
			})
		case "/api/v1/namespaces/factory/events":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata":       map[string]any{"name": "ev-pod-1", "namespace": "factory"},
						"type":           "Normal",
						"reason":         "Started",
						"message":        "Started container ao-control",
						"count":          1,
						"involvedObject": map[string]any{"kind": "Pod", "name": "ao-control-0", "namespace": "factory"},
					},
					map[string]any{
						"metadata":       map[string]any{"name": "ev-secret-1", "namespace": "factory"},
						"type":           "Warning",
						"reason":         "SyncError",
						"message":        "Secret db-creds failed",
						"count":          2,
						"involvedObject": map[string]any{"kind": "Secret", "name": "db-creds", "namespace": "factory"},
					},
				},
			})
		case "/apis/kustomize.toolkit.fluxcd.io/v1/namespaces/flux-system/kustomizations":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "apps", "namespace": "flux-system"},
						"spec": map[string]any{
							"path":      "./clusters/prod/apps",
							"interval":  "5m",
							"prune":     true,
							"suspend":   false,
							"sourceRef": map[string]any{"kind": "GitRepository", "name": "flux-system", "namespace": "flux-system"},
						},
						"status": map[string]any{
							"lastAppliedRevision": "main@sha1:abc123",
							"conditions": []any{
								map[string]any{"type": "Ready", "status": "True", "reason": "ReconciliationSucceeded", "message": "Applied revision"},
							},
						},
					},
				},
			})
		case "/apis/apps/v1/namespaces/factory/deployments/ao-control":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"kind":     "Deployment",
				"metadata": map[string]any{"name": "ao-control", "namespace": "factory"},
				"spec":     map[string]any{"replicas": 2},
				"status": map[string]any{
					"replicas":            2,
					"readyReplicas":       2,
					"availableReplicas":   2,
					"unavailableReplicas": 0,
					"updatedReplicas":     2,
				},
			})
		default:
			http.Error(w, "unexpected k8s path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer fakeK8s.Close()

	auth := newTestAuth()
	srv, err := NewClusterServer(ClusterConfig{
		APIServerURL:     fakeK8s.URL,
		Token:            secret.New(k8sToken),
		DefaultNamespace: "factory",
		TenantNamespaces: map[string][]string{"tenant-test": {"factory", "flux-system", "external-secrets"}},
		Authenticator:    auth.authenticator(),
		HTTPClient:       fakeK8s.Client(),
	})
	if err != nil {
		t.Fatalf("NewClusterServer: %v", err)
	}

	// initialize & tools/list
	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("tools/list failed: status=%d err=%+v", rec.Code, rpc.Error)
	}
	toolsRaw := rpc.Result.(map[string]any)["tools"].([]any)
	names := map[string]bool{}
	for _, item := range toolsRaw {
		names[item.(map[string]any)["name"].(string)] = true
	}
	for _, want := range []string{"list_pods", "get_pod_logs", "list_events", "list_kustomizations", "get_workload_health"} {
		if !names[want] {
			t.Errorf("cluster-ro missing tool %q", want)
		}
	}

	// 1. list_pods
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_pods", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_pods status=%d", rec.Code)
	}
	parsed, rawText, isErr := decodeToolResult(t, rpc)
	if isErr || len(parsed["pods"].([]any)) != 1 {
		t.Fatalf("list_pods unexpected: isErr=%v body=%s", isErr, rawText)
	}
	if strings.Contains(rawText, "raw-pod-env-secret") || strings.Contains(rawText, k8sToken) {
		t.Errorf("list_pods leaked secret material: %s", rawText)
	}

	// 2. get_pod_logs — verifies redaction of Bearer, k8s token, and API key
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "get_pod_logs", "arguments": map[string]any{"pod": "ao-control-0", "tail_lines": 50}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("get_pod_logs status=%d", rec.Code)
	}
	_, rawText, isErr = decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("get_pod_logs error: %s", rawText)
	}
	for _, secret := range []string{k8sToken, "super-secret-jwt-token", "sk-ant-998877665544"} {
		if strings.Contains(rawText, secret) {
			t.Errorf("get_pod_logs leaked %q in %s", secret, rawText)
		}
	}

	// 3. list_events — verifies Secret-involved events are filtered out
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_events", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_events status=%d", rec.Code)
	}
	parsed, rawText, isErr = decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("list_events error: %s", rawText)
	}
	if len(parsed["events"].([]any)) != 1 || parsed["filtered_secrets"].(float64) != 1 {
		t.Errorf("expected 1 non-secret event and 1 filtered secret event: %s", rawText)
	}
	if strings.Contains(rawText, "db-creds") {
		t.Errorf("list_events leaked Secret event: %s", rawText)
	}

	// 4. list_kustomizations
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_kustomizations", "arguments": map[string]any{"namespace": "flux-system"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_kustomizations status=%d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || len(parsed["kustomizations"].([]any)) != 1 {
		t.Fatalf("list_kustomizations unexpected: %+v", parsed)
	}

	// 5. get_workload_health
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params":  map[string]any{"name": "get_workload_health", "arguments": map[string]any{"kind": "Deployment", "name": "ao-control"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("get_workload_health status=%d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("get_workload_health error: %+v", parsed)
	}
	wl := parsed["workloads"].([]any)[0].(map[string]any)
	if wl["healthy"] != true || wl["ready"].(float64) != 2 {
		t.Errorf("workload health = %+v, want healthy=true ready=2", wl)
	}

	// 6. Non-Secret resource (pods) inside a namespace named "external-secrets" is allowed.
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_pods", "arguments": map[string]any{"namespace": "external-secrets"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_pods in external-secrets namespace status=%d body=%s", rec.Code, rec.Body.String())
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || len(parsed["pods"].([]any)) != 1 {
		t.Fatalf("list_pods in external-secrets namespace unexpected: isErr=%v parsed=%+v", isErr, parsed)
	}

	// Verify strictly HTTP GET was sent to Kubernetes API and server-side Bearer token was injected.
	mu.Lock()
	defer mu.Unlock()
	if len(methods) != 6 {
		t.Errorf("k8s request count = %d, want 6", len(methods))
	}
	for _, m := range methods {
		if m != http.MethodGet {
			t.Errorf("k8s saw non-GET method %q", m)
		}
	}
	if lastAuth != "Bearer "+k8sToken {
		t.Errorf("k8s auth header = %q, want Bearer token", lastAuth)
	}
}

func TestClusterRO_SecretAndMutatingVerbHardRefusals(t *testing.T) {
	var k8sHits atomic.Int32
	fakeK8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		k8sHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer fakeK8s.Close()

	auth := newTestAuth()
	srv, err := NewClusterServer(ClusterConfig{
		APIServerURL:     fakeK8s.URL,
		Token:            secret.New("k8s-secret-token"),
		DefaultNamespace: "default",
		Authenticator:    auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewClusterServer: %v", err)
	}

	// Scoped token allowed only for openobserve-ro must get 403 on cluster-ro.
	rec, _ := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "scoped-oo-only", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("cross-server scoped token status = %d, want 403", rec.Code)
	}

	// Case-insensitive Secret resource kinds & mutating verbs refused fail-closed (403).
	refusedCalls := []struct {
		name string
		tool string
		args map[string]any
	}{
		{"kind Secret", "get_workload_health", map[string]any{"kind": "Secret"}},
		{"kind secrets lowercase", "get_workload_health", map[string]any{"kind": "secrets"}},
		{"kind SECRETS uppercase", "get_workload_health", map[string]any{"kind": "SECRETS"}},
		{"kind SeCrEtS mixed case", "get_workload_health", map[string]any{"kind": "SeCrEtS"}},
		{"kind ExternalSecret", "get_workload_health", map[string]any{"kind": "ExternalSecret"}},
		{"events involved_kind Secret", "list_events", map[string]any{"involved_kind": "Secret"}},
		{"events field_selector secret", "list_events", map[string]any{"field_selector": "involvedObject.kind=secrets"}},
		{"list_pods with secret resource arg", "list_pods", map[string]any{"resource": "Secrets"}},
		{"mutating method DELETE", "list_pods", map[string]any{"method": "DELETE"}},
		{"mutating method POST", "get_workload_health", map[string]any{"kind": "Deployment", "method": "POST"}},
		{"mutating method PATCH", "list_kustomizations", map[string]any{"http_method": "PATCH"}},
		{"mutating method PUT", "get_pod_logs", map[string]any{"pod": "p1", "verb": "PUT"}},
		{"namespace path traversal", "list_pods", map[string]any{"namespace": "../secrets"}},
	}
	for _, tc := range refusedCalls {
		t.Run(tc.name, func(t *testing.T) {
			rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/call",
				"params":  map[string]any{"name": tc.tool, "arguments": tc.args},
			})
			if rec.Code != http.StatusForbidden || rpc.Error == nil {
				t.Errorf("%s: status=%d rpcErr=%+v, want 403 forbidden", tc.name, rec.Code, rpc.Error)
			}
		})
	}

	// Direct transport guard check: non-GET verbs & secret paths (including URL-encoded)
	tr := &k8sGuardTransport{base: http.DefaultTransport}
	for _, reqSpec := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/secrets"},
		{http.MethodGet, "/api/v1/namespaces/default/secrets"},
		{http.MethodGet, "/api/v1/namespaces/default/SeCrEtS/db"},
		{http.MethodGet, "/api/v1/namespaces/default/%73ecrets"},
		{http.MethodGet, "/apis/external-secrets.io/v1beta1/externalsecrets"},
		{http.MethodGet, "/api/v1/events?fieldSelector=involvedObject.kind=Secret"},
		{http.MethodPost, "/api/v1/namespaces/default/pods"},
		{http.MethodPut, "/api/v1/namespaces/default/pods/p1"},
		{http.MethodPatch, "/apis/apps/v1/namespaces/default/deployments/d1"},
		{http.MethodDelete, "/api/v1/namespaces/default/pods/p1"},
	} {
		req, _ := http.NewRequestWithContext(context.Background(), reqSpec.method, fakeK8s.URL+reqSpec.path, nil)
		resp, err := tr.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Errorf("k8s transport allowed %s %s, want ErrForbidden", reqSpec.method, reqSpec.path)
		}
	}

	if k8sHits.Load() != 0 {
		t.Fatalf("fake Kubernetes API received %d requests on refused calls, want 0", k8sHits.Load())
	}
}

func TestClusterRO_LogTruncationTLSCAAndUnconfigured(t *testing.T) {
	// 1. TLS server verified via CAFile + oversized log truncation
	tlsK8s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/namespaces/default/pods/chatty/log" {
			_, _ = w.Write([]byte(strings.Repeat("0123456789abcdef\n", 200)))
			return
		}
		http.NotFound(w, r)
	}))
	defer tlsK8s.Close()

	caFile := filepath.Join(t.TempDir(), "k8s-ca.crt")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsK8s.Certificate().Raw})
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	auth := newTestAuth()
	const maxBytes = 400
	srv, err := NewClusterServer(ClusterConfig{
		APIServerURL:     tlsK8s.URL,
		CAFile:           caFile,
		DefaultNamespace: "default",
		TenantNamespaces: map[string][]string{"tenant-test": {"default"}},
		MaxResponseBytes: maxBytes,
		Authenticator:    auth.authenticator(),
		allowLoopback:    true,
	})
	if err != nil {
		t.Fatalf("NewClusterServer TLS: %v", err)
	}

	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "get_pod_logs", "arguments": map[string]any{"pod": "chatty"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("get_pod_logs TLS status=%d body=%s", rec.Code, rec.Body.String())
	}
	parsed, text, isErr := decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("get_pod_logs TLS error: %s", text)
	}
	if len(text) > maxBytes {
		t.Errorf("log response bytes=%d exceeds maxBytes=%d", len(text), maxBytes)
	}
	if parsed["truncated"] != true {
		t.Errorf("expected truncated=true, got %+v", parsed)
	}
	if logsVal, ok := parsed["logs"].(string); !ok || len(logsVal) == 0 {
		t.Errorf("expected non-empty structured truncated logs field, got %+v", parsed)
	}

	// 2. Unconfigured cluster-ro degrades gracefully while still refusing Secret reads.
	unconf, err := NewClusterServer(ClusterConfig{
		TenantNamespaces: map[string][]string{"tenant-test": {"default"}},
		Authenticator:    auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewClusterServer unconfigured: %v", err)
	}
	rec, rpc = doMCPRequest(t, unconf, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_pods", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("unconfigured list_pods status=%d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || parsed["configured"] != false {
		t.Errorf("unconfigured result = %+v, want configured=false", parsed)
	}
	rec, _ = doMCPRequest(t, unconf, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "get_workload_health", "arguments": map[string]any{"kind": "Secrets"}},
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("unconfigured Secret read status=%d, want 403", rec.Code)
	}
}

func TestClusterRO_LargePodListAndReadLimitError(t *testing.T) {
	// Reproduce production Kubernetes PodList payloads exceeding 512 KiB
	// (e.g., namespaces with 25+ pods carrying large managedFields/specs).
	padding := strings.Repeat("x", 24*1024)
	items := make([]any, 0, 32)
	for i := range 32 {
		items = append(items, map[string]any{
			"metadata": map[string]any{
				"name":        "pod-" + string(rune('a'+i%26)) + "-" + strings.Repeat("0", 3),
				"namespace":   "homelab",
				"annotations": map[string]any{"padding": padding},
			},
			"spec":   map[string]any{"nodeName": "node1"},
			"status": map[string]any{"phase": "Running", "podIP": "10.244.0.10"},
		})
	}
	payload, err := json.Marshal(map[string]any{"items": items})
	if err != nil {
		t.Fatalf("marshal large PodList: %v", err)
	}
	if len(payload) <= 512<<10 {
		t.Fatalf("test fixture size %d must exceed legacy 512 KiB limit", len(payload))
	}

	fakeK8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer fakeK8s.Close()

	auth := newTestAuth()
	srv, err := NewClusterServer(ClusterConfig{
		APIServerURL:     fakeK8s.URL,
		DefaultNamespace: "homelab",
		TenantNamespaces: map[string][]string{"tenant-test": {"homelab"}},
		Authenticator:    auth.authenticator(),
		HTTPClient:       fakeK8s.Client(),
	})
	if err != nil {
		t.Fatalf("NewClusterServer: %v", err)
	}

	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/cluster-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_pods", "arguments": map[string]any{"namespace": "homelab", "limit": 20}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_pods status=%d body=%s", rec.Code, rec.Body.String())
	}
	parsed, rawText, isErr := decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("list_pods failed on >512 KiB PodList: %s", rawText)
	}
	if got := len(parsed["pods"].([]any)); got != 20 {
		t.Fatalf("list_pods returned %d pods, want 20", got)
	}

	// Verify explicit read-limit error when response exceeds maxReadBytes
	// rather than feeding truncated bytes to json.Unmarshal.
	cc := &clusterClient{
		baseURL:      mustParseTestURL(t, fakeK8s.URL),
		httpClient:   fakeK8s.Client(),
		redactor:     NewRedactor(),
		maxReadBytes: 1024,
	}
	var dst map[string]any
	err = cc.doGetJSON(context.Background(), "/api/v1/namespaces/homelab/pods", nil, &dst)
	if err == nil {
		t.Fatal("expected read-limit error on truncated JSON response, got nil")
	}
	if !strings.Contains(err.Error(), "exceeded 1024-byte read limit") {
		t.Fatalf("unexpected truncation error: %v", err)
	}
}

func mustParseTestURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := parseHTTPURL(raw)
	if err != nil {
		t.Fatalf("parseHTTPURL(%q): %v", raw, err)
	}
	return u
}
