package daemon_test

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// TestWithoutLLMFlowIsUnchanged guarantees backward compatibility when a job
// offer does not declare the llm flow: no llm socket forward is created and
// WORKER_LLM_URL is not injected into the guest environment.
func TestWithoutLLMFlowIsUnchanged(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	h.offer("ONS-7", 1, nil)
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })

	spec := h.machine("ONS-7", 1).Spec()
	if len(spec.Forwards) != 2 || slices.ContainsFunc(spec.Forwards, func(f machine.Forward) bool { return f.Name == protocol.FlowLLM }) {
		t.Fatalf("forwards = %+v, want only egress and mcp when llm flow is omitted", spec.Forwards)
	}
	for _, x := range h.machine("ONS-7", 1).Execs() {
		for _, e := range x.Env {
			if strings.HasPrefix(e, daemon.LLMURLEnv+"=") {
				t.Errorf("guest env unexpectedly contains %q when llm flow is omitted", e)
			}
		}
	}
}

// TestLLMFlowEndToEndAndGuestIsolation verifies that a job declaring the llm
// flow gets the fixed internal endpoint, forwards /v1/models, streaming SSE
// /v1/chat/completions, and /v1/responses with guest auth stripped and host
// llm token injected, exposes neither tokens nor upstream URLs to the guest,
// and counts llm requests in usage measurement.
func TestLLMFlowEndToEndAndGuestIsolation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, defaults())
	var mu sync.Mutex
	var authHeaders []string
	var strippedClean = true

	h.offerJob("ONS-7", 1, map[string]string{
		"AGENT_USE_LLM_FLOW": "1",
		"AGENT_SKIP_MCP":     "1",
		"USAGE_MODE":         "fail",
	}, func(j *fakecp.Job) {
		j.IncludeLLM = true
		j.Run.Credentials = nil
		j.LLMHandler = func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			authHeaders = append(authHeaders, r.Header.Get("Authorization"))
			for _, hdr := range []string{"X-Api-Key", "Api-Key", "X-Goog-Api-Key"} {
				if r.Header.Get(hdr) != "" {
					strippedClean = false
				}
			}
			mu.Unlock()
			switch r.URL.Path {
			case "/v1/llm/models":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"object":"list","data":[{"id":"build","object":"model"}]}`)
			case "/v1/llm/chat/completions":
				w.Header().Set("Content-Type", "text/event-stream")
				fl := w.(http.Flusher)
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
				fl.Flush()
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			case "/v1/llm/responses":
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"resp-1","output_text":"ok"}`)
			default:
				http.NotFound(w, r)
			}
		}
	})

	var tokens map[string]string
	h.waitFor("the report", 20*time.Second, func() bool {
		if tokens == nil {
			if tk := h.fake.Tokens("ONS-7", 1); len(tk) == len(protocol.Flows)+1 {
				tokens = tk
			}
		}
		return h.fake.Count("report", "ONS-7", 1) > 0
	})

	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", r)
	}

	m := h.machine("ONS-7", 1)
	spec := m.Spec()
	if !slices.ContainsFunc(spec.Forwards, func(f machine.Forward) bool {
		return f.Name == protocol.FlowLLM && f.GuestPort == daemon.LLMGuestPort && strings.HasSuffix(f.HostSocket, "/llm.sock")
	}) {
		t.Fatalf("forwards = %+v, want llm forward on port %d", spec.Forwards, daemon.LLMGuestPort)
	}
	createArgs, err := machine.CreateArgs(spec)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(createArgs, func(a string) bool { return strings.Contains(a, ":/run/worker-llm.sock") }) {
		t.Errorf("smolvm CreateArgs lack llm socket mount: %v", createArgs)
	}

	var agentEnv []string
	for _, x := range m.Execs() {
		if slices.Contains(x.Argv, "fake-agent") {
			agentEnv = x.Env
		}
	}
	wantLLM := daemon.LLMURLEnv + "=http://" + m.GuestAddr(protocol.FlowLLM) + "/v1"
	if !slices.Contains(agentEnv, wantLLM) {
		t.Errorf("agent env lacks %s: %v", wantLLM, agentEnv)
	}

	// Verify all upstream requests carried ONLY the scoped llm flow token.
	llmToken := tokens[protocol.FlowLLM]
	if llmToken == "" {
		t.Fatal("missing llm flow token in fakecp")
	}
	mu.Lock()
	if len(authHeaders) != 3 {
		t.Errorf("upstream llm requests = %d, want 3 (/models, /chat/completions, /responses)", len(authHeaders))
	}
	for i, got := range authHeaders {
		if got != "Bearer "+llmToken {
			t.Errorf("request %d Authorization = %q, want Bearer <llm-token>", i, got)
		}
	}
	if !strippedClean {
		t.Error("guest API key header leaked to upstream llm flow")
	}
	mu.Unlock()

	// Usage failed while llm requests occurred (and egress had 0 requests):
	// daemon must report measured: false, never zero measured.
	u, ok := h.fake.Usage("ONS-7", 1)
	if !ok || u.Measured {
		t.Errorf("usage = %+v (%v), want measured=false when llm gateway requests ran and usage failed", u, ok)
	}

	// Verify neither any flow token nor the upstream fakecp URL leaked into guest env/files/spec.
	specJSON, _ := json.Marshal(spec)
	guestFiles := readTree(t, m.Root())
	envText := strings.Join(agentEnv, "\n")
	for flow, tok := range tokens {
		for where, text := range map[string]string{
			"agent env":    envText,
			"machine spec": string(specJSON),
			"guest files":  guestFiles,
		} {
			if strings.Contains(text, tok) {
				t.Errorf("the %s token leaked into %s", flow, where)
			}
		}
	}
	if strings.Contains(guestFiles, h.fake.URL()) || strings.Contains(envText, h.fake.URL()) {
		t.Errorf("upstream control plane URL %s leaked to guest", h.fake.URL())
	}
}

// TestLLMFlowAdoptedAcrossRestart verifies that when the worker daemon
// restarts mid-job, the adopted job keeps its llm socket forward, receives
// the fresh llm flow token on resume, and serves llm requests in the restarted agent.
func TestLLMFlowAdoptedAcrossRestart(t *testing.T) {
	t.Parallel()
	h := newHarness(t, restartSetup())
	h.offerJob("ONS-7", 1, map[string]string{
		"AGENT_MODE":         "hold-first",
		"AGENT_USE_LLM_FLOW": "1",
		"AGENT_SKIP_MCP":     "1",
	}, func(j *fakecp.Job) {
		j.KeepInputOpen = true
		j.IncludeLLM = true
	})
	h.waitFor("the agent to hold its turn", 20*time.Second, func() bool {
		return strings.Contains(h.fake.StdioOutput("ONS-7", 1), "holding")
	})
	before := h.fake.Tokens("ONS-7", 1)
	h.restartDaemon()
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })

	after := h.fake.Tokens("ONS-7", 1)
	if after[protocol.FlowLLM] != "" && after[protocol.FlowLLM] == before[protocol.FlowLLM] {
		t.Error("llm flow token was not rotated on resume")
	}
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded after restart", r)
	}
	if h.fake.Count("llm", "ONS-7", 1) != 3 {
		t.Errorf("llm events = %d, want 3 (/models, /chat/completions, /responses)", h.fake.Count("llm", "ONS-7", 1))
	}
}
