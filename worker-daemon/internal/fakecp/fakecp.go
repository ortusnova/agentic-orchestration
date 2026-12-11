// Package fakecp is a fake control plane for tests. It serves worker
// API protocol 1 as Sortie does under environment.kind remote (the same
// routes, bodies, header checks and 400, 401, 409 and 410 answers), and the
// five data-plane flows of each job it offers, each behind that job's
// flow token. It records every request in order.
package fakecp

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

// Event is one thing the fake saw.
type Event struct {
	Kind    string // checkin, poll, heartbeat, report, seed, bundle, usage, stdio, egress, mcp, llm
	Worker  string
	Job     string
	Attempt int
	Status  int
	At      time.Time
	Body    []byte
}

// Job is a job the fake offers.
type Job struct {
	ID       string
	Attempt  int
	Priority *int
	Requires protocol.Requires
	Run      protocol.Run
	// Egress, when not nil, is served as run.egress, in the form of
	// agent-platform/job-egress-policy. Run.Egress, when set, is served
	// as it is instead, such as a malformed policy.
	Egress *protocol.Egress
	// IncludeLLM adds the optional llm flow to this job's offer and serves
	// /v1/llm/* with its scoped token.
	IncludeLLM bool
	// LLMHandler optionally overrides the default /v1/llm/* responses once
	// the llm flow token and protocol header have been verified.
	LLMHandler http.HandlerFunc
	// Seed is the bundle served at the run's seed path.
	Seed []byte
	// RepoSeeds maps declarative sibling repository names ("owner/name") to
	// their seed bundles served at /jobs/{job}/attempts/{attempt}/repos/{owner}/{name}/seed.
	RepoSeeds map[string][]byte
	// StdioInput is sent to the agent, one message each, once the
	// stdio stream opens.
	StdioInput []string
	// KeepInputOpen leaves the agent's input open after StdioInput:
	// no C frame is sent.
	KeepInputOpen bool
	// AlwaysKeepInputOpen leaves the agent's input open even after stream
	// reconnects and S/F snapshots so tests can drive multi-turn snapshots,
	// restart adoption, fallback input, and explicit C completion.
	AlwaysKeepInputOpen bool
	// SandboxFlowURL, when non-empty, adds the optional sandbox tunnel flow
	// (default name protocol.FlowSandbox) to the offer with a rotating token.
	SandboxFlowURL string
	// SandboxFlowName overrides the flow name when SandboxFlowURL is set
	// (defaults to protocol.FlowSandbox).
	SandboxFlowName string
	// AskFilesAfter, once the agent's standard output holds it, has the
	// fake ask a sortie-stdio/2+ worker for the agent's .sortie files (S),
	// as Sortie does after a turn; on the answer (F) it closes the input.
	AskFilesAfter string
	// AskWorkspaceAfter, once the agent's standard output holds it, has
	// the fake ask a sortie-stdio/3 worker for a /workspace state probe
	// (W); on the answer (P) it closes the input unless AlwaysKeepInputOpen
	// or AskFilesAfter is also set.
	AskWorkspaceAfter string
}

type lease struct {
	worker  string
	expires time.Time
	ended   bool
	lost    bool
	// gone is an attempt Sortie cancelled: its heartbeat, report and
	// flows answer 410 job_gone.
	gone bool
}

// Fake is a fake control plane.
type Fake struct {
	Server *httptest.Server
	// LeaseMS is the lease; heartbeat_ms is a third of it.
	LeaseMS int64
	// IdentityHeader names the worker; default X-Sortie-Worker-Identity.
	IdentityHeader string
	// NoResume answers the resume route 404, as a Sortie that has none.
	NoResume bool
	// RejectWIPPatch makes POST /result answer HTTP 400 on the wip_patch
	// part, simulating an older control plane that only knows bundle, pr,
	// status, and criteria.
	RejectWIPPatch bool
	// StdioMaxProtocol optionally caps the highest stdio Upgrade protocol
	// accepted (e.g. stdio.ProtocolFiles or stdio.Protocol), answering HTTP
	// 426 to newer protocols to simulate an older control plane.
	StdioMaxProtocol string
	// MatchWorker optionally filters which pending job a polling worker
	// may claim based on its identity and latest Declaration. When nil,
	// pending jobs are handed out FIFO to any checked-in worker.
	MatchWorker func(workerID string, decl protocol.Declaration, j Job) bool
	// checkInDelay holds each check-in's answer this long.
	checkInDelay time.Duration

	mu       sync.Mutex
	events   []Event
	pending  []Job
	jobs     map[string]Job
	tokens   map[string]map[string]string // job key → flow → token
	leases   map[string]*lease
	workers  map[string]protocol.Declaration
	answer   map[string]int // job key → status the heartbeat answers
	attempts map[string]*attemptData
	// down answers every request 502, as a proxy in front of a Sortie
	// that is restarting does.
	down bool
	// unserved holds the attempts whose stdio stream is answered 404,
	// as an attempt Sortie has not opened, while their lease is kept.
	unserved map[string]bool
}

// attemptData is what the worker sent on an attempt's flows.
type attemptData struct {
	stdout, stderr bytes.Buffer
	exit           *int
	streamOpened   bool
	streamEnded    bool
	// stream is the open stdio stream; breaks counts the streams the
	// fake broke, as a Sortie that restarts breaks them.
	stream *stdio.Conn
	breaks int
	result *Result
	usage  []protocol.Usage
	// sortieFiles is the worker's answer to the files request.
	sortieFiles map[string][]byte
	// workspaceState is the worker's latest answer to a W workspace probe.
	workspaceState *protocol.WorkspaceState
	// stdioProtocol is the negotiated stdio Upgrade token.
	stdioProtocol string
}

// Result is what the worker returned on the bundles flow.
type Result struct {
	// Bundle is the bundle part; nil when the worker left it out.
	Bundle []byte
	// PR is the pr part; nil when the worker left it out.
	PR []byte
	// Status is the status part; nil when the worker left it out.
	Status []byte
	// Criteria is the criteria part; nil when the worker left it out.
	Criteria []byte
	// WIPPatch is the wip_patch part; nil when the worker left it out.
	WIPPatch []byte
	// ContentType is the request's media type.
	ContentType string
}

func key(job string, attempt int) string { return job + "#" + strconv.Itoa(attempt) }

// New starts a fake on loopback.
func New() *Fake {
	f := &Fake{LeaseMS: 3000, jobs: map[string]Job{}, tokens: map[string]map[string]string{}, leases: map[string]*lease{},
		workers: map[string]protocol.Declaration{}, answer: map[string]int{}, attempts: map[string]*attemptData{},
		unserved: map[string]bool{}}
	f.Server = httptest.NewServer(f)
	return f
}

// Close stops the fake.
func (f *Fake) Close() { f.Server.Close() }

// URL is the control plane's URL.
func (f *Fake) URL() string { return f.Server.URL }

func (f *Fake) record(e Event) {
	e.At = time.Now()
	f.mu.Lock()
	f.events = append(f.events, e)
	f.mu.Unlock()
}

// Events returns what the fake saw, in order.
func (f *Fake) Events() []Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events)
}

// Count returns how many events of kind for the attempt (any job when
// job is "") the fake saw.
func (f *Fake) Count(kind, job string, attempt int) int {
	n := 0
	for _, e := range f.Events() {
		if e.Kind == kind && (job == "" || (e.Job == job && e.Attempt == attempt)) {
			n++
		}
	}
	return n
}

// Declaration returns the latest declaration of a worker.
func (f *Fake) Declaration(worker string) (protocol.Declaration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.workers[worker]
	return d, ok
}

// LeaseWorker returns the worker ID that leased the attempt, or "" if none.
func (f *Fake) LeaseWorker(job string, attempt int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l := f.leases[key(job, attempt)]; l != nil {
		return l.worker
	}
	return ""
}

// Beats returns the bodies of the attempt's accepted heartbeats, in order.
func (f *Fake) Beats(job string, attempt int) []protocol.Beat {
	var out []protocol.Beat
	for _, e := range f.Events() {
		if e.Kind != "heartbeat" || e.Job != job || e.Attempt != attempt || e.Status != http.StatusOK {
			continue
		}
		var b protocol.Beat
		_ = json.Unmarshal(e.Body, &b)
		out = append(out, b)
	}
	return out
}

// DelayCheckIns holds each later check-in's answer for d.
func (f *Fake) DelayCheckIns(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checkInDelay = d
}

// Offer queues a job.
func (f *Fake) Offer(j Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending = append(f.pending, j)
}

// Restart breaks the attempt's open stdio stream as a Sortie that stops
// breaks it, without the C frame, and answers every request 502 until
// [Fake.Up]; the next stream is then accepted, and its input closed
// after StdioInput whatever KeepInputOpen says. The lease and the tokens
// stay, as a restarted Sortie restores them.
func (f *Fake) Restart(job string, attempt int) {
	f.mu.Lock()
	a := f.data(key(job, attempt))
	c := a.stream
	a.stream, a.streamOpened = nil, false
	a.breaks++
	f.down = true
	f.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// Up ends a [Fake.Restart]: requests are served again, and each lease
// lasts LeaseMS from now, as a restarted Sortie restores it.
func (f *Fake) Up() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = false
	for _, l := range f.leases {
		if !l.ended && !l.lost {
			l.expires = time.Now().Add(time.Duration(f.LeaseMS) * time.Millisecond)
		}
	}
}

// Cancel ends the attempt as a Sortie that no longer wants the job
// does: its heartbeat, report and flows answer 410 job_gone from now on,
// and its open stdio stream, if any, is closed without the C frame.
func (f *Fake) Cancel(job string, attempt int) {
	f.mu.Lock()
	k := key(job, attempt)
	if l := f.leases[k]; l != nil {
		l.gone = true
	}
	a := f.data(k)
	c := a.stream
	a.stream = nil
	f.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// Unserve answers the attempt's stdio stream 404, as an attempt Sortie
// has not opened, while its heartbeats keep the lease: the worker never
// gets its stream back.
func (f *Fake) Unserve(job string, attempt int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unserved[key(job, attempt)] = true
}

// Serve serves the attempt's stdio stream again after [Fake.Unserve].
func (f *Fake) Serve(job string, attempt int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.unserved, key(job, attempt))
}

// Streams counts the stdio streams the attempt opened.
func (f *Fake) Streams(job string, attempt int) int {
	n := 0
	for _, e := range f.Events() {
		if e.Kind == "stdio" && e.Job == job && e.Attempt == attempt && e.Status == http.StatusSwitchingProtocols {
			n++
		}
	}
	return n
}

// AnswerHeartbeat makes every later heartbeat for the attempt answer
// status, such as 409; the lease then counts as lost.
func (f *Fake) AnswerHeartbeat(job string, attempt, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer[key(job, attempt)] = status
}

// Tokens returns the attempt's flow tokens.
func (f *Fake) Tokens(job string, attempt int) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]string{}
	maps.Copy(out, f.tokens[key(job, attempt)])
	return out
}

// data returns the attempt's record; f.mu is held.
func (f *Fake) data(k string) *attemptData {
	a := f.attempts[k]
	if a == nil {
		a = &attemptData{}
		f.attempts[k] = a
	}
	return a
}

// StdioOutput is what the agent wrote to its standard output, from the
// stream's O frames.
func (f *Fake) StdioOutput(job string, attempt int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.data(key(job, attempt)).stdout.String()
}

// StdioError is what the agent wrote to its standard error, from the
// stream's E frames.
func (f *Fake) StdioError(job string, attempt int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.data(key(job, attempt)).stderr.String()
}

// Exit is the exit status of the stream's X frame, and whether one
// came.
func (f *Fake) Exit(job string, attempt int) (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if x := f.data(key(job, attempt)).exit; x != nil {
		return *x, true
	}
	return 0, false
}

// StreamBroken reports a stdio stream that ended before its X frame.
func (f *Fake) StreamBroken(job string, attempt int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.data(key(job, attempt))
	return a.streamEnded && a.exit == nil
}

// Result is what the worker returned for the attempt, and whether it
// returned anything.
func (f *Fake) Result(job string, attempt int) (Result, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r := f.data(key(job, attempt)).result; r != nil {
		return *r, true
	}
	return Result{}, false
}

// SortieFiles is the worker's answer to the request for the agent's
// .sortie files, by file name.
func (f *Fake) SortieFiles(job string, attempt int) (map[string][]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	files := f.data(key(job, attempt)).sortieFiles
	if files == nil {
		return nil, false
	}
	out := make(map[string][]byte, len(files))
	for k, v := range files {
		out[k] = slices.Clone(v)
	}
	return out, true
}

// StdioOpen reports whether the attempt currently has an open stdio stream.
func (f *Fake) StdioOpen(job string, attempt int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.data(key(job, attempt))
	return a.stream != nil && a.streamOpened
}

// RequestSortieFiles sends an S frame on the attempt's open sortie-stdio/2+
// stream to snapshot .sortie/{pr.json,status,criteria.json}.
func (f *Fake) RequestSortieFiles(job string, attempt int) error {
	f.mu.Lock()
	a := f.data(key(job, attempt))
	a.sortieFiles = nil
	c := a.stream
	f.mu.Unlock()
	if c == nil {
		return errors.New("fakecp: stdio stream is not open")
	}
	return c.WriteFrame(stdio.SortieFilesRequest, nil)
}

// RequestWorkspaceProbe sends a W frame on the attempt's open sortie-stdio/3
// stream to request a /workspace state probe.
func (f *Fake) RequestWorkspaceProbe(job string, attempt int) error {
	f.mu.Lock()
	a := f.data(key(job, attempt))
	a.workspaceState = nil
	c := a.stream
	f.mu.Unlock()
	if c == nil {
		return errors.New("fakecp: stdio stream is not open")
	}
	return c.WriteFrame(stdio.WorkspaceProbeRequest, nil)
}

// WorkspaceState returns the worker's latest P frame answer to a workspace
// probe request for the attempt.
func (f *Fake) WorkspaceState(job string, attempt int) (protocol.WorkspaceState, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ws := f.data(key(job, attempt)).workspaceState
	if ws == nil {
		return protocol.WorkspaceState{}, false
	}
	cp := *ws
	cp.RecentCommits = slices.Clone(ws.RecentCommits)
	cp.DirtyFiles = slices.Clone(ws.DirtyFiles)
	cp.UntrackedFiles = slices.Clone(ws.UntrackedFiles)
	return cp, true
}

// StdioProtocol returns the negotiated stdio Upgrade token for the attempt.
func (f *Fake) StdioProtocol(job string, attempt int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.data(key(job, attempt)).stdioProtocol
}

// SendStdioInput sends payload as I frame(s) on the attempt's open stdio stream.
func (f *Fake) SendStdioInput(job string, attempt int, payload []byte) error {
	f.mu.Lock()
	c := f.data(key(job, attempt)).stream
	f.mu.Unlock()
	if c == nil {
		return errors.New("fakecp: stdio stream is not open")
	}
	_, err := (stdio.Writer{C: c, Type: stdio.Stdin}).Write(payload)
	return err
}

// CloseStdioInput sends the C (StdinClosed) frame on the attempt's open stdio stream.
func (f *Fake) CloseStdioInput(job string, attempt int) error {
	f.mu.Lock()
	c := f.data(key(job, attempt)).stream
	f.mu.Unlock()
	if c == nil {
		return errors.New("fakecp: stdio stream is not open")
	}
	return c.WriteFrame(stdio.StdinClosed, nil)
}

// Usage is the latest usage the worker reported for the attempt: its
// totals so far.
func (f *Fake) Usage(job string, attempt int) (protocol.Usage, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	us := f.data(key(job, attempt)).usage
	if len(us) == 0 {
		return protocol.Usage{}, false
	}
	return us[len(us)-1], true
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func problem(w http.ResponseWriter, code int, kind, msg string) {
	reply(w, code, map[string]any{"error": map[string]any{"code": kind, "message": msg}})
}

// ServeHTTP routes the worker API, the flows, and the egress proxy.
func (f *Fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	down := f.down
	f.mu.Unlock()
	if down {
		http.Error(w, "the control plane is restarting", http.StatusBadGateway)
		f.record(Event{Kind: "down", Status: http.StatusBadGateway})
		return
	}
	if r.Method == http.MethodConnect || r.URL.IsAbs() {
		f.egress(w, r)
		return
	}
	switch {
	case strings.HasPrefix(r.URL.Path, "/api/v1/workers/"):
		f.workerAPI(w, r)
	case strings.HasPrefix(r.URL.Path, "/flows/"):
		f.flow(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/llm/"):
		f.llm(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (f *Fake) identity() string {
	if f.IdentityHeader != "" {
		return f.IdentityHeader
	}
	return protocol.DefaultIdentityHeader
}

func (f *Fake) workerAPI(w http.ResponseWriter, r *http.Request) {
	if v := r.Header.Get(protocol.ProtocolHeader); v != "1" {
		body := map[string]any{"error": map[string]any{"code": "unsupported_protocol", "message": "send " + protocol.ProtocolHeader + ": 1"}, "supported": []int{1}}
		reply(w, http.StatusBadRequest, body)
		f.record(Event{Kind: "bad-protocol", Status: 400})
		return
	}
	id := r.Header.Get(f.identity())
	if id == "" {
		problem(w, http.StatusUnauthorized, "missing_identity", "no worker named")
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/workers/")
	switch path {
	case "checkin":
		f.checkIn(w, id, body)
		return
	case "poll":
		f.poll(w, id)
		return
	}
	parts := strings.Split(path, "/")
	if len(parts) != 5 || parts[0] != "jobs" || parts[2] != "attempts" {
		http.NotFound(w, r)
		return
	}
	job := parts[1]
	attempt, err := strconv.Atoi(parts[3])
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid_attempt", "attempt must be an integer")
		return
	}
	switch parts[4] {
	case "heartbeat":
		f.heartbeat(w, id, job, attempt, body)
	case "report":
		f.report(w, id, job, attempt, body)
	case "resume":
		if f.NoResume {
			http.NotFound(w, r)
			f.record(Event{Kind: "resume", Job: job, Attempt: attempt, Status: http.StatusNotFound})
			return
		}
		f.resume(w, id, job, attempt)
	default:
		http.NotFound(w, r)
	}
}

// checkIn validates a declaration as Sortie does: every field present,
// non-null, of its type, and no negative number.
func (f *Fake) checkIn(w http.ResponseWriter, id string, body []byte) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil || raw == nil {
		problem(w, http.StatusBadRequest, "invalid_checkin", "check-in body is not a JSON object")
		f.record(Event{Kind: "checkin", Status: 400, Body: body})
		return
	}
	var d protocol.Declaration
	var missing, invalid []string
	field := func(obj map[string]json.RawMessage, k, path string, dst any) {
		v, ok := obj[k]
		if !ok || string(bytes.TrimSpace(v)) == "null" {
			missing = append(missing, path)
			return
		}
		if err := json.Unmarshal(v, dst); err != nil {
			invalid = append(invalid, path)
		}
	}
	field(raw, "os", "os", &d.OS)
	field(raw, "arch", "arch", &d.Arch)
	field(raw, "kvm", "kvm", &d.KVM)
	field(raw, "nested", "nested", &d.Nested)
	field(raw, "backends", "backends", &d.Backends)
	field(raw, "run_slots", "run_slots", &d.RunSlots)
	field(raw, "running", "running", &d.Running)
	var free map[string]json.RawMessage
	field(raw, "free", "free", &free)
	if free != nil {
		field(free, "cpu", "free.cpu", &d.Free.CPU)
		field(free, "mem_gib", "free.mem_gib", &d.Free.MemGiB)
		field(free, "disk_gib", "free.disk_gib", &d.Free.DiskGiB)
	}
	for _, n := range []struct {
		p string
		v float64
	}{{"run_slots", float64(d.RunSlots)}, {"running", float64(d.Running)}, {"free.cpu", d.Free.CPU}, {"free.mem_gib", d.Free.MemGiB}, {"free.disk_gib", d.Free.DiskGiB}} {
		if n.v < 0 {
			invalid = append(invalid, n.p)
		}
	}
	// Used and unmanaged are optional, as Sortie ignores what it does not know.
	if v, ok := raw["used"]; ok {
		_ = json.Unmarshal(v, &d.Used)
	}
	if v, ok := raw["unmanaged"]; ok {
		_ = json.Unmarshal(v, &d.Unmanaged)
	}
	if v, ok := raw["deploy_env"]; ok {
		_ = json.Unmarshal(v, &d.DeployEnv)
	}
	if v, ok := raw["pressure"]; ok {
		_ = json.Unmarshal(v, &d.Pressure)
	}
	if v, ok := raw["pressure_gate_open"]; ok {
		_ = json.Unmarshal(v, &d.PressureGateOpen)
	}
	if v, ok := raw["deferral_reason"]; ok {
		_ = json.Unmarshal(v, &d.DeferralReason)
	}
	if len(missing) > 0 || len(invalid) > 0 {
		reply(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"code": "invalid_checkin", "message": "bad declaration"},
			"missing": append([]string{}, missing...), "invalid": append([]string{}, invalid...)})
		f.record(Event{Kind: "checkin", Status: 400, Body: body})
		return
	}
	f.mu.Lock()
	f.workers[id] = d
	delay := f.checkInDelay
	f.mu.Unlock()
	time.Sleep(delay)
	reply(w, http.StatusOK, protocol.Timings{HeartbeatMS: f.LeaseMS / 3, LeaseMS: f.LeaseMS})
	f.record(Event{Kind: "checkin", Status: 200, Body: body})
}

func newToken() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// wireOffer is an offer with its tokens in clear, as the control plane
// sends it.
type wireOffer struct {
	Job   protocol.Job                 `json:"job"`
	Lease protocol.Lease               `json:"lease"`
	Run   protocol.Run                 `json:"run"`
	Flows map[string]map[string]string `json:"flows"`
}

func (f *Fake) issueFlows(j Job) (map[string]string, map[string]map[string]string) {
	toks := map[string]string{}
	flowsOut := map[string]map[string]string{}
	for _, name := range protocol.Flows {
		toks[name] = newToken()
		u := f.Server.URL + "/flows/" + name
		if name == protocol.FlowEgress {
			u = f.Server.URL
		}
		flowsOut[name] = map[string]string{"url": u, "token": toks[name]}
	}
	if j.IncludeLLM {
		toks[protocol.FlowLLM] = newToken()
		flowsOut[protocol.FlowLLM] = map[string]string{"url": f.Server.URL + "/v1/llm", "token": toks[protocol.FlowLLM]}
	}
	if j.SandboxFlowURL != "" {
		flowName := j.SandboxFlowName
		if flowName == "" {
			flowName = protocol.FlowSandbox
		}
		toks[flowName] = newToken()
		flowsOut[flowName] = map[string]string{"url": j.SandboxFlowURL, "token": toks[flowName]}
	}
	return toks, flowsOut
}

func (f *Fake) poll(w http.ResponseWriter, id string) {
	f.mu.Lock()
	decl, ok := f.workers[id]
	if !ok {
		f.mu.Unlock()
		problem(w, http.StatusConflict, "not_checked_in", "check in before polling")
		f.record(Event{Kind: "poll", Worker: id, Status: 409})
		return
	}
	match := f.MatchWorker
	idx := -1
	for i := range f.pending {
		if match == nil || match(id, decl, f.pending[i]) {
			idx = i
			break
		}
	}
	if idx < 0 {
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		f.record(Event{Kind: "poll", Worker: id, Status: 204})
		return
	}
	j := f.pending[idx]
	f.pending = append(f.pending[:idx], f.pending[idx+1:]...)
	k := key(j.ID, j.Attempt)
	f.jobs[k] = j
	toks, flowsOut := f.issueFlows(j)
	f.tokens[k] = toks
	exp := time.Now().Add(time.Duration(f.LeaseMS) * time.Millisecond)
	f.leases[k] = &lease{worker: id, expires: exp}
	run := j.Run
	if run.SeedPath == "" {
		run.SeedPath = "/jobs/" + j.ID + "/attempts/" + strconv.Itoa(j.Attempt) + "/seed"
	}
	if len(run.Egress) == 0 && j.Egress != nil {
		b, err := json.Marshal(wireEgress(*j.Egress))
		if err != nil {
			f.mu.Unlock()
			problem(w, http.StatusInternalServerError, "bad_egress", err.Error())
			return
		}
		run.Egress = b
	}
	stored := j
	stored.Run = run
	f.jobs[k] = stored
	f.mu.Unlock()
	reply(w, http.StatusOK, wireOffer{
		Job:   protocol.Job{ID: j.ID, Attempt: j.Attempt, Priority: j.Priority, Issue: protocol.Issue{ID: "id-" + j.ID, Identifier: j.ID, Title: "fake " + j.ID}, Requires: j.Requires},
		Lease: protocol.Lease{Expires: exp.UTC()}, Run: run, Flows: flowsOut,
	})
	// The event's body is the run.egress served, if any.
	f.record(Event{Kind: "poll", Worker: id, Status: 200, Job: j.ID, Attempt: j.Attempt, Body: run.Egress})
}

// wireEgress is e as Sortie sends it: a source, both policies, and
// every list empty, never null.
func wireEgress(e protocol.Egress) protocol.Egress {
	if e.Source == nil {
		e.Source = &protocol.EgressSource{}
	}
	for _, p := range []**protocol.EgressPolicy{&e.Harness, &e.Repository} {
		w := protocol.EgressPolicy{}
		if *p != nil {
			w = **p
		}
		if w.Hosts == nil {
			w.Hosts = []protocol.EgressHost{}
		}
		if w.UDP == nil {
			w.UDP = []protocol.EgressUDP{}
		}
		if w.Private == nil {
			w.Private = []protocol.EgressPrivate{}
		}
		*p = &w
	}
	if e.CredentialHosts == nil {
		e.CredentialHosts = []string{}
	}
	return e
}

// live returns the attempt's lease when id holds it live.
func (f *Fake) live(id, job string, attempt int) *lease {
	l := f.leases[key(job, attempt)]
	if l == nil || l.ended || l.lost || l.worker != id || !time.Now().Before(l.expires) {
		return nil
	}
	return l
}

func (f *Fake) heartbeat(w http.ResponseWriter, id, job string, attempt int, body []byte) {
	k := key(job, attempt)
	f.mu.Lock()
	if code, ok := f.answer[k]; ok {
		if l := f.leases[k]; l != nil && code == http.StatusConflict {
			l.lost = true
			delete(f.tokens, k)
		}
		f.mu.Unlock()
		problem(w, code, "lease_lost", "the control plane ended the attempt")
		f.record(Event{Kind: "heartbeat", Job: job, Attempt: attempt, Status: code})
		return
	}
	if l := f.leases[k]; l != nil && l.gone {
		f.mu.Unlock()
		problem(w, http.StatusGone, "job_gone", "worker: job attempt gone: Sortie withdrew attempt "+strconv.Itoa(attempt)+" of job "+job)
		f.record(Event{Kind: "heartbeat", Job: job, Attempt: attempt, Status: http.StatusGone})
		return
	}
	l := f.live(id, job, attempt)
	if l == nil {
		f.mu.Unlock()
		problem(w, http.StatusConflict, "lease_lost", "no live lease")
		f.record(Event{Kind: "heartbeat", Job: job, Attempt: attempt, Status: 409})
		return
	}
	l.expires = time.Now().Add(time.Duration(f.LeaseMS) * time.Millisecond)
	exp := l.expires
	f.mu.Unlock()
	reply(w, http.StatusOK, protocol.Lease{Expires: exp.UTC()})
	f.record(Event{Kind: "heartbeat", Job: job, Attempt: attempt, Status: 200, Body: body})
}

// resume hands the worker that holds the attempt's live lease its offer
// again with new tokens, as Sortie does; the earlier tokens end.
func (f *Fake) resume(w http.ResponseWriter, id, job string, attempt int) {
	k := key(job, attempt)
	f.mu.Lock()
	if l := f.leases[k]; l != nil && l.gone {
		f.mu.Unlock()
		problem(w, http.StatusGone, "job_gone", "worker: job attempt gone")
		f.record(Event{Kind: "resume", Job: job, Attempt: attempt, Status: http.StatusGone})
		return
	}
	l := f.live(id, job, attempt)
	if l == nil {
		f.mu.Unlock()
		problem(w, http.StatusConflict, "lease_lost", "no live lease")
		f.record(Event{Kind: "resume", Job: job, Attempt: attempt, Status: http.StatusConflict})
		return
	}
	l.expires = time.Now().Add(time.Duration(f.LeaseMS) * time.Millisecond)
	j := f.jobs[k]
	toks, flowsOut := f.issueFlows(j)
	f.tokens[k] = toks
	exp := l.expires
	f.mu.Unlock()
	reply(w, http.StatusOK, wireOffer{
		Job:   protocol.Job{ID: j.ID, Attempt: j.Attempt, Priority: j.Priority, Issue: protocol.Issue{ID: "id-" + j.ID, Identifier: j.ID, Title: "fake " + j.ID}, Requires: j.Requires},
		Lease: protocol.Lease{Expires: exp.UTC()}, Run: j.Run, Flows: flowsOut,
	})
	f.record(Event{Kind: "resume", Job: job, Attempt: attempt, Status: http.StatusOK})
}

func (f *Fake) report(w http.ResponseWriter, id, job string, attempt int, body []byte) {
	var r struct {
		Outcome *string `json:"outcome"`
		Reason  *string `json:"reason"`
		Machine *string `json:"machine"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.Outcome == nil || (*r.Outcome != "succeeded" && *r.Outcome != "failed") ||
		r.Machine == nil || (*r.Machine != "running" && *r.Machine != "stopped" && *r.Machine != "deleted") {
		problem(w, http.StatusBadRequest, "invalid_report", `report body must be {"outcome", "reason", "machine"}`)
		f.record(Event{Kind: "report", Job: job, Attempt: attempt, Status: 400, Body: body})
		return
	}
	f.mu.Lock()
	if l := f.leases[key(job, attempt)]; l != nil && l.gone {
		f.mu.Unlock()
		problem(w, http.StatusGone, "job_gone", "worker: job attempt gone")
		f.record(Event{Kind: "report", Job: job, Attempt: attempt, Status: http.StatusGone, Body: body})
		return
	}
	l := f.live(id, job, attempt)
	if l == nil {
		f.mu.Unlock()
		problem(w, http.StatusConflict, "lease_lost", "no live lease")
		f.record(Event{Kind: "report", Job: job, Attempt: attempt, Status: 409, Body: body})
		return
	}
	l.ended = true
	delete(f.tokens, key(job, attempt))
	f.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
	f.record(Event{Kind: "report", Job: job, Attempt: attempt, Status: 204, Body: body})
}

// authorized checks the bearer token of a flow request.
func (f *Fake) authorized(flow, job string, attempt int, header string) bool {
	want := ""
	f.mu.Lock()
	if t := f.tokens[key(job, attempt)]; t != nil {
		want = t[flow]
	}
	f.mu.Unlock()
	got, ok := strings.CutPrefix(header, "Bearer ")
	return ok && want != "" && got == want
}

// tokenJob finds the attempt a token of flow belongs to.
func (f *Fake) tokenJob(flow, header string) (string, int, bool) {
	got, ok := strings.CutPrefix(header, "Bearer ")
	if !ok {
		return "", 0, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, t := range f.tokens {
		if t[flow] == got {
			j := f.jobs[k]
			return j.ID, j.Attempt, true
		}
	}
	return "", 0, false
}

// flow serves /flows/{flow}/jobs/{job}/attempts/{n}[/rest] as Sortie's
// data plane does: each request needs the protocol header and its
// flow's live token for that attempt.
func (f *Fake) flow(w http.ResponseWriter, r *http.Request) {
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/flows/"), "/", 6)
	if len(parts) < 5 || parts[1] != "jobs" || parts[3] != "attempts" {
		http.NotFound(w, r)
		return
	}
	flow, job := parts[0], parts[2]
	attempt, err := strconv.Atoi(parts[4])
	if err != nil {
		http.NotFound(w, r)
		return
	}
	rest := ""
	if len(parts) == 6 {
		rest = parts[5]
	}
	if r.Header.Get(protocol.ProtocolHeader) != "1" {
		problem(w, http.StatusBadRequest, "unsupported_protocol", "send "+protocol.ProtocolHeader+": 1")
		f.record(Event{Kind: "bad-protocol", Job: job, Attempt: attempt, Status: 400})
		return
	}
	f.mu.Lock()
	l := f.leases[key(job, attempt)]
	gone := l != nil && l.gone
	unserved := f.unserved[key(job, attempt)] && flow == protocol.FlowStdio
	f.mu.Unlock()
	if gone && f.authorized(flow, job, attempt, r.Header.Get("Authorization")) {
		problem(w, http.StatusGone, "job_gone", "the job's attempt has ended; release its machine")
		f.record(Event{Kind: flow, Job: job, Attempt: attempt, Status: http.StatusGone})
		return
	}
	if unserved {
		problem(w, http.StatusNotFound, "not_found", "the attempt is not open")
		f.record(Event{Kind: flow, Job: job, Attempt: attempt, Status: http.StatusNotFound})
		return
	}
	if !f.authorized(flow, job, attempt, r.Header.Get("Authorization")) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="sortie-job"`)
		problem(w, http.StatusUnauthorized, "invalid_token", "the request carries no live "+flow+" token of this job's attempt")
		f.record(Event{Kind: flow, Job: job, Attempt: attempt, Status: 401})
		return
	}
	k := key(job, attempt)
	switch {
	case flow == protocol.FlowBundles && r.Method == http.MethodGet && rest == "seed":
		f.mu.Lock()
		seed := f.jobs[k].Seed
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/x-git-bundle")
		w.Header().Set("Content-Length", strconv.Itoa(len(seed)))
		_, _ = w.Write(seed)
		f.record(Event{Kind: "seed", Job: job, Attempt: attempt, Status: 200})
	case flow == protocol.FlowBundles && r.Method == http.MethodGet && strings.HasPrefix(rest, "repos/") && strings.HasSuffix(rest, "/seed"):
		repoName := strings.TrimSuffix(strings.TrimPrefix(rest, "repos/"), "/seed")
		f.mu.Lock()
		seed, ok := f.jobs[k].RepoSeeds[repoName]
		f.mu.Unlock()
		if !ok {
			problem(w, http.StatusNotFound, "seed_not_found", "no seed bundle for repository "+repoName)
			f.record(Event{Kind: "repo-seed", Job: job, Attempt: attempt, Status: http.StatusNotFound, Body: []byte(repoName)})
			return
		}
		w.Header().Set("Content-Type", "application/x-git-bundle")
		w.Header().Set("Content-Length", strconv.Itoa(len(seed)))
		_, _ = w.Write(seed)
		f.record(Event{Kind: "repo-seed", Job: job, Attempt: attempt, Status: 200, Body: []byte(repoName)})
	case flow == protocol.FlowBundles && r.Method == http.MethodPost && rest == "result":
		f.result(w, r, job, attempt)
	case flow == protocol.FlowUsage && r.Method == http.MethodPost && rest == "":
		f.usageReport(w, r, job, attempt)
	case flow == protocol.FlowStdio && r.Method == http.MethodGet && rest == "":
		f.stdio(w, r, job, attempt)
	case flow == protocol.FlowMCP:
		b, _ := io.ReadAll(r.Body)
		reply(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"content": []any{map[string]any{"type": "text", "text": "tool ok"}}}})
		f.record(Event{Kind: "mcp", Job: job, Attempt: attempt, Status: 200, Body: b})
	default:
		http.NotFound(w, r)
	}
}

// result takes the multipart result: the part bundle, left out when the
// machine has no issue branch, and the optional part pr, at most 64 KiB.
// Any other part, two bundles, or a second result is refused.
func (f *Fake) result(w http.ResponseWriter, r *http.Request, job string, attempt int) {
	refuse := func(code int, msg string) {
		problem(w, code, "invalid_result", msg)
		f.record(Event{Kind: "result", Job: job, Attempt: attempt, Status: code, Body: []byte(msg)})
	}
	mr, err := r.MultipartReader()
	if err != nil {
		refuse(http.StatusBadRequest, "the result must be multipart/form-data with the parts bundle and pr")
		return
	}
	res := Result{ContentType: r.Header.Get("Content-Type")}
	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			refuse(http.StatusBadRequest, "the result body cannot be read: "+err.Error())
			return
		}
		b, err := io.ReadAll(part)
		if err != nil {
			refuse(http.StatusBadRequest, "the result body cannot be read: "+err.Error())
			return
		}
		switch part.FormName() {
		case protocol.ResultBundlePart:
			if res.Bundle != nil {
				refuse(http.StatusBadRequest, "the result carries two bundles")
				return
			}
			res.Bundle = b
		case protocol.ResultPRPart:
			if len(b) > protocol.MaxPRFile {
				refuse(http.StatusRequestEntityTooLarge, "the pr part exceeds 64 KiB")
				return
			}
			res.PR = b
		case protocol.ResultStatusPart:
			if len(b) > protocol.MaxStatusFile {
				refuse(http.StatusRequestEntityTooLarge, "the status part exceeds 4 KiB")
				return
			}
			res.Status = b
		case protocol.ResultCriteriaPart:
			if len(b) > protocol.MaxCriteriaFile {
				refuse(http.StatusRequestEntityTooLarge, "the criteria part exceeds 64 KiB")
				return
			}
			res.Criteria = b
		case protocol.ResultWIPPatchPart:
			if f.RejectWIPPatch {
				refuse(http.StatusBadRequest, fmt.Sprintf("unknown result part %q; valid: bundle, pr, status, criteria", part.FormName()))
				return
			}
			if len(b) > protocol.MaxWIPPatchFile {
				refuse(http.StatusRequestEntityTooLarge, "the wip_patch part exceeds 2 MiB")
				return
			}
			res.WIPPatch = b
		default:
			refuse(http.StatusBadRequest, fmt.Sprintf("unknown result part %q; valid: bundle, pr, status, criteria, wip_patch", part.FormName()))
			return
		}
	}
	f.mu.Lock()
	a := f.data(key(job, attempt))
	if a.result != nil {
		f.mu.Unlock()
		refuse(http.StatusConflict, "the attempt's result was already returned")
		return
	}
	a.result = &res
	f.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
	f.record(Event{Kind: "result", Job: job, Attempt: attempt, Status: 204, Body: res.Bundle})
}

// usageReport takes a usage report: every field optional, counts not
// negative, measured true when absent.
func (f *Fake) usageReport(w http.ResponseWriter, r *http.Request, job string, attempt int) {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4<<10))
	var body struct {
		InputTokens      *int64  `json:"input_tokens"`
		OutputTokens     *int64  `json:"output_tokens"`
		CacheReadTokens  *int64  `json:"cache_read_tokens"`
		CacheWriteTokens *int64  `json:"cache_write_tokens"`
		Model            *string `json:"model"`
		Measured         *bool   `json:"measured"`
	}
	if err := json.Unmarshal(b, &body); err != nil {
		problem(w, http.StatusBadRequest, "invalid_usage", "the usage body must be a JSON object")
		f.record(Event{Kind: "usage", Job: job, Attempt: attempt, Status: 400, Body: b})
		return
	}
	u := protocol.Usage{Measured: body.Measured == nil || *body.Measured}
	if body.Model != nil {
		u.Model = *body.Model
	}
	for _, c := range []struct {
		src *int64
		dst *int64
	}{{body.InputTokens, &u.InputTokens}, {body.OutputTokens, &u.OutputTokens}, {body.CacheReadTokens, &u.CacheReadTokens}, {body.CacheWriteTokens, &u.CacheWriteTokens}} {
		if c.src == nil {
			continue
		}
		if *c.src < 0 {
			problem(w, http.StatusBadRequest, "invalid_usage", "a count must not be negative")
			f.record(Event{Kind: "usage", Job: job, Attempt: attempt, Status: 400, Body: b})
			return
		}
		*c.dst = *c.src
	}
	f.mu.Lock()
	a := f.data(key(job, attempt))
	a.usage = append(a.usage, u)
	f.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
	f.record(Event{Kind: "usage", Job: job, Attempt: attempt, Status: 204, Body: b})
}

// stdio upgrades to sortie-stdio/2 (or 1), sends the job's StdioInput as I
// frames and then C, unless KeepInputOpen, and reads the worker's O, E
// and X frames. A stream that ends before X is broken.
func (f *Fake) stdio(w http.ResponseWriter, r *http.Request, job string, attempt int) {
	k := key(job, attempt)
	f.mu.Lock()
	a := f.data(k)
	opened := a.streamOpened

	f.mu.Unlock()
	if opened {
		problem(w, http.StatusConflict, "stdio_open", "the attempt's stdio stream was already opened")
		return
	}
	if f.StdioMaxProtocol != "" {
		up := r.Header.Get("Upgrade")
		rejected := false
		switch f.StdioMaxProtocol {
		case stdio.Protocol:
			rejected = !strings.EqualFold(up, stdio.Protocol)
		case stdio.ProtocolFiles:
			rejected = strings.EqualFold(up, stdio.ProtocolWorkspace)
		}
		if rejected {
			w.Header().Set("Upgrade", f.StdioMaxProtocol)
			http.Error(w, "the stdio flow needs Upgrade: "+f.StdioMaxProtocol, http.StatusUpgradeRequired)
			f.record(Event{Kind: "stdio", Job: job, Attempt: attempt, Status: http.StatusUpgradeRequired})
			return
		}
	}
	c, err := stdio.Accept(w, r)
	if err != nil {
		f.record(Event{Kind: "stdio", Job: job, Attempt: attempt, Status: http.StatusUpgradeRequired})
		return
	}
	defer func() { _ = c.Close() }()
	f.mu.Lock()
	j := f.jobs[k]
	a.streamOpened = true
	a.stream = c
	a.stdioProtocol = c.Protocol()
	keepOpen := j.AlwaysKeepInputOpen || (j.KeepInputOpen && a.breaks == 0)
	f.mu.Unlock()
	f.record(Event{Kind: "stdio", Job: job, Attempt: attempt, Status: 101})
	go func() {
		for _, in := range j.StdioInput {
			if _, err := (stdio.Writer{C: c, Type: stdio.Stdin}).Write([]byte(in)); err != nil {
				return
			}
		}
		if !keepOpen {
			_ = c.WriteFrame(stdio.StdinClosed, nil)
		}
	}()
	defer func() {
		f.mu.Lock()
		a.streamEnded = true
		if a.exit == nil && a.stream == c {
			// The worker broke the stream, as a daemon that restarts
			// breaks it: as Sortie does, the attempt is served again, and
			// the next stream's input closes after StdioInput.
			a.stream, a.streamOpened = nil, false
			a.breaks++
		}
		f.mu.Unlock()
		f.record(Event{Kind: "stdio-end", Job: job, Attempt: attempt})
	}()
	askedFiles := false
	askedWorkspace := false
	for {
		typ, payload, err := c.ReadFrame()
		if err != nil {
			return
		}
		f.mu.Lock()
		switch typ {
		case stdio.SortieFiles:
			files := map[string][]byte{}
			if json.Unmarshal(payload, &files) == nil {
				a.sortieFiles = files
			}
		case stdio.WorkspaceProbe:
			var ws protocol.WorkspaceState
			if json.Unmarshal(payload, &ws) == nil {
				a.workspaceState = &ws
			}
		case stdio.Stdout:
			a.stdout.Write(payload)
			if j.AskFilesAfter != "" && !askedFiles && c.Files() && strings.Contains(a.stdout.String(), j.AskFilesAfter) {
				askedFiles = true
				_ = c.WriteFrame(stdio.SortieFilesRequest, nil)
			}
			if j.AskWorkspaceAfter != "" && !askedWorkspace && c.WorkspaceProbe() && strings.Contains(a.stdout.String(), j.AskWorkspaceAfter) {
				askedWorkspace = true
				_ = c.WriteFrame(stdio.WorkspaceProbeRequest, nil)
			}
		case stdio.Stderr:
			a.stderr.Write(payload)
		case stdio.Exit:
			if status, err := stdio.ExitStatus(payload); err == nil {
				a.exit = &status
			}
		}
		f.mu.Unlock()
		f.record(Event{Kind: "stdio-" + string(typ), Job: job, Attempt: attempt, Body: payload})
		if typ == stdio.Exit {
			return
		}
		if typ == stdio.SortieFiles && c.Files() {
			if !j.AlwaysKeepInputOpen {
				_ = c.WriteFrame(stdio.StdinClosed, nil)
			}
			continue
		}
		if typ == stdio.WorkspaceProbe && c.WorkspaceProbe() {
			if !j.AlwaysKeepInputOpen && j.AskFilesAfter == "" {
				_ = c.WriteFrame(stdio.StdinClosed, nil)
			}
			continue
		}
		if typ != stdio.Stdout && typ != stdio.Stderr {
			return
		}
	}
}

// egress is the egress flow: an HTTP proxy that admits a request with
// the job's egress token in Proxy-Authorization. Inside a CONNECT
// tunnel it answers HTTP itself, as a model API would.
func (f *Fake) egress(w http.ResponseWriter, r *http.Request) {
	job, attempt, ok := f.tokenJob(protocol.FlowEgress, r.Header.Get("Proxy-Authorization"))
	if !ok {
		w.Header().Set("Proxy-Authenticate", `Bearer realm="sortie-job"`)
		http.Error(w, "egress needs a job token", http.StatusProxyAuthRequired)
		f.record(Event{Kind: "egress", Status: 407})
		return
	}
	if r.Method != http.MethodConnect {
		b, _ := io.ReadAll(r.Body)
		reply(w, http.StatusOK, map[string]any{"model": "fake", "usage": map[string]int{"input_tokens": 3}})
		f.record(Event{Kind: "egress", Job: job, Attempt: attempt, Status: 200, Body: append([]byte(r.Method+" "+r.URL.String()+"\n"), b...)})
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "no tunnel", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	_, _ = rw.WriteString("HTTP/1.1 200 Connection established\r\n\r\n")
	_ = rw.Flush()
	f.record(Event{Kind: "egress", Job: job, Attempt: attempt, Status: 200, Body: []byte("CONNECT " + r.Host)})
	br := rw.Reader
	for {
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		b, _ := io.ReadAll(req.Body)
		f.record(Event{Kind: "egress", Job: job, Attempt: attempt, Status: 200, Body: append([]byte(req.Method+" "+r.Host+req.URL.Path+"\n"), b...)})
		resp := `{"model":"fake","usage":{"input_tokens":3}}`
		if _, err := fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(resp), resp); err != nil {
			return
		}
	}
}

// llm serves /v1/llm/* for jobs offering the llm flow, admitting only
// the attempt's scoped llm flow token and recording each call.
func (f *Fake) llm(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get(protocol.ProtocolHeader) != "1" {
		problem(w, http.StatusBadRequest, "unsupported_protocol", "send "+protocol.ProtocolHeader+": 1")
		f.record(Event{Kind: "bad-protocol", Status: http.StatusBadRequest})
		return
	}
	job, attempt, ok := f.tokenJob(protocol.FlowLLM, r.Header.Get("Authorization"))
	if !ok {
		w.Header().Set("WWW-Authenticate", `Bearer realm="sortie-job"`)
		problem(w, http.StatusUnauthorized, "invalid_token", "the request carries no live llm token of this job's attempt")
		f.record(Event{Kind: "llm", Status: http.StatusUnauthorized})
		return
	}
	k := key(job, attempt)
	f.mu.Lock()
	l := f.leases[k]
	gone := l != nil && l.gone
	j := f.jobs[k]
	f.mu.Unlock()
	if gone {
		problem(w, http.StatusGone, "job_gone", "the job's attempt has ended; release its machine")
		f.record(Event{Kind: "llm", Job: job, Attempt: attempt, Status: http.StatusGone})
		return
	}
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	f.record(Event{Kind: "llm", Job: job, Attempt: attempt, Status: http.StatusOK, Body: append([]byte(r.Method+" "+r.URL.Path+"\n"), b...)})
	if j.LLMHandler != nil {
		r.Body = io.NopCloser(bytes.NewReader(b))
		j.LLMHandler(w, r)
		return
	}
	switch r.URL.Path {
	case "/v1/llm/models":
		reply(w, http.StatusOK, map[string]any{
			"object": "list",
			"data": []map[string]any{
				{"id": "build", "object": "model", "owned_by": "control-plane"},
				{"id": "fast", "object": "model", "owned_by": "control-plane"},
				{"id": "local", "object": "model", "owned_by": "control-plane"},
				{"id": "review", "object": "model", "owned_by": "control-plane"},
			},
		})
	case "/v1/llm/chat/completions":
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		_ = json.Unmarshal(b, &req)
		if req.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fl, _ := w.(http.Flusher)
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"c-1\",\"model\":%q,\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n", req.Model)
			if fl != nil {
				fl.Flush()
			}
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"c-1\",\"model\":%q,\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n", req.Model)
			return
		}
		reply(w, http.StatusOK, map[string]any{
			"id":      "c-1",
			"model":   req.Model,
			"choices": []map[string]any{{"message": map[string]string{"role": "assistant", "content": "ok"}}},
			"usage":   map[string]int{"prompt_tokens": 3, "completion_tokens": 2},
		})
	case "/v1/llm/responses":
		reply(w, http.StatusOK, map[string]any{"id": "resp-1", "usage": map[string]int{"input_tokens": 3, "output_tokens": 2}})
	default:
		http.NotFound(w, r)
	}
}

// Addr is the fake's listening address.
func (f *Fake) Addr() net.Addr { return f.Server.Listener.Addr() }
