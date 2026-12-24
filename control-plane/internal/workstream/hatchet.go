package workstream

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// CorrelationMeta carries cross-service correlation and parent-child lineage
// metadata attached to Hatchet events and spawned child workstreams.
type CorrelationMeta struct {
	TenantID           string `json:"tenant_id,omitempty"`
	CorrelationID      string `json:"correlation_id"`
	Source             string `json:"source,omitempty"`
	Fingerprint        string `json:"fingerprint,omitempty"`
	DeliveryID         string `json:"delivery_id,omitempty"`
	DeployEnv          string `json:"deploy_env,omitempty"`
	WorkstreamID       string `json:"workstream_id,omitempty"`
	ParentWorkstreamID string `json:"parent_workstream_id,omitempty"`
	SpawnDepth         int    `json:"spawn_depth,omitempty"`
	CallerWorkClass    string `json:"caller_workclass,omitempty"`
	CallerWorker       string `json:"caller_worker,omitempty"`
	CallerJob          string `json:"caller_job,omitempty"`
	CallerAttempt      uint64 `json:"caller_attempt,omitempty"`
	WorkflowRunID      string `json:"workflow_run_id,omitempty"`
	Repo               string `json:"repo,omitempty"`
	PRNumber           int    `json:"pr_number,omitempty"`
	CommitSHA          string `json:"commit_sha,omitempty"`
	AlertName          string `json:"alert_name,omitempty"`
	ScheduleName       string `json:"schedule_name,omitempty"`
	GoalID             string `json:"goal_id,omitempty"`
	ChangeID           string `json:"change_id,omitempty"`
	PlanFingerprint    string `json:"plan_fingerprint,omitempty"`
}

// HatchetEvent is a normalized, deduplicated control-plane event forwarded to
// Hatchet via HatchetEventEmitter.
type HatchetEvent struct {
	TenantID    string            `json:"tenant_id,omitempty"`
	Key         string            `json:"key"`
	EventID     string            `json:"event_id"`
	Source      EventSource       `json:"source"`
	Fingerprint string            `json:"fingerprint"`
	Trigger     workclass.Trigger `json:"trigger"`
	OccurredAt  time.Time         `json:"occurred_at"`
	Correlation CorrelationMeta   `json:"correlation"`
	Payload     map[string]any    `json:"payload"`
}

// EmitResult describes Hatchet's acknowledgement of an emitted event.
type EmitResult struct {
	HatchetEventID string `json:"hatchet_event_id,omitempty"`
	Accepted       bool   `json:"accepted"`
}

// HatchetEventEmitter forwards deduplicated control-plane events into Hatchet.
type HatchetEventEmitter interface {
	EmitEvent(ctx context.Context, ev HatchetEvent) (EmitResult, error)
}

// ChildWorkstreamSubmission is the policy-validated child workstream payload
// submitted to Hatchet with authoritative lineage and correlation metadata.
type ChildWorkstreamSubmission struct {
	TenantID           string            `json:"tenant_id,omitempty"`
	WorkstreamID       string            `json:"workstream_id"`
	ParentWorkstreamID string            `json:"parent_workstream_id"`
	SpawnDepth         int               `json:"spawn_depth"`
	WorkClassID        string            `json:"workclass_id"`
	DeliverableAdapter string            `json:"deliverable_adapter"`
	WorkflowName       string            `json:"workflow_name"`
	Trigger            workclass.Trigger `json:"trigger"`
	Title              string            `json:"title"`
	Description        string            `json:"description,omitempty"`
	Repo               string            `json:"repo,omitempty"`
	GoalID             string            `json:"goal_id,omitempty"`
	ChangeID           string            `json:"change_id,omitempty"`
	SliceKey           string            `json:"slice_key,omitempty"`
	PlanFingerprint    string            `json:"plan_fingerprint,omitempty"`
	TargetPaths        []string          `json:"target_paths,omitempty"`
	EstimatedUSD       float64           `json:"estimated_usd,omitempty"`
	Correlation        CorrelationMeta   `json:"correlation"`
	Metadata           map[string]string `json:"metadata"`
	Input              map[string]any    `json:"input,omitempty"`
	SubmittedAt        time.Time         `json:"submitted_at"`
}

// SpawnReceipt is Hatchet's acknowledgement of a submitted child workstream.
type SpawnReceipt struct {
	WorkstreamID  string `json:"workstream_id"`
	WorkflowRunID string `json:"workflow_run_id,omitempty"`
	EventID       string `json:"event_id,omitempty"`
	WorkflowName  string `json:"workflow_name,omitempty"`
	Accepted      bool   `json:"accepted"`
}

// WorkstreamSubmitter submits a policy-checked child workstream into Hatchet.
type WorkstreamSubmitter interface {
	SubmitWorkstream(ctx context.Context, sub ChildWorkstreamSubmission) (SpawnReceipt, error)
}

// EventWorkstreamSubmitter adapts a HatchetEventEmitter to satisfy
// WorkstreamSubmitter by emitting typed "workstream.spawned" events carrying
// the full lineage and submission payload.
type EventWorkstreamSubmitter struct {
	Emitter HatchetEventEmitter
}

// SubmitWorkstream emits a typed workstream.spawned HatchetEvent.
func (s EventWorkstreamSubmitter) SubmitWorkstream(ctx context.Context, sub ChildWorkstreamSubmission) (SpawnReceipt, error) {
	if s.Emitter == nil {
		return SpawnReceipt{}, errors.New("hatchet event emitter is not configured")
	}
	payload := map[string]any{
		"workstream_id":        sub.WorkstreamID,
		"parent_workstream_id": sub.ParentWorkstreamID,
		"spawn_depth":          sub.SpawnDepth,
		"workclass_id":         sub.WorkClassID,
		"deliverable_adapter":  sub.DeliverableAdapter,
		"workflow_name":        sub.WorkflowName,
		"trigger":              sub.Trigger,
		"title":                sub.Title,
		"description":          sub.Description,
		"repo":                 sub.Repo,
		"goal_id":              sub.GoalID,
		"change_id":            sub.ChangeID,
		"slice_key":            sub.SliceKey,
		"plan_fingerprint":     sub.PlanFingerprint,
		"target_paths":         sub.TargetPaths,
		"estimated_usd":        sub.EstimatedUSD,
		"metadata":             sub.Metadata,
		"input":                sub.Input,
	}
	if sub.TenantID != "" {
		payload["tenant_id"] = sub.TenantID
	}
	res, err := s.Emitter.EmitEvent(ctx, HatchetEvent{
		TenantID:    sub.TenantID,
		Key:         "workstream.spawned",
		EventID:     sub.WorkstreamID,
		Source:      SourceHatchet,
		Fingerprint: sub.WorkstreamID,
		Trigger:     sub.Trigger,
		OccurredAt:  sub.SubmittedAt,
		Correlation: sub.Correlation,
		Payload:     payload,
	})
	if err != nil {
		return SpawnReceipt{}, err
	}
	return SpawnReceipt{
		WorkstreamID: sub.WorkstreamID,
		EventID:      res.HatchetEventID,
		WorkflowName: sub.WorkflowName,
		Accepted:     res.Accepted,
	}, nil
}

// HTTPHatchetConfig configures the stdlib HTTP Hatchet REST client.
// Credentials stay strictly on the control plane and are never returned to
// callers or exposed inside sandboxes.
type HTTPHatchetConfig struct {
	BaseURL    string
	GRPCURL    string
	Tenant     string
	Token      string
	TokenFile  string
	HTTPClient *http.Client
	Timeout    time.Duration
}

// HTTPHatchetClient implements both HatchetEventEmitter and WorkstreamSubmitter
// against Hatchet v1's HTTP REST and gRPC (EventsService.Push) APIs using only
// Go stdlib.
type HTTPHatchetClient struct {
	baseURL    *url.URL
	grpcURL    *url.URL
	tenant     string
	token      string
	client     *http.Client
	grpcClient *http.Client
	redactor   *secretRedactor
}

// NewHTTPHatchetClient constructs a validated HTTPHatchetClient.
func NewHTTPHatchetClient(cfg HTTPHatchetConfig) (*HTTPHatchetClient, error) {
	u, err := parseHTTPURL(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("hatchet url: %w", err)
	}
	var grpcU *url.URL
	if strings.TrimSpace(cfg.GRPCURL) != "" {
		grpcU, err = parseHTTPURL(cfg.GRPCURL)
		if err != nil {
			return nil, fmt.Errorf("hatchet grpc url: %w", err)
		}
	}
	tenant := strings.TrimSpace(cfg.Tenant)
	if tenant == "" {
		return nil, errors.New("hatchet tenant is required")
	}
	if strings.Contains(tenant, "..") || strings.ContainsAny(tenant, `/\?#%`+" \t\r\n") {
		return nil, fmt.Errorf("hatchet tenant %q contains invalid characters", tenant)
	}
	tok, err := resolveSecret(cfg.Token, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("hatchet token: %w", err)
	}
	if tok == "" {
		return nil, errors.New("hatchet token or token_file is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	var grpcClient *http.Client
	if grpcU != nil {
		if cfg.HTTPClient != nil {
			grpcClient = cfg.HTTPClient
		} else {
			protos := new(http.Protocols)
			if grpcU.Scheme == "http" {
				protos.SetUnencryptedHTTP2(true)
			} else {
				protos.SetHTTP2(true)
			}
			grpcClient = &http.Client{
				Timeout:   timeout,
				Transport: &http.Transport{Protocols: protos},
			}
		}
	}
	return &HTTPHatchetClient{
		baseURL:    u,
		grpcURL:    grpcU,
		tenant:     tenant,
		token:      tok,
		client:     client,
		grpcClient: grpcClient,
		redactor:   newSecretRedactor(tok),
	}, nil
}

// SecretValues returns the client's raw credentials so hosting servers can
// register them with response/error redactors.
func (c *HTTPHatchetClient) SecretValues() []string {
	if c == nil || c.token == "" {
		return nil
	}
	return []string{c.token}
}

// EmitEvent forwards a normalized event to Hatchet. When GRPCURL is configured
// (required for Hatchet v1, where REST EventCreate is deprecated), it invokes
// /EventsService/Push over HTTP/2 gRPC using Go stdlib. Otherwise it falls back
// to the legacy REST endpoint.
func (c *HTTPHatchetClient) EmitEvent(ctx context.Context, ev HatchetEvent) (EmitResult, error) {
	if c == nil {
		return EmitResult{}, errors.New("hatchet client is nil")
	}
	eventData := map[string]any{
		"event_id":             ev.EventID,
		"event_kind":           ev.Key,
		"source":               ev.Source,
		"fingerprint":          ev.Fingerprint,
		"incident_fingerprint": ev.Fingerprint,
		"trigger":              ev.Trigger,
		"occurred_at":          ev.OccurredAt.UTC().Format(time.RFC3339Nano),
		"correlation":          ev.Correlation,
		"payload":              ev.Payload,
	}
	additionalMeta := map[string]string{
		"correlation_id": ev.Correlation.CorrelationID,
		"source":         string(ev.Source),
		"fingerprint":    ev.Fingerprint,
		"event_id":       ev.EventID,
		"deploy_env":     ev.Correlation.DeployEnv,
	}
	if ev.TenantID != "" {
		eventData["tenant_id"] = ev.TenantID
		additionalMeta["tenant_id"] = ev.TenantID
	}
	if c.grpcURL != nil {
		return c.emitEventGRPC(ctx, ev, eventData, additionalMeta)
	}

	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/tenants/" + url.PathEscape(c.tenant) + "/events"

	reqBody := map[string]any{
		"key":                ev.Key,
		"data":               eventData,
		"additionalMetadata": additionalMeta,
	}
	respMap, err := c.postJSON(ctx, u.String(), reqBody)
	if err != nil {
		return EmitResult{}, err
	}
	eventID := firstStringField(respMap, "metadata.id", "eventId", "event_id", "id")
	if eventID == "" {
		eventID = ev.EventID
	}
	return EmitResult{
		HatchetEventID: eventID,
		Accepted:       true,
	}, nil
}

// emitEventGRPC sends a Hatchet v1 EventsService.Push RPC over HTTP/2 gRPC
// without external dependencies.
func (c *HTTPHatchetClient) emitEventGRPC(
	ctx context.Context,
	ev HatchetEvent,
	eventData map[string]any,
	additionalMeta map[string]string,
) (EmitResult, error) {
	payloadJSON, err := json.Marshal(eventData)
	if err != nil {
		return EmitResult{}, fmt.Errorf("marshal hatchet event payload: %w", err)
	}
	metaJSON, err := json.Marshal(additionalMeta)
	if err != nil {
		return EmitResult{}, fmt.Errorf("marshal hatchet event metadata: %w", err)
	}
	ts := ev.OccurredAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	msg := encodePushEventRequest(ev.Key, string(payloadJSON), ts.UTC(), string(metaJSON))
	if len(msg) > 0x7fffffff {
		return EmitResult{}, fmt.Errorf("hatchet grpc payload too large (%d bytes)", len(msg))
	}
	frame := make([]byte, 5+len(msg))
	frame[0] = 0                                             // uncompressed
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(msg))) // #nosec G115 -- length bounded above
	copy(frame[5:], msg)

	u := *c.grpcURL
	u.Path = strings.TrimRight(c.grpcURL.Path, "/") + "/EventsService/Push"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(frame))
	if err != nil {
		return EmitResult{}, fmt.Errorf("build hatchet grpc request: %w", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	req.Header.Set("Authorization", "Bearer "+c.token)

	resp, err := c.grpcClient.Do(req)
	if err != nil {
		return EmitResult{}, errors.New(c.redactor.scrub(fmt.Sprintf("hatchet grpc request failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return EmitResult{}, errors.New(c.redactor.scrub(fmt.Sprintf("read hatchet grpc response: %v", err)))
	}
	if resp.StatusCode != http.StatusOK {
		return EmitResult{}, fmt.Errorf("hatchet gRPC HTTP %d: %s", resp.StatusCode, strings.TrimSpace(c.redactor.scrub(string(body))))
	}
	grpcStatus := resp.Trailer.Get("Grpc-Status")
	if grpcStatus == "" {
		grpcStatus = resp.Header.Get("Grpc-Status")
	}
	if grpcStatus != "" && grpcStatus != "0" {
		grpcMsg := resp.Trailer.Get("Grpc-Message")
		if grpcMsg == "" {
			grpcMsg = resp.Header.Get("Grpc-Message")
		}
		if decoded, decErr := url.PathUnescape(grpcMsg); decErr == nil && decoded != "" {
			grpcMsg = decoded
		}
		return EmitResult{}, fmt.Errorf("hatchet EventsService.Push gRPC status %s: %s", grpcStatus, c.redactor.scrub(grpcMsg))
	}
	eventID := decodeEventIDFromGRPCFrame(body)
	if eventID == "" {
		eventID = ev.EventID
	}
	return EmitResult{
		HatchetEventID: eventID,
		Accepted:       true,
	}, nil
}

func appendProtoVarint(b []byte, v uint64) []byte {
	return binary.AppendUvarint(b, v)
}

func appendProtoBytes(b []byte, fieldNum uint64, data []byte) []byte {
	b = appendProtoVarint(b, (fieldNum<<3)|2)
	b = appendProtoVarint(b, uint64(len(data)))
	return append(b, data...)
}

func encodePushEventRequest(key, payload string, ts time.Time, additionalMeta string) []byte {
	var b []byte
	if key != "" {
		b = appendProtoBytes(b, 1, []byte(key))
	}
	if payload != "" {
		b = appendProtoBytes(b, 2, []byte(payload))
	}
	var tsBuf []byte
	if sec := ts.Unix(); sec > 0 {
		tsBuf = appendProtoVarint(tsBuf, 1<<3)
		tsBuf = appendProtoVarint(tsBuf, uint64(sec))
	}
	if nanos := ts.Nanosecond(); nanos > 0 {
		tsBuf = appendProtoVarint(tsBuf, 2<<3)
		tsBuf = appendProtoVarint(tsBuf, uint64(nanos))
	}
	if len(tsBuf) > 0 {
		b = appendProtoBytes(b, 3, tsBuf)
	}
	if additionalMeta != "" {
		b = appendProtoBytes(b, 4, []byte(additionalMeta))
	}
	return b
}

func decodeEventIDFromGRPCFrame(frame []byte) string {
	if len(frame) < 5 || frame[0] != 0 {
		return ""
	}
	msgLen := int(binary.BigEndian.Uint32(frame[1:5]))
	if msgLen <= 0 || len(frame) < 5+msgLen {
		return ""
	}
	msg := frame[5 : 5+msgLen]
	for len(msg) > 0 {
		tag, n := binary.Uvarint(msg)
		if n <= 0 {
			return ""
		}
		msg = msg[n:]
		fieldNum := tag >> 3
		wireType := tag & 0x7
		switch wireType {
		case 0:
			_, m := binary.Uvarint(msg)
			if m <= 0 {
				return ""
			}
			msg = msg[m:]
		case 2:
			l, m := binary.Uvarint(msg)
			if m <= 0 || l > uint64(len(msg[m:])) {
				return ""
			}
			nBytes := int(l) // #nosec G115 -- bounded by len(msg[m:])
			val := msg[m : m+nBytes]
			msg = msg[m+nBytes:]
			if fieldNum == 2 { // Event.event_id
				return string(val)
			}
		case 1:
			if len(msg) < 8 {
				return ""
			}
			msg = msg[8:]
		case 5:
			if len(msg) < 4 {
				return ""
			}
			msg = msg[4:]
		default:
			return ""
		}
	}
	return ""
}

// SubmitWorkstream triggers a Hatchet v1 workflow run with stamped lineage and
// correlation metadata via POST /api/v1/stable/tenants/{tenant}/workflow-runs/trigger.
func (c *HTTPHatchetClient) SubmitWorkstream(ctx context.Context, sub ChildWorkstreamSubmission) (SpawnReceipt, error) {
	if c == nil {
		return SpawnReceipt{}, errors.New("hatchet client is nil")
	}
	wf := strings.TrimSpace(sub.WorkflowName)
	if wf == "" {
		wf = sub.DeliverableAdapter
	}
	if wf == "" {
		wf = "engineering"
	}
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(c.tenant) + "/workflow-runs/trigger"

	inputData := map[string]any{
		"workstream_id":        sub.WorkstreamID,
		"parent_workstream_id": sub.ParentWorkstreamID,
		"spawn_depth":          sub.SpawnDepth,
		"workclass_id":         sub.WorkClassID,
		"deliverable_adapter":  sub.DeliverableAdapter,
		"trigger":              sub.Trigger,
		"title":                sub.Title,
		"description":          sub.Description,
		"repo":                 sub.Repo,
		"goal_id":              sub.GoalID,
		"change_id":            sub.ChangeID,
		"slice_key":            sub.SliceKey,
		"plan_fingerprint":     sub.PlanFingerprint,
		"target_paths":         sub.TargetPaths,
		"estimated_usd":        sub.EstimatedUSD,
		"correlation":          sub.Correlation,
		"input":                sub.Input,
	}
	if sub.TenantID != "" {
		inputData["tenant_id"] = sub.TenantID
	}
	reqBody := map[string]any{
		"workflowName":       wf,
		"input":              inputData,
		"additionalMetadata": sub.Metadata,
	}
	respMap, err := c.postJSON(ctx, u.String(), reqBody)
	if err != nil {
		return SpawnReceipt{}, err
	}
	runID := firstStringField(respMap, "run.metadata.id", "metadata.id", "workflowRunId", "workflow_run_id", "run_id", "id")
	return SpawnReceipt{
		WorkstreamID:  sub.WorkstreamID,
		WorkflowRunID: runID,
		WorkflowName:  wf,
		Accepted:      true,
	}, nil
}

func (c *HTTPHatchetClient) postJSON(ctx context.Context, endpoint string, payload any) (map[string]any, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal hatchet request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("build hatchet request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, errors.New(c.redactor.scrub(fmt.Sprintf("hatchet request failed: %v", err)))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, errors.New(c.redactor.scrub(fmt.Sprintf("read hatchet response: %v", err)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(c.redactor.scrub(string(body)))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return nil, fmt.Errorf("hatchet API returned HTTP %d: %s", resp.StatusCode, msg)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return map[string]any{}, nil
	}
	return out, nil
}

func firstStringField(m map[string]any, paths ...string) string {
	for _, p := range paths {
		cur := any(m)
		ok := true
		for seg := range strings.SplitSeq(p, ".") {
			obj, isMap := cur.(map[string]any)
			if !isMap {
				ok = false
				break
			}
			cur, ok = obj[seg]
			if !ok {
				break
			}
		}
		if ok {
			if s, isStr := cur.(string); isStr && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func resolveSecret(inline, file string) (string, error) {
	if s := strings.TrimSpace(inline); s != "" {
		return s, nil
	}
	file = strings.TrimSpace(file)
	if file == "" {
		return "", nil
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", file)
	}
	return s, nil
}

func parseHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not a valid http(s) URL", raw)
	}
	if u.User != nil {
		return nil, errors.New("credentials must not be embedded in URL; use token_file instead")
	}
	return u, nil
}
