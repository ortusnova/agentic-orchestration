package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// ---------------------------------------------------------------------------
// romcp PlanningStateProvider tenant-context adapter
// ---------------------------------------------------------------------------

var _ romcp.PlanningStateProvider = (*romcpPlanningStateAdapter)(nil)

type romcpPlanningStateAdapter struct {
	provider romcp.PlanningStateProvider
}

func (a *romcpPlanningStateAdapter) scopedContext(ctx context.Context) (context.Context, error) {
	if a == nil || a.provider == nil {
		return nil, errors.New("planning state provider unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tid := domain.TenantID(romcp.TenantIDFromContext(ctx)).Normalized()
	if tid.IsEmpty() {
		return nil, domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
	}
	if err := tid.Validate(); err != nil {
		return nil, err
	}
	return apihttp.ContextWithTenantID(ctx, tid), nil
}

func (a *romcpPlanningStateAdapter) GetGoals(ctx context.Context, statusFilter string, limit int) (any, error) {
	scopedCtx, err := a.scopedContext(ctx)
	if err != nil {
		return nil, err
	}
	return a.provider.GetGoals(scopedCtx, statusFilter, limit)
}

func (a *romcpPlanningStateAdapter) GetPlanStatus(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error) {
	scopedCtx, err := a.scopedContext(ctx)
	if err != nil {
		return nil, err
	}
	return a.provider.GetPlanStatus(scopedCtx, changeFilter, storyFilter, limit)
}

// ---------------------------------------------------------------------------
// Durable Postgres/SQLite HITL approval adapter replacing InMemoryApprovalStore
// ---------------------------------------------------------------------------

var _ workstream.PendingApprovalStore = (*storeApprovalAdapter)(nil)

type storeApprovalAdapter struct {
	store *store.Store
}

func (a *storeApprovalAdapter) resolveTenant(ctx context.Context, explicit string) (domain.TenantID, error) {
	ctxTid := domain.TenantID(workstream.TenantIDFromContext(ctx)).Normalized()
	expTid := domain.TenantID(explicit).Normalized()
	if !ctxTid.IsEmpty() && !expTid.IsEmpty() && ctxTid != expTid {
		return "", domain.NewError(domain.ErrCodeForbidden, "tenant context mismatch")
	}
	tid := ctxTid
	if tid.IsEmpty() {
		tid = expTid
	}
	if tid.IsEmpty() {
		return "", domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
	}
	if err := tid.Validate(); err != nil {
		return "", err
	}
	return tid, nil
}

func (a *storeApprovalAdapter) Create(ctx context.Context, item workstream.PendingApproval) (workstream.PendingApproval, error) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, errors.New("hitl approval store unavailable")
	}
	tenantID, err := a.resolveTenant(ctx, item.TenantID)
	if err != nil {
		return workstream.PendingApproval{}, err
	}
	violations := make([]map[string]any, 0, len(item.Violations))
	for _, v := range item.Violations {
		violations = append(violations, map[string]any{
			"raw_path":       v.RawPath,
			"canonical_path": v.CanonicalPath,
			"pattern":        v.Pattern,
			"reason":         string(v.Reason),
			"message":        v.Message,
		})
	}
	var corr map[string]any
	if raw, err := json.Marshal(item.Correlation); err == nil {
		_ = json.Unmarshal(raw, &corr)
	}
	var created domain.HITLApproval
	if err := a.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var createErr error
		created, createErr = repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 item.ID,
			Status:             domain.HITLApprovalStatus(item.Status),
			RequestedWorkClass: item.RequestedWorkClass,
			CallerWorkClass:    item.CallerWorkClass,
			CallerWorker:       item.CallerWorker,
			CallerJob:          item.CallerJob,
			ParentWorkstreamID: domain.WorkstreamID(item.ParentWorkstreamID),
			ChildSpawnDepth:    item.ChildSpawnDepth,
			Repository:         item.Repo,
			Title:              item.Title,
			Description:        item.Description,
			TargetPaths:        item.TargetPaths,
			DenialReason:       string(item.Reason),
			Message:            item.Message,
			Violations:         violations,
			Correlation:        corr,
			CreatedAt:          item.CreatedAt,
		})
		return createErr
	}); err != nil {
		return workstream.PendingApproval{}, err
	}
	item.ID = created.ID
	item.TenantID = string(tenantID)
	item.Status = workstream.PendingApprovalStatus(created.Status)
	item.CreatedAt = created.CreatedAt
	return item, nil
}

func (a *storeApprovalAdapter) List(ctx context.Context) []workstream.PendingApproval {
	if a == nil || a.store == nil {
		return nil
	}
	tenantID, err := a.resolveTenant(ctx, "")
	if err != nil {
		return nil
	}
	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	if _, hasDeadline := readCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(readCtx, 5*time.Second)
		defer cancel()
	}
	var rows []domain.HITLApproval
	if err := a.store.Read(readCtx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Approvals.ListHITLApprovals(readCtx, store.HITLApprovalFilter{})
		return listErr
	}); err != nil {
		return nil
	}
	out := make([]workstream.PendingApproval, 0, len(rows))
	for _, r := range rows {
		out = append(out, hitlToWorkstreamApproval(tenantID, r))
	}
	return out
}

func (a *storeApprovalAdapter) Get(ctx context.Context, id string) (workstream.PendingApproval, bool) {
	if a == nil || a.store == nil {
		return workstream.PendingApproval{}, false
	}
	tenantID, err := a.resolveTenant(ctx, "")
	if err != nil {
		return workstream.PendingApproval{}, false
	}
	readCtx := ctx
	if readCtx == nil {
		readCtx = context.Background()
	}
	if _, hasDeadline := readCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		readCtx, cancel = context.WithTimeout(readCtx, 5*time.Second)
		defer cancel()
	}
	var row domain.HITLApproval
	if err := a.store.Read(readCtx, tenantID, func(repos store.Repos) error {
		var getErr error
		row, getErr = repos.Approvals.GetHITLApproval(readCtx, id)
		return getErr
	}); err != nil {
		return workstream.PendingApproval{}, false
	}
	return hitlToWorkstreamApproval(tenantID, row), true
}

func hitlToWorkstreamApproval(tenantID domain.TenantID, r domain.HITLApproval) workstream.PendingApproval {
	violations := make([]workclass.PathViolation, 0, len(r.Violations))
	for _, m := range r.Violations {
		rawPath, _ := m["raw_path"].(string)
		canonPath, _ := m["canonical_path"].(string)
		pat, _ := m["pattern"].(string)
		reason, _ := m["reason"].(string)
		msg, _ := m["message"].(string)
		violations = append(violations, workclass.PathViolation{
			RawPath:       rawPath,
			CanonicalPath: canonPath,
			Pattern:       pat,
			Reason:        workclass.DenialReason(reason),
			Message:       msg,
		})
	}
	var corr workstream.CorrelationMeta
	if len(r.Correlation) > 0 {
		if raw, err := json.Marshal(r.Correlation); err == nil {
			_ = json.Unmarshal(raw, &corr)
		}
	}
	return workstream.PendingApproval{
		ID:                 r.ID,
		TenantID:           string(tenantID),
		Status:             workstream.PendingApprovalStatus(r.Status),
		RequestedWorkClass: r.RequestedWorkClass,
		CallerWorkClass:    r.CallerWorkClass,
		CallerWorker:       r.CallerWorker,
		CallerJob:          r.CallerJob,
		ParentWorkstreamID: r.ParentWorkstreamID.String(),
		ChildSpawnDepth:    r.ChildSpawnDepth,
		Repo:               r.Repository,
		Title:              r.Title,
		Description:        r.Description,
		TargetPaths:        r.TargetPaths,
		Reason:             workclass.DenialReason(r.DenialReason),
		Message:            r.Message,
		Violations:         violations,
		Correlation:        corr,
		CreatedAt:          r.CreatedAt,
	}
}

// ---------------------------------------------------------------------------
// HITL OnGateResolved callback delegating to GoalGateService
// ---------------------------------------------------------------------------

func newOnGateResolvedHandler(
	svc *service.GoalGateService,
	log *slog.Logger,
) func(ctx context.Context, res store.GateResolution) {
	return func(ctx context.Context, res store.GateResolution) {
		if svc == nil {
			return
		}
		p, ok := apihttp.PrincipalFromContext(ctx)
		if !ok || p.TenantID.IsEmpty() {
			return
		}
		tenantID := p.TenantID.Normalized()
		if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantID, res); err != nil && log != nil {
			log.Warn("failed to advance workstream after gate resolution",
				slog.String("tenant_id", string(tenantID)),
				slog.String("gate_id", res.GateID),
				slog.String("workstream_id", res.Item.WorkstreamID.Normalized().String()),
				slog.String("error", err.Error()),
			)
		}
	}
}

// ---------------------------------------------------------------------------
// Production apihttp.WorkstreamRelay forwarding SSE/commands to acp-broker
// ---------------------------------------------------------------------------

type httpWorkstreamRelay struct {
	store  *store.Store
	client *http.Client
}

func newHTTPWorkstreamRelay(st *store.Store) *httpWorkstreamRelay {
	return &httpWorkstreamRelay{
		store:  st,
		client: &http.Client{Timeout: 30 * time.Second},
	}
}

func (r *httpWorkstreamRelay) resolveTenantID(ctx context.Context) (domain.TenantID, bool) {
	if p, ok := apihttp.PrincipalFromContext(ctx); ok && !p.TenantID.IsEmpty() {
		tid := p.TenantID.Normalized()
		if tid.Validate() == nil {
			return tid, true
		}
	}
	return "", false
}

func (r *httpWorkstreamRelay) resolveBrokerURL(ctx context.Context, ws domain.Workstream) string {
	for _, key := range []string{"broker_url", "acp_broker_url", "http_url"} {
		if u := strings.TrimSpace(mapString(ws.Metadata, key)); u != "" {
			return u
		}
	}
	if r != nil && r.store != nil {
		tenantID, ok := r.resolveTenantID(ctx)
		if !ok {
			return ""
		}
		for _, sid := range []string{mapString(ws.Metadata, "session_id"), ws.ID.String()} {
			if sid == "" {
				continue
			}
			var sess domain.Session
			if err := r.store.Read(ctx, tenantID, func(repos store.Repos) error {
				var getErr error
				sess, getErr = repos.Sessions.GetSession(ctx, sid)
				return getErr
			}); err == nil {
				if u := strings.TrimSpace(sess.BrokerURL); u != "" {
					return u
				}
			}
		}
	}
	return ""
}

func validateBrokerHTTPURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return "", fmt.Errorf("invalid acp-broker url %q", raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func (r *httpWorkstreamRelay) StreamEvents(
	ctx context.Context,
	ws domain.Workstream,
	lastEventID string,
	emit func(apihttp.TaskEvent) error,
) error {
	rawURL := r.resolveBrokerURL(ctx, ws)
	if rawURL == "" {
		return errors.New("no active acp-broker url for workstream")
	}
	base, err := validateBrokerHTTPURL(rawURL)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/events", nil) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if strings.TrimSpace(lastEventID) != "" {
		req.Header.Set("Last-Event-ID", strings.TrimSpace(lastEventID))
	}
	streamClient := &http.Client{}
	resp, err := streamClient.Do(req) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("acp-broker /events returned HTTP %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var evType, evID string
	var dataLines []string
	flush := func() error {
		if len(dataLines) == 0 {
			evType = ""
			evID = ""
			return nil
		}
		rawData := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		payload := map[string]any{}
		if err := json.Unmarshal([]byte(rawData), &payload); err != nil {
			payload = map[string]any{"raw": rawData}
		}
		var seq int64
		if evID != "" {
			if n, err := strconv.ParseInt(evID, 10, 64); err == nil {
				seq = n
			}
		}
		ev := apihttp.TaskEvent{
			ID:    evID,
			Seq:   seq,
			Event: firstNonEmpty(evType, "message"),
			Data:  payload,
		}
		evType = ""
		evID = ""
		return emit(ev)
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			evType = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "id:"); ok {
			evID = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return scanner.Err()
}

func (r *httpWorkstreamRelay) SendCommand(
	ctx context.Context,
	ws domain.Workstream,
	cmd map[string]any,
	caller domain.Principal,
) (int, map[string]any, error) {
	rawURL := r.resolveBrokerURL(ctx, ws)
	if rawURL == "" {
		return http.StatusConflict, map[string]any{
			"error": map[string]any{
				"code":    "broker_unavailable",
				"message": "workstream does not have an active acp-broker endpoint",
			},
		}, nil
	}
	base, err := validateBrokerHTTPURL(rawURL)
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	encoded, err := json.Marshal(cmd)
	if err != nil {
		return http.StatusBadRequest, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/commands", bytes.NewReader(encoded)) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if key := strings.TrimSpace(caller.Key()); key != "" {
		req.Header.Set("X-AO-Principal", key)
	}
	resp, err := r.client.Do(req) // #nosec G704 -- validated acp-broker URL
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if err != nil {
		return http.StatusBadGateway, nil, err
	}
	body := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			body = map[string]any{"raw": strings.TrimSpace(string(raw))}
		}
	}
	return resp.StatusCode, body, nil
}
