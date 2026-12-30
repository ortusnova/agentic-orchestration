package interactive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

// WorkspaceMount describes one materialized workspace binding mounted into the
// leased interactive sandbox.
type WorkspaceMount struct {
	URI         string
	LocalDir    string
	MountPath   string
	ReadOnly    bool
	CopyOnWrite bool
}

// SandboxSpec describes the sandbox a SandboxLeaser should allocate for an
// interactive session.
type SandboxSpec struct {
	SessionID    string
	TenantID     string
	Principal    string
	Profile      string
	Workclass    string
	Nested       bool
	Backend      string
	WorkspaceDir string
	MountPath    string
	ReadOnly     bool
	Workspaces   []WorkspaceMount
	SandboxEnv   map[string]string
	ResumedFrom  string
	SessionMode  string
}

// SandboxHandle represents a leased sandbox instance (gVisor warm-pool pod or
// nested smolvm microVM).
type SandboxHandle struct {
	ID      string
	Backend string
	Warm    bool
}

// SandboxLeaser acquires and releases sandboxes for interactive leases.
type SandboxLeaser interface {
	Acquire(ctx context.Context, spec SandboxSpec) (SandboxHandle, error)
	Release(ctx context.Context, handle SandboxHandle) error
}

// sandboxMountSyncer is optionally implemented by SandboxLeaser backends
// (such as k8s-sandbox) whose workspace mounts are copied into the guest
// filesystem rather than shared live, so edits inside the sandbox are synced
// back to the worker host directory before checkpointing.
type sandboxMountSyncer interface {
	SyncFromGuest(ctx context.Context, handle SandboxHandle, hostDir, guestPath string) error
}

// BrokerSpec configures the human-first acp-broker attached to a leased sandbox.
type BrokerSpec struct {
	SessionID    string
	TenantID     string
	WorkstreamID string
	Workclass    string
	Principal    string
	Sandbox      SandboxHandle
	SessionMode  string
	Workspace    string
	Model        string
	ResumedFrom  string
	ForgeRepos   []ForgeRepoGrant
}

// BrokerHandle represents a running human-first acp-broker instance.
type BrokerHandle struct {
	URL         string
	ViewerToken secret.Secret
	Stop        func(ctx context.Context) error
}

// BrokerStarter starts a human-first acp-broker for an interactive sandbox.
type BrokerStarter interface {
	Start(ctx context.Context, spec BrokerSpec) (BrokerHandle, error)
}

// LeaseCallbacks optionally notifies an external coordinator (e.g. workbench)
// on lease state transitions.
type LeaseCallbacks interface {
	OnLeaseStarted(ctx context.Context, status LeaseStatus)
	OnLeaseCheckpointed(ctx context.Context, sessionID, checkpointRef string)
	OnLeaseEnded(ctx context.Context, result LeaseResult)
}

// ManagerConfig configures a LeaseManager.
type ManagerConfig struct {
	WorkerID         string
	WorkspaceRoot    string
	Workspaces       *workspace.Registry
	WorkClassCatalog *workclass.Catalog
	Profiles         map[string]SessionProfilePolicy
	Leaser           SandboxLeaser
	Broker           BrokerStarter
	Callbacks        LeaseCallbacks
	Telemetry        cp.SpanRecorder
	Now              func() time.Time
	Log              *slog.Logger
}

type controlOp int

const (
	opTouch controlOp = iota
	opCheckpoint
	opStop
)

type controlRequest struct {
	op        controlOp
	hibernate bool
	reason    string
	reply     chan controlReply
}

type controlReply struct {
	checkpointRef string
	syncResults   []workspace.SyncResult
	err           error
}

type activeLease struct {
	mu           sync.RWMutex
	sessionID    string
	tenantID     string
	workstreamID string
	principal    string
	backend      string
	sandboxID    string
	brokerURL    string
	checkpoint   string
	lastActivity time.Time
	ctrl         chan controlRequest
	done         chan struct{}
}

func (a *activeLease) snapshot() LeaseStatus {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return LeaseStatus{
		SessionID:     a.sessionID,
		TenantID:      a.tenantID,
		WorkstreamID:  a.workstreamID,
		Principal:     a.principal,
		State:         LeaseStateRunning,
		Backend:       a.backend,
		SandboxID:     a.sandboxID,
		BrokerURL:     a.brokerURL,
		CheckpointRef: a.checkpoint,
		LastActivity:  a.lastActivity,
	}
}

// LeaseManager runs interactive:sandbox-lease workflows on a worker-daemon,
// coordinating pluggable WorkspaceProviders, sandbox allocation, human-first
// acp-broker hosting, idle hibernation, and transparent resume.
type LeaseManager struct {
	workerID         string
	workspaceRoot    string
	workspaces       *workspace.Registry
	workClassCatalog *workclass.Catalog
	profiles         map[string]SessionProfilePolicy
	leaser           SandboxLeaser
	broker           BrokerStarter
	callbacks        LeaseCallbacks
	telemetry        cp.SpanRecorder
	now              func() time.Time
	log              *slog.Logger

	mu     sync.RWMutex
	active map[string]*activeLease
}

// NewLeaseManager constructs a LeaseManager.
func NewLeaseManager(cfg ManagerConfig) *LeaseManager {
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Log
	if log == nil {
		log = slog.Default()
	}
	leaser := cfg.Leaser
	if leaser == nil {
		leaser = &noopSandboxLeaser{}
	}
	catalog := cfg.WorkClassCatalog
	if catalog == nil {
		if presets, err := workclass.LoadPresets(); err == nil {
			catalog = presets
		}
	}
	profiles := cfg.Profiles
	if len(profiles) == 0 {
		profiles = DefaultSessionProfilePolicies()
	}
	return &LeaseManager{
		workerID:         cfg.WorkerID,
		workspaceRoot:    cfg.WorkspaceRoot,
		workspaces:       cfg.Workspaces,
		workClassCatalog: catalog,
		profiles:         profiles,
		leaser:           leaser,
		broker:           cfg.Broker,
		callbacks:        cfg.Callbacks,
		telemetry:        cfg.Telemetry,
		now:              nowFn,
		log:              log,
		active:           make(map[string]*activeLease),
	}
}

// Active returns the live status of a running interactive lease on this worker.
func (m *LeaseManager) Active(sessionID string) (LeaseStatus, bool) {
	m.mu.RLock()
	a, ok := m.active[sessionID]
	m.mu.RUnlock()
	if !ok {
		return LeaseStatus{}, false
	}
	return a.snapshot(), true
}

// ActiveSessionIDs returns a snapshot of all currently active interactive
// session IDs on this worker (for graceful checkpointing on pressure yield).
func (m *LeaseManager) ActiveSessionIDs() []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.active) == 0 {
		return nil
	}
	ids := make([]string, 0, len(m.active))
	for id := range m.active {
		ids = append(ids, id)
	}
	return ids
}

// Touch resets the idle hibernation timer for an active interactive lease.
func (m *LeaseManager) Touch(ctx context.Context, sessionID string) error {
	if ctx == nil {
		return errors.New("interactive: context is required")
	}
	return m.sendControl(ctx, sessionID, controlRequest{op: opTouch})
}

// Checkpoint syncs/checkpoints the workspaces of an active interactive lease,
// optionally hibernating the sandbox immediately afterward.
func (m *LeaseManager) Checkpoint(ctx context.Context, sessionID string, hibernate bool) (string, []workspace.SyncResult, error) {
	reply := make(chan controlReply, 1)
	if err := m.sendControl(ctx, sessionID, controlRequest{
		op:        opCheckpoint,
		hibernate: hibernate,
		reason:    "explicit checkpoint",
		reply:     reply,
	}); err != nil {
		return "", nil, err
	}
	select {
	case r := <-reply:
		return r.checkpointRef, r.syncResults, r.err
	case <-ctx.Done():
		return "", nil, ctx.Err()
	}
}

// Stop gracefully checkpoints and stops an active interactive lease.
func (m *LeaseManager) Stop(ctx context.Context, sessionID, reason string) (string, error) {
	reply := make(chan controlReply, 1)
	if err := m.sendControl(ctx, sessionID, controlRequest{
		op:     opStop,
		reason: reason,
		reply:  reply,
	}); err != nil {
		return "", err
	}
	select {
	case r := <-reply:
		return r.checkpointRef, r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (m *LeaseManager) sendControl(ctx context.Context, sessionID string, req controlRequest) error {
	m.mu.RLock()
	a, ok := m.active[sessionID]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrLeaseNotFound, sessionID)
	}
	select {
	case a.ctrl <- req:
		return nil
	case <-a.done:
		return fmt.Errorf("%w: %s", ErrLeaseNotFound, sessionID)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RunLease executes one durable interactive:sandbox-lease run until idle
// hibernation, explicit stop, or context cancellation.
func (m *LeaseManager) RunLease(ctx context.Context, req LeaseRequest) (res LeaseResult, retErr error) {
	started := m.now().UTC()
	defer func() {
		if m.telemetry != nil {
			sp := cp.OTLPSpan{
				ServiceName:  "worker-daemon",
				ScopeName:    "worker-daemon/interactive",
				Name:         "interactive.sandbox-lease",
				TenantID:     req.TenantID,
				WorkstreamID: req.WorkstreamID,
				JobID:        req.SessionID,
				Attempt:      1,
				DeployEnv:    req.DeployEnv,
				Model:        req.Model,
				StartTime:    started,
				EndTime:      m.now().UTC(),
				Status:       "ok",
				Attributes: []cp.OTLPAttribute{
					cp.StrAttr(cp.AttrSessionID, req.SessionID),
				},
			}
			if retErr != nil {
				sp.Status = "error"
				sp.ErrorMessage = retErr.Error()
			}
			m.telemetry.RecordSpan(ctx, sp)
		}
	}()
	notifyEarlyFailure := func(backend string, err error) (LeaseResult, error) {
		res := LeaseResult{
			SessionID:    req.SessionID,
			TenantID:     req.TenantID,
			WorkstreamID: req.WorkstreamID,
			Principal:    req.Principal,
			State:        LeaseStateFailed,
			Backend:      backend,
			Reason:       err.Error(),
			SessionMode:  SessionModeInteractive,
		}
		if m.callbacks != nil && strings.TrimSpace(req.SessionID) != "" {
			cbCtx, cbCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			if strings.TrimSpace(req.TenantID) != "" {
				cbCtx = cp.WithTenantID(cbCtx, req.TenantID)
			}
			m.callbacks.OnLeaseEnded(cbCtx, res)
			cbCancel()
		}
		return res, err
	}

	if err := req.Validate(); err != nil {
		return notifyEarlyFailure("", err)
	}
	if m.workspaces == nil {
		return notifyEarlyFailure("", errors.New("interactive: workspace registry is required"))
	}

	bindings := req.EffectiveBindings()
	if err := ValidateWorkspacesAgainstPolicy(req, bindings, m.profiles, m.workClassCatalog); err != nil {
		return notifyEarlyFailure("", err)
	}
	for _, b := range bindings {
		if err := m.workspaces.Validate(b); err != nil {
			return notifyEarlyFailure("", err)
		}
	}

	rootDir := m.workspaceRoot
	if rootDir == "" {
		rootDir = os.TempDir()
	}
	sessionRoot := filepath.Join(rootDir, sanitizeSessionDir(req.SessionID))
	if err := os.MkdirAll(sessionRoot, 0o700); err != nil {
		return notifyEarlyFailure("", fmt.Errorf("interactive: create session dir: %w", err))
	}

	materialized := make([]*workspace.MaterializedWorkspace, 0, len(bindings))
	cleanupWorkspaces := func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		for _, ws := range materialized {
			_ = m.workspaces.Cleanup(cleanCtx, ws)
		}
		_ = os.RemoveAll(sessionRoot)
	}

	if strings.TrimSpace(req.TenantID) != "" {
		ctx = cp.WithTenantID(ctx, req.TenantID)
	}
	mergedEnv := map[string]string{
		"ACP_SESSION_MODE": SessionModeInteractive,
		"AO_SESSION_ID":    req.SessionID,
		"AO_PRINCIPAL":     req.Principal,
	}
	for idx, b := range bindings {
		targetDir := filepath.Join(sessionRoot, fmt.Sprintf("binding-%d", idx))
		ws, err := m.workspaces.Materialize(ctx, b, targetDir)
		if err != nil {
			cleanupWorkspaces()
			return notifyEarlyFailure("", err)
		}
		materialized = append(materialized, ws)
		maps.Copy(mergedEnv, ws.CloneSandboxEnv())
	}

	primary := materialized[0]
	mounts := make([]WorkspaceMount, len(materialized))
	for i, ws := range materialized {
		mountPath := strings.TrimSpace(ws.Binding.MountPath)
		if mountPath == "" {
			if i == 0 {
				mountPath = "/workspace"
			} else {
				mountPath = fmt.Sprintf("/workspace-%d", i)
			}
		}
		mounts[i] = WorkspaceMount{
			URI:         ws.Binding.URI,
			LocalDir:    ws.LocalDir,
			MountPath:   mountPath,
			ReadOnly:    ws.ReadOnly,
			CopyOnWrite: ws.CopyOnWrite,
		}
	}
	backend := TargetBackend(req.Nested)
	sbSpec := SandboxSpec{
		SessionID:    req.SessionID,
		TenantID:     req.TenantID,
		Principal:    req.Principal,
		Profile:      req.Profile,
		Workclass:    req.Workclass,
		Nested:       req.Nested,
		Backend:      backend,
		WorkspaceDir: primary.LocalDir,
		MountPath:    mounts[0].MountPath,
		ReadOnly:     primary.ReadOnly,
		Workspaces:   mounts,
		SandboxEnv:   mergedEnv,
		ResumedFrom:  req.ResumeCheckpointRef,
		SessionMode:  SessionModeInteractive,
	}
	sb, err := m.leaser.Acquire(ctx, sbSpec)
	if err != nil {
		cleanupWorkspaces()
		return notifyEarlyFailure(backend, err)
	}
	if sb.Backend != "" {
		backend = sb.Backend
	}

	var brokerHandle BrokerHandle
	if m.broker != nil {
		brokerHandle, err = m.broker.Start(ctx, BrokerSpec{
			SessionID:    req.SessionID,
			TenantID:     req.TenantID,
			WorkstreamID: req.WorkstreamID,
			Workclass:    req.Workclass,
			Principal:    req.Principal,
			Sandbox:      sb,
			SessionMode:  SessionModeInteractive,
			Workspace:    primary.LocalDir,
			Model:        req.Model,
			ResumedFrom:  req.ResumeCheckpointRef,
			ForgeRepos:   req.ForgeRepos,
		})
		if err != nil {
			relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_ = m.leaser.Release(relCtx, sb)
			relCancel()
			cleanupWorkspaces()
			return notifyEarlyFailure(backend, err)
		}
	}

	lease := &activeLease{
		sessionID:    req.SessionID,
		tenantID:     req.TenantID,
		workstreamID: req.WorkstreamID,
		principal:    req.Principal,
		backend:      backend,
		sandboxID:    sb.ID,
		brokerURL:    brokerHandle.URL,
		checkpoint:   req.ResumeCheckpointRef,
		lastActivity: m.now().UTC(),
		ctrl:         make(chan controlRequest, 16),
		done:         make(chan struct{}),
	}

	m.mu.Lock()
	if _, exists := m.active[req.SessionID]; exists {
		m.mu.Unlock()
		if brokerHandle.Stop != nil {
			stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_ = brokerHandle.Stop(stopCtx)
			stopCancel()
		}
		relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		_ = m.leaser.Release(relCtx, sb)
		relCancel()
		cleanupWorkspaces()
		return LeaseResult{SessionID: req.SessionID, State: LeaseStateFailed, Backend: backend, SessionMode: SessionModeInteractive}, fmt.Errorf("interactive: session %q already has an active lease", req.SessionID)
	}
	m.active[req.SessionID] = lease
	m.mu.Unlock()

	if strings.TrimSpace(req.TenantID) != "" {
		ctx = cp.WithTenantID(ctx, req.TenantID)
	}
	if m.callbacks != nil {
		status := lease.snapshot()
		status.ViewerToken = brokerHandle.ViewerToken
		m.callbacks.OnLeaseStarted(ctx, status)
	}

	defer func() {
		m.mu.Lock()
		delete(m.active, req.SessionID)
		m.mu.Unlock()
		close(lease.done)
	}()

	checkpointAll := func(cctx context.Context) (string, []workspace.SyncResult, error) {
		if strings.TrimSpace(req.TenantID) != "" {
			cctx = cp.WithTenantID(cctx, req.TenantID)
		}
		cctx = withSessionCallbackMeta(cctx, req.WorkstreamID, req.Principal)
		var (
			primaryRef string
			results    []workspace.SyncResult
		)
		syncer, hasSyncer := m.leaser.(sandboxMountSyncer)
		for i, ws := range materialized {
			if ws.ReadOnly || ws.CopyOnWrite {
				continue
			}
			if hasSyncer {
				if serr := syncer.SyncFromGuest(cctx, sb, ws.LocalDir, mounts[i].MountPath); serr != nil {
					return "", results, fmt.Errorf("interactive: sync guest workspace %q before checkpoint: %w", mounts[i].MountPath, serr)
				}
			}
			sr, cerr := m.workspaces.Checkpoint(cctx, ws)
			if cerr != nil {
				return "", results, cerr
			}
			if sr != nil {
				results = append(results, *sr)
				if primaryRef == "" && sr.CheckpointRef != "" {
					primaryRef = sr.CheckpointRef
				}
			}
		}
		if primaryRef != "" {
			lease.mu.Lock()
			lease.checkpoint = primaryRef
			lease.mu.Unlock()
			if m.callbacks != nil {
				m.callbacks.OnLeaseCheckpointed(cctx, req.SessionID, primaryRef)
			}
		}
		return primaryRef, results, nil
	}

	teardown := func(state LeaseState, reason string, ckptRef string, syncRes []workspace.SyncResult) LeaseResult {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		if brokerHandle.Stop != nil {
			_ = brokerHandle.Stop(stopCtx)
		}
		_ = m.leaser.Release(stopCtx, sb)
		cleanupWorkspaces()

		now := m.now().UTC()
		res := LeaseResult{
			SessionID:     req.SessionID,
			TenantID:      req.TenantID,
			WorkstreamID:  req.WorkstreamID,
			Principal:     req.Principal,
			State:         state,
			Backend:       backend,
			WorkerID:      m.workerID,
			SandboxID:     sb.ID,
			BrokerURL:     brokerHandle.URL,
			SessionMode:   SessionModeInteractive,
			CheckpointRef: ckptRef,
			ResumedFrom:   req.ResumeCheckpointRef,
			SyncResults:   syncRes,
			Reason:        reason,
		}
		switch state {
		case LeaseStateHibernated:
			res.HibernatedAt = &now
		case LeaseStateStopped:
			res.StoppedAt = &now
		case LeaseStateRunning, LeaseStateFailed:
			// Running/failed states do not populate hibernated or stopped timestamps.
		}
		if m.callbacks != nil {
			m.callbacks.OnLeaseEnded(stopCtx, res)
		}
		return res
	}

	idleTimeout := req.IdleTimeout()
	idleTimer := time.NewTimer(idleTimeout)
	defer idleTimer.Stop()

	resetIdle := func() {
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(idleTimeout)
		lease.mu.Lock()
		lease.lastActivity = m.now().UTC()
		lease.mu.Unlock()
	}

	for {
		select {
		case <-ctx.Done():
			cctx, ccancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			ref, syncRes, cerr := checkpointAll(cctx)
			ccancel()
			if cerr != nil {
				m.log.Warn("interactive lease shutdown checkpoint failed",
					slog.String("session_id", req.SessionID),
					slog.String("error", cerr.Error()),
				)
			}
			res := teardown(LeaseStateHibernated, "context cancelled", ref, syncRes)
			return res, nil

		case <-idleTimer.C:
			m.log.Info("interactive lease idle timeout; checkpointing and hibernating",
				slog.String("session_id", req.SessionID),
				slog.Duration("idle_timeout", idleTimeout))
			ref, syncRes, cerr := checkpointAll(ctx)
			if cerr != nil {
				res := teardown(LeaseStateFailed, "idle checkpoint failed: "+cerr.Error(), ref, syncRes)
				return res, cerr
			}
			return teardown(LeaseStateHibernated, "idle timeout", ref, syncRes), nil

		case creq := <-lease.ctrl:
			switch creq.op {
			case opTouch:
				resetIdle()
				if creq.reply != nil {
					creq.reply <- controlReply{}
				}
			case opCheckpoint:
				ref, syncRes, cerr := checkpointAll(ctx)
				if creq.reply != nil {
					creq.reply <- controlReply{checkpointRef: ref, syncResults: syncRes, err: cerr}
				}
				if cerr == nil && creq.hibernate {
					return teardown(LeaseStateHibernated, creq.reason, ref, syncRes), nil
				}
				if cerr == nil {
					resetIdle()
				}
			case opStop:
				ref, syncRes, cerr := checkpointAll(ctx)
				if creq.reply != nil {
					creq.reply <- controlReply{checkpointRef: ref, syncResults: syncRes, err: cerr}
				}
				reason := creq.reason
				if reason == "" {
					reason = "stopped by operator"
				}
				return teardown(LeaseStateStopped, reason, ref, syncRes), cerr
			}
		}
	}
}

type noopSandboxLeaser struct {
	mu  sync.Mutex
	seq int
}

func (n *noopSandboxLeaser) Acquire(_ context.Context, spec SandboxSpec) (SandboxHandle, error) {
	n.mu.Lock()
	n.seq++
	id := fmt.Sprintf("sb-%s-%d", spec.Backend, n.seq)
	n.mu.Unlock()
	return SandboxHandle{
		ID:      id,
		Backend: spec.Backend,
		Warm:    !spec.Nested,
	}, nil
}

func (n *noopSandboxLeaser) Release(_ context.Context, _ SandboxHandle) error { return nil }

func sanitizeSessionDir(id string) string {
	var b strings.Builder
	for i := 0; i < len(id) && b.Len() < 64; i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "session"
	}
	return b.String()
}
