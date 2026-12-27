package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// JournalDefaults bound the journal's queues and retries.
const (
	DefaultJournalEvents  = 4096
	DefaultJournalRetries = 3
)

// ErrNoWorkspace is returned when a checkpoint is asked for where no Git
// repository was found, such as a session that runs outside Git.
var ErrNoWorkspace = errors.New("broker: no workspace repository to checkpoint")

// JournalConfig configures the journal of one session.
type JournalConfig struct {
	// Transcripts is where the canonical transcript lives. Required.
	Transcripts transcript.Store

	// Snapshots stores workspace checkpoints. Nil journals no workspace.
	Snapshots resume.SnapshotStore

	// WorkstreamID, SessionID, and WorkerID identify the session. The
	// workstream ID is the orchestration's workstream, the session ID the
	// ACP session, and the worker ID the host holding the session now.
	WorkstreamID string
	SessionID    string
	WorkerID     string

	// Locator names the workspace: a directory inside its Git repository,
	// as the driver's session/new or session/load named it. Checkpoints
	// capture the repository around it.
	Locator string

	// Restored names the snapshot a cross-host restore already applied to
	// the workspace. It seeds the session metadata instead of a checkpoint.
	Restored        string
	RestoredHeadSHA string

	// Harness and SupportsSessionLoad describe the agent before it has
	// answered initialize, until the broker learns them.
	Harness             string
	SupportsSessionLoad bool

	// Kind is the transcript event kind of a turn-boundary checkpoint. Zero
	// selects transcript.KindCheckpoint.
	Kind string

	// Events bounds the canonical events queued for storage. Zero selects
	// DefaultJournalEvents.
	Events int

	// Retries is how many times a failed write is retried, backing off
	// between attempts. Zero selects DefaultJournalRetries.
	Retries int

	// Redactor scrubs registered literal secrets and canonical patterns from
	// recorded prompts, decisions, tool events, and stops. Nil falls back to
	// stateless secret.Scrub.
	Redactor *secret.Redactor

	Logger *slog.Logger
}

// Journal persists one session's canonical transcript and workspace
// checkpoints to central storage, so the session can resume on another
// host. NewJournal opens the central transcript at once; the broker starts
// the journal beside its loop with Start and stops it with Close.
//
// It runs on a goroutine of its own: the loop only hands it events, which
// never block the session. A full queue drops its oldest event, because a
// transcript that lost detail is better than a session that waits. The loop
// asks for checkpoints at turn boundaries, and Close takes the last one.
//
// A nil *Journal records nothing, so a broker without one calls it
// unconditionally.
type Journal struct {
	cfg JournalConfig
	log *slog.Logger

	// events, sessions, and checkpoints are the queues the loop writes to.
	events      chan transcript.Event
	sessions    chan SessionInfo
	checkpoints chan checkpointRequest

	// lastRef is the checkpoint the session metadata names, owned here.
	lastRef string
	lastSHA string

	// mu guards state shared with the loop; the fields below it are owned
	// by the journal goroutine.
	mu      sync.Mutex
	stopped bool
	broken  error

	runCtx    context.Context
	cancelRun context.CancelFunc

	startOnce sync.Once
	stopOnce  sync.Once
	stop      chan struct{}
	done      chan struct{}
}

// checkpointRequest asks the journal for one workspace checkpoint.
type checkpointRequest struct {
	kind    string
	onError func(error)
}

// NewJournal returns a journal for cfg, writing the session's metadata at
// once so an opening worker's session is visible before its first turn. It
// fails when the transcript store cannot be reached, which a start that
// restores a session should not proceed past.
func NewJournal(ctx context.Context, cfg JournalConfig) (*Journal, error) {
	switch {
	case cfg.Transcripts == nil:
		return nil, errors.New("broker: a journal needs a transcript store")
	case cfg.WorkstreamID == "" || cfg.SessionID == "":
		return nil, errors.New("broker: a journal needs a workstream ID and a session ID")
	case cfg.Locator == "":
		return nil, errors.New("broker: a journal needs a workspace locator")
	}
	j := NewJournalOffline(cfg)
	if err := j.recordSession(ctx, SessionInfo{AgentName: cfg.Harness, SupportsSessionLoad: cfg.SupportsSessionLoad}); err != nil {
		return nil, fmt.Errorf("broker: open session metadata: %w", err)
	}
	return j, nil
}

// NewJournalOffline returns a journal for cfg without touching central
// storage yet: it writes the session's metadata, along with the events it
// records, once the broker starts it.
func NewJournalOffline(cfg JournalConfig) *Journal {
	if cfg.Events <= 0 {
		cfg.Events = DefaultJournalEvents
	}
	if cfg.Retries <= 0 {
		cfg.Retries = DefaultJournalRetries
	}
	if cfg.Kind == "" {
		cfg.Kind = transcript.KindCheckpoint
	}
	if cfg.Harness == "" {
		cfg.Harness = "acp"
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	return &Journal{
		cfg:         cfg,
		log:         log,
		events:      make(chan transcript.Event, cfg.Events),
		sessions:    make(chan SessionInfo, 16),
		checkpoints: make(chan checkpointRequest, 8),
		lastRef:     cfg.Restored,
		lastSHA:     cfg.RestoredHeadSHA,
		runCtx:      runCtx,
		cancelRun:   cancelRun,
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
	}
}

// Start begins the journal goroutine.
func (j *Journal) Start() {
	if j == nil {
		return
	}
	j.startOnce.Do(func() { go j.run() })
}

// sessionOpened queues updated session metadata so the journal goroutine
// persists it without blocking the broker relay loop.
func (j *Journal) sessionOpened(info SessionInfo) {
	if j == nil {
		return
	}
	j.mu.Lock()
	stopped := j.stopped
	j.mu.Unlock()
	if stopped {
		return
	}
	j.Start()
	for {
		select {
		case j.sessions <- info:
			return
		default:
		}
		select {
		case <-j.sessions:
		default:
		}
	}
}

// Close stops the journal: it first waits for the background worker to drain
// queued events, session updates, and checkpoints (bounded by ctx), and then
// takes a final interrupted checkpoint if requested.
func (j *Journal) Close(ctx context.Context, interrupted bool) {
	if j == nil {
		return
	}
	j.mu.Lock()
	j.stopped = true
	j.mu.Unlock()
	j.stopOnce.Do(func() { close(j.stop) })
	closedInline := false
	j.startOnce.Do(func() {
		closedInline = true
		close(j.done)
	})
	if !closedInline {
		select {
		case <-j.done:
		case <-ctx.Done():
			j.cancelRun()
			return
		}
	}
	if interrupted && ctx.Err() == nil {
		j.checkpointNow(ctx, transcript.KindCheckpointInterrupted)
	}
	j.cancelRun()
}

// Broken returns the error that stopped the journal from writing, if any.
func (j *Journal) Broken() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.broken
}

// record queues ev, dropping the oldest queued event when the queue is full.
func (j *Journal) record(ev transcript.Event) {
	if j == nil {
		return
	}
	j.Start()
	ev.WorkerID = cmp.Or(ev.WorkerID, j.cfg.WorkerID)
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	j.mu.Lock()
	if j.stopped {
		j.mu.Unlock()
		return
	}
	j.mu.Unlock()
	for {
		select {
		case j.events <- ev:
			return
		default:
		}
		select {
		case dropped := <-j.events:
			j.log.Warn("transcript queue full; the oldest event is lost", slog.Int64("seq", dropped.Seq), slog.String("kind", dropped.Kind))
		default:
		}
	}
}

// run writes queued events, session updates, and settles checkpoint requests,
// then, once stopped, drains what is queued.
func (j *Journal) run() {
	defer close(j.done)
	defer j.finish()
	for {
		select {
		case info := <-j.sessions:
			j.writeSession(j.runCtx, info)
		case ev := <-j.events:
			j.writeBatch(j.runCtx, ev)
		case req := <-j.checkpoints:
			j.settle(j.runCtx, req)
		case <-j.stop:
			return
		}
	}
}

// finish marks the journal stopped, writes the session updates and events
// still queued, and settles the checkpoints still waiting.
func (j *Journal) finish() {
	j.mu.Lock()
	j.stopped = true
	j.mu.Unlock()
	for {
		select {
		case info := <-j.sessions:
			j.writeSession(j.runCtx, info)
			continue
		default:
		}
		break
	}
	for {
		select {
		case ev := <-j.events:
			j.writeBatch(j.runCtx, ev)
			continue
		default:
		}
		break
	}
	for {
		select {
		case req := <-j.checkpoints:
			j.settle(j.runCtx, req)
			continue
		default:
		}
		break
	}
}

func (j *Journal) writeSession(ctx context.Context, info SessionInfo) {
	err := j.retry(ctx, "session metadata", func(rctx context.Context) error {
		return j.recordSession(rctx, info)
	})
	if err != nil {
		j.log.Warn("session resumption metadata not stored", slog.Any("error", err))
	}
}

// writeBatch appends first plus any queued events (up to 64) in one batch.
func (j *Journal) writeBatch(ctx context.Context, first transcript.Event) {
	const maxBatch = 64
	batch := make([]transcript.Event, 1, maxBatch)
	batch[0] = first
	for draining := true; draining && len(batch) < maxBatch; {
		select {
		case ev := <-j.events:
			batch = append(batch, ev)
		default:
			draining = false
		}
	}
	err := j.retry(ctx, "event "+first.Kind, func(rctx context.Context) error {
		return j.cfg.Transcripts.Append(rctx, j.cfg.WorkstreamID, j.cfg.SessionID, batch...)
	})
	if err == nil {
		return
	}
	j.mu.Lock()
	j.broken = err
	j.mu.Unlock()
	j.log.Warn("transcript event not stored", slog.String("kind", first.Kind), slog.Any("error", err))
}

// settle runs one checkpoint request and reports its failure.
func (j *Journal) settle(ctx context.Context, req checkpointRequest) {
	if err := j.checkpoint(ctx, req.kind); err != nil && req.onError != nil {
		req.onError(err)
	}
}

// retry runs write until it succeeds or attempts run out, backing off
// between attempts. A nil error stops a request whose context is done.
func (j *Journal) retry(ctx context.Context, what string, write func(context.Context) error) error {
	var err error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= j.cfg.Retries; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
			backoff *= 2
		}
		if err = write(ctx); err == nil {
			return nil
		}
		j.log.Debug("central store write failed", slog.String("what", what), slog.Int("attempt", attempt), slog.Any("error", err))
	}
	return fmt.Errorf("%s: %w", what, err)
}

// recordSession writes the session's metadata: the agent that runs it,
// whether it can be loaded on another host, and the worker holding it now.
func (j *Journal) recordSession(ctx context.Context, info SessionInfo) error {
	var meta transcript.Metadata
	if sess, err := j.cfg.Transcripts.Load(ctx, j.cfg.WorkstreamID, j.cfg.SessionID); err == nil {
		meta = sess.Metadata
	} else if !errors.Is(err, transcript.ErrNotFound) {
		return err
	}
	if meta.SchemaVersion == 0 {
		meta.SchemaVersion = transcript.SchemaVersion
	}
	meta.WorkstreamID = j.cfg.WorkstreamID
	meta.SessionID = j.cfg.SessionID
	meta.LastWorkerID = j.cfg.WorkerID
	// The agent that reported initialize names the harness; otherwise the
	// metadata keeps its name, or takes the configured one.
	meta.Harness = strings.TrimSpace(info.AgentName + " " + info.AgentVersion)
	if meta.Harness == "" {
		meta.Harness = cmp.Or(j.cfg.Harness, "acp")
	}
	meta.SupportsSessionLoad = info.SupportsSessionLoad
	j.mu.Lock()
	if j.lastRef != "" {
		meta.WorkspaceSnapshotRef = j.lastRef
		if j.lastSHA != "" {
			meta.WorkspaceHeadSHA = j.lastSHA
		}
	}
	j.mu.Unlock()
	return j.cfg.Transcripts.SaveMetadata(ctx, meta)
}

// Checkpoint asks for a workspace checkpoint taken beside the loop.
func (j *Journal) Checkpoint(kind string, onError func(error)) {
	if j == nil || j.cfg.Snapshots == nil {
		return
	}
	j.mu.Lock()
	stopped := j.stopped
	j.mu.Unlock()
	if stopped {
		return
	}
	j.Start()
	select {
	case j.checkpoints <- checkpointRequest{kind: kind, onError: onError}:
	default:
		j.log.Warn("checkpoint dropped: the journal is behind")
	}
}

// checkpointNow takes and stores a workspace checkpoint on the caller's
// goroutine, as the journal stops.
func (j *Journal) checkpointNow(ctx context.Context, kind string) {
	if j.cfg.Snapshots == nil {
		return
	}
	if err := j.checkpoint(ctx, kind); err != nil {
		j.log.Warn("final checkpoint not stored", slog.Any("error", err))
	}
}

// checkpoint captures the workspace and stores it, then records the
// transcript event that names it. It reads the repository and writes only
// to central storage, so it never disturbs the relay.
func (j *Journal) checkpoint(ctx context.Context, kind string) error {
	repo := resume.GitRepository(ctx, j.cfg.Locator)
	if repo == "" {
		return ErrNoWorkspace
	}
	snap, bundle, dirty, err := resume.Capture(ctx, j.cfg.WorkstreamID, j.cfg.SessionID, j.cfg.WorkerID, repo)
	if err != nil {
		return err
	}
	err = j.retry(ctx, "workspace checkpoint", func(rctx context.Context) error {
		var storeErr error
		snap, storeErr = resume.Store(rctx, j.cfg.Transcripts, j.cfg.Snapshots, snap, bundle, dirty, kind)
		return storeErr
	})
	if err != nil {
		return err
	}
	j.mu.Lock()
	j.lastRef, j.lastSHA = snap.Ref, snap.HeadSHA
	j.mu.Unlock()
	return nil
}

func (j *Journal) scrub(s string) string {
	if j != nil && j.cfg.Redactor != nil {
		return j.cfg.Redactor.Scrub(s)
	}
	return secret.Scrub(s)
}

// recordPrompt appends the prompt blocks a driver or a human sent.
func (j *Journal) recordPrompt(blocks []string) {
	if j == nil {
		return
	}
	var text []string
	for _, b := range blocks {
		masked := j.scrub(b)
		if strings.TrimSpace(masked) != "" {
			text = append(text, masked)
		}
	}
	if len(text) == 0 {
		return
	}
	j.record(transcript.Event{Kind: transcript.KindPrompt, Summary: clip(text[0]), Payload: promptPayload(text)})
}

// recordDecision appends the answer to a permission request the agent
// raised, which is the key decision the session made. A cancelled answer is
// reported as such: it is not a decision the agent may rely on after a
// handoff.
func (j *Journal) recordDecision(subject string, outcome map[string]string, why string) {
	if j == nil {
		return
	}
	subject = j.scrub(subject)
	why = j.scrub(why)
	decision := j.scrub(outcome["outcome"])
	if decision == "" {
		decision = "forwarded"
	}
	summary := fmt.Sprintf("%s: %s (%s)", cmp.Or(strings.TrimSpace(subject), "permission request"), decision, why)
	payload, _ := json.Marshal(map[string]any{"subject": subject, "outcome": decision, "why": why})
	j.record(transcript.Event{Kind: transcript.KindDecision, Summary: clip(summary), Payload: payload})
}

// recordStop appends the end of a turn the driver or a human ran.
func (j *Journal) recordStop(result, rpcErr []byte) {
	if j == nil {
		return
	}
	var res struct {
		StopReason string `json:"stopReason"`
		Usage      *struct {
			Total *int64 `json:"totalTokens"`
		} `json:"usage"`
	}
	_ = json.Unmarshal(result, &res)
	stop := res.StopReason
	if stop == "" && hasRPCError(rpcErr) {
		stop = "error"
	}
	stop = j.scrub(cmp.Or(stop, "unknown"))
	var tokens int64
	if res.Usage != nil && res.Usage.Total != nil {
		tokens = *res.Usage.Total
	}
	summary := "turn stopped: " + stop
	if tokens > 0 {
		summary += " (" + strconv.FormatInt(tokens, 10) + " tokens)"
	}
	payload, _ := json.Marshal(map[string]any{"stop_reason": stop, "tokens": tokens})
	j.record(transcript.Event{Kind: transcript.KindStop, Summary: summary, Payload: payload})
}

// clip cuts s to at most clipText bytes, at a rune boundary, marking the
// cut.
func clip(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= clipText {
		return s
	}
	cut := clipText
	for cut > 0 && !utf8Start(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// utf8Start reports whether b starts a UTF-8 sequence.
func utf8Start(b byte) bool { return b&0xC0 != 0x80 }
