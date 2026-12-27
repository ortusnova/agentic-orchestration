package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

var (
	errListenReset     = errors.New("hatchet: listener reset requested")
	errEngineCancelled = errors.New("hatchet: cancelled by engine")
)

const transientRefusalRetryAfter = 5 * time.Second

// isTransientAssignmentRefusal reports whether every refusal in res is due to
// transient local pressure or resource headroom (with zero capability
// mismatches), so the worker should bounce the step back to Hatchet for
// re-routing rather than permanently failing it.
func isTransientAssignmentRefusal(res MatchResult) bool {
	if len(res.Refusals) == 0 {
		return false
	}
	for _, r := range res.Refusals {
		if r.Kind != RefusalPressure && r.Kind != RefusalResource {
			return false
		}
	}
	return true
}

// listenLoop listens for steps, dialing the engine again after a break with
// backoff, until listenCtx ends.
func (w *Worker) listenLoop(workerCtx, listenCtx context.Context, client dispatcher.DispatcherClient) {
	backoff := ListenReconnectMin
	for listenCtx.Err() == nil {
		err := w.listenOnce(workerCtx, listenCtx, client)
		if listenCtx.Err() != nil {
			return
		}
		if errors.Is(err, errListenReset) {
			backoff = ListenReconnectMin
			continue
		}
		if status.Code(err) == codes.Unimplemented {
			w.log.Error("the engine serves no worker listener", slog.String("error", Redact(errString(err))))
			return
		}
		if status.Code(err) == codes.NotFound {
			w.log.Warn("hatchet worker registration expired; registering again", slog.String("error", Redact(errString(err))))
			if rerr := w.registerUntilReady(listenCtx, client); rerr != nil {
				if listenCtx.Err() != nil {
					return
				}
				w.log.Error("hatchet re-registration failed", slog.String("error", Redact(errString(rerr))))
				return
			}
			backoff = ListenReconnectMin
			continue
		}
		w.log.Warn("hatchet action listener broke; dialing again",
			slog.String("error", Redact(errString(err))), slog.Duration("in", backoff))
		select {
		case <-listenCtx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, ListenReconnectMax)
	}
}

func errString(err error) string {
	if err == nil {
		return "the stream ended"
	}
	return err.Error()
}

type actionReceiver interface {
	Recv() (*dispatcher.AssignedAction, error)
}

// listenOnce opens one action stream and runs what it carries: ListenV2,
// which the SDKs use from v0.18.1, or Listen, which carries the heartbeats
// itself, for an older engine.
func (w *Worker) listenOnce(workerCtx, listenCtx context.Context, client dispatcher.DispatcherClient) error {
	workerID := w.WorkerID()
	if workerID == "" {
		return errors.New("hatchet: listen: worker has no registered worker_id")
	}
	attemptCtx, cancelAttempt := context.WithCancel(listenCtx)
	defer cancelAttempt()
	var resetFired atomic.Bool
	if w.listenReset != nil {
		select {
		case <-w.listenReset:
		default:
		}
		go func() {
			select {
			case <-attemptCtx.Done():
			case <-w.listenReset:
				resetFired.Store(true)
				cancelAttempt()
			}
		}()
	}

	id := &dispatcher.WorkerListenRequest{WorkerId: workerID}
	if !w.useLegacyListen.Load() {
		w.listenStarted.Add(1)
		stream, err := client.ListenV2(attemptCtx, id, grpc.WaitForReady(true))
		var received int
		if err == nil {
			received, err = w.consumeActionStream(workerCtx, attemptCtx, client, stream)
		}
		if status.Code(err) == codes.Unimplemented && received == 0 && listenCtx.Err() == nil && !resetFired.Load() {
			w.useLegacyListen.Store(true)
		} else {
			return w.endOfStream(listenCtx, &resetFired, err)
		}
	}

	w.listenStarted.Add(1)
	older, err := client.Listen(attemptCtx, id, grpc.WaitForReady(true))
	if err == nil {
		_, err = w.consumeActionStream(workerCtx, attemptCtx, client, older)
	}
	return w.endOfStream(listenCtx, &resetFired, err)
}

func (w *Worker) consumeActionStream(workerCtx, attemptCtx context.Context, client dispatcher.DispatcherClient, stream actionReceiver) (int, error) {
	received := 0
	for {
		action, err := stream.Recv()
		if err != nil {
			return received, err
		}
		received++
		if attemptCtx.Err() == nil {
			w.dispatch(workerCtx, client, action)
		}
	}
}

func (w *Worker) endOfStream(listenCtx context.Context, resetFired *atomic.Bool, err error) error {
	select {
	case <-listenCtx.Done():
		return nil
	default:
	}
	if resetFired != nil && resetFired.Load() {
		return errListenReset
	}
	return fmt.Errorf("hatchet: listen: %w", err)
}

func (w *Worker) registerStepCancel(taskRunID string, cancel context.CancelCauseFunc) {
	if taskRunID == "" {
		return
	}
	w.mu.Lock()
	if w.cancels == nil {
		w.cancels = map[string]context.CancelCauseFunc{}
	}
	if _, exists := w.cancels[taskRunID]; !exists {
		w.stepOrder = append(w.stepOrder, taskRunID)
	}
	w.cancels[taskRunID] = cancel
	w.mu.Unlock()
}

func (w *Worker) unregisterStepCancel(taskRunID string) {
	if taskRunID == "" {
		return
	}
	w.mu.Lock()
	delete(w.cancels, taskRunID)
	for i, id := range w.stepOrder {
		if id == taskRunID {
			w.stepOrder = append(w.stepOrder[:i], w.stepOrder[i+1:]...)
			break
		}
	}
	w.mu.Unlock()
}

// yieldNewestStep cancels the most recently started active step with
// YieldFor(reason, workerID, resumeRef) under sustained host pressure.
func (w *Worker) yieldNewestStep(ctx context.Context, reason string) string {
	w.mu.Lock()
	if len(w.stepOrder) == 0 {
		w.mu.Unlock()
		return ""
	}
	targetID := w.stepOrder[len(w.stepOrder)-1]
	cancel := w.cancels[targetID]
	w.mu.Unlock()
	if cancel == nil {
		return ""
	}
	var resumeRef string
	if w.opts.OnPressureYield != nil {
		resumeRef = strings.TrimSpace(w.opts.OnPressureYield(ctx, targetID, reason))
	}
	cancel(YieldFor(reason, w.opts.Config.WorkerID, resumeRef))
	return targetID
}

func (w *Worker) cancelStep(taskRunID string) bool {
	if taskRunID == "" {
		return false
	}
	w.mu.Lock()
	cancel := w.cancels[taskRunID]
	w.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel(errEngineCancelled)
	return true
}

// dispatch runs or cancels one assigned action.
func (w *Worker) dispatch(workerCtx context.Context, client dispatcher.DispatcherClient, a *dispatcher.AssignedAction) {
	switch a.GetActionType() {
	case dispatcher.ActionType_START_STEP_RUN:
		w.steps.Add(1)
		stepCtx, stop := context.WithCancelCause(workerCtx)
		taskRunID := a.GetTaskRunExternalId()
		w.registerStepCancel(taskRunID, stop)
		w.running.Go(func() {
			defer w.unregisterStepCancel(taskRunID)
			defer stop(nil)
			w.runStep(workerCtx, stepCtx, client, a)
		})
	case dispatcher.ActionType_CANCEL_STEP_RUN:
		if w.cancelStep(a.GetTaskRunExternalId()) {
			w.log.Info("cancelled running step", slog.String("task_run", a.GetTaskRunExternalId()))
		} else {
			w.log.Debug("ignoring cancel for unknown step run", slog.String("task_run", a.GetTaskRunExternalId()))
		}
	default:
		w.log.Debug("ignoring an action this worker does not run",
			slog.String("action_type", a.GetActionType().String()), slog.String("task", a.GetTaskName()))
	}
}

// runStep reports a step's start, runs it, and reports its output or its
// failure. Every step is verified against this worker's labels before it
// runs, so a misrouted prod step never executes on a dev worker.
func (w *Worker) runStep(workerCtx, stepCtx context.Context, client dispatcher.DispatcherClient, a *dispatcher.AssignedAction) {
	log := w.log.With(
		slog.String("task_run", a.GetTaskRunExternalId()),
		slog.String("workflow_run", a.GetWorkflowRunId()),
		slog.String("action", a.GetActionId()),
		slog.String("task", a.GetTaskName()),
		slog.Int("retry", int(a.GetRetryCount())),
	)
	req, parents, err := decodeRequirementsWithMeta(a.GetActionPayload(), a.GetAdditionalMetadata())
	if err != nil {
		// The step declares no valid requirements, so it cannot be verified:
		// it never runs here, and Hatchet must not offer it to this worker
		// again.
		log.Warn("not running a step whose payload cannot be read", slog.String("error", err.Error()))
		refused := fmt.Errorf("%w: task run %s: %w", ErrStepRefused, a.GetTaskRunExternalId(), err)
		w.sendFailed(workerCtx, client, a, failurePayload(ErrorKindRefused, "", "", refused), ErrorKindRefused, nil)
		return
	}
	if res, verr := VerifyAssignment(w.Labels(), Assignment{
		RunID:        a.GetWorkflowRunId(),
		StepID:       a.GetTaskRunExternalId(),
		WorkstreamID: req.WorkstreamID,
		Action:       a.GetActionId(),
		Requirements: req,
	}); verr != nil {
		if isTransientAssignmentRefusal(res) {
			log.Warn("bouncing step back to hatchet: worker lacks immediate capacity", slog.String("reason", res.Reason))
			retryMs := int64(transientRefusalRetryAfter / time.Millisecond)
			bounceErr := fmt.Errorf("%w: %s", ErrCapacityUnavailable, res.Reason)
			w.sendFailed(workerCtx, client, a, failurePayload(ErrorKindRetry, "", req.WorkstreamID, bounceErr), ErrorKindRetry, &retryMs)
			return
		}
		log.Warn("refusing a step this worker may not run", slog.String("reason", res.Reason))
		w.sendFailed(workerCtx, client, a, failurePayload(ErrorKindRefused, "", req.WorkstreamID, verr), ErrorKindRefused, nil)
		return
	}

	action, ok := w.opts.Registry.Get(a.GetActionId())
	if !ok {
		log.Warn("refusing a step of no action this worker registers")
		err := errors.New("hatchet: no step action " + a.GetActionId())
		w.sendFailed(workerCtx, client, a, failurePayload(ErrorKindFail, "", req.WorkstreamID, err), ErrorKindFail, nil)
		return
	}
	in := StepInput{
		WorkerID:          w.WorkerID(),
		TaskRunExternalID: a.GetTaskRunExternalId(),
		WorkflowRunID:     a.GetWorkflowRunId(),
		RetryCount:        a.GetRetryCount(),
		Requirements:      req,
		Payload:           req.Raw,
		Parents:           parents,
	}
	if err := w.send(stepCtx, client, a, dispatcher.StepActionEventType_STEP_EVENT_TYPE_STARTED, "{}", nil, nil); err != nil {
		log.Warn("the engine did not take the step's start; not running it",
			slog.String("grpc_code", status.Code(err).String()),
			slog.String("error", Redact(err.Error())))
		return
	}
	log.Info("step started", slog.String("deliverable_step", action.Step))

	started := time.Now().UTC()
	traceID := cp.NewTraceID()
	spanID := cp.NewSpanID()
	stepCtx = cp.WithTraceContext(stepCtx, cp.TraceContext{TraceID: traceID, SpanID: spanID, Flags: "01"})
	if req.TenantID != "" {
		stepCtx = cp.WithTenantID(stepCtx, req.TenantID)
	}
	out, err := action.Run(stepCtx, in)
	if cause := context.Cause(stepCtx); errors.Is(cause, ErrPressureYield) {
		err = cause
	}
	if w.opts.Telemetry != nil {
		sp := cp.OTLPSpan{
			TraceID:      traceID,
			SpanID:       spanID,
			ServiceName:  "worker-daemon",
			ScopeName:    "worker-daemon/hatchet",
			Name:         "hatchet.step." + a.GetActionId(),
			TenantID:     req.TenantID,
			WorkstreamID: req.WorkstreamID,
			JobID:        a.GetTaskRunExternalId(),
			Attempt:      int(a.GetRetryCount()) + 1,
			DeployEnv:    w.opts.Config.DeployEnv,
			StartTime:    started,
			EndTime:      time.Now().UTC(),
			Status:       "ok",
			Attributes: []cp.OTLPAttribute{
				cp.StrAttr(cp.AttrDeliverableStep, action.Step),
			},
		}
		if err != nil {
			sp.Status = "error"
			sp.ErrorMessage = Redact(err.Error())
		}
		w.opts.Telemetry.RecordSpan(workerCtx, sp)
	}
	if errors.Is(context.Cause(stepCtx), errEngineCancelled) {
		if workerCtx.Err() == nil {
			log.Info("step cancelled by engine", slog.Duration("took", time.Since(started)))
			cancelPayload := failurePayload(ErrorKindCancel, action.Step, req.WorkstreamID, errEngineCancelled)
			if serr := w.send(workerCtx, client, a, dispatcher.StepActionEventType_STEP_EVENT_TYPE_CANCELLED, cancelPayload, nil, nil); serr != nil {
				log.Warn("the engine did not take the step's cancellation",
					slog.String("grpc_code", status.Code(serr).String()),
					slog.Int("payload_bytes", len(cancelPayload)),
					slog.String("error", Redact(serr.Error())))
			}
		}
		return
	}
	if err != nil {
		if workerCtx.Err() != nil {
			// Worker is shutting down: do not mark the step permanently
			// failed with ShouldNotRetry so Hatchet can reassign it cleanly.
			return
		}
		kind := Classify(err)
		var retryAfterMs *int64
		if after, ok := RetryAfter(err); ok {
			ms := int64(after / time.Millisecond)
			retryAfterMs = &ms
		}
		log.Warn("step failed", slog.String("kind", string(kind)), slog.String("error", Redact(err.Error())),
			slog.Duration("took", time.Since(started)))
		if y, ok := AsPressureYield(err); ok {
			// The host yielded the step: Hatchet must not retry it here,
			// but reschedule it on another host from its snapshot.
			log.Info("step yielded under pressure; the engine may resume it elsewhere",
				slog.String("yield_reason", Redact(y.Reason)), slog.String("resume_snapshot_ref", Redact(y.SnapshotRef)))
		}
		w.sendFailed(workerCtx, client, a, failurePayloadFor(kind, action.Step, req.WorkstreamID, err), kind, retryAfterMs)
		return
	}
	payload, perr := completedPayload(out)
	if perr != nil {
		w.sendFailed(workerCtx, client, a, failurePayload(ErrorKindFail, action.Step, req.WorkstreamID, perr), ErrorKindFail, nil)
		return
	}
	reportCtx := workerCtx
	var stopReport context.CancelFunc
	if workerCtx.Err() != nil {
		reportCtx, stopReport = context.WithTimeout(context.WithoutCancel(workerCtx), time.Second)
		defer stopReport()
	}
	if wait, reason := humanWait(out); wait {
		// A gate that needs a person parks the durable task: the step
		// reports its verdict, and the engine must not retry it in place.
		log.Info("step parked for a human", slog.String("deliverable_step", action.Step), slog.String("reason", reason))
		w.sendFailed(reportCtx, client, a, payload, ErrorKindHumanWait, nil)
		return
	}
	if serr := w.send(reportCtx, client, a, dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED, payload, nil, nil); serr != nil {
		log.Warn("the engine did not take the step's output",
			slog.String("grpc_code", status.Code(serr).String()),
			slog.Int("payload_bytes", len(payload)),
			slog.String("error", Redact(serr.Error())))
		if isPayloadTooLargeErr(serr) || !retryable(status.Code(serr)) {
			// Permanent rejection (e.g. gRPC max message size exceeded): fail
			// fast with a compact error instead of letting the step sit until
			// its execution timeout expires and burns retries.
			rejectErr := fmt.Errorf("step output rejected by engine (%s, %d bytes): %w", status.Code(serr), len(payload), serr)
			w.sendFailed(reportCtx, client, a, failurePayload(ErrorKindFail, action.Step, req.WorkstreamID, rejectErr), ErrorKindFail, nil)
		}
		return
	}
	log.Info("step completed", slog.String("deliverable_step", action.Step), slog.Duration("took", time.Since(started)))
}

// humanWait reports whether a step's output is a gate that waits for a
// person, and why: any output whose needs_human is true, whatever the step
// that produced it.
func humanWait(out any) (bool, string) {
	if out == nil {
		return false, ""
	}
	b, err := json.Marshal(out)
	if err != nil {
		return false, ""
	}
	var gate struct {
		NeedsHuman    bool   `json:"needs_human"`
		VerdictReason string `json:"verdict_reason"`
	}
	if err := json.Unmarshal(b, &gate); err != nil || !gate.NeedsHuman {
		return false, ""
	}
	return true, gate.VerdictReason
}

// sendFailed reports a failed step with its kind's retry policy: a refusal,
// a quota stop, a human wait or a plain failure is never retried.
func (w *Worker) sendFailed(ctx context.Context, client dispatcher.DispatcherClient, a *dispatcher.AssignedAction, payload string, kind ErrorKind, retryAfterMs *int64) {
	notRetry := ShouldNotRetry(kind)
	if err := w.send(ctx, client, a, dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED, payload, &notRetry, retryAfterMs); err != nil {
		w.log.Warn("the engine did not take the step's failure",
			slog.String("kind", string(kind)),
			slog.String("grpc_code", status.Code(err).String()),
			slog.Int("payload_bytes", len(payload)),
			slog.String("error", Redact(err.Error())))
	}
}

// isPayloadTooLargeErr reports whether a gRPC ResourceExhausted error is a
// deterministic message-size limit rejection (client MaxCallSendMsgSize or
// server MaxRecvMsgSize) that retrying will never cure.
func isPayloadTooLargeErr(err error) bool {
	if status.Code(err) != codes.ResourceExhausted {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "larger than max") || strings.Contains(msg, "message size") || strings.Contains(msg, "payload")
}

// send reports one step event, retrying a failure the engine may take again
// for about two seconds.
func (w *Worker) send(ctx context.Context, client dispatcher.DispatcherClient, a *dispatcher.AssignedAction, typ dispatcher.StepActionEventType, payload string, shouldNotRetry *bool, retryAfterMs *int64) error {
	retry := a.GetRetryCount()
	ev := &dispatcher.StepActionEvent{
		WorkerId:          w.WorkerID(),
		JobId:             a.GetJobId(),
		JobRunId:          a.GetJobRunId(),
		TaskId:            a.GetTaskId(),
		TaskRunExternalId: a.GetTaskRunExternalId(),
		ActionId:          a.GetActionId(),
		EventTimestamp:    timestamppb.Now(),
		EventType:         typ,
		EventPayload:      payload,
		RetryCount:        &retry,
		ShouldNotRetry:    shouldNotRetry,
		RetryAfterMs:      retryAfterMs,
	}
	backoff := 100 * time.Millisecond
	for {
		cctx, cancel := callContext(ctx, HeartbeatTimeout)
		_, err := client.SendStepActionEvent(cctx, ev)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || isPayloadTooLargeErr(err) || !retryable(status.Code(err)) || backoff >= 2*time.Second {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

// deregister unsubscribes this worker from the engine so it takes no step
// after shutdown.
func (w *Worker) deregister(ctx context.Context, client dispatcher.DispatcherClient) {
	id := w.WorkerID()
	if id == "" {
		return
	}
	if client == nil {
		conn := w.Conn()
		if conn == nil {
			return
		}
		client = dispatcher.NewDispatcherClient(conn)
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), DeregisterTimeout)
	defer cancel()
	if _, err := client.Unsubscribe(dctx, &dispatcher.WorkerUnsubscribeRequest{WorkerId: id}); err != nil {
		w.log.Warn("deregistering from hatchet failed", slog.String("error", Redact(err.Error())))
	}
}

// decodeRequirements reads a step's scheduling requirements and loose
// payload from its action payload.
func decodeRequirements(raw string) (StepRequirements, error) {
	req, _, err := decodeRequirementsWithMeta(raw, "")
	return req, err
}

func decodeRequirementsWithMeta(raw, additionalMeta string) (StepRequirements, map[string]any, error) {
	if raw == "" {
		return StepRequirements{}, nil, errors.New("hatchet: the step's action payload is empty; it must declare deploy_env")
	}
	return decodePayloadBytes([]byte(raw), additionalMeta)
}

var _ = grpc.WaitForReady
