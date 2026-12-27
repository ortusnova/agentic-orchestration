package hatchet

import (
	"crypto/tls"
	"log/slog"
	"testing"

	"google.golang.org/grpc"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

// ExportEngine wraps the internal mock engine for external hatchet_test E2E suites.
type ExportEngine struct {
	e *engine
}

// ExportFixtures wraps internal mTLS worker fixtures for external hatchet_test E2E suites.
type ExportFixtures struct {
	f workerFixtures
}

// ExportNewFixtures creates an in-process mock Hatchet engine + mTLS fixture pair.
func ExportNewFixtures(t *testing.T, cn string) (ExportFixtures, *ExportEngine) {
	f, e := newFixtures(t, cn)
	return ExportFixtures{f: f}, &ExportEngine{e: e}
}

func (e *ExportEngine) SetDeployEnv(env string) { e.e.deployEn = env }
func (e *ExportEngine) Step(a *dispatcher.AssignedAction) {
	e.e.step(a)
}
func (e *ExportEngine) EventsOf(typ dispatcher.StepActionEventType) []*dispatcher.StepActionEvent {
	return e.e.eventsOf(typ)
}

func (f ExportFixtures) Config(e *ExportEngine) config.Config { return f.f.config(e.e) }
func (f ExportFixtures) TLSConfig(t *testing.T) *tls.Config   { return f.f.tlsConfig(t) }
func (f ExportFixtures) DialFor(t *testing.T) []grpc.DialOption {
	return dialFor(t, f.f)
}

func ExportMustRegistry(t *testing.T, steps ...Step) *Registry { return mustRegistry(t, steps...) }
func ExportDiscardLogger() *slog.Logger                        { return discardLogger() }
func ExportBackoffShort(t *testing.T)                          { backoffShort(t) }
func ExportRunWorker(t *testing.T, w *Worker) func() error     { return runWorker(t, w) }
func ExportWaitFor(t *testing.T, what string, cond func() bool) {
	waitFor(t, what, cond)
}
func ExportAssignedStep(action, payload string) *dispatcher.AssignedAction {
	return assignedStep(action, payload)
}
func ExportStaticProbe(s hostinfo.Snapshot) hostinfo.Probe { return staticProbe{s} }
func ExportDefaultSnap() hostinfo.Snapshot                 { return snap }

// ExportMultiWorkerEngine wraps multiWorkerEngine for external hatchet_test E2E suites.
type ExportMultiWorkerEngine struct {
	e *multiWorkerEngine
}

func ExportNewMultiWorkerEngine(t *testing.T, deployEnv, tenant, token string) (*ExportMultiWorkerEngine, func(cn string) ExportFixtures) {
	eng, issue := newMultiWorkerEngine(t, deployEnv, tenant, token)
	return &ExportMultiWorkerEngine{e: eng}, func(cn string) ExportFixtures {
		return ExportFixtures{f: issue(cn)}
	}
}

func (e *ExportMultiWorkerEngine) WorkerConfig(f ExportFixtures, workerID, backend, deployEnv string) config.Config {
	return e.e.workerConfig(f.f, workerID, backend, deployEnv)
}

func (e *ExportMultiWorkerEngine) DispatchTo(workerID string, a *dispatcher.AssignedAction) {
	e.e.dispatchTo(workerID, a)
}

func (e *ExportMultiWorkerEngine) HasEvent(taskRunID string, typ dispatcher.StepActionEventType) (*dispatcher.StepActionEvent, bool) {
	return e.e.hasEvent(taskRunID, typ)
}

func (e *ExportMultiWorkerEngine) Unsubscribed(workerID string) bool {
	return e.e.unsubscribed(workerID)
}
