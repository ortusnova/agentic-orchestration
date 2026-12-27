package hatchet

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	workflows "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/workflows/contracts"
)

// ErrNoConnection is a service call before the worker dialed Hatchet.
var ErrNoConnection = errors.New("hatchet: the worker is not connected")

// Services are the engine's client-facing services over the worker's
// Pomerium downstream_mtls connection: WorkflowService and EventsService for
// the durable wrapper, v1.AdminService for a run's details and workflow
// versions, and v1.V1Dispatcher for durable tasks.
type Services struct {
	conn *grpc.ClientConn
}

// Services returns the engine's services over this worker's connection.
func (w *Worker) Services() *Services { return &Services{conn: w.Conn()} }

// FromConn builds Services over an established connection.
func FromConn(conn *grpc.ClientConn) *Services { return &Services{conn: conn} }

// WorkflowService is the WorkflowService client.
func (s *Services) WorkflowService() (workflows.WorkflowServiceClient, error) {
	if s == nil || s.conn == nil {
		return nil, ErrNoConnection
	}
	return workflows.NewWorkflowServiceClient(s.conn), nil
}

// EventsService is the EventsService client.
func (s *Services) EventsService() (events.EventsServiceClient, error) {
	if s == nil || s.conn == nil {
		return nil, ErrNoConnection
	}
	return events.NewEventsServiceClient(s.conn), nil
}

// AdminService is the v1.AdminService client.
func (s *Services) AdminService() (v1.AdminServiceClient, error) {
	if s == nil || s.conn == nil {
		return nil, ErrNoConnection
	}
	return v1.NewAdminServiceClient(s.conn), nil
}

// V1Dispatcher is the v1.V1Dispatcher client, for durable tasks.
func (s *Services) V1Dispatcher() (v1.V1DispatcherClient, error) {
	if s == nil || s.conn == nil {
		return nil, ErrNoConnection
	}
	return v1.NewV1DispatcherClient(s.conn), nil
}

// EmittedEvent is the protobuf-free acknowledgement returned by EventEmitter.
type EmittedEvent struct {
	Key      string
	EventID  string
	TenantID string
}

// EventEmitter publishes orchestrator events that trigger event-driven workflows.
type EventEmitter interface {
	EmitEvent(ctx context.Context, key string, payload any) (EmittedEvent, error)
}

var (
	_ WorkflowRegistrar = (*Services)(nil)
	_ EventEmitter      = (*Services)(nil)
)

// EmitEvent pushes an event that triggers an event-based workflow and returns
// a protobuf-free acknowledgement.
func (s *Services) EmitEvent(ctx context.Context, key string, payload any) (EmittedEvent, error) {
	ev, err := s.PushEvent(ctx, key, payload)
	if err != nil {
		return EmittedEvent{}, err
	}
	return EmittedEvent{
		Key:      ev.GetKey(),
		EventID:  ev.GetEventId(),
		TenantID: ev.GetTenantId(),
	}, nil
}

// PushEvent pushes an event that triggers an event-based workflow.
func (s *Services) PushEvent(ctx context.Context, key string, payload any) (*events.Event, error) {
	cl, err := s.EventsService()
	if err != nil {
		return nil, err
	}
	body, err := completedPayload(payload)
	if err != nil {
		return nil, err
	}
	cctx, cancel := callContext(ctx, 30*time.Second)
	defer cancel()
	return cl.Push(cctx, &events.PushEventRequest{
		Key:            key,
		Payload:        body,
		EventTimestamp: timestamppb.Now(),
	})
}

// TriggerWorkflow triggers a workflow registered through PutWorkflow and
// returns its run's external id.
func (s *Services) TriggerWorkflow(ctx context.Context, name string, input any) (string, error) {
	cl, err := s.WorkflowService()
	if err != nil {
		return "", err
	}
	body, err := completedPayload(input)
	if err != nil {
		return "", err
	}
	cctx, cancel := callContext(ctx, 30*time.Second)
	defer cancel()
	resp, err := cl.TriggerWorkflow(cctx, &v1.TriggerWorkflowRequest{Name: name, Input: body})
	if err != nil {
		return "", fmt.Errorf("hatchet: trigger %s: %w", name, err)
	}
	return resp.GetWorkflowRunId(), nil
}

// RunStatus reads a run's details through v1.AdminService.
func (s *Services) RunStatus(ctx context.Context, externalID string) (*v1.GetRunDetailsResponse, error) {
	cl, err := s.AdminService()
	if err != nil {
		return nil, err
	}
	cctx, cancel := callContext(ctx, 30*time.Second)
	defer cancel()
	return cl.GetRunDetails(cctx, &v1.GetRunDetailsRequest{ExternalId: externalID})
}

// PutLog appends a live log message to a running Hatchet task via EventsService.PutLog.
func (s *Services) PutLog(ctx context.Context, taskRunExternalID, message string) error {
	if taskRunExternalID == "" || message == "" {
		return nil
	}
	cl, err := s.EventsService()
	if err != nil {
		return err
	}
	cctx, cancel := callContext(ctx, 5*time.Second)
	defer cancel()
	_, err = cl.PutLog(cctx, &events.PutLogRequest{
		TaskRunExternalId: taskRunExternalID,
		CreatedAt:         timestamppb.Now(),
		Message:           message,
	})
	return err
}
