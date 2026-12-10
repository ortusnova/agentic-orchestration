package hatchetprotocol_test

import (
	"testing"
	"unicode"

	"google.golang.org/protobuf/reflect/protoreflect"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	workflows "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/workflows/contracts"
)

// TestEngineServicesAreTheV1234API builds each of the five services a worker
// touches, so a proto that drifts from the engine fails to compile here, and
// checks that every RPC a worker calls is in the engine's compiled API.
func TestEngineServicesAreTheV1234API(t *testing.T) {
	clients := []any{
		dispatcher.NewDispatcherClient(nil),
		events.NewEventsServiceClient(nil),
		workflows.NewWorkflowServiceClient(nil),
		v1.NewAdminServiceClient(nil),
		v1.NewV1DispatcherClient(nil),
	}
	servers := []any{
		dispatcher.UnimplementedDispatcherServer{},
		events.UnimplementedEventsServiceServer{},
		workflows.UnimplementedWorkflowServiceServer{},
		v1.UnimplementedAdminServiceServer{},
		v1.UnimplementedV1DispatcherServer{},
	}
	if len(clients) != 5 || len(servers) != 5 {
		t.Fatal("the engine's five services are in the worker's compiled API")
	}
	for _, want := range []struct {
		service string
		methods []string
	}{
		{"Dispatcher", []string{"Register", "ListenV2", "Listen", "Heartbeat", "SendStepActionEvent", "Unsubscribe", "GetVersion"}},
		{"EventsService", []string{"Push", "PutLog"}},
		{"WorkflowService", []string{"PutWorkflow", "TriggerWorkflow"}},
		{"AdminService", []string{"PutWorkflow", "GetRunDetails", "TriggerWorkflowRun"}},
		{"V1Dispatcher", []string{"DurableTask", "RegisterDurableEvent"}},
	} {
		svc := findService(t, want.service)
		if svc == nil {
			t.Fatalf("the engine's %s service is not in the worker's compiled API", want.service)
		}
		for _, method := range want.methods {
			if svc.Methods().ByName(protoreflect.Name(method)) == nil {
				t.Fatalf("%s.%s is not in the worker's compiled API", want.service, method)
			}
		}
	}
	for _, typ := range []dispatcher.StepActionEventType{
		dispatcher.StepActionEventType_STEP_EVENT_TYPE_STARTED,
		dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED,
		dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED,
	} {
		if typ.String() == "" || typ.String() == "UNKNOWN" || unicode.IsDigit(rune(typ.String()[0])) {
			t.Fatalf("step event type %d has no name", typ)
		}
	}
}

// findService returns a service of the worker's compiled files.
func findService(t *testing.T, name string) protoreflect.ServiceDescriptor {
	t.Helper()
	for _, fd := range []protoreflect.FileDescriptor{
		dispatcher.File_dispatcher_proto,
		events.File_events_proto,
		workflows.File_workflows_proto,
		v1.File_v1_workflows_proto,
		v1.File_v1_dispatcher_proto,
	} {
		if svc := fd.Services().ByName(protoreflect.Name(name)); svc != nil {
			return svc
		}
	}
	return nil
}
