package interactive

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

func TestBackendScopedWorkflowDefinitionsSetWorkerLabels(t *testing.T) {
	gv, err := WorkflowDefinitionForBackend("prod", "gvisor")
	if err != nil {
		t.Fatalf("WorkflowDefinitionForBackend(gvisor): %v", err)
	}
	if gv.Name != "interactive-gvisor" {
		t.Fatalf("Name = %q, want interactive-gvisor", gv.Name)
	}
	if len(gv.Tasks) != 1 {
		t.Fatalf("Tasks len = %d, want 1", len(gv.Tasks))
	}
	if got := gv.Tasks[0].WorkerLabels["backend"].StringVal(); got != hatchet.BackendK8sSandbox {
		t.Fatalf("gvisor backend label = %q, want %s", got, hatchet.BackendK8sSandbox)
	}
	if got := gv.Tasks[0].WorkerLabels["deploy_env"].StringVal(); got != "prod" {
		t.Fatalf("gvisor deploy_env label = %q, want prod", got)
	}

	sm, err := WorkflowDefinitionForBackend("prod", "smolvm")
	if err != nil {
		t.Fatalf("WorkflowDefinitionForBackend(smolvm): %v", err)
	}
	if sm.Name != "interactive-smolvm" {
		t.Fatalf("Name = %q, want interactive-smolvm", sm.Name)
	}
	if got := sm.Tasks[0].WorkerLabels["backend"].StringVal(); got != "smolvm" {
		t.Fatalf("smolvm backend label = %q, want smolvm", got)
	}
	if got := sm.Tasks[0].WorkerLabels["nested"].StringVal(); got != "true" {
		t.Fatalf("smolvm nested label = %q, want true", got)
	}

	engGV, err := engineering.WorkflowDefinitionForBackend("prod", "gvisor")
	if err != nil {
		t.Fatalf("engineering.WorkflowDefinitionForBackend(gvisor): %v", err)
	}
	if engGV.Name != "engineering-gvisor" {
		t.Fatalf("engGV.Name = %q, want engineering-gvisor", engGV.Name)
	}
	for _, task := range engGV.Tasks {
		if got := task.WorkerLabels["backend"].StringVal(); got != hatchet.BackendK8sSandbox {
			t.Fatalf("task %s backend label = %q, want %s", task.ReadableID, got, hatchet.BackendK8sSandbox)
		}
	}
}
