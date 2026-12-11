package hatchet

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestStepEnvelopeRepositoriesRoundTripAndValidation(t *testing.T) {
	env := StepEnvelope{
		DeployEnv:    "prod",
		WorkstreamID: "ws-multi-1",
		Branch:       "sortie/multi-1",
		Input:        json.RawMessage(`{"story_id":"multi-1","repository":"ortusnova/homelab-estate","branch":"sortie/multi-1"}`),
		Repositories: []protocol.RunRepository{
			{Repo: "ortusnova/homelab-estate", Ref: "main", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
			{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Mount: ".repos/homelab", Env: "HOMELAB_DIR"},
		},
	}
	encoded, err := EncodeEnvelope(env)
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}

	req, _, err := decodePayloadBytes([]byte(encoded), "")
	if err != nil {
		t.Fatalf("decodePayloadBytes: %v", err)
	}
	if len(req.Repositories) != 2 {
		t.Fatalf("len(req.Repositories) = %d, want 2", len(req.Repositories))
	}
	if req.Repositories[1].Repo != "ortusnova/homelab" || req.Repositories[1].Access != protocol.RepoAccessRead || req.Repositories[1].Env != "HOMELAB_DIR" {
		t.Fatalf("decoded sibling repo = %+v", req.Repositories[1])
	}

	// StepInputPayload propagates top-level envelope repositories into ws.Input when omitted inside input.
	p := StepInputPayload(StepInput{
		Requirements: req,
		Payload:      map[string]any{"input": map[string]any{"story_id": "multi-1", "repository": "ortusnova/homelab-estate", "branch": "sortie/multi-1"}},
	})
	var decodedInput struct {
		Repositories []protocol.RunRepository `json:"repositories"`
	}
	if err := json.Unmarshal(p.Input, &decodedInput); err != nil {
		t.Fatalf("unmarshal propagated input: %v", err)
	}
	if len(decodedInput.Repositories) != 2 {
		t.Fatalf("propagated repositories = %+v, want 2", decodedInput.Repositories)
	}
}

func TestStepPayloadRepositoriesRejectsTraversalAndConflicts(t *testing.T) {
	badEnv := StepEnvelope{
		DeployEnv: "prod",
		Repositories: []protocol.RunRepository{
			{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "../../etc/passwd"},
		},
	}
	if _, err := EncodeEnvelope(badEnv); err == nil {
		t.Fatal("EncodeEnvelope accepted traversal mount")
	}

	badJSON := `{"deploy_env":"prod","repositories":[{"repo":"ortusnova/homelab","access":"read","mount":"../escape"}]}`
	if _, _, err := decodePayloadBytes([]byte(badJSON), ""); err == nil || !strings.Contains(err.Error(), "traversal") {
		t.Fatalf("decodePayloadBytes traversal err = %v, want traversal error", err)
	}

	conflictJSON := `{
		"deploy_env":"prod",
		"repositories":[{"repo":"ortusnova/homelab","access":"read"}],
		"input":{"deploy_env":"prod","repositories":[{"repo":"ortusnova/homelab","access":"write"}]}
	}`
	if _, _, err := decodePayloadBytes([]byte(conflictJSON), ""); err == nil || !strings.Contains(err.Error(), "conflicting repositories") {
		t.Fatalf("decodePayloadBytes conflict err = %v, want conflicting repositories", err)
	}

	// Legacy payloads without repositories remain 100% valid.
	legacyJSON := `{"deploy_env":"prod","workstream_id":"ws-legacy","input":{"story_id":"s1"}}`
	req, _, err := decodePayloadBytes([]byte(legacyJSON), "")
	if err != nil {
		t.Fatalf("legacy decodePayloadBytes: %v", err)
	}
	if len(req.Repositories) != 0 {
		t.Fatalf("legacy Repositories = %+v, want empty", req.Repositories)
	}
}
