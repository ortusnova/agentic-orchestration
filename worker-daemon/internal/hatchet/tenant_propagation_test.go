package hatchet

import (
	"encoding/json"
	"testing"
)

func TestStepEnvelopeAndWorkstreamFromPropagateTenantID(t *testing.T) {
	t.Parallel()

	encoded, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID: "ws-tenant-9",
		TenantID:     "tenant-acme",
		DeployEnv:    "prod",
		Input:        json.RawMessage(`{"story_id":"ST-1","repository":"acme/app"}`),
	})
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}

	req, _, err := decodePayloadBytes([]byte(encoded), "")
	if err != nil {
		t.Fatalf("decodePayloadBytes: %v", err)
	}
	if req.TenantID != "tenant-acme" {
		t.Fatalf("decoded Requirements.TenantID = %q, want tenant-acme", req.TenantID)
	}
	if req.WorkstreamID != "ws-tenant-9" {
		t.Fatalf("decoded Requirements.WorkstreamID = %q, want ws-tenant-9", req.WorkstreamID)
	}

	ws, err := WorkstreamFrom(StepInput{
		WorkflowRunID: "run-9",
		WorkerID:      "worker-1",
		Requirements:  req,
		Payload:       map[string]any{"input": map[string]any{"story_id": "ST-1"}},
	}, "engineering")
	if err != nil {
		t.Fatalf("WorkstreamFrom: %v", err)
	}
	if ws.TenantID != "tenant-acme" {
		t.Fatalf("WorkstreamContext.TenantID = %q, want tenant-acme", ws.TenantID)
	}
}

func TestDecodePayloadBytesRejectsConflictingTenantID(t *testing.T) {
	t.Parallel()

	payload := []byte(`{"deploy_env":"prod","tenant_id":"tenant-a","input":{"tenant_id":"tenant-b","story_id":"ST-2"}}`)
	if _, _, err := decodePayloadBytes(payload, ""); err == nil {
		t.Fatal("expected conflicting tenant_id across payload layers to fail closed")
	}

	meta := `{"tenant_id":"tenant-meta"}`
	payload2 := []byte(`{"deploy_env":"prod","tenant_id":"tenant-body"}`)
	if _, _, err := decodePayloadBytes(payload2, meta); err == nil {
		t.Fatal("expected conflicting tenant_id between additional_metadata and payload to fail closed")
	}
}
