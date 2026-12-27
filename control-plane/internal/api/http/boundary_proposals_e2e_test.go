package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestBoundaryProposalsHTTPAndInboxSurfaceE2E(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	// Seed Stage 1 contract story and two Stage 2 dependent stories waiting on Stage 1 merge.
	var stage1 domain.Story
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		epic, err := repos.Work.UpsertEpic(ctx, domain.Epic{
			ID:         "epic-two-stage",
			Project:    "demo",
			ChangeName: "boundary-evolution",
			Title:      "Boundary Evolution",
			Source:     domain.StorySourceNative,
		})
		if err != nil {
			return err
		}
		stage1, err = repos.Work.CreateStory(ctx, domain.Story{
			ID:         "story-stage1-contract",
			PlanKey:    "boundary-evolution/stage1-contract",
			EpicID:     epic.ID,
			Project:    "demo",
			ChangeName: "boundary-evolution",
			StoryKey:   "stage1-contract",
			Title:      "Stage 1: Propose service boundary contract",
			Status:     domain.StoryStatusApproved,
			Source:     domain.StorySourceNative,
		})
		if err != nil {
			return err
		}
		stage2A, err := repos.Work.CreateStory(ctx, domain.Story{
			ID:         "story-stage2-impl-a",
			PlanKey:    "boundary-evolution/stage2-impl-a",
			EpicID:     epic.ID,
			Project:    "demo",
			ChangeName: "boundary-evolution",
			StoryKey:   "stage2-impl-a",
			Title:      "Stage 2A: Implement API handler inside approved boundary",
			Status:     domain.StoryStatusApproved,
			Source:     domain.StorySourceNative,
		})
		if err != nil {
			return err
		}
		stage2B, err := repos.Work.CreateStory(ctx, domain.Story{
			ID:         "story-stage2-impl-b",
			PlanKey:    "boundary-evolution/stage2-impl-b",
			EpicID:     epic.ID,
			Project:    "demo",
			ChangeName: "boundary-evolution",
			StoryKey:   "stage2-impl-b",
			Title:      "Stage 2B: Implement CLI consumer inside approved boundary",
			Status:     domain.StoryStatusDraft,
			Source:     domain.StorySourceNative,
		})
		if err != nil {
			return err
		}
		for _, blockedID := range []domain.StoryID{stage2A.ID, stage2B.ID} {
			if err := repos.Work.ReplaceStoryDependencies(ctx, blockedID.String(), []domain.StoryDependency{
				{BlockerID: stage1.ID, BlockedID: blockedID, Kind: domain.DependencyBlocks},
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed boundary proposal stories: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Subject: "op", Username: "operator", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
			{Token: "appr-token", Subject: "appr", Username: "approver", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator, domain.RoleApprover}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	projects, err := NewProjectRegistry(ProjectRegistryConfig{
		Store:         st,
		PlanSyncStore: st,
	})
	if err != nil {
		t.Fatalf("NewProjectRegistry: %v", err)
	}

	mux := http.NewServeMux()
	if _, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
		Auth:     auth,
		Store:    st,
		Projects: projects,
	}); err != nil {
		t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
	}

	// 1. Unauthenticated request fails closed with 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/api/v1/boundary-proposals", http.NoBody)
	unauthRec := httptest.NewRecorder()
	mux.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/boundary-proposals = %d, want 401", unauthRec.Code)
	}

	// 2. Approver creates Stage 1 boundary proposal inbox item (tool-agnostic metadata).
	payload := map[string]any{
		"id":            "att-stage1-pr-77",
		"kind":          "arch_boundary",
		"title":         "Stage 1 Boundary Proposal: v2 Order RPC",
		"severity":      "high",
		"project":       "demo",
		"workstream_id": "ws-stage1-77",
		"url":           "https://forge.example/example/service/pull/77",
		"metadata": map[string]any{
			"work_class":             "arch-proposal",
			"pr_number":              77,
			"proposal_pr_only":       true,
			"breaking_change":        true,
			"boundary_diff_summary":  "## Protobuf Diff\n- Breaking change on CreateOrderResponse",
			"touched_proposal_paths": []string{"api/proto/v2/orders.proto"},
			"stage1_story_id":        stage1.ID.String(),
		},
	}
	rawBody, _ := json.Marshal(payload)
	postReq := httptest.NewRequest(http.MethodPost, "/api/v1/inbox", bytes.NewReader(rawBody))
	postReq.Header.Set("Authorization", "Bearer appr-token")
	postRec := httptest.NewRecorder()
	mux.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/inbox = %d, want 201; body=%s", postRec.Code, postRec.Body.String())
	}

	// 3. Operator lists /api/v1/boundary-proposals and sees full proposal metadata + waiting Stage 2 stories.
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/boundary-proposals?project=demo", http.NoBody)
	listReq.Header.Set("Authorization", "Bearer op-token")
	listRec := httptest.NewRecorder()
	mux.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/boundary-proposals = %d, want 200; body=%s", listRec.Code, listRec.Body.String())
	}
	var listResp struct {
		Proposals []BoundaryProposalReviewDTO `json:"proposals"`
		Total     int                         `json:"total"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode boundary-proposals: %v", err)
	}
	if listResp.Total != 1 || len(listResp.Proposals) != 1 {
		t.Fatalf("got %d proposals, want 1", len(listResp.Proposals))
	}
	prop := listResp.Proposals[0]
	if !prop.ForgeMergeRequired || !prop.ProposalPROnly || !prop.BreakingChange {
		t.Fatalf("unexpected proposal flags: %+v", prop)
	}
	if prop.PRURL != "https://forge.example/example/service/pull/77" || prop.PRNumber != 77 {
		t.Fatalf("unexpected PR metadata: %+v", prop)
	}
	if !slices.Equal(prop.TouchedProposalPaths, []string{"api/proto/v2/orders.proto"}) {
		t.Errorf("TouchedProposalPaths = %v", prop.TouchedProposalPaths)
	}
	if !slices.Equal(prop.WaitingStoryIDs, []string{"story-stage2-impl-a", "story-stage2-impl-b"}) {
		t.Errorf("WaitingStoryIDs = %v, want [story-stage2-impl-a story-stage2-impl-b]", prop.WaitingStoryIDs)
	}

	// 4. GET /api/v1/inbox surfaces the same enriched boundary_proposal block on the inbox item.
	inboxReq := httptest.NewRequest(http.MethodGet, "/api/v1/inbox?project=demo", http.NoBody)
	inboxReq.Header.Set("Authorization", "Bearer op-token")
	inboxRec := httptest.NewRecorder()
	mux.ServeHTTP(inboxRec, inboxReq)
	if inboxRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/inbox = %d, want 200; body=%s", inboxRec.Code, inboxRec.Body.String())
	}
	var inboxResp AttentionInbox
	if err := json.Unmarshal(inboxRec.Body.Bytes(), &inboxResp); err != nil {
		t.Fatalf("decode inbox: %v", err)
	}
	if len(inboxResp.Items) != 1 || inboxResp.Items[0].BoundaryProposal == nil {
		t.Fatalf("inbox item missing boundary_proposal enrichment: %+v", inboxResp.Items)
	}
	if !slices.Equal(inboxResp.Items[0].BoundaryProposal.WaitingStoryIDs, []string{"story-stage2-impl-a", "story-stage2-impl-b"}) {
		t.Errorf("inbox item waiting_story_ids = %v", inboxResp.Items[0].BoundaryProposal.WaitingStoryIDs)
	}
}

func TestControlPlaneZeroAELRuntimeCoupling(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	cpRoot := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", ".."))
	forbidden := []string{
		".ael/kcl.mod",
		"0xff-ai/ael",
		"ortusnova/ael",
		"ael --no-daemon",
		"check-ael-diff-coverage",
	}
	err := filepath.WalkDir(cpRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(raw)
		for _, bad := range forbidden {
			if strings.Contains(text, bad) {
				t.Errorf("%s contains forbidden AEL runtime coupling token %q", path, bad)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk control-plane: %v", err)
	}
}
