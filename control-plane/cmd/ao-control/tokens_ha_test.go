package main

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestSQLTokenStoreLifecycleAndSharedHAReplicas(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 17, 0, 0, 0, time.UTC)
	dbPath := filepath.Join(t.TempDir(), "ha-shared.sqlite")

	// Two independent Store handles pointing at the same SQLite DB simulate
	// two HA `ao-control --role=control` replicas sharing CNPG PostgreSQL.
	stA, err := store.Open(ctx, store.Config{SQLitePath: dbPath, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("open replica A store: %v", err)
	}
	defer func() { _ = stA.Close() }()
	if err := stA.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: testPlatformTenantID, Slug: "default", Name: "Default", Status: domain.TenantStatusActive})
		return err
	}); err != nil {
		t.Fatalf("provision default tenant: %v", err)
	}

	stB, err := store.Open(ctx, store.Config{SQLitePath: dbPath, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("open replica B store: %v", err)
	}
	defer func() { _ = stB.Close() }()

	sqlA := tokens.NewSQLStore(stA)
	sqlB := tokens.NewSQLStore(stB)
	const defaultTenant = string(testPlatformTenantID)

	h1 := sha256.Sum256([]byte("tok-job-1"))
	h2 := sha256.Sum256([]byte("tok-job-2"))
	h3 := sha256.Sum256([]byte("tok-sess-1"))

	rec1 := tokens.TokenRecord{
		Hash: h1,
		Grant: tokens.Grant{
			TenantID:     defaultTenant,
			Job:          "ONS-42",
			Attempt:      1,
			Flow:         "llm",
			WorkstreamID: "ws-1",
			AllowedMCP:   []string{"cluster-ro"},
			Forge: &tokens.ForgeGrant{
				Repositories: []tokens.ForgeRepoGrant{{Repository: "example/repo", Access: tokens.ForgeAccessRead}},
			},
		},
		CreatedAt: now,
		ExpiresAt: now.Add(10 * time.Minute),
	}
	rec2 := tokens.TokenRecord{
		Hash: h2,
		Grant: tokens.Grant{
			TenantID: defaultTenant,
			Job:      "ONS-42",
			Attempt:  2,
			Flow:     "egress",
		},
		CreatedAt: now,
		ExpiresAt: now.Add(20 * time.Minute),
	}
	rec3 := tokens.TokenRecord{
		Hash: h3,
		Grant: tokens.Grant{
			TenantID:    defaultTenant,
			Flow:        "session",
			Principal:   "user:alice",
			SessionID:   "isess-99",
			SessionMode: "interactive",
		},
		CreatedAt: now,
		ExpiresAt: now.Add(5 * time.Minute),
	}

	for _, rec := range []tokens.TokenRecord{rec1, rec2, rec3} {
		if err := sqlA.Put(ctx, rec); err != nil {
			t.Fatalf("Put(%x): %v", rec.Hash[:4], err)
		}
	}

	got, err := sqlB.Lookup(ctx, h1, now.Add(time.Minute))
	if err != nil || got == nil {
		t.Fatalf("Lookup(h1) on replica B = (%v, %v), want record", got, err)
	}
	if got.Grant.Job != "ONS-42" || got.Grant.Attempt != 1 || len(got.Grant.AllowedMCP) != 1 || got.Grant.Forge == nil {
		t.Fatalf("Lookup(h1) grant mismatch: %+v", got.Grant)
	}

	// Expiry removes and returns nil.
	if expired, err := sqlB.Lookup(ctx, h3, now.Add(5*time.Minute)); err != nil || expired != nil {
		t.Fatalf("Lookup(expired h3) = (%v, %v), want (nil, nil)", expired, err)
	}

	// RevokeByJob scoped to attempt 1 leaves attempt 2 intact.
	revoked, err := sqlB.RevokeByJob(ctx, defaultTenant, "ONS-42", 1)
	if err != nil || revoked != 1 {
		t.Fatalf("RevokeByJob(ONS-42, 1) = (%d, %v), want (1, nil)", revoked, err)
	}
	if got2, err := sqlA.Lookup(ctx, h2, now.Add(time.Minute)); err != nil || got2 == nil {
		t.Fatalf("Lookup(h2 after revoking attempt 1) = (%v, %v), want record", got2, err)
	}

	// RevokeByJob with attempt=0 revokes remaining attempts.
	revoked, err = sqlB.RevokeByJob(ctx, defaultTenant, "ONS-42", 0)
	if err != nil || revoked != 1 {
		t.Fatalf("RevokeByJob(ONS-42, 0) = (%d, %v), want (1, nil)", revoked, err)
	}

	// Re-insert session token & test RevokeBySession + SweepExpired.
	if err := sqlA.Put(ctx, rec3); err != nil {
		t.Fatalf("re-Put(h3): %v", err)
	}
	revoked, err = sqlB.RevokeBySession(ctx, defaultTenant, "isess-99")
	if err != nil || revoked != 1 {
		t.Fatalf("RevokeBySession(isess-99) = (%d, %v), want (1, nil)", revoked, err)
	}

	if err := sqlA.Put(ctx, rec1); err != nil {
		t.Fatalf("re-Put(h1): %v", err)
	}
	if err := sqlA.Put(ctx, rec2); err != nil {
		t.Fatalf("re-Put(h2): %v", err)
	}
	swept, err := sqlB.SweepExpired(ctx, now.Add(15*time.Minute))
	if err != nil || swept != 1 {
		t.Fatalf("SweepExpired = (%d, %v), want (1, nil)", swept, err)
	}
	revoked, err = sqlA.RevokeByHash(ctx, h2)
	if err != nil || revoked != 1 {
		t.Fatalf("RevokeByHash(h2) = (%d, %v), want (1, nil)", revoked, err)
	}

	// Full tokens.Service cross-replica mint -> introspect -> revoke check.
	replicaA, err := tokens.NewService(tokens.Config{
		ControlTokens: []secret.Secret{secret.New("ctrl-secret")},
		Store:         sqlA,
	})
	if err != nil {
		t.Fatalf("replica A tokens.NewService: %v", err)
	}
	replicaB, err := tokens.NewService(tokens.Config{
		ControlTokens: []secret.Secret{secret.New("ctrl-secret")},
		Store:         sqlB,
	})
	if err != nil {
		t.Fatalf("replica B tokens.NewService: %v", err)
	}

	minted, err := replicaA.Mint(ctx, tokens.MintRequest{
		TenantID:    defaultTenant,
		Flow:        "session",
		Principal:   "user:alice",
		SessionID:   "isess-ha-1",
		SessionMode: "interactive",
		TTLSeconds:  120,
	})
	if err != nil {
		t.Fatalf("replica A Mint: %v", err)
	}
	grant, err := replicaB.Introspect(ctx, minted.Token)
	if err != nil {
		t.Fatalf("replica B Introspect: %v", err)
	}
	if grant == nil || grant.Flow != "session" || grant.Principal != "user:alice" || grant.SessionID != "isess-ha-1" {
		t.Fatalf("replica B Introspect grant = %+v, want session grant for user:alice/isess-ha-1", grant)
	}
	revResp, err := replicaB.Revoke(ctx, tokens.RevokeRequest{TenantID: defaultTenant, Token: minted.Token})
	if err != nil || revResp.Revoked != 1 {
		t.Fatalf("replica B Revoke = (%+v, %v), want (Revoked:1, nil)", revResp, err)
	}
	after, err := replicaA.Introspect(ctx, minted.Token)
	if err != nil {
		t.Fatalf("replica A Introspect after revoke: %v", err)
	}
	if after != nil {
		t.Fatalf("replica A Introspect after revoke = %+v, want nil", after)
	}
}
