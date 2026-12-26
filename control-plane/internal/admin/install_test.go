package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/admin"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestRunInstall_PreHTTPPlatformAdminAndFailClosedVerify(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ao.db")

	// 1. Fresh DB fails VerifyBootstrapped before `ao-control install`.
	st, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if _, err := admin.VerifyBootstrapped(ctx, st); !domain.IsCode(err, domain.ErrCodeFailedPrecondition) {
		_ = st.Close()
		t.Fatalf("VerifyBootstrapped(fresh) err = %v, want ErrCodeFailedPrecondition", err)
	}
	_ = st.Close()

	// 2. Run in-process `ao-control install` with initial admin identity binding.
	var stdout, stderr bytes.Buffer
	if err := admin.RunInstall(ctx, []string{
		"-sqlite-path", dbPath,
		"-tenant-id", "platform",
		"-tenant-name", "Ortus Platform",
		"-admin-issuer", "https://idp.example.test",
		"-admin-subject", "admin-sub-1",
		"-json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("RunInstall: %v (stderr=%s)", err, stderr.String())
	}

	var res service.InstallPlatformAdminResult
	if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
		t.Fatalf("decode install JSON: %v (out=%s)", err, stdout.String())
	}
	if res.Tenant.ID != "platform" || !res.Tenant.IsPlatformAdmin || res.Tenant.Status != domain.TenantStatusActive {
		t.Fatalf("unexpected installed tenant: %+v", res.Tenant)
	}
	if res.Membership == nil || res.Membership.Subject != "admin-sub-1" || res.Membership.TenantID != "platform" {
		t.Fatalf("unexpected initial admin membership: %+v", res.Membership)
	}

	// 3. Re-running install fails closed with ErrCodeConflict (cannot install a second superadmin tenant).
	if err := admin.RunInstall(ctx, []string{
		"-sqlite-path", dbPath,
		"-tenant-id", "rogue-platform",
	}, &stdout, &stderr); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("second RunInstall err = %v, want ErrCodeConflict", err)
	}

	// 3b. Re-running with -if-not-exists succeeds idempotently and returns the existing platform admin tenant.
	stdout.Reset()
	if err := admin.RunInstall(ctx, []string{
		"-sqlite-path", dbPath,
		"-tenant-id", "rogue-platform",
		"-if-not-exists",
		"-json",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("RunInstall(-if-not-exists): %v", err)
	}
	var existingRes service.InstallPlatformAdminResult
	if err := json.Unmarshal(stdout.Bytes(), &existingRes); err != nil {
		t.Fatalf("decode idempotent install JSON: %v", err)
	}
	if existingRes.Tenant.ID != "platform" || !existingRes.Tenant.IsPlatformAdmin {
		t.Fatalf("unexpected idempotent install result: %+v", existingRes)
	}

	// 4. VerifyBootstrapped now succeeds and returns the sole platform admin tenant.
	st2, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = st2.Close() }()
	boot, err := admin.VerifyBootstrapped(ctx, st2)
	if err != nil || boot.ID != "platform" || !boot.IsPlatformAdmin {
		t.Fatalf("VerifyBootstrapped(installed) = (%+v, %v), want active platform admin tenant", boot, err)
	}
}
