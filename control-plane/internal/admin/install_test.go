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

func TestRunInstall_DatabaseURLEnvAndFailClosedWithoutPersistence(t *testing.T) {
	ctx := context.Background()
	t.Setenv("AO_DATABASE_URL", "")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("AO_DB_URL", "")
	t.Setenv("AO_SQLITE_PATH", "")

	// Missing both database URL and sqlite path MUST fail closed instead of
	// silently installing into an ephemeral :memory: SQLite database.
	var stdout, stderr bytes.Buffer
	if err := admin.RunInstall(ctx, []string{"-tenant-id", "tenant-a"}, &stdout, &stderr); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RunInstall without DB config err = %v, want ErrCodeValidation", err)
	}

	// AO_DATABASE_URL (matching ao-control's canonical env var) installs cleanly.
	dbPath := filepath.Join(t.TempDir(), "env-url.db")
	t.Setenv("AO_DATABASE_URL", "sqlite:///"+dbPath)
	if err := admin.RunInstall(ctx, []string{"-if-not-exists", "-tenant-id", "tenant-a", "-tenant-name", "Tenant A"}, &stdout, &stderr); err != nil {
		t.Fatalf("RunInstall via AO_DATABASE_URL: %v (stderr=%s)", err, stderr.String())
	}

	st, err := store.Open(ctx, store.Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	boot, err := admin.VerifyBootstrapped(ctx, st)
	if err != nil || boot.ID != "tenant-a" || !boot.IsPlatformAdmin {
		t.Fatalf("VerifyBootstrapped after AO_DATABASE_URL install = (%+v, %v), want tenant-a platform admin", boot, err)
	}

	// Explicit -database-url flag works as canonical primary flag and takes precedence over -db-url and env.
	flagDBPath := filepath.Join(t.TempDir(), "flag-url.db")
	aliasDBPath := filepath.Join(t.TempDir(), "alias-url.db")
	if err := admin.RunInstall(ctx, []string{
		"-database-url", "sqlite:///" + flagDBPath,
		"-db-url", "sqlite:///" + aliasDBPath,
		"-tenant-id", "tenant-flag",
		"-tenant-name", "Tenant Flag",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("RunInstall via -database-url: %v (stderr=%s)", err, stderr.String())
	}
	stFlag, err := store.Open(ctx, store.Config{SQLitePath: flagDBPath})
	if err != nil {
		t.Fatalf("store.Open(flagDBPath): %v", err)
	}
	defer func() { _ = stFlag.Close() }()
	bootFlag, err := admin.VerifyBootstrapped(ctx, stFlag)
	if err != nil || bootFlag.ID != "tenant-flag" || !bootFlag.IsPlatformAdmin {
		t.Fatalf("VerifyBootstrapped after -database-url install = (%+v, %v), want tenant-flag platform admin", bootFlag, err)
	}

	// Legacy -db-url alias still works when -database-url is not explicitly passed.
	if err := admin.RunInstall(ctx, []string{
		"-db-url", "sqlite:///" + aliasDBPath,
		"-tenant-id", "tenant-alias",
		"-tenant-name", "Tenant Alias",
	}, &stdout, &stderr); err != nil {
		t.Fatalf("RunInstall via -db-url alias: %v (stderr=%s)", err, stderr.String())
	}
	stAlias, err := store.Open(ctx, store.Config{SQLitePath: aliasDBPath})
	if err != nil {
		t.Fatalf("store.Open(aliasDBPath): %v", err)
	}
	defer func() { _ = stAlias.Close() }()
	bootAlias, err := admin.VerifyBootstrapped(ctx, stAlias)
	if err != nil || bootAlias.ID != "tenant-alias" || !bootAlias.IsPlatformAdmin {
		t.Fatalf("VerifyBootstrapped after -db-url install = (%+v, %v), want tenant-alias platform admin", bootAlias, err)
	}
}
