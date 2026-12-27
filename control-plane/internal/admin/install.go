// Package admin implements pre-HTTP in-process server administration commands
// (such as `ao-control install`) wired directly to DI-injectable core domain
// services under internal/api/service with zero net/http or api_http coupling.
package admin

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// RunInstall executes `ao-control install` in-process before HTTP is exposed.
// It opens the configured PostgreSQL or SQLite store, applies embedded
// migrations, and atomically provisions the sole immutable is_platform_admin=true
// superadmin platform tenant (and optional initial admin membership) via
// TenantService with zero HTTP client calls.
func RunInstall(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	fs := flag.NewFlagSet("ao-control install", flag.ContinueOnError)
	fs.SetOutput(stderr)

	defaultDBURL := firstNonEmpty(os.Getenv("AO_DATABASE_URL"), os.Getenv("DATABASE_URL"), os.Getenv("AO_DB_URL"))
	databaseURL := fs.String("database-url", defaultDBURL, "PostgreSQL or sqlite:/// database URL (env: AO_DATABASE_URL, DATABASE_URL, AO_DB_URL)")
	dbURLAlias := fs.String("db-url", "", "alias for -database-url")
	sqlitePath := fs.String("sqlite-path", strings.TrimSpace(os.Getenv("AO_SQLITE_PATH")), "SQLite database path (env: AO_SQLITE_PATH)")
	tenantID := fs.String("tenant-id", firstNonEmpty(os.Getenv("AO_INSTALL_TENANT_ID"), "platform"), "superadmin platform tenant ID (env: AO_INSTALL_TENANT_ID)")
	tenantSlug := fs.String("tenant-slug", strings.TrimSpace(os.Getenv("AO_INSTALL_TENANT_SLUG")), "superadmin platform tenant slug (defaults to -tenant-id)")
	tenantName := fs.String("tenant-name", firstNonEmpty(os.Getenv("AO_INSTALL_TENANT_NAME"), "Platform Admin"), "superadmin platform tenant display name")
	adminIssuer := fs.String("admin-issuer", strings.TrimSpace(os.Getenv("AO_INSTALL_ADMIN_ISSUER")), "initial platform admin OIDC issuer URL (env: AO_INSTALL_ADMIN_ISSUER)")
	adminSubject := fs.String("admin-subject", strings.TrimSpace(os.Getenv("AO_INSTALL_ADMIN_SUBJECT")), "initial platform admin subject claim (env: AO_INSTALL_ADMIN_SUBJECT)")
	adminRolesCSV := fs.String("admin-roles", firstNonEmpty(os.Getenv("AO_INSTALL_ADMIN_ROLES"), "operator,planner,approver"), "comma-separated RBAC roles for initial platform admin")
	ifNotExists := fs.Bool("if-not-exists", false, "succeed idempotently if the superadmin platform tenant is already installed")
	asJSON := fs.Bool("json", false, "emit machine-readable JSON output")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	explicitDatabaseURL := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "database-url" {
			explicitDatabaseURL = true
		}
	})
	var resolvedDBURL string
	if explicitDatabaseURL {
		resolvedDBURL = firstNonEmpty(*databaseURL, *dbURLAlias)
	} else {
		resolvedDBURL = firstNonEmpty(*dbURLAlias, *databaseURL)
	}
	resolvedSQLite := strings.TrimSpace(*sqlitePath)
	if resolvedDBURL == "" && (resolvedSQLite == "" || resolvedSQLite == ":memory:") {
		return domain.NewError(domain.ErrCodeValidation, "ao-control install requires -database-url (AO_DATABASE_URL / DATABASE_URL) or a persistent -sqlite-path (AO_SQLITE_PATH)")
	}

	st, err := store.Open(ctx, store.Config{
		DatabaseURL:         resolvedDBURL,
		SQLitePath:          resolvedSQLite,
		ConnectRetryTimeout: 90 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() { _ = st.Close() }()

	var roles []domain.Role
	for part := range strings.SplitSeq(*adminRolesCSV, ",") {
		if r := domain.Role(strings.ToLower(strings.TrimSpace(part))); r != "" {
			roles = append(roles, r)
		}
	}

	tenantSvc := service.NewTenantService(st, nil)
	res, err := tenantSvc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID:     domain.TenantID(*tenantID),
		Slug:         *tenantSlug,
		Name:         *tenantName,
		AdminIssuer:  *adminIssuer,
		AdminSubject: *adminSubject,
		AdminRoles:   roles,
	})
	if err != nil {
		if *ifNotExists && domain.IsCode(err, domain.ErrCodeConflict) {
			existing, getErr := tenantSvc.GetPlatformAdminTenant(ctx)
			if getErr != nil {
				return getErr
			}
			res = service.InstallPlatformAdminResult{Tenant: existing}
		} else {
			return err
		}
	}

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	_, err = fmt.Fprintf(stdout, "installed superadmin platform tenant %q (%s)\n", res.Tenant.ID, res.Tenant.Name)
	return err
}

// VerifyBootstrapped checks via TenantService that an active immutable
// `is_platform_admin=true` superadmin platform tenant exists in sys, failing
// closed before HTTP listeners serve traffic if `ao-control install` has not
// been run.
func VerifyBootstrapped(ctx context.Context, sys service.SystemStore) (domain.Tenant, error) {
	return service.NewTenantService(sys, nil).VerifyBootstrapped(ctx)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if clean := strings.TrimSpace(v); clean != "" {
			return clean
		}
	}
	return ""
}
