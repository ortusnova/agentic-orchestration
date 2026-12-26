package opengreptest

// ruleid: ao-no-http-in-core-services
import (
	"context"
	"database/sql"
	"net/http"
)

type dummyCfg struct {
	MultiTenant bool
	ForgeRepos  []string
}

type dummySync struct {
	multiTenant      bool
	useTenantCatalog bool
}

type apihttpShim struct{}

type forgeSyncConfig struct {
	UseTenantCatalog bool
	Repositories     []string
}

func testSingleConfigPlane(cfg dummyCfg, s dummySync) bool {
	// ruleid: ao-no-single-tenant-forgerepos-bypass
	if !cfg.MultiTenant && len(cfg.ForgeRepos) > 0 {
		return true
	}

	// ruleid: ao-no-single-tenant-forgerepos-bypass
	if s.multiTenant && s.useTenantCatalog {
		return true
	}

	// ok: ao-no-single-tenant-forgerepos-bypass
	if s.useTenantCatalog {
		return true
	}

	return false
}

func testNoDirectSQL(dsn string) (*sql.DB, error) {
	// ruleid: ao-no-direct-sql-open-outside-store
	return sql.Open("sqlite", dsn)
}

func testNoTxInRepo(ctx context.Context, db *sql.DB) error {
	// ruleid: ao-no-tx-lifecycle-in-repos
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	// ruleid: ao-no-tx-lifecycle-in-repos
	return tx.Commit()
}

func testNoHTTPInInstall(ctx context.Context, c *http.Client) error {
	// ruleid: ao-no-http-calls-in-server-install-cli
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1/api/v1/tenants", nil)
	if err != nil {
		return err
	}
	// ruleid: ao-no-http-calls-in-server-install-cli
	_, err = c.Do(req)
	return err
}

// ruleid: ao-no-http-in-core-services
func badServiceHandler(w http.ResponseWriter, r *http.Request) {
	_, _ = w, r
}

// ok: ao-no-http-in-core-services
func goodCoreService(ctx context.Context, tenantID string) error {
	_, _ = ctx, tenantID
	return nil
}
