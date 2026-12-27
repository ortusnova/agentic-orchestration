package features_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

var explicitPublicSystemTables = map[string]bool{
	"schema_migrations":  true,
	"tenants":            true,
	"tenant_memberships": true,
	"control_tokens":     true,
}

type godogPostgresCluster struct {
	enabled    bool
	baseURL    string
	pgRoot     string
	dataDir    string
	pgCtlBin   string
	ephemeral  bool
	initErr    error
	dbSequence atomic.Uint64
}

var sharedPG godogPostgresCluster

func requirePostgresTestsEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("AO_REQUIRE_POSTGRES_TESTS"))) {
	case "1", "true":
		return true
	default:
		return false
	}
}

func postgresModeRequested() bool {
	if requirePostgresTestsEnabled() {
		return true
	}
	if strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_ADMIN_URL")) != "" {
		return true
	}
	if strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_URL")) != "" {
		return true
	}
	return false
}

// TestMain boots an ephemeral PostgreSQL cluster (or connects to the configured
// AO_TEST_POSTGRES_ADMIN_URL / AO_TEST_POSTGRES_URL) whenever Postgres mode is
// requested, so every Godog scenario in the suite runs against real PostgreSQL
// with FORCE ROW LEVEL SECURITY under a NOSUPERUSER NOBYPASSRLS role.
// If AO_REQUIRE_POSTGRES_TESTS=1 and PostgreSQL cannot be started, TestMain
// cleans up any partial cluster state and fails closed with exit code 1.
func TestMain(m *testing.M) {
	if postgresModeRequested() {
		if err := sharedPG.start(); err != nil {
			sharedPG.initErr = err
			sharedPG.stop()
			if requirePostgresTestsEnabled() {
				fmt.Fprintf(os.Stderr, "AO_REQUIRE_POSTGRES_TESTS=1 fail-closed: unable to start PostgreSQL for Godog suite: %v\n", err)
				os.Exit(1)
			}
		}
	}

	code := m.Run()
	sharedPG.stop()
	os.Exit(code)
}

func (c *godogPostgresCluster) start() error {
	if envURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_ADMIN_URL")); envURL != "" {
		c.baseURL = envURL
		c.enabled = true
		return c.verifyReachable()
	}
	if envURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_URL")); envURL != "" {
		c.baseURL = envURL
		c.enabled = true
		return c.verifyReachable()
	}

	initdbBin, err := exec.LookPath("initdb")
	if err != nil {
		return fmt.Errorf("AO_TEST_POSTGRES_URL not set and initdb not found on PATH: %w", err)
	}
	pgCtlBin, err := exec.LookPath("pg_ctl")
	if err != nil {
		return fmt.Errorf("AO_TEST_POSTGRES_URL not set and pg_ctl not found on PATH: %w", err)
	}

	// Keep the socket directory short under /tmp so Unix socket sun_path stays well under 107 bytes.
	pgRoot, err := os.MkdirTemp("/tmp", "ao-godog-pg-*")
	if err != nil {
		return fmt.Errorf("create temp postgres dir: %w", err)
	}
	dataDir := filepath.Join(pgRoot, "data")
	sockDir := filepath.Join(pgRoot, "sock")
	logFile := filepath.Join(pgRoot, "postgres.log")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		_ = os.RemoveAll(pgRoot)
		return fmt.Errorf("mkdir sockDir: %w", err)
	}

	initCmd := exec.Command(initdbBin, "-D", dataDir, "-U", "postgres", "-A", "trust", "--encoding=UTF8", "--no-locale")
	if out, err := initCmd.CombinedOutput(); err != nil {
		_ = os.RemoveAll(pgRoot)
		return fmt.Errorf("initdb failed: %w\n%s", err, string(out))
	}

	pgOpts := fmt.Sprintf("-k %s -h '' -c fsync=off -c synchronous_commit=off -c full_page_writes=off", sockDir)
	startCmd := exec.Command(pgCtlBin, "-D", dataDir, "-l", logFile, "-o", pgOpts, "-w", "start")
	if out, err := startCmd.CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(logFile)
		_ = os.RemoveAll(pgRoot)
		return fmt.Errorf("pg_ctl start failed: %w\n%s\nlog:\n%s", err, string(out), string(logBytes))
	}

	u := &url.URL{
		Scheme: "postgres",
		User:   url.User("postgres"),
		Path:   "/postgres",
	}
	q := u.Query()
	q.Set("host", sockDir)
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()

	c.pgRoot = pgRoot
	c.dataDir = dataDir
	c.pgCtlBin = pgCtlBin
	c.ephemeral = true
	c.baseURL = u.String()
	c.enabled = true
	if err := c.verifyReachable(); err != nil {
		c.stop()
		return err
	}
	return nil
}

func (c *godogPostgresCluster) verifyReachable() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", c.baseURL)
	if err != nil {
		return fmt.Errorf("open postgres base URL: %w", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping postgres base URL: %w", err)
	}
	return nil
}

func (c *godogPostgresCluster) stop() {
	if !c.ephemeral {
		return
	}
	if c.pgCtlBin != "" && c.dataDir != "" {
		stopCmd := exec.Command(c.pgCtlBin, "-D", c.dataDir, "-m", "immediate", "-w", "stop")
		_ = stopCmd.Run()
	}
	if c.pgRoot != "" {
		_ = os.RemoveAll(c.pgRoot)
	}
	c.ephemeral = false
	c.enabled = false
}

// provisionScenarioStore creates a hermetic Store for one Godog scenario.
// In PostgreSQL mode it creates a dedicated database + NOSUPERUSER NOBYPASSRLS
// runtime role, runs migrations as admin, dynamically verifies that EVERY
// non-system table in public has ENABLE + FORCE ROW LEVEL SECURITY, and returns
// a Store connected as the strict NOBYPASSRLS role along with its runtimeURL.
// In default local mode it opens a SQLite store inside tmpDir.
func provisionScenarioStore(ctx context.Context, tmpDir string) (*store.Store, string, func(), error) {
	if postgresModeRequested() {
		if sharedPG.initErr != nil {
			return nil, "", nil, fmt.Errorf("postgres required but unavailable: %w", sharedPG.initErr)
		}
		if !sharedPG.enabled {
			return nil, "", nil, errors.New("postgres requested but cluster not initialized")
		}
		return sharedPG.provisionRuntimeStore(ctx)
	}
	st, err := store.Open(ctx, store.Config{SQLitePath: filepath.Join(tmpDir, "ao.db")})
	if err != nil {
		return nil, "", nil, err
	}
	return st, "", func() {}, nil
}

func (c *godogPostgresCluster) provisionRuntimeStore(ctx context.Context) (*store.Store, string, func(), error) {
	seq := c.dbSequence.Add(1)
	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano()%1_000_000, seq)
	dbName := "ao_godog_" + suffix
	roleName := "ao_app_" + suffix
	rolePass := "ao_godog_pass_" + suffix

	baseDB, err := sql.Open("pgx", c.baseURL)
	if err != nil {
		return nil, "", nil, fmt.Errorf("open base postgres: %w", err)
	}
	defer func() { _ = baseDB.Close() }()

	if _, err := baseDB.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE %s", dbName)); err != nil {
		return nil, "", nil, fmt.Errorf("create scenario database %s: %w", dbName, err)
	}

	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		db, err := sql.Open("pgx", c.baseURL)
		if err != nil {
			return
		}
		defer func() { _ = db.Close() }()
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid()", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP DATABASE IF EXISTS %s", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleName))
	}

	parsedAdmin, err := url.Parse(c.baseURL)
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("parse baseURL: %w", err)
	}
	parsedAdmin.Path = "/" + dbName
	adminURL := parsedAdmin.String()

	// Run all embedded Postgres migrations as admin.
	adminStore, err := store.Open(ctx, store.Config{DatabaseURL: adminURL})
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("run postgres migrations on %s: %w", dbName, err)
	}
	if err := adminStore.Close(); err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("close admin store: %w", err)
	}

	adminDB, err := sql.Open("pgx", adminURL)
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("open admin db %s: %w", dbName, err)
	}
	defer func() { _ = adminDB.Close() }()

	// Dynamically verify EVERY non-system table in public has ENABLE + FORCE ROW LEVEL SECURITY.
	if err := verifyForceRLSEnabled(ctx, adminDB); err != nil {
		cleanup()
		return nil, "", nil, err
	}

	// Provision strict NOSUPERUSER NOBYPASSRLS runtime role (same model as postgres_rls_all_tables_test.go).
	roleStmts := []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS", roleName, rolePass),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", dbName, roleName),
		fmt.Sprintf("GRANT USAGE ON SCHEMA public TO %s", roleName),
		fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %s", roleName),
		fmt.Sprintf("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO %s", roleName),
	}
	for _, stmt := range roleStmts {
		if _, err := adminDB.ExecContext(ctx, stmt); err != nil {
			cleanup()
			return nil, "", nil, fmt.Errorf("provision runtime role (%s): %w", stmt, err)
		}
	}

	parsedRuntime, err := url.Parse(adminURL)
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("parse adminURL: %w", err)
	}
	parsedRuntime.User = url.UserPassword(roleName, rolePass)
	runtimeURL := parsedRuntime.String()

	st, err := store.Open(ctx, store.Config{DatabaseURL: runtimeURL})
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("open runtime NOBYPASSRLS store: %w", err)
	}
	return st, runtimeURL, cleanup, nil
}

// verifyForceRLSEnabled queries pg_tables/pg_class dynamically and fails closed
// if ANY non-system table in the public schema lacks ENABLE or FORCE RLS.
func verifyForceRLSEnabled(ctx context.Context, adminDB *sql.DB) error {
	rows, err := adminDB.QueryContext(ctx, `
		SELECT t.tablename, c.relrowsecurity, c.relforcerowsecurity
		FROM pg_tables t
		JOIN pg_class c ON c.relname = t.tablename
		JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = t.schemaname
		WHERE t.schemaname = 'public'
		  AND c.relkind = 'r'
		ORDER BY t.tablename
	`)
	if err != nil {
		return fmt.Errorf("verify FORCE ROW LEVEL SECURITY: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var checkedTenantTables int
	var gaps []string
	for rows.Next() {
		var tbl string
		var rls, forceRLS bool
		if scanErr := rows.Scan(&tbl, &rls, &forceRLS); scanErr != nil {
			return fmt.Errorf("scan pg_tables RLS state: %w", scanErr)
		}
		if explicitPublicSystemTables[tbl] {
			continue
		}
		checkedTenantTables++
		if !rls || !forceRLS {
			gaps = append(gaps, fmt.Sprintf("%s(rls=%v,force=%v)", tbl, rls, forceRLS))
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate pg_tables RLS rows: %w", err)
	}
	if checkedTenantTables == 0 {
		return errors.New("verify FORCE ROW LEVEL SECURITY: found 0 tenant tables in public schema")
	}
	if len(gaps) > 0 {
		return fmt.Errorf("verify FORCE ROW LEVEL SECURITY: non-system tables missing ENABLE+FORCE RLS: %s", strings.Join(gaps, ", "))
	}
	return nil
}

// verifyPostgresApprovalAuditImmutable opens the scenario's NOSUPERUSER NOBYPASSRLS
// runtime connection scoped to tenantID and asserts that both UPDATE and DELETE
// against approval_audit fail closed via the append-only immutability trigger.
func verifyPostgresApprovalAuditImmutable(ctx context.Context, runtimeURL, tenantID, storyID string) error {
	if runtimeURL == "" {
		return nil
	}
	db, err := sql.Open("pgx", runtimeURL)
	if err != nil {
		return fmt.Errorf("open runtime postgres for approval_audit check: %w", err)
	}
	defer func() { _ = db.Close() }()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx for approval_audit immutability check: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
		return fmt.Errorf("set app.tenant_id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT sp_upd"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE approval_audit SET reason = 'tampered' WHERE story_id = $1", storyID); err == nil {
		return errors.New("expected UPDATE on append-only approval_audit to fail closed, but it succeeded")
	}
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp_upd"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT sp_del"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM approval_audit WHERE story_id = $1", storyID); err == nil {
		return errors.New("expected DELETE on append-only approval_audit to fail closed, but it succeeded")
	}
	return nil
}

// countPostgresWebhookEvents returns the number of forge_webhook_events rows
// visible to tenantID under the NOSUPERUSER NOBYPASSRLS runtime role.
func countPostgresWebhookEvents(ctx context.Context, runtimeURL, tenantID string) (int, error) {
	db, err := sql.Open("pgx", runtimeURL)
	if err != nil {
		return 0, fmt.Errorf("open runtime postgres for forge_webhook_events check: %w", err)
	}
	defer func() { _ = db.Close() }()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
		return 0, err
	}
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM forge_webhook_events").Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

// installDBTarget abstracts a fresh unbootstrapped database for install_and_admin.feature
// across both real PostgreSQL (NOSUPERUSER NOBYPASSRLS owner role) and SQLite.
type installDBTarget struct {
	databaseURL string
	sqlitePath  string
	cleanup     func()
}

func (t installDBTarget) storeConfig() store.Config {
	return store.Config{
		DatabaseURL: t.databaseURL,
		SQLitePath:  t.sqlitePath,
	}
}

func (t installDBTarget) installArgs() []string {
	if t.databaseURL != "" {
		return []string{"-database-url", t.databaseURL}
	}
	return []string{"-sqlite-path", t.sqlitePath}
}

func provisionFreshInstallTarget(ctx context.Context, tmpDir string) (installDBTarget, error) {
	if !postgresModeRequested() {
		p := filepath.Join(tmpDir, "fresh.db")
		st, err := store.Open(ctx, store.Config{SQLitePath: p})
		if err != nil {
			return installDBTarget{}, err
		}
		if err := st.Close(); err != nil {
			return installDBTarget{}, err
		}
		return installDBTarget{sqlitePath: p, cleanup: func() {}}, nil
	}

	if sharedPG.initErr != nil {
		return installDBTarget{}, fmt.Errorf("postgres required but unavailable: %w", sharedPG.initErr)
	}
	if !sharedPG.enabled {
		return installDBTarget{}, errors.New("postgres requested but cluster not initialized")
	}

	seq := sharedPG.dbSequence.Add(1)
	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano()%1_000_000, seq)
	dbName := "ao_godog_inst_" + suffix
	roleName := "ao_inst_" + suffix
	rolePass := "ao_inst_pass_" + suffix

	baseDB, err := sql.Open("pgx", sharedPG.baseURL)
	if err != nil {
		return installDBTarget{}, fmt.Errorf("open base postgres: %w", err)
	}
	defer func() { _ = baseDB.Close() }()

	if _, err := baseDB.ExecContext(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS", roleName, rolePass)); err != nil {
		return installDBTarget{}, fmt.Errorf("create install role %s: %w", roleName, err)
	}
	if _, err := baseDB.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE %s OWNER %s", dbName, roleName)); err != nil {
		_, _ = baseDB.ExecContext(ctx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleName))
		return installDBTarget{}, fmt.Errorf("create install database %s: %w", dbName, err)
	}

	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		db, err := sql.Open("pgx", sharedPG.baseURL)
		if err != nil {
			return
		}
		defer func() { _ = db.Close() }()
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid()", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP DATABASE IF EXISTS %s", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleName))
	}

	parsedAdmin, err := url.Parse(sharedPG.baseURL)
	if err != nil {
		cleanup()
		return installDBTarget{}, err
	}
	parsedAdmin.Path = "/" + dbName
	adminDB, err := sql.Open("pgx", parsedAdmin.String())
	if err != nil {
		cleanup()
		return installDBTarget{}, err
	}
	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf("GRANT ALL ON SCHEMA public TO %s", roleName)); err != nil {
		_ = adminDB.Close()
		cleanup()
		return installDBTarget{}, fmt.Errorf("grant public schema to %s: %w", roleName, err)
	}
	_ = adminDB.Close()

	parsedRuntime, err := url.Parse(parsedAdmin.String())
	if err != nil {
		cleanup()
		return installDBTarget{}, err
	}
	parsedRuntime.User = url.UserPassword(roleName, rolePass)
	runtimeURL := parsedRuntime.String()

	// Run migrations against the fresh DB (leaving zero tenants seeded).
	st, err := store.Open(ctx, store.Config{DatabaseURL: runtimeURL})
	if err != nil {
		cleanup()
		return installDBTarget{}, fmt.Errorf("open fresh postgres install db: %w", err)
	}
	if err := st.Close(); err != nil {
		cleanup()
		return installDBTarget{}, err
	}

	return installDBTarget{
		databaseURL: runtimeURL,
		cleanup:     cleanup,
	}, nil
}
