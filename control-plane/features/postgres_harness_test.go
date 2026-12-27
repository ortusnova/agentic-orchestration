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
// fails closed immediately with a non-zero exit code.
func TestMain(m *testing.M) {
	if postgresModeRequested() {
		if err := sharedPG.start(); err != nil {
			sharedPG.initErr = err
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
	return c.verifyReachable()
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
// runtime role, runs migrations as admin, asserts FORCE ROW LEVEL SECURITY on
// tenant tables, and returns a Store connected as the strict NOBYPASSRLS role.
// In default local mode it opens a SQLite store inside tmpDir.
func provisionScenarioStore(ctx context.Context, tmpDir string) (*store.Store, func(), error) {
	if postgresModeRequested() {
		if sharedPG.initErr != nil {
			return nil, nil, fmt.Errorf("postgres required but unavailable: %w", sharedPG.initErr)
		}
		if !sharedPG.enabled {
			return nil, nil, errors.New("postgres requested but cluster not initialized")
		}
		return sharedPG.provisionRuntimeStore(ctx)
	}
	st, err := store.Open(ctx, store.Config{SQLitePath: filepath.Join(tmpDir, "ao.db")})
	if err != nil {
		return nil, nil, err
	}
	return st, func() {}, nil
}

func (c *godogPostgresCluster) provisionRuntimeStore(ctx context.Context) (*store.Store, func(), error) {
	seq := c.dbSequence.Add(1)
	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano()%1_000_000, seq)
	dbName := "ao_godog_" + suffix
	roleName := "ao_app_" + suffix
	rolePass := "ao_godog_pass_" + suffix

	baseDB, err := sql.Open("pgx", c.baseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("open base postgres: %w", err)
	}
	defer func() { _ = baseDB.Close() }()

	if _, err := baseDB.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE %s", dbName)); err != nil {
		return nil, nil, fmt.Errorf("create scenario database %s: %w", dbName, err)
	}

	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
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
		return nil, nil, fmt.Errorf("parse baseURL: %w", err)
	}
	parsedAdmin.Path = "/" + dbName
	adminURL := parsedAdmin.String()

	// Run all embedded Postgres migrations as admin.
	adminStore, err := store.Open(ctx, store.Config{DatabaseURL: adminURL})
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("run postgres migrations on %s: %w", dbName, err)
	}
	if err := adminStore.Close(); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("close admin store: %w", err)
	}

	adminDB, err := sql.Open("pgx", adminURL)
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("open admin db %s: %w", dbName, err)
	}
	defer func() { _ = adminDB.Close() }()

	// Verify FORCE ROW LEVEL SECURITY is actually enabled on tenant tables.
	if err := verifyForceRLSEnabled(ctx, adminDB); err != nil {
		cleanup()
		return nil, nil, err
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
			return nil, nil, fmt.Errorf("provision runtime role (%s): %w", stmt, err)
		}
	}

	parsedRuntime, err := url.Parse(adminURL)
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("parse adminURL: %w", err)
	}
	parsedRuntime.User = url.UserPassword(roleName, rolePass)
	runtimeURL := parsedRuntime.String()

	st, err := store.Open(ctx, store.Config{DatabaseURL: runtimeURL})
	if err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("open runtime NOBYPASSRLS store: %w", err)
	}
	return st, cleanup, nil
}

func verifyForceRLSEnabled(ctx context.Context, adminDB *sql.DB) error {
	var enforcedCount int
	err := adminDB.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relkind = 'r'
		  AND c.relrowsecurity = true
		  AND c.relforcerowsecurity = true
	`).Scan(&enforcedCount)
	if err != nil {
		return fmt.Errorf("verify FORCE ROW LEVEL SECURITY: %w", err)
	}
	if enforcedCount < 20 {
		return fmt.Errorf("expected >= 20 tables with FORCE ROW LEVEL SECURITY in public schema, got %d", enforcedCount)
	}
	return nil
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
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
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
