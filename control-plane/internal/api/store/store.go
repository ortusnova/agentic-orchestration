// Package store implements the dual-dialect CNPG PostgreSQL (pgx/v5) and pure-Go
// SQLite (modernc.org/sqlite) Unit-of-Work persistence coordinator and embedded
// versioned SQL migrations for ao-control.
//
// Callers never access *sql.DB directly. Global system tables (tenants,
// tenant_memberships, control_tokens) enter through Store.System, and all
// tenant-scoped reads and atomic multi-repository writes enter through
// Store.Read or Store.WithTx with a verified non-empty domain.TenantID.
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/tenant"
)

//go:embed migrations/postgres/*.sql migrations/sqlite/*.sql
var migrationsFS embed.FS

// Compile-time check that *Store satisfies tenant.TenantTxRunner.
var _ tenant.TenantTxRunner = (*Store)(nil)

// Dialect identifies the active SQL backend.
type Dialect string

const (
	DialectPostgres Dialect = "postgres"
	DialectSQLite   Dialect = "sqlite"

	defaultPostgresMaxOpenConns    = 25
	defaultPostgresMaxIdleConns    = 10
	defaultPostgresConnMaxLifetime = 30 * time.Minute
	defaultPostgresConnMaxIdleTime = 5 * time.Minute

	// postgresMigrationLockKey is a stable session-scoped PostgreSQL advisory
	// lock key ("ao_migr1") serializing Store.Migrate across HA replicas.
	postgresMigrationLockKey int64 = 0x616f5f6d69677231
)

// Re-exported type aliases for convenience across callers of Store.System /
// Store.Read / Store.WithTx.
type (
	SystemRepos              = system.Repos
	ControlTokenRecord       = system.ControlTokenRecord
	Repos                    = tenant.Repos
	TenantTxRunner           = tenant.TenantTxRunner
	PlanSyncConfig           = tenant.PlanSyncConfig
	PlanSyncSummary          = tenant.PlanSyncSummary
	PlanSyncer               = tenant.PlanSyncer
	EpicFilter               = tenant.EpicFilter
	StoryFilter              = tenant.StoryFilter
	ApprovalAuditFilter      = tenant.ApprovalAuditFilter
	ApprovalPolicy           = tenant.ApprovalPolicy
	HITLApprovalFilter       = tenant.HITLApprovalFilter
	GateResolution           = tenant.GateResolution
	DeliveryFilter           = tenant.DeliveryFilter
	WorkstreamFilter         = tenant.WorkstreamFilter
	AttentionFilter          = tenant.AttentionFilter
	ReconcileResult          = tenant.ReconcileResult
	GoalFilter               = tenant.GoalFilter
	ForgeSyncUpdate          = tenant.ForgeSyncUpdate
	InteractiveSessionFilter = tenant.InteractiveSessionFilter
	InteractiveSessionUpdate = tenant.InteractiveSessionUpdate
	WorkstreamFlowFilter     = tenant.WorkstreamFlowFilter
	ProjectFilter            = tenant.ProjectFilter
	RepositoryFilter         = tenant.RepositoryFilter
	WorkClassFilter          = tenant.WorkClassFilter
	UsageFilter              = tenant.UsageFilter
	UsageAggregate           = tenant.UsageAggregate
	QuotaWindowFilter        = tenant.QuotaWindowFilter
	ExecutionAttemptFilter   = tenant.ExecutionAttemptFilter
	ProviderRouteFilter      = tenant.ProviderRouteFilter
)

// NewPlanSyncer constructs a tenant-scoped OpenSpec PlanSyncer backed by runner.
func NewPlanSyncer(runner TenantTxRunner, cfg PlanSyncConfig) (*PlanSyncer, error) {
	return tenant.NewPlanSyncer(runner, cfg)
}

// Config configures Store initialization.
type Config struct {
	// DatabaseURL selects the backend:
	// - postgres://... or postgresql://... -> CNPG PostgreSQL (pgx/v5)
	// - sqlite:///... or sqlite://:memory: -> pure-Go SQLite
	// - empty -> SQLite using SQLitePath (or ":memory:" if SQLitePath is empty)
	DatabaseURL string
	// SQLitePath is the fallback SQLite file path when DatabaseURL is empty.
	SQLitePath string
	// Now overrides the clock for deterministic tests; defaults to time.Now.
	Now func() time.Time
	// ConnectRetryTimeout bounds how long Postgres startup waits for CNPG
	// database/role provisioning before failing (0 disables retries).
	ConnectRetryTimeout time.Duration
	// ConnectRetryInterval sets the initial retry delay (defaults to 1s,
	// capped at 3s).
	ConnectRetryInterval time.Duration
	// MaxOpenConns sets the maximum number of open PostgreSQL connections
	// (defaults to 25 when <= 0).
	MaxOpenConns int
	// MaxIdleConns sets the maximum number of idle PostgreSQL connections
	// (defaults to 10 when <= 0, clamped to MaxOpenConns).
	MaxIdleConns int
	// ConnMaxLifetime bounds how long a PostgreSQL connection may be reused
	// (defaults to 30m when <= 0).
	ConnMaxLifetime time.Duration
	// ConnMaxIdleTime bounds how long an idle PostgreSQL connection remains
	// open (defaults to 5m when <= 0).
	ConnMaxIdleTime time.Duration
}

// Migration represents one embedded versioned SQL migration file.
type Migration struct {
	Version int
	Name    string
	Dialect Dialect
	SQL     string
}

// MigrationRecord is one applied migration row stored in schema_migrations.
type MigrationRecord struct {
	Version   int
	Name      string
	AppliedAt time.Time
}

// Store is the thread-safe CNPG PostgreSQL / SQLite Unit-of-Work root store.
type Store struct {
	dialect Dialect
	target  string
	db      *sql.DB
	nowFn   func() time.Time

	mu     sync.RWMutex
	closed bool

	localLocksMu sync.Mutex
	localLocks   map[int64]struct{}

	// Re-entrancy guard preventing nested Store.WithTx/Read/System calls on the
	// same goroutine for SQLite (which runs with MaxOpenConns(1) and would
	// otherwise deadlock). Scoped strictly to DialectSQLite so PostgreSQL
	// transactions incur zero runtime.Stack() overhead. activeTxCount gates the
	// SQLite fast path when no transactions are active.
	activeTxCount      atomic.Int64
	activeTxGoroutines sync.Map
}

var reMigrationFile = regexp.MustCompile(`^(\d+)_(.+)\.sql$`)

// ParseDatabaseURL resolves a database URL and optional fallback SQLite path
// into a (Dialect, target) pair.
func ParseDatabaseURL(databaseURL, fallbackPath string) (Dialect, string, error) {
	raw := strings.TrimSpace(databaseURL)
	if raw == "" {
		fb := strings.TrimSpace(fallbackPath)
		if fb == "" {
			return DialectSQLite, ":memory:", nil
		}
		return DialectSQLite, fb, nil
	}
	if strings.HasPrefix(raw, "postgresql://") || strings.HasPrefix(raw, "postgres://") {
		return DialectPostgres, raw, nil
	}
	if after, ok := strings.CutPrefix(raw, "sqlite:///"); ok {
		decoded, err := url.PathUnescape(after)
		if err != nil {
			return "", "", domain.WrapError(domain.ErrCodeValidation, "invalid sqlite URL", err)
		}
		if decoded == "" || decoded == ":memory:" {
			return DialectSQLite, ":memory:", nil
		}
		return DialectSQLite, decoded, nil
	}
	if strings.HasPrefix(raw, "sqlite://") {
		parsed, err := url.Parse(raw)
		if err != nil {
			return "", "", domain.WrapError(domain.ErrCodeValidation, "invalid sqlite URL", err)
		}
		p := strings.TrimSpace(parsed.Path)
		if p == "" {
			p = ":memory:"
		}
		return DialectSQLite, p, nil
	}
	return "", "", domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("unsupported database URL scheme: %q", raw))
}

// LoadMigrations returns all embedded SQL migrations for dialect ordered by version.
func LoadMigrations(dialect Dialect) ([]Migration, error) {
	if dialect != DialectPostgres && dialect != DialectSQLite {
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("unsupported SQL dialect: %q", dialect))
	}
	dir := filepath.ToSlash(filepath.Join("migrations", string(dialect)))
	entries, err := fs.ReadDir(migrationsFS, dir)
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations %s: %w", dir, err)
	}
	out := make([]Migration, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		m := reMigrationFile.FindStringSubmatch(entry.Name())
		if m == nil {
			continue
		}
		ver, err := strconv.Atoi(m[1])
		if err != nil {
			return nil, fmt.Errorf("parse migration version %s: %w", entry.Name(), err)
		}
		raw, err := fs.ReadFile(migrationsFS, dir+"/"+entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		out = append(out, Migration{
			Version: ver,
			Name:    entry.Name(),
			Dialect: dialect,
			SQL:     string(raw),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// Open connects to the configured PostgreSQL or SQLite database, applies
// embedded versioned migrations idempotently, and returns the ready Store.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	dialect, target, err := ParseDatabaseURL(cfg.DatabaseURL, cfg.SQLitePath)
	if err != nil {
		return nil, err
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	var db *sql.DB
	switch dialect {
	case DialectPostgres:
		db, err = sql.Open("pgx", target)
		if err != nil {
			return nil, fmt.Errorf("open postgres store: %w", err)
		}
		maxOpen := cfg.MaxOpenConns
		if maxOpen <= 0 {
			maxOpen = defaultPostgresMaxOpenConns
		}
		maxIdle := cfg.MaxIdleConns
		if maxIdle <= 0 {
			maxIdle = defaultPostgresMaxIdleConns
		}
		if maxIdle > maxOpen {
			maxIdle = maxOpen
		}
		connMaxLife := cfg.ConnMaxLifetime
		if connMaxLife <= 0 {
			connMaxLife = defaultPostgresConnMaxLifetime
		}
		connMaxIdle := cfg.ConnMaxIdleTime
		if connMaxIdle <= 0 {
			connMaxIdle = defaultPostgresConnMaxIdleTime
		}
		db.SetMaxOpenConns(maxOpen)
		db.SetMaxIdleConns(maxIdle)
		db.SetConnMaxLifetime(connMaxLife)
		db.SetConnMaxIdleTime(connMaxIdle)
	case DialectSQLite:
		dsn := target
		if target != ":memory:" {
			if mkErr := os.MkdirAll(filepath.Dir(target), 0o750); mkErr != nil {
				return nil, fmt.Errorf("create sqlite parent dir: %w", mkErr)
			}
			// Configure per-connection PRAGMAs and BEGIN IMMEDIATE for write
			// transactions on file-backed SQLite so multi-handle tests and
			// concurrent writers wait cleanly via busy_timeout instead of
			// hitting immediate SQLITE_BUSY read->write upgrade deadlocks.
			q := url.Values{}
			q.Add("_pragma", "foreign_keys(1)")
			q.Add("_pragma", "busy_timeout(15000)")
			q.Add("_pragma", "journal_mode(WAL)")
			q.Set("_txlock", "immediate")
			dsn = (&url.URL{Scheme: "file", Path: target, RawQuery: q.Encode()}).String()
		}
		db, err = sql.Open("sqlite", dsn)
		if err != nil {
			return nil, fmt.Errorf("open sqlite store: %w", err)
		}
		// Keep a single connection for SQLite so :memory: shares one database
		// and file-backed SQLite avoids SQLITE_BUSY writer contention.
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("enable sqlite foreign_keys: %w", err)
		}
		if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 15000"); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("set sqlite busy_timeout: %w", err)
		}
		if target != ":memory:" {
			if _, err := db.ExecContext(ctx, "PRAGMA journal_mode = WAL"); err != nil {
				_ = db.Close()
				return nil, fmt.Errorf("enable sqlite WAL: %w", err)
			}
		}
	default:
		return nil, domain.NewError(domain.ErrCodeValidation, fmt.Sprintf("unsupported dialect %q", dialect))
	}

	var pingErr error
	if dialect == DialectPostgres && cfg.ConnectRetryTimeout > 0 {
		pingErr = retryPostgresStartup(ctx, cfg.ConnectRetryTimeout, cfg.ConnectRetryInterval, db.PingContext)
	} else {
		pingErr = db.PingContext(ctx)
	}
	if pingErr != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping %s store: %w", dialect, pingErr)
	}

	s := &Store{
		dialect:    dialect,
		target:     target,
		db:         db,
		nowFn:      nowFn,
		localLocks: make(map[int64]struct{}),
	}
	if err := s.Migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func isRetryableStartupDBError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"connection refused",
		"connection reset",
		"unexpected eof",
		"eof",
		"no such host",
		"i/o timeout",
		"dial tcp",
		"starting up",
		"in recovery",
		"cannot connect now",
		"not yet accepting connections",
		"sqlstate 57p03",
		"sqlstate 08006",
		"sqlstate 08001",
	} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

func retryPostgresStartup(
	ctx context.Context,
	timeout, interval time.Duration,
	attempt func(context.Context) error,
) error {
	err := attempt(ctx)
	if err == nil || timeout <= 0 || !isRetryableStartupDBError(err) {
		return err
	}
	if interval <= 0 {
		interval = time.Second
	}
	maxDelay := min(max(interval*3, 3*time.Second), timeout)
	deadline := time.Now().Add(timeout)
	delay := interval
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		sleepFor := min(delay, remaining)
		timer := time.NewTimer(sleepFor)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		err = attempt(ctx)
		if err == nil || !isRetryableStartupDBError(err) {
			return err
		}
		delay = min(delay*2, maxDelay)
	}
}

// Dialect returns the active SQL dialect (postgres or sqlite).
func (s *Store) Dialect() Dialect {
	return s.dialect
}

// Ping verifies database connectivity for health probes without exposing *sql.DB.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	return s.db.PingContext(ctx)
}

// TryAdvisoryLock attempts to acquire a non-blocking session-scoped advisory
// lock keyed by key. On PostgreSQL this holds a dedicated connection with
// pg_try_advisory_lock (discarding the connection via driver.ErrBadConn if
// unlock fails so PostgreSQL releases the lock on close). On SQLite this uses
// an in-process mutex map.
func (s *Store) TryAdvisoryLock(ctx context.Context, key int64) (release func(), acquired bool, err error) {
	if err := s.checkOpen(); err != nil {
		return nil, false, err
	}
	if s.dialect != DialectPostgres {
		s.localLocksMu.Lock()
		if _, held := s.localLocks[key]; held {
			s.localLocksMu.Unlock()
			return nil, false, nil
		}
		s.localLocks[key] = struct{}{}
		s.localLocksMu.Unlock()
		var once sync.Once
		return func() {
			once.Do(func() {
				s.localLocksMu.Lock()
				delete(s.localLocks, key)
				s.localLocksMu.Unlock()
			})
		}, true, nil
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquire advisory lock conn: %w", err)
	}
	var ok bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&ok); err != nil {
		_ = conn.Close()
		return nil, false, fmt.Errorf("pg_try_advisory_lock(%d): %w", key, err)
	}
	if !ok {
		_ = conn.Close()
		return nil, false, nil
	}

	var once sync.Once
	release = func() {
		once.Do(func() {
			unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			var unlocked bool
			if uErr := conn.QueryRowContext(unlockCtx, "SELECT pg_advisory_unlock($1)", key).Scan(&unlocked); uErr != nil || !unlocked {
				_ = conn.Raw(func(_ any) error { return driver.ErrBadConn })
			}
			_ = conn.Close()
		})
	}
	return release, true, nil
}

// System executes fn inside a transaction against global system registry tables
// (`tenants`, `tenant_memberships`, `control_tokens`). Fails fast on nested/
// re-entrant calls to prevent SQLite single-connection deadlocks and rolls back
// (re-panicking on panic) on any failure.
func (s *Store) System(ctx context.Context, fn func(system.Repos) error) (retErr error) {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return domain.NewError(domain.ErrCodeValidation, "store system callback is nil")
	}
	if s.isSameGoroutineActiveTx() {
		return domain.NewError(domain.ErrCodeValidation, "nested store transaction is not permitted")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin system tx: %w", err)
	}
	releaseOwner := s.acquireActiveTxOwner()
	committed := false
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback()
			releaseOwner()
			panic(r)
		}
		if !committed {
			_ = tx.Rollback()
		}
		releaseOwner()
	}()

	repos := system.NewRepos(tx, system.Dialect(s.dialect), s.nowFn)
	if err := fn(repos); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit system tx: %w", err)
	}
	committed = true
	return nil
}

// Read executes fn inside a tenant-scoped read transaction. On PostgreSQL this
// always opens a read-only transaction and sets transaction-local `app.tenant_id`
// via `set_config('app.tenant_id', $1, true)` so FORCE ROW LEVEL SECURITY is
// pool-safe and cannot leak across connections. Empty/invalid tenantID fails
// closed without opening a database transaction.
func (s *Store) Read(ctx context.Context, tenantID domain.TenantID, fn func(tenant.Repos) error) error {
	return s.runTenantTx(ctx, tenantID, true, fn)
}

// WithTx executes fn inside a tenant-scoped read-write Unit-of-Work transaction.
// All repositories on tenant.Repos share the same *sql.Tx and commit atomically
// on nil return, or roll back completely on error or panic (re-panicking).
// Empty/invalid tenantID fails closed without opening a database transaction.
func (s *Store) WithTx(ctx context.Context, tenantID domain.TenantID, fn func(tenant.Repos) error) error {
	return s.runTenantTx(ctx, tenantID, false, fn)
}

func (s *Store) runTenantTx(ctx context.Context, tenantID domain.TenantID, readOnly bool, fn func(tenant.Repos) error) (retErr error) {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return domain.NewError(domain.ErrCodeValidation, "store transaction callback is nil")
	}
	cleanTenant := tenantID.Normalized()
	if err := cleanTenant.Validate(); err != nil {
		return err
	}
	if s.isSameGoroutineActiveTx() {
		return domain.NewError(domain.ErrCodeValidation, "nested store transaction is not permitted")
	}

	var opts *sql.TxOptions
	if readOnly {
		opts = &sql.TxOptions{ReadOnly: true}
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("begin tenant tx: %w", err)
	}
	releaseOwner := s.acquireActiveTxOwner()
	committed := false
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback()
			releaseOwner()
			panic(r)
		}
		if !committed {
			_ = tx.Rollback()
		}
		releaseOwner()
	}()

	if s.dialect == DialectPostgres {
		if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(cleanTenant)); err != nil {
			return fmt.Errorf("bind postgres app.tenant_id: %w", err)
		}
	}

	repos := tenant.NewRepos(tx, cleanTenant, tenant.Dialect(s.dialect), s.nowFn)
	if err := fn(repos); err != nil {
		return err
	}
	if readOnly {
		// Read transactions always roll back cleanly on exit so no writes persist.
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tenant tx: %w", err)
	}
	committed = true
	return nil
}

func (s *Store) isSameGoroutineActiveTx() bool {
	if s.dialect != DialectSQLite || s.activeTxCount.Load() == 0 {
		return false
	}
	gid := currentGoroutineID()
	if gid == 0 {
		return false
	}
	_, active := s.activeTxGoroutines.Load(gid)
	return active
}

func (s *Store) acquireActiveTxOwner() func() {
	if s.dialect != DialectSQLite {
		return func() {}
	}
	gid := currentGoroutineID()
	if gid == 0 {
		return func() {}
	}
	s.activeTxGoroutines.Store(gid, struct{}{})
	s.activeTxCount.Add(1)
	return func() {
		s.activeTxGoroutines.Delete(gid)
		s.activeTxCount.Add(-1)
	}
}

func currentGoroutineID() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// Header format: "goroutine <id> [...]"
	line := string(buf[:n])
	rest, ok := strings.CutPrefix(line, "goroutine ")
	if !ok {
		return 0
	}
	idStr, _, _ := strings.Cut(rest, " ")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		return 0
	}
	return id
}

// Close closes the underlying database connection pool.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Store) checkOpen() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.db == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "store is closed")
	}
	return nil
}

func (s *Store) now() time.Time {
	return s.nowFn().UTC()
}

// Migrate idempotently applies any pending embedded SQL migrations for the
// active dialect. Compatible with existing CNPG schema_migrations tables and
// least-privilege NOBYPASSRLS runtime roles (when migrations are already
// applied by an admin/migration role, Migrate succeeds without requiring DDL
// CREATE privileges on the schema).
func (s *Store) Migrate(ctx context.Context) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	migs, err := LoadMigrations(s.dialect)
	if err != nil {
		return err
	}

	type migExecutor interface {
		QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
		ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
		BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
	}
	var runner migExecutor = s.db

	// Serialize DDL migrations across HA replicas using a session-scoped
	// PostgreSQL advisory lock on a dedicated connection, and execute all
	// migration queries/transactions on that same connection so MaxOpenConns=1
	// cannot deadlock.
	if s.dialect == DialectPostgres {
		lockConn, lockErr := s.db.Conn(ctx)
		if lockErr != nil {
			return fmt.Errorf("acquire migration advisory lock conn: %w", lockErr)
		}
		if _, lockErr = lockConn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", postgresMigrationLockKey); lockErr != nil {
			_ = lockConn.Close()
			return fmt.Errorf("acquire migration advisory lock: %w", lockErr)
		}
		runner = lockConn
		defer func(parentCtx context.Context) {
			unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), 5*time.Second)
			defer cancel()
			var unlocked bool
			if uErr := lockConn.QueryRowContext(unlockCtx, "SELECT pg_advisory_unlock($1)", postgresMigrationLockKey).Scan(&unlocked); uErr != nil || !unlocked {
				_ = lockConn.Raw(func(_ any) error { return driver.ErrBadConn })
			}
			_ = lockConn.Close()
		}(ctx)
	}

	applied := make(map[int]struct{})
	rows, qErr := runner.QueryContext(ctx, "SELECT version FROM schema_migrations")
	if qErr != nil {
		tsType := "REAL"
		if s.dialect == DialectPostgres {
			tsType = "DOUBLE PRECISION"
		}
		createTableSQL := fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS schema_migrations (
				version    INTEGER PRIMARY KEY,
				name       TEXT NOT NULL,
				applied_at %s NOT NULL
			)
		`, tsType)
		if _, err := runner.ExecContext(ctx, createTableSQL); err != nil {
			return fmt.Errorf("ensure schema_migrations: %w", err)
		}
		rows, err = runner.QueryContext(ctx, "SELECT version FROM schema_migrations")
		if err != nil {
			return fmt.Errorf("query schema_migrations: %w", err)
		}
	}
	for rows.Next() {
		var ver int
		if scanErr := rows.Scan(&ver); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan schema_migrations: %w", scanErr)
		}
		applied[ver] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate schema_migrations: %w", err)
	}
	_ = rows.Close()

	for _, mig := range migs {
		if _, done := applied[mig.Version]; done {
			continue
		}
		stmts, err := SplitSQLStatements(mig.SQL)
		if err != nil {
			return fmt.Errorf("split migration %s: %w", mig.Name, err)
		}
		tx, err := runner.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", mig.Name, err)
		}
		for idx, stmt := range stmts {
			if _, execErr := tx.ExecContext(ctx, stmt); execErr != nil {
				_ = tx.Rollback()
				return fmt.Errorf("execute migration %s statement %d: %w", mig.Name, idx+1, execErr)
			}
		}
		insertQuery := s.rebind("INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?) ON CONFLICT (version) DO NOTHING")
		if _, execErr := tx.ExecContext(ctx, insertQuery, mig.Version, mig.Name, timeToEpoch(s.now())); execErr != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", mig.Name, execErr)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", mig.Name, err)
		}
	}
	return nil
}

// AppliedMigrations returns all applied migrations ordered by version ascending.
func (s *Store) AppliedMigrations(ctx context.Context) ([]MigrationRecord, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT version, name, applied_at FROM schema_migrations ORDER BY version ASC")
	if err != nil {
		return nil, fmt.Errorf("query applied migrations: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []MigrationRecord
	for rows.Next() {
		var rec MigrationRecord
		var appliedEpoch float64
		if err := rows.Scan(&rec.Version, &rec.Name, &appliedEpoch); err != nil {
			return nil, fmt.Errorf("scan applied migration: %w", err)
		}
		rec.AppliedAt = epochToTime(appliedEpoch)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate applied migrations: %w", err)
	}
	return out, nil
}

// SplitSQLStatements splits a PostgreSQL or SQLite migration script into
// top-level executable statements while preserving single-quoted strings,
// PostgreSQL dollar-quoted ($$...$$) blocks, and SQLite CREATE TRIGGER ... BEGIN ... END; blocks.
func SplitSQLStatements(script string) ([]string, error) {
	var stmts []string
	var buf strings.Builder

	inSingle := false
	inLineComment := false
	inDollarTag := ""
	triggerBeginDepth := 0

	n := len(script)
	for i := 0; i < n; {
		ch := script[i]

		if inLineComment {
			if ch == '\n' {
				inLineComment = false
				buf.WriteByte(ch)
			}
			i++
			continue
		}

		if inDollarTag != "" {
			if strings.HasPrefix(script[i:], inDollarTag) {
				buf.WriteString(inDollarTag)
				i += len(inDollarTag)
				inDollarTag = ""
				continue
			}
			buf.WriteByte(ch)
			i++
			continue
		}

		if inSingle {
			buf.WriteByte(ch)
			if ch == '\'' {
				if i+1 < n && script[i+1] == '\'' {
					buf.WriteByte('\'')
					i += 2
					continue
				}
				inSingle = false
			}
			i++
			continue
		}

		if ch == '-' && i+1 < n && script[i+1] == '-' {
			inLineComment = true
			i += 2
			continue
		}

		if ch == '\'' {
			inSingle = true
			buf.WriteByte(ch)
			i++
			continue
		}

		if ch == '$' {
			if tag, ok := matchDollarTag(script[i:]); ok {
				inDollarTag = tag
				buf.WriteString(tag)
				i += len(tag)
				continue
			}
		}

		if isWordBoundary(script, i, "BEGIN") && triggerStatementPrefix(buf.String()) {
			triggerBeginDepth++
			buf.WriteString(script[i : i+5])
			i += 5
			continue
		}
		if triggerBeginDepth > 0 && isWordBoundary(script, i, "END") {
			triggerBeginDepth--
			buf.WriteString(script[i : i+3])
			i += 3
			continue
		}

		if ch == ';' && triggerBeginDepth == 0 {
			stmt := strings.TrimSpace(buf.String())
			if stmt != "" {
				stmts = append(stmts, stmt)
			}
			buf.Reset()
			i++
			continue
		}

		buf.WriteByte(ch)
		i++
	}

	if inSingle {
		return nil, errors.New("unterminated single-quoted SQL string")
	}
	if inDollarTag != "" {
		return nil, fmt.Errorf("unterminated dollar-quoted SQL block %s", inDollarTag)
	}
	if tail := strings.TrimSpace(buf.String()); tail != "" {
		stmts = append(stmts, tail)
	}
	return stmts, nil
}

func matchDollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	if s[1] == '$' {
		return "$$", true
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return s[:i+1], true
		}
		if !isIdentChar(c) {
			return "", false
		}
	}
	return "", false
}

func isWordBoundary(s string, idx int, kw string) bool {
	if idx+len(kw) > len(s) {
		return false
	}
	if !strings.EqualFold(s[idx:idx+len(kw)], kw) {
		return false
	}
	if idx > 0 && isIdentChar(s[idx-1]) {
		return false
	}
	if idx+len(kw) < len(s) && isIdentChar(s[idx+len(kw)]) {
		return false
	}
	return true
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func triggerStatementPrefix(prefix string) bool {
	upper := strings.ToUpper(prefix)
	return strings.Contains(upper, "CREATE TRIGGER")
}

func (s *Store) rebind(query string) string {
	return tenant.Rebind(tenant.Dialect(s.dialect), query)
}

func timeToEpoch(t time.Time) float64 {
	return tenant.TimeToEpoch(t)
}

func epochToTime(epoch float64) time.Time {
	return tenant.EpochToTime(epoch)
}
