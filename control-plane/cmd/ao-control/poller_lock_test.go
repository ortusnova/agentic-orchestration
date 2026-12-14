package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestCIRehearsalPollLockKeyDeterministicAndScoped(t *testing.T) {
	kProd := ciRehearsalPollLockKey("prod")
	kProd2 := ciRehearsalPollLockKey(" prod ")
	kVM := ciRehearsalPollLockKey("vm")
	if kProd <= 0 || kVM <= 0 {
		t.Fatalf("expected positive advisory lock keys, got prod=%d vm=%d", kProd, kVM)
	}
	if kProd != kProd2 {
		t.Fatalf("expected trimmed deploy_env to produce identical key: %d != %d", kProd, kProd2)
	}
	if kProd == kVM {
		t.Fatalf("expected distinct deploy_env values to produce distinct lock keys: %d == %d", kProd, kVM)
	}
}

func TestLocalPollLockerMutualExclusion(t *testing.T) {
	st, err := store.Open(t.Context(), store.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	defer func() { _ = st.Close() }()

	locker := newCIRehearsalPollLocker(st, "vm")
	release, ok, err := locker.TryLock(t.Context())
	if err != nil || !ok || release == nil {
		t.Fatalf("first TryLock = (ok=%v, err=%v), want true/nil", ok, err)
	}

	release2, ok2, err2 := locker.TryLock(t.Context())
	if err2 != nil || ok2 || release2 != nil {
		t.Fatalf("contended TryLock = (ok=%v, err=%v), want false/nil", ok2, err2)
	}

	// Idempotent release allows subsequent acquisition.
	release()
	release()

	release3, ok3, err3 := locker.TryLock(t.Context())
	if err3 != nil || !ok3 || release3 == nil {
		t.Fatalf("post-release TryLock = (ok=%v, err=%v), want true/nil", ok3, err3)
	}
	release3()
}

type fakePGAdvisoryState struct {
	mu          sync.Mutex
	lockedKeys  map[int64]*fakePGConn
	unlockErr   error
	closedConns int
}

type fakePGDriver struct {
	state *fakePGAdvisoryState
}

func (d *fakePGDriver) Open(_ string) (driver.Conn, error) {
	return &fakePGConn{state: d.state}, nil
}

type fakePGConn struct {
	state *fakePGAdvisoryState
}

func (c *fakePGConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *fakePGConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }
func (c *fakePGConn) Close() error {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.closedConns++
	for k, owner := range c.state.lockedKeys {
		if owner == c {
			delete(c.state.lockedKeys, k)
		}
	}
	return nil
}

func (c *fakePGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) != 1 {
		return nil, errors.New("expected 1 arg")
	}
	key, ok := args[0].Value.(int64)
	if !ok {
		return nil, errors.New("expected int64 lock key")
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	switch {
	case strings.Contains(query, "pg_try_advisory_lock"):
		if owner, held := c.state.lockedKeys[key]; held && owner != c {
			return &singleBoolRows{val: false}, nil
		}
		c.state.lockedKeys[key] = c
		return &singleBoolRows{val: true}, nil
	case strings.Contains(query, "pg_advisory_unlock"):
		if c.state.unlockErr != nil {
			return nil, c.state.unlockErr
		}
		if owner, held := c.state.lockedKeys[key]; held && owner == c {
			delete(c.state.lockedKeys, key)
			return &singleBoolRows{val: true}, nil
		}
		return &singleBoolRows{val: false}, nil
	default:
		return nil, errors.New("unexpected query: " + query)
	}
}

type singleBoolRows struct {
	val  bool
	done bool
}

func (r *singleBoolRows) Columns() []string { return []string{"ok"} }
func (r *singleBoolRows) Close() error      { return nil }
func (r *singleBoolRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

var (
	fakePGDriverOnce  sync.Once
	fakePGDriverState = &fakePGAdvisoryState{lockedKeys: map[int64]*fakePGConn{}}
)

func openFakePGDB(t *testing.T) (*sql.DB, *fakePGAdvisoryState) {
	t.Helper()
	fakePGDriverOnce.Do(func() {
		sql.Register("fake_pg_advisory_lock", &fakePGDriver{state: fakePGDriverState})
	})
	fakePGDriverState.mu.Lock()
	fakePGDriverState.lockedKeys = map[int64]*fakePGConn{}
	fakePGDriverState.unlockErr = nil
	fakePGDriverState.closedConns = 0
	fakePGDriverState.mu.Unlock()

	db, err := sql.Open("fake_pg_advisory_lock", "")
	if err != nil {
		t.Fatalf("open fake pg db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, fakePGDriverState
}

func TestPGAdvisoryPollLockerSerializesAndDropsBadConnOnUnlockError(t *testing.T) {
	db, state := openFakePGDB(t)
	locker := &pgAdvisoryPollLocker{
		db:      db,
		lockKey: ciRehearsalPollLockKey("prod"),
	}

	release1, ok1, err := locker.TryLock(t.Context())
	if err != nil || !ok1 || release1 == nil {
		t.Fatalf("first TryLock = (ok=%v, err=%v), want true/nil", ok1, err)
	}

	// Second concurrent replica attempting the same advisory lock must get acquired=false.
	release2, ok2, err := locker.TryLock(t.Context())
	if err != nil || ok2 || release2 != nil {
		t.Fatalf("contended TryLock = (ok=%v, err=%v), want false/nil", ok2, err)
	}

	// Normal release unlocks on the same session and allows re-acquisition.
	release1()

	release3, ok3, err := locker.TryLock(t.Context())
	if err != nil || !ok3 || release3 == nil {
		t.Fatalf("post-unlock TryLock = (ok=%v, err=%v), want true/nil", ok3, err)
	}

	// If pg_advisory_unlock fails, release must discard the underlying connection
	// via driver.ErrBadConn so PostgreSQL releases the session lock on TCP close.
	state.mu.Lock()
	state.unlockErr = errors.New("transient unlock error")
	closedBefore := state.closedConns
	state.mu.Unlock()

	release3()

	state.mu.Lock()
	closedAfter := state.closedConns
	held := len(state.lockedKeys)
	state.unlockErr = nil
	state.mu.Unlock()
	if closedAfter <= closedBefore {
		t.Fatalf("expected failed unlock to close underlying connection (before=%d, after=%d)", closedBefore, closedAfter)
	}
	if held != 0 {
		t.Fatalf("expected session lock to be cleared after discarding bad conn, got %d held", held)
	}
}
