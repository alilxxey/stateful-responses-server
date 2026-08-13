// Package testpg is the one place in this tree that opens a real database
// for tests. Every storage and API integration test runs against actual
// Postgres, never a mock: a mock history resolver only ever proves it
// agrees with what a test itself expects, never that it agrees with what a
// real recursive query actually returns, so a suite built on one can stay
// fully green while the two disagree on production data the whole time -
// hundreds of passing tests testify to nothing but the mock's own
// self-consistency. A skip here must show up as a skip in the run's
// output, because a green run that quietly tested nothing is exactly that
// same failure under a different name.
package testpg

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	// database/sql needs a driver registered under the "pgx" name for goose,
	// which drives migrations through database/sql rather than through pgx's
	// own pool interface.
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/migrations"
)

// envDSN names the escape hatch that lets a developer or CI point at a
// database that already exists, instead of paying for a container on every
// run. It is also the name this package tells the reader to set when
// neither a URL nor Docker is available.
const envDSN = "TEST_DATABASE_URL"

// DB is the shared handle every test in the binary reuses.
type DB struct {
	Store *store.Postgres
	Pool  *pgxpool.Pool
	DSN   string
}

var (
	once       sync.Once
	shared     *DB
	skipReason string
	setupErr   error

	// lockToken is a 1-buffered channel used as a mutex: acquiring reads
	// the token, releasing sends it back. It replaces a plain sync.Mutex
	// because Open needs a bounded acquire (see lockAcquireTimeout) and
	// sync.Mutex has no timed Lock. It is held for the duration of one
	// test's body plus its own cleanup, turning that whole span into a
	// single critical section. The table is shared by every caller and
	// Truncate has no per-test scope to filter by - prefix_blobs in
	// particular carries no owner_id column - so without this a test
	// calling t.Parallel would race a sibling's truncate against its own
	// still-in-flight reads.
	lockToken = make(chan struct{}, 1)

	// holderMu guards holder, the *testing.T currently holding lockToken.
	// Open checks it before even attempting to acquire lockToken, so a
	// test that calls Open a second time on itself is caught immediately
	// instead of deadlocking against the lock it already holds.
	holderMu sync.Mutex
	holder   *testing.T
)

func init() {
	lockToken <- struct{}{}
}

// lockAcquireTimeout bounds how long Open waits for lockToken when it is
// held by a different *testing.T - a subtest whose parent already opened
// the harness, or two independent tests racing to open it first. The
// harness's own critical section is one truncate plus a handful of
// single-row queries against a local database, sub-second in practice;
// this leaves well over an order of magnitude of headroom for a genuinely
// slow sibling under load, while still failing in seconds rather than
// stalling the run until go test's own -timeout notices a real deadlock.
// A var, not a const, so a test can shorten it to prove the bound holds
// without waiting out the real value.
var lockAcquireTimeout = 30 * time.Second

// crossProcessLockKey is an arbitrary, fixed Postgres advisory lock key
// every process running this package's tests agrees on. lockToken above
// only ever serialises callers within ONE compiled test binary: `go test
// ./...` runs a separate binary per package, each with its own independent
// copy of that channel, so two packages that both call Open (one storage,
// one API, say) can truncate the shared tables out from under each other's
// still-in-flight test even though neither one individually did anything
// wrong. A session-level advisory lock lives on the server, not in either
// binary's memory, which is what actually delivers the "Open serialises
// its callers" promise this file's own doc comment already makes, once
// there is more than one binary to serialise.
const crossProcessLockKey = 913621175

// acquireCrossProcessLock blocks, bounded by lockAcquireTimeout, until this
// process holds crossProcessLockKey on the server. A sibling package's own
// still-running critical section is the ordinary reason to wait, not a
// bug, so this uses the same bound Open's own in-process acquire already
// applies rather than a second, undocumented one. The connection is taken
// from the pool explicitly, and held for exactly as long as the lock is
// held, because pg_advisory_unlock only releases a lock taken on the same
// backend that took it; routing the unlock through a different pooled
// connection would silently leave the original one locked until it closes.
func acquireCrossProcessLock(t *testing.T) *pgxpool.Conn {
	t.Helper()

	conn, err := shared.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("testpg: acquire a connection for the cross-process lock: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), lockAcquireTimeout)
	defer cancel()
	if _, err := conn.Exec(ctx, "select pg_advisory_lock($1)", crossProcessLockKey); err != nil {
		// The lock request and the timeout firing can race: if
		// pg_advisory_lock actually granted the lock on the server just as
		// ctx's deadline cancelled the query, the driver still reports an
		// error here, but the session now holds the lock. Closing the
		// physical connection first - not merely releasing it back to the
		// pool - is what actually drops a session-level advisory lock;
		// Release still has to run afterward so the pool's own bookkeeping
		// (which checks IsClosed itself) destroys the slot instead of
		// re-pooling a connection this code just closed.
		_ = conn.Conn().Close(context.Background())
		conn.Release()
		t.Fatalf("testpg: acquire cross-process database lock (a sibling package's test binary may still be running): %v", err)
	}
	return conn
}

// releaseCrossProcessLock is acquireCrossProcessLock's own cleanup half:
// unlock, then return the connection that held it to the pool. A failed
// unlock is reported through t.Errorf rather than t.Fatalf, since this
// always runs from a t.Cleanup callback, by which point the test itself
// has already finished and a fatal call here could not stop anything, only
// hide which check actually failed.
func releaseCrossProcessLock(t *testing.T, conn *pgxpool.Conn) {
	t.Helper()
	if _, err := conn.Exec(context.Background(), "select pg_advisory_unlock($1)", crossProcessLockKey); err != nil {
		t.Errorf("testpg: release cross-process database lock: %v", err)
	}
	conn.Release()
}

// Open returns the database handle shared by the whole test binary,
// bootstrapping it on the first call. It truncates every table before this
// test runs and again once it finishes via t.Cleanup, so tests never depend
// on execution order or on what a previous test happened to leave behind.
//
// Resolution order: TEST_DATABASE_URL when set, a testcontainers-managed
// Postgres when Docker is reachable, or a skip naming both escape hatches
// when neither is available. The third case is not a failure: a machine
// with no reachable database and no Docker cannot run this suite, and
// forcing a hard failure there would make an environment fact look like a
// defect in the code. It is also not silently passing: t.Skip leaves an
// unmistakable mark in the test output.
//
// Every table is shared, so Open serialises its callers for the whole of
// their body plus cleanup: a test that calls t.Parallel is safe to write,
// but it will run its critical section alone rather than alongside
// siblings. Calling Open twice from the same test panics immediately
// rather than deadlocking against the lock that test already holds, since
// that is a programming mistake caught the first time the test runs, not
// contention. A nested or cross-test call made while the lock is held by a
// different *testing.T instead fails the test after lockAcquireTimeout,
// rather than hanging until go test's own -timeout does.
func Open(t *testing.T) *DB {
	t.Helper()

	once.Do(func() {
		shared, skipReason, setupErr = bootstrap()
	})

	if skipReason != "" {
		t.Skip(skipReason)
	}
	if setupErr != nil {
		t.Fatalf("testpg: %v", setupErr)
	}

	holderMu.Lock()
	self := holder == t
	holderMu.Unlock()
	if self {
		panic(fmt.Sprintf(
			"testpg: Open called twice by %q; the harness hands out one database lock per test, so call Open once and reuse the returned *DB",
			t.Name(),
		))
	}

	select {
	case <-lockToken:
	case <-time.After(lockAcquireTimeout):
		holderMu.Lock()
		h := holder
		holderMu.Unlock()
		var heldBy string
		if h != nil {
			heldBy = h.Name()
		}
		t.Fatalf(
			"testpg: Open timed out after %s waiting for the database lock held by %q; likely causes are a nested Open call from a subtest, or a helper that opens the harness a second time before the first call's test has finished",
			lockAcquireTimeout, heldBy,
		)
		return nil
	}

	holderMu.Lock()
	holder = t
	holderMu.Unlock()

	// Registered before the cross-process lock is even requested, so a
	// fatal failure acquiring THAT lock still releases lockToken through
	// this already-registered cleanup instead of deadlocking every later
	// test in this same binary.
	t.Cleanup(func() {
		holderMu.Lock()
		holder = nil
		holderMu.Unlock()
		lockToken <- struct{}{}
	})

	conn := acquireCrossProcessLock(t)
	t.Cleanup(func() { releaseCrossProcessLock(t, conn) })

	// Cleanup runs last-added-first, so registering both locks' release
	// before the truncate makes the truncate run first and the releases
	// run after it: the critical section they protect covers the truncate
	// that follows a test's own body, not just the body itself.
	shared.Truncate(t)
	t.Cleanup(func() { shared.Truncate(t) })
	return shared
}

// bootstrap resolves a DSN, applies migrations from the embedded filesystem
// and opens the store the whole binary shares. sync.Once in Open runs this
// at most once per binary, so whatever it decides - a handle, a skip, or an
// error - is final for the run.
//
// A shared TEST_DATABASE_URL is migrated under the same crossProcessLockKey
// Open's own per-test critical section uses: two binaries can both reach
// this function at process startup, before either one's own pool exists to
// take the usual lock through, and goose's own bookkeeping table is not
// safe against two concurrent first-time migrations of the same database.
// A container this binary started itself never reaches the locked branch,
// on purpose - testcontainers hands back a fresh, private database nothing
// else is migrating concurrently, so there is nothing to serialise against.
func bootstrap() (*DB, string, error) {
	ctx := context.Background()

	dsn := os.Getenv(envDSN)
	sharedDatabase := dsn != ""

	if !sharedDatabase {
		if !dockerAvailable(ctx) {
			return nil, fmt.Sprintf(
				"testpg: no database available for this run; set %s=postgres://user:pass@host:port/db?sslmode=disable to point at a running Postgres, or make Docker reachable so testcontainers-go can start one",
				envDSN,
			), nil
		}

		started, err := startContainer(ctx)
		if err != nil {
			return nil, "", fmt.Errorf("testpg: start postgres container: %w", err)
		}
		dsn = started
	}

	if sharedDatabase {
		unlock, err := acquireBootstrapLock(ctx, dsn)
		if err != nil {
			return nil, "", err
		}
		defer unlock()
	}

	if err := migrate(ctx, dsn); err != nil {
		return nil, "", err
	}

	pg, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: dsn})
	if err != nil {
		return nil, "", fmt.Errorf("testpg: open store: %w", err)
	}

	return &DB{Store: pg, Pool: pg.Pool(), DSN: dsn}, "", nil
}

// acquireBootstrapLock takes crossProcessLockKey on a standalone connection
// outside any pool, since bootstrap runs before this binary's own pool
// exists. Bounded by lockAcquireTimeout, the same bound Open's own acquire
// uses, for the same reason: a sibling binary's own migration is the
// ordinary reason to wait here, not a bug.
func acquireBootstrapLock(ctx context.Context, dsn string) (func(), error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("testpg: connect for the bootstrap lock: %w", err)
	}

	lockCtx, cancel := context.WithTimeout(ctx, lockAcquireTimeout)
	defer cancel()
	if _, err := conn.Exec(lockCtx, "select pg_advisory_lock($1)", crossProcessLockKey); err != nil {
		_ = conn.Close(context.Background())
		return nil, fmt.Errorf("testpg: acquire bootstrap lock (a sibling package's migration may still be running): %w", err)
	}

	return func() {
		_, _ = conn.Exec(context.Background(), "select pg_advisory_unlock($1)", crossProcessLockKey)
		_ = conn.Close(context.Background())
	}, nil
}

// dockerAvailable reports whether a container can plausibly be started. It
// mirrors testcontainers.SkipIfProviderIsNotHealthy but is not itself tied
// to a *testing.T, since the caller is a package-level bootstrap shared by
// every test rather than one test function; the recover matches that
// helper's own doc comment, which warns that the provider lookup can panic
// outright when Docker is entirely absent rather than return an error.
func dockerAvailable(ctx context.Context) (available bool) {
	defer func() {
		if recover() != nil {
			available = false
		}
	}()

	provider, err := testcontainers.ProviderDocker.GetProvider()
	if err != nil {
		return false
	}
	return provider.Health(ctx) == nil
}

// startContainer runs a disposable Postgres and returns a DSN for it.
// wait.ForListeningPort is the only readiness check needed here: goose and
// the pool each retry their own first connection, so the container only
// has to prove its port is open before this function hands back a
// connection string.
func startContainer(ctx context.Context) (string, error) {
	ctr, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		testcontainers.WithWaitStrategy(wait.ForListeningPort("5432/tcp")),
	)
	if err != nil {
		return "", err
	}
	return ctr.ConnectionString(ctx, "sslmode=disable")
}

// migrate applies every migration under migrations.FS to dsn using the
// embedded filesystem rather than a path on disk, so this runs the same way
// no matter which package's test invoked it. It is idempotent: goose
// records the applied set inside the target database, so pointing this at
// an already-migrated database - TEST_DATABASE_URL in particular - is a
// no-op rather than an error.
func migrate(ctx context.Context, dsn string) error {
	sqlDB, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("testpg: open migration connection: %w", err)
	}
	defer func() { _ = sqlDB.Close() }()

	goose.SetBaseFS(migrations.FS)
	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("testpg: goose dialect: %w", err)
	}
	if err := goose.UpContext(ctx, sqlDB, migrations.Dir); err != nil {
		return fmt.Errorf("testpg: apply migrations: %w", err)
	}
	return nil
}

// Truncate clears every table the store touches. Truncating a partitioned
// parent cascades to its monthly children, so the current partition list
// never needs to appear here, and CASCADE follows the foreign keys that
// items, prefix_blobs and jobs hold onto responses so a fixed truncation
// order is unnecessary. Open calls this before and after every test.
func (d *DB) Truncate(t *testing.T) {
	t.Helper()

	const stmt = "truncate table items, prefix_blobs, jobs, responses, conversations restart identity cascade"
	if _, err := d.Pool.Exec(context.Background(), stmt); err != nil {
		t.Fatalf("testpg: truncate: %v", err)
	}
}
