//go:build integration

package store

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// sqlStateQueryCanceled is what Postgres reports when statement_timeout
// aborts a running query (57014). It exists only here rather than beside
// postgres.go's own sqlStateUniqueViolation because it is not one observe()
// needs to recognise - a cancelled maintenance statement propagates to the
// caller unchanged, the same as any other error runMaintenanceLocked's fn
// returns.
const sqlStateQueryCanceled = "57014"

// openLockTestPool opens a bare pool straight from TEST_DATABASE_URL rather
// than through testpg.Open: testpg lives in a sibling package that itself
// imports internal/store, so a white-box test inside package store (needed
// here to reach the unexported runMaintenanceLocked) cannot import it without
// creating an import cycle. Nothing in this file touches a table, only the
// server's own advisory-lock manager, so testpg's truncate-around-every-test
// guarantee is not something these tests need.
func openLockTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("openLockTestPool: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("openLockTestPool: ping: %v", err)
	}
	return pool
}

// testLockKey is an advisory lock key reserved for this file alone, distinct
// from every key runMaintenanceLocked's own callers use (lockKeyReaper,
// lockKeyPartitionMaintenance, lockKeyRetention) and from testpg's own
// crossProcessLockKey, so this test can never contend with anything but
// itself.
const testLockKey = 913700099

// TestRunMaintenanceLockedExcludesConcurrentCallers proves the mutual-
// exclusion property runMaintenanceLocked exists to provide, against a real
// database rather than by inspecting the code that calls
// pg_try_advisory_xact_lock: while one caller's transaction holds the lock,
// a second caller racing it for the same key must not run fn at all, and
// once the first caller's transaction ends, the lock is available again with
// no unlock step of its own required.
//
// Ordering is pinned by channels, not by sleeping: the second call only
// happens once the first is provably inside its locked section, so this can
// never pass by accident of scheduling.
func TestRunMaintenanceLockedExcludesConcurrentCallers(t *testing.T) {
	pool := openLockTestPool(t)
	ctx := context.Background()

	holding := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan struct{})

	go func() {
		defer close(firstDone)
		_, err := runMaintenanceLocked(ctx, pool, testLockKey, func(ctx context.Context, tx pgx.Tx) (string, error) {
			close(holding)
			<-release
			return "first", nil
		})
		if err != nil {
			t.Errorf("first runMaintenanceLocked: %v", err)
		}
	}()

	select {
	case <-holding:
	case <-time.After(10 * time.Second):
		t.Fatalf("first caller never reached its locked section")
	}

	var secondRan bool
	second, err := runMaintenanceLocked(ctx, pool, testLockKey, func(ctx context.Context, tx pgx.Tx) (string, error) {
		secondRan = true
		return "second", nil
	})
	if err != nil {
		t.Fatalf("second runMaintenanceLocked (should skip, not error): %v", err)
	}
	if secondRan {
		t.Fatalf("second caller's fn ran while the first still held the lock")
	}
	if second != "" {
		t.Fatalf("second runMaintenanceLocked() = %q, want the zero value for a caller that lost the race", second)
	}

	close(release)
	select {
	case <-firstDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("first caller never finished after being released")
	}

	var thirdRan bool
	third, err := runMaintenanceLocked(ctx, pool, testLockKey, func(ctx context.Context, tx pgx.Tx) (string, error) {
		thirdRan = true
		return "third", nil
	})
	if err != nil {
		t.Fatalf("third runMaintenanceLocked: %v", err)
	}
	if !thirdRan {
		t.Fatalf("third caller's fn did not run after the first caller's transaction ended: the lock looks stuck held")
	}
	if third != "third" {
		t.Fatalf("third runMaintenanceLocked() = %q, want %q", third, "third")
	}
}

// TestRunMaintenanceLockedIndependentKeysDoNotContend proves the other half
// of the design: two different maintenance operations must not block each
// other just because both go through runMaintenanceLocked, only two
// attempts at the SAME operation should.
func TestRunMaintenanceLockedIndependentKeysDoNotContend(t *testing.T) {
	pool := openLockTestPool(t)
	ctx := context.Background()

	holding := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan struct{})

	go func() {
		defer close(firstDone)
		_, err := runMaintenanceLocked(ctx, pool, testLockKey, func(ctx context.Context, tx pgx.Tx) (string, error) {
			close(holding)
			<-release
			return "first", nil
		})
		if err != nil {
			t.Errorf("first runMaintenanceLocked: %v", err)
		}
	}()

	select {
	case <-holding:
	case <-time.After(10 * time.Second):
		t.Fatalf("first caller never reached its locked section")
	}

	var otherRan bool
	otherKeyDone := make(chan struct{})
	go func() {
		defer close(otherKeyDone)
		_, err := runMaintenanceLocked(ctx, pool, testLockKey+1, func(ctx context.Context, tx pgx.Tx) (string, error) {
			otherRan = true
			return "other", nil
		})
		if err != nil {
			t.Errorf("other-key runMaintenanceLocked: %v", err)
		}
	}()

	select {
	case <-otherKeyDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("a call under a different lock key blocked on the first caller's key")
	}
	if !otherRan {
		t.Fatalf("a call under a different lock key was skipped as if it shared the first caller's key")
	}

	close(release)
	<-firstDone
}

// TestRunMaintenanceLockedAppliesMaintenanceTimeoutNotPoolTimeout proves
// FailStaleResponses, EnsurePartitions, DropExpiredPartitions and
// DeleteExpiredConversations all run under the extended maintenance
// statement_timeout rather than the pool-wide, request-sized one: every one
// of them goes through this same helper, so a statement that outlives a
// shrunk maintenanceStatementTimeout must be cancelled by Postgres at
// exactly that bound, not merely "eventually" or by the pool's own default.
func TestRunMaintenanceLockedAppliesMaintenanceTimeoutNotPoolTimeout(t *testing.T) {
	pool := openLockTestPool(t)
	ctx := context.Background()

	original := maintenanceStatementTimeout
	maintenanceStatementTimeout = 200 * time.Millisecond
	t.Cleanup(func() { maintenanceStatementTimeout = original })

	_, err := runMaintenanceLocked(ctx, pool, testLockKey+2, func(ctx context.Context, tx pgx.Tx) (struct{}, error) {
		_, err := tx.Exec(ctx, "select pg_sleep(2)")
		return struct{}{}, err
	})
	if err == nil {
		t.Fatalf("runMaintenanceLocked with a 200ms statement_timeout and a 2s sleep succeeded; the extended timeout is not actually being applied")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != sqlStateQueryCanceled {
		t.Fatalf("runMaintenanceLocked error = %v, want a Postgres query_canceled error from statement_timeout", err)
	}
}

// crossProcessLockKey mirrors internal/store/testpg's own unexported
// constant of the same value: this file cannot import testpg (testpg
// itself imports internal/store, so a white-box test inside package store
// would create a cycle), but a test that touches real conversations/
// responses/items rows outside testpg's own truncate-and-lock discipline
// still needs the same cross-process serialization testpg provides for
// every other integration test in the module, or it can genuinely deadlock
// against an unrelated package's own concurrent test binary mutating the
// same shared tables - reproduced directly under `go test ... -p 4` before
// this lock was added.
const crossProcessLockKey = 913621175

// acquireCrossProcessLock blocks until this test holds crossProcessLockKey
// on the server, on a connection held for the rest of the test via
// t.Cleanup, the same session-scoped shape testpg.Open uses for the same
// reason: pg_advisory_unlock only releases a lock taken on the same
// backend that took it.
func acquireCrossProcessLock(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	conn, err := pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquireCrossProcessLock: acquire connection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, "select pg_advisory_lock($1)", crossProcessLockKey); err != nil {
		conn.Release()
		t.Fatalf("acquireCrossProcessLock: %v", err)
	}
	t.Cleanup(func() {
		if _, err := conn.Exec(context.Background(), "select pg_advisory_unlock($1)", crossProcessLockKey); err != nil {
			t.Errorf("acquireCrossProcessLock: release: %v", err)
		}
		conn.Release()
	})
}

// TestSharedRetentionLockKeyExcludesBothOperations proves DropExpiredPartitions
// and DeleteExpiredConversations actually contend for the same advisory lock
// key, not merely that the source names lockKeyRetention in both places. A
// comment asserting a shared key is not evidence a shared key is really
// used: this holds lockKeyRetention via the same primitive
// TestRunMaintenanceLockedExcludesConcurrentCallers already proves excludes a
// second caller, then calls both real store methods against genuine
// candidate rows/partitions while the lock is held, and again once it is
// released, so "returned nothing because the lock was unavailable" and
// "returned nothing because there was nothing to do" cannot be confused with
// each other for either operation.
func TestSharedRetentionLockKeyExcludesBothOperations(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()

	pg, err := OpenPostgres(ctx, PostgresOptions{DSN: dsn})
	if err != nil {
		t.Fatalf("OpenPostgres: %v", err)
	}
	t.Cleanup(pg.Close)
	acquireCrossProcessLock(t, pg.pool)

	// A genuine drop candidate: a partition for a month over 24h in the
	// past. srs_create_month_partition is called directly (the same
	// function EnsurePartitions itself calls) rather than through
	// EnsurePartitions, which only ever creates partitions at or after the
	// current month.
	const owner = "owner-shared-retention-lock"
	pastMonth := time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)
	var partitionName string
	if err := pg.pool.QueryRow(ctx, "select srs_create_month_partition('responses', $1::date)", pastMonth).Scan(&partitionName); err != nil {
		t.Fatalf("seed old partition: %v", err)
	}
	t.Cleanup(func() {
		if partitionName != "" {
			_, _ = pg.pool.Exec(context.Background(), "drop table if exists "+pgIdent(partitionName))
		}
	})
	if partitionName == "" {
		t.Fatalf("srs_create_month_partition('responses', %s) returned no name; a partition for this month may already exist from a previous run", pastMonth)
	}

	// A genuine delete candidate for DeleteExpiredConversations.
	conv, err := pg.CreateConversation(ctx, NewConversation{
		ID: "conv-shared-retention-lock", OwnerID: owner, CreatedAt: time.Now().Add(-48 * time.Hour),
	})
	if err != nil {
		t.Fatalf("CreateConversation: %v", err)
	}
	t.Cleanup(func() { _ = pg.DeleteConversation(context.Background(), owner, conv.ID) })

	holding := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan struct{})
	go func() {
		defer close(holderDone)
		_, err := runMaintenanceLocked(ctx, pg.pool, lockKeyRetention, func(ctx context.Context, tx pgx.Tx) (struct{}, error) {
			close(holding)
			<-release
			return struct{}{}, nil
		})
		if err != nil {
			t.Errorf("lock-holding runMaintenanceLocked: %v", err)
		}
	}()

	select {
	case <-holding:
	case <-time.After(10 * time.Second):
		t.Fatalf("lock holder never acquired lockKeyRetention")
	}

	dropped, err := pg.DropExpiredPartitions(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("DropExpiredPartitions (lock held): %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("DropExpiredPartitions dropped %v while lockKeyRetention was held by another caller: it is not actually gated by that key", dropped)
	}

	deleted, err := pg.DeleteExpiredConversations(ctx, 24*time.Hour, 10)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations (lock held): %v", err)
	}
	if deleted != 0 {
		t.Fatalf("DeleteExpiredConversations deleted %d row(s) while lockKeyRetention was held by another caller: it is not actually gated by that key", deleted)
	}

	close(release)
	select {
	case <-holderDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("lock holder did not finish after release")
	}

	// Positive control: with the lock free, both operations now find and
	// act on the exact rows/partitions seeded above.
	dropped, err = pg.DropExpiredPartitions(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("DropExpiredPartitions (lock free): %v", err)
	}
	if !containsString(dropped, partitionName) {
		t.Fatalf("DropExpiredPartitions (lock free) = %v, want it to include the seeded partition %q now that the lock is free", dropped, partitionName)
	}
	partitionName = "" // already dropped; cleanup has nothing left to do

	deleted, err = pg.DeleteExpiredConversations(ctx, 24*time.Hour, 10)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations (lock free): %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteExpiredConversations (lock free) deleted %d, want 1 (the seeded conversation) now that the lock is free", deleted)
	}
}

// pgIdent quotes an identifier for interpolation into DDL. Only ever used in
// this file's own cleanup against a name this same file just generated via
// srs_create_month_partition, never against anything client-supplied.
func pgIdent(name string) string { return `"` + name + `"` }

func containsString(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}
