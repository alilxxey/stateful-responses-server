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
