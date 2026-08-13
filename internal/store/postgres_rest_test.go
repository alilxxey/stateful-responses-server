package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// --- retention window pass-through ---

// A truncate-to-days conversion of the retention Duration would turn any of
// these into 0 (or, for 36h, into 24h), which is exactly the "deletes rows
// younger than the requested window" bug the live database reproduced. The
// query carries the window as seconds all the way through, so the exact
// duration must reach the database unchanged.
//
// DeleteExpiredConversations runs inside runMaintenanceLocked, which takes a
// real pool connection, a real transaction and a real advisory lock — none of
// which this file's fake sqlcgen.DBTX can stand in for. Its own sub-day-
// precision and batch-floor coverage lives in
// postgres_maintenance_integration_test.go against a real database, where the
// query's actual effect on real rows is what proves the duration and the
// limit arrived unmangled.

func TestDeleteFinishedJobsPassesRetentionAboveADayExactly(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteFinishedJobs(context.Background(), 36*time.Hour); err != nil {
		t.Fatalf("DeleteFinishedJobs() = %v, want nil", err)
	}

	got, ok := db.lastArgs[0].(float64)
	if !ok {
		t.Fatalf("DeleteFinishedJobs retention arg = %T, want float64", db.lastArgs[0])
	}
	want := (36 * time.Hour).Seconds()
	if got != want {
		t.Fatalf("DeleteFinishedJobs retention arg = %v seconds, want %v (a truncating conversion would send 24h worth of seconds instead of 36h)", got, want)
	}
}

func TestDeleteFinishedJobsPassesSubDayRetentionExactly(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteFinishedJobs(context.Background(), 90*time.Minute); err != nil {
		t.Fatalf("DeleteFinishedJobs() = %v, want nil", err)
	}

	got, ok := db.lastArgs[0].(float64)
	if !ok {
		t.Fatalf("DeleteFinishedJobs retention arg = %T, want float64", db.lastArgs[0])
	}
	want := (90 * time.Minute).Seconds()
	if got != want {
		t.Fatalf("DeleteFinishedJobs retention arg = %v seconds, want %v", got, want)
	}
}

// DeleteExpiredConversations' own batch-floor coverage (0 and a negative
// batch both floor to minDeleteBatch, a positive batch passes through
// unchanged) lives in postgres_maintenance_integration_test.go for the same
// reason its retention-precision coverage does: runMaintenanceLocked needs a
// real pool connection, transaction and advisory lock, which this file's
// fake sqlcgen.DBTX does not provide.
