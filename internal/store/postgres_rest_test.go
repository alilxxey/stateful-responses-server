package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// --- retention window pass-through (fix round 1, finding 1) ---

// A truncate-to-days conversion of the retention Duration would turn any of
// these into 0 (or, for 36h, into 24h), which is exactly the "deletes rows
// younger than the requested window" bug the live database reproduced. The
// query now carries the window as seconds all the way through, so the exact
// duration must reach the database unchanged.

func TestDeleteExpiredConversationsPassesSubDayRetentionExactly(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteExpiredConversations(context.Background(), 12*time.Hour, 10); err != nil {
		t.Fatalf("DeleteExpiredConversations() = %v, want nil", err)
	}

	got, ok := db.lastArgs[0].(float64)
	if !ok {
		t.Fatalf("DeleteExpiredConversations retention arg = %T, want float64", db.lastArgs[0])
	}
	want := (12 * time.Hour).Seconds()
	if got != want {
		t.Fatalf("DeleteExpiredConversations retention arg = %v seconds, want %v (a 12h window truncated to whole days would arrive as 0)", got, want)
	}
}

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

// --- batch floor (fix round 1, finding 3) ---

func TestDeleteExpiredConversationsFloorsZeroBatch(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteExpiredConversations(context.Background(), 24*time.Hour, 0); err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=0) = %v, want nil", err)
	}

	if got := db.lastArgs[1]; got != int32(1) {
		t.Fatalf("DeleteExpiredConversations(batch=0) row limit arg = %v, want 1 (a batch of 0 would otherwise silently delete nothing)", got)
	}
}

func TestDeleteExpiredConversationsFloorsNegativeBatch(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteExpiredConversations(context.Background(), 24*time.Hour, -5); err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=-5) = %v, want nil", err)
	}

	if got := db.lastArgs[1]; got != int32(1) {
		t.Fatalf("DeleteExpiredConversations(batch=-5) row limit arg = %v, want 1 (a negative LIMIT would otherwise reach Postgres and error)", got)
	}
}

func TestDeleteExpiredConversationsPassesThroughPositiveBatch(t *testing.T) {
	db := &fakeDBTX{execTag: pgconn.NewCommandTag("DELETE 0")}
	p := newFakePostgres(db)

	if _, err := p.DeleteExpiredConversations(context.Background(), 24*time.Hour, 200); err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=200) = %v, want nil", err)
	}

	if got := db.lastArgs[1]; got != int32(200) {
		t.Fatalf("DeleteExpiredConversations(batch=200) row limit arg = %v, want 200 unchanged", got)
	}
}
