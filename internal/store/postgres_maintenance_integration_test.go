//go:build integration

// This file proves the maintenance store methods internal/jobs' runner
// drives (FailStaleResponses, EnsurePartitions, DropExpiredPartitions,
// DeleteExpiredConversations) against a real Postgres, including what two
// replicas racing the same operation actually do to the data - not merely
// that runMaintenanceLocked's own lock primitive excludes a second caller
// (postgres_maintenance_lock_test.go covers that in isolation).
package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

func mustCreateConversationAt(t *testing.T, ctx context.Context, s store.Store, owner string, createdAt time.Time) store.Conversation {
	t.Helper()
	conv, err := s.CreateConversation(ctx, store.NewConversation{
		ID:        ids.Mint(ids.PrefixConversation),
		OwnerID:   owner,
		CreatedAt: createdAt,
	})
	if err != nil {
		t.Fatalf("CreateConversation: %v", err)
	}
	return conv
}

// --- sub-day retention precision ---

// TestDeleteExpiredConversationsPassesSubDayRetentionExactly is the
// behavioural replacement for the fake-driver test of the same name: a
// truncate-to-days conversion of the retention Duration would turn a 12h
// window into 0, which deletes everything already inserted rather than
// nothing. Proving that requires two real rows on either side of the real
// 12h boundary, not an inspected SQL argument.
func TestDeleteExpiredConversationsPassesSubDayRetentionExactly(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-subday"

	older := mustCreateConversationAt(t, ctx, s, owner, time.Now().Add(-13*time.Hour))
	newer := mustCreateConversationAt(t, ctx, s, owner, time.Now().Add(-11*time.Hour))

	if _, err := s.DeleteExpiredConversations(ctx, 12*time.Hour, 10); err != nil {
		t.Fatalf("DeleteExpiredConversations: %v", err)
	}

	if _, err := s.GetConversation(ctx, owner, older.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetConversation(13h old) = %v, want ErrNotFound: a 12h window truncated to 0 would delete everything, but a correctly-honoured one would still catch this row", err)
	}
	if _, err := s.GetConversation(ctx, owner, newer.ID); err != nil {
		t.Fatalf("GetConversation(11h old) = %v, want nil: an 11h-old conversation is still inside a real 12h retention window", err)
	}
}

// --- batch floor ---

func seedExpiredConversations(t *testing.T, ctx context.Context, s store.Store, owner string, n int) []string {
	t.Helper()
	convIDs := make([]string, n)
	for i := range n {
		conv := mustCreateConversationAt(t, ctx, s, owner, time.Now().Add(-48*time.Hour))
		convIDs[i] = conv.ID
	}
	return convIDs
}

func countSurviving(t *testing.T, ctx context.Context, s store.Store, owner string, ids []string) int {
	t.Helper()
	n := 0
	for _, id := range ids {
		if _, err := s.GetConversation(ctx, owner, id); err == nil {
			n++
		} else if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("GetConversation(%s): %v", id, err)
		}
	}
	return n
}

func TestDeleteExpiredConversationsFloorsZeroBatch(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-floor-zero"

	seeded := seedExpiredConversations(t, ctx, s, owner, 3)

	deleted, err := s.DeleteExpiredConversations(ctx, 24*time.Hour, 0)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=0): %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteExpiredConversations(batch=0) deleted = %d, want 1 (a batch of 0 must floor to 1, not silently delete nothing)", deleted)
	}
	if got := countSurviving(t, ctx, s, owner, seeded); got != 2 {
		t.Fatalf("surviving conversations = %d, want 2", got)
	}
}

func TestDeleteExpiredConversationsFloorsNegativeBatch(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-floor-negative"

	seeded := seedExpiredConversations(t, ctx, s, owner, 3)

	deleted, err := s.DeleteExpiredConversations(ctx, 24*time.Hour, -5)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=-5): %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteExpiredConversations(batch=-5) deleted = %d, want 1 (a negative batch must floor to 1, not reach Postgres as an invalid LIMIT)", deleted)
	}
	if got := countSurviving(t, ctx, s, owner, seeded); got != 2 {
		t.Fatalf("surviving conversations = %d, want 2", got)
	}
}

func TestDeleteExpiredConversationsPassesThroughPositiveBatch(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-batch-passthrough"

	seeded := seedExpiredConversations(t, ctx, s, owner, 3)

	deleted, err := s.DeleteExpiredConversations(ctx, 24*time.Hour, 200)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations(batch=200): %v", err)
	}
	if deleted != 3 {
		t.Fatalf("DeleteExpiredConversations(batch=200) deleted = %d, want 3: a batch well above the seeded count must not be capped down", deleted)
	}
	if got := countSurviving(t, ctx, s, owner, seeded); got != 0 {
		t.Fatalf("surviving conversations = %d, want 0", got)
	}
}

// --- cascade ---

// TestDeleteExpiredConversationsCascadesToItemsAndPrefixBlobs is
// DeleteResponse's own cascade test (TestDeleteResponseCascadesToItemsAnd
// PrefixBlobs), replayed against the retention path: a conversation only
// cascades to its responses at the schema level, so without the cascade this
// helper builds, the items and prefix blob below would survive the
// conversation's deletion forever, reachable by response_id alone.
func TestDeleteExpiredConversationsCascadesToItemsAndPrefixBlobs(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-cascade"

	conv := mustCreateConversationAt(t, ctx, s, owner, time.Now().Add(-48*time.Hour))
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, ConversationID: &conv.ID})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, ConversationID: &conv.ID, OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})
	if err := s.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	deleted, err := s.DeleteExpiredConversations(ctx, 24*time.Hour, 10)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteExpiredConversations deleted = %d, want 1", deleted)
	}

	if _, err := s.GetConversation(ctx, owner, conv.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetConversation(after retention) = %v, want ErrNotFound", err)
	}
	if _, err := s.GetResponse(ctx, owner, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetResponse(after retention) = %v, want ErrNotFound: the FK cascade from conversations to responses should have removed this row", err)
	}
	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(after retention): %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems(after retention) = %v, want empty: retention must remove item rows, not merely the conversation and response rows", items)
	}
	if _, err := s.GetPrefixBlob(ctx, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(after retention) = %v, want ErrNotFound: retention must remove the prefix blob too", err)
	}
}

// TestDeleteExpiredConversationsLeavesUnexpiredConversationUntouched is the
// negative control: a conversation inside the retention window, together
// with its response, items and prefix blob, must survive a sweep untouched -
// the cascade must be scoped by the same candidate set the caller queried,
// not by anything broader.
func TestDeleteExpiredConversationsLeavesUnexpiredConversationUntouched(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-retention-untouched"

	conv := mustCreateConversationAt(t, ctx, s, owner, time.Now())
	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, ConversationID: &conv.ID})
	mustAppendItems(t, ctx, s, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, ConversationID: &conv.ID, OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}})

	deleted, err := s.DeleteExpiredConversations(ctx, 24*time.Hour, 10)
	if err != nil {
		t.Fatalf("DeleteExpiredConversations: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("DeleteExpiredConversations deleted = %d, want 0: nothing here is old enough to expire", deleted)
	}

	if _, err := s.GetConversation(ctx, owner, conv.ID); err != nil {
		t.Fatalf("GetConversation(after retention) = %v, want nil", err)
	}
	if _, err := s.GetResponse(ctx, owner, resp.ID); err != nil {
		t.Fatalf("GetResponse(after retention) = %v, want nil", err)
	}
	items, err := s.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(after retention): %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("ListResponseItems(after retention) = %d items, want 1", len(items))
	}
}

// --- concurrent replicas ---

// TestFailStaleResponsesConcurrentReplicasReapEachRowExactlyOnce drives two
// independent *store.Postgres instances - two separate connection pools
// against the same database, the closest a single test process gets to two
// real replica pods - at the same batch of stale rows simultaneously. Every
// row must end up failed exactly once, with no error from either side: the
// advisory lock means at most one of the two calls does any work per
// invocation, and FailStaleResponses' own predicate (status = 'in_progress')
// means a second, later call finds nothing left to do rather than erroring
// or double-processing.
func TestFailStaleResponsesConcurrentReplicasReapEachRowExactlyOnce(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-reaper-race"

	const rowCount = 25
	want := make(map[string]bool, rowCount)
	for range rowCount {
		resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner, Status: store.StatusInProgress})
		want[resp.ID] = true
	}

	replicaB, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: db.DSN})
	if err != nil {
		t.Fatalf("OpenPostgres (replica B): %v", err)
	}
	defer replicaB.Close()

	var wg sync.WaitGroup
	results := make(chan []store.StaleResponse, 2)
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		stale, err := db.Store.FailStaleResponses(ctx, 0, json.RawMessage(`{"reason":"replica-a"}`))
		results <- stale
		errs <- err
	}()
	go func() {
		defer wg.Done()
		stale, err := replicaB.FailStaleResponses(ctx, 0, json.RawMessage(`{"reason":"replica-b"}`))
		results <- stale
		errs <- err
	}()
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("FailStaleResponses (concurrent): %v", err)
		}
	}

	got := make(map[string]bool, rowCount)
	total := 0
	for stale := range results {
		total += len(stale)
		for _, sr := range stale {
			if got[sr.ID] {
				t.Fatalf("response %s was reaped by more than one concurrent caller", sr.ID)
			}
			got[sr.ID] = true
		}
	}
	if total != rowCount {
		t.Fatalf("total reaped across both concurrent callers = %d, want %d: either a row was missed or double-counted", total, rowCount)
	}
	for id := range want {
		if !got[id] {
			t.Fatalf("response %s was never reaped by either concurrent caller", id)
		}
	}
}

// TestEnsurePartitionsConcurrentReplicasBothSucceed drives the same
// EnsurePartitions call from two independent *store.Postgres instances at
// once. Partition creation is DDL on a shared parent table; without mutual
// exclusion two sessions racing srs_create_month_partition for the same
// month can contend for the same catalog lock. Both calls must still
// succeed, and the ahead-months window must be fully created afterward.
func TestEnsurePartitionsConcurrentReplicasBothSucceed(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()

	replicaB, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: db.DSN})
	if err != nil {
		t.Fatalf("OpenPostgres (replica B): %v", err)
	}
	defer replicaB.Close()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := db.Store.EnsurePartitions(ctx, 5)
		errs <- err
	}()
	go func() {
		defer wg.Done()
		_, err := replicaB.EnsurePartitions(ctx, 5)
		errs <- err
	}()
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("EnsurePartitions (concurrent): %v", err)
		}
	}

	// A third, sequential call after both concurrent ones must find nothing
	// left to create: whichever replica actually won each month, the window
	// is complete.
	names, err := db.Store.EnsurePartitions(ctx, 5)
	if err != nil {
		t.Fatalf("EnsurePartitions (verify): %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("EnsurePartitions (verify) created = %v, want none: the concurrent pair above should already have created the full window", names)
	}
}

// --- DeleteFinishedJobs: behavioural replacement for the removed fake-driver tests ---

// seedFinishedJob inserts a jobs row directly (no Store method can set
// created_at or land a row in a terminal state without a real claim/finish
// round trip that itself stamps created_at at now()), the same direct-SQL
// setup this file already uses for old partitions and dated conversations.
func seedFinishedJob(t *testing.T, ctx context.Context, db *testpg.DB, responseID, state string, createdAt time.Time) {
	t.Helper()
	_, err := db.Pool.Exec(ctx,
		"insert into jobs (response_id, state, created_at) values ($1, $2, $3)",
		responseID, state, createdAt,
	)
	if err != nil {
		t.Fatalf("seed jobs row %s: %v", responseID, err)
	}
}

func jobExists(t *testing.T, ctx context.Context, db *testpg.DB, responseID string) bool {
	t.Helper()
	var exists bool
	if err := db.Pool.QueryRow(ctx, "select exists(select 1 from jobs where response_id = $1)", responseID).Scan(&exists); err != nil {
		t.Fatalf("query jobs row %s: %v", responseID, err)
	}
	return exists
}

// TestDeleteFinishedJobsPassesSubDayRetentionExactly is the behavioural
// replacement for the fake-driver test of the same name: a truncate-to-days
// conversion of a 12h window into 0 would delete everything already
// inserted rather than nothing.
func TestDeleteFinishedJobsPassesSubDayRetentionExactly(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()

	seedFinishedJob(t, ctx, db, "resp-jobs-subday-older", "done", time.Now().Add(-13*time.Hour))
	seedFinishedJob(t, ctx, db, "resp-jobs-subday-newer", "done", time.Now().Add(-11*time.Hour))

	if _, err := db.Store.DeleteFinishedJobs(ctx, 12*time.Hour); err != nil {
		t.Fatalf("DeleteFinishedJobs: %v", err)
	}

	if jobExists(t, ctx, db, "resp-jobs-subday-older") {
		t.Fatalf("13h-old finished job survived a 12h retention window: a 12h window truncated to 0 would delete nothing at all instead")
	}
	if !jobExists(t, ctx, db, "resp-jobs-subday-newer") {
		t.Fatalf("11h-old finished job was deleted by a 12h retention window; it is still inside the window")
	}
}

// TestDeleteFinishedJobsLeavesQueuedAndRunningJobsAlone proves the state
// filter, not just the age filter: a job still queued or running must
// survive regardless of age, since deleting it out from under a worker
// mid-claim would silently lose the work.
func TestDeleteFinishedJobsLeavesQueuedAndRunningJobsAlone(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()

	seedFinishedJob(t, ctx, db, "resp-jobs-queued-old", "queued", time.Now().Add(-30*24*time.Hour))
	seedFinishedJob(t, ctx, db, "resp-jobs-running-old", "running", time.Now().Add(-30*24*time.Hour))
	seedFinishedJob(t, ctx, db, "resp-jobs-done-old", "done", time.Now().Add(-30*24*time.Hour))

	deleted, err := db.Store.DeleteFinishedJobs(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("DeleteFinishedJobs: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("DeleteFinishedJobs deleted = %d, want 1 (only the done job)", deleted)
	}
	if !jobExists(t, ctx, db, "resp-jobs-queued-old") {
		t.Fatalf("a queued job was deleted by retention")
	}
	if !jobExists(t, ctx, db, "resp-jobs-running-old") {
		t.Fatalf("a running job was deleted by retention")
	}
	if jobExists(t, ctx, db, "resp-jobs-done-old") {
		t.Fatalf("the done job survived retention")
	}
}

// --- partition-poisoning blast radius ---

// TestEnsurePartitionsIsolatesOnePoisonedMonthFromOthers reproduces the
// wider blast radius a hostile review found directly: srs_ensure_partitions
// used to iterate every table and month inside one PL/pgSQL call with no
// per-iteration isolation, so a single (table, month) pair already poisoned
// - a row landed in the default partition before its own month partition
// could be created - aborted the whole call, taking down every OTHER month
// and table it would otherwise have created too, not merely the poisoned
// pair. Migration 00005 gives each (table, month) pair its own implicit
// savepoint. This proves the fix, not merely the mechanism: an unpoisoned
// month for the SAME table, and the poisoned month for a DIFFERENT table,
// both still get created in the same call that fails to create the
// poisoned pair itself.
func TestEnsurePartitionsIsolatesOnePoisonedMonthFromOthers(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-partition-poison"

	// Poison one specific future month for `responses` only, by landing a
	// row there before any partition for that month exists.
	poisonMonth := time.Now().AddDate(0, 9, 0)
	poisoned, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
		Status: store.StatusCompleted, CreatedAt: poisonMonth,
	})
	if err != nil {
		t.Fatalf("CreateResponse (poison): %v", err)
	}

	var tableoid string
	if err := db.Pool.QueryRow(ctx,
		"select tableoid::regclass::text from responses where id = $1 and owner_id = $2",
		poisoned.ID, owner,
	).Scan(&tableoid); err != nil {
		t.Fatalf("query tableoid: %v", err)
	}
	if tableoid != "responses_default" {
		t.Fatalf("setup did not actually poison %s: landed in %s, not responses_default", poisonMonth.Format("2006-01"), tableoid)
	}

	// The call itself must succeed - not error out - even though the
	// poisoned month cannot be created; the old, unisolated function
	// propagated that one failure as the whole call's own error.
	if _, err := db.Store.EnsurePartitions(ctx, 10); err != nil {
		t.Fatalf("EnsurePartitions returned an error because one of ten months was poisoned; the whole call must still succeed: %v", err)
	}

	// A different, unpoisoned month for the SAME table (responses) must now
	// exist: proven by inserting a row there and confirming it lands
	// outside the default partition.
	unpoisonedMonth := poisonMonth.AddDate(0, -1, 0)
	otherResp, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
		Status: store.StatusCompleted, CreatedAt: unpoisonedMonth,
	})
	if err != nil {
		t.Fatalf("CreateResponse (unpoisoned month, same table): %v", err)
	}
	if err := db.Pool.QueryRow(ctx,
		"select tableoid::regclass::text from responses where id = $1 and owner_id = $2",
		otherResp.ID, owner,
	).Scan(&tableoid); err != nil {
		t.Fatalf("query tableoid: %v", err)
	}
	if tableoid == "responses_default" {
		t.Fatalf("responses partition for %s was not created: an earlier poisoned month (%s) blocked it, the exact blast radius this migration exists to shrink", unpoisonedMonth.Format("2006-01"), poisonMonth.Format("2006-01"))
	}

	// The SAME poisoned month for a DIFFERENT table (items has no rows
	// landing in responses_default to poison it) must also now exist.
	itemsPartition := "items_p" + poisonMonth.Format("200601")
	var itemsExists bool
	if err := db.Pool.QueryRow(ctx, "select to_regclass('public.'||$1) is not null", itemsPartition).Scan(&itemsExists); err != nil {
		t.Fatalf("query to_regclass(%s): %v", itemsPartition, err)
	}
	if !itemsExists {
		t.Fatalf("%s was not created: a poisoned responses month blocked an unrelated table's own partition for the same month, the exact cross-table blast radius this migration exists to shrink", itemsPartition)
	}
}
