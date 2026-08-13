//go:build integration

// This file drives internal/jobs.Runner itself against a real Postgres,
// proving the wiring on top of what internal/store's own maintenance tests
// already prove about the individual store calls: that a Runner actually
// reaches those calls on a schedule, that its metrics move for real, and
// that two Runners pointed at the same database do not double up on the
// same destructive work.
package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/jobs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// discardLog mirrors the unpublished jobs_test.go helper of the same name:
// package jobs_test cannot see it, since it lives in package jobs's own
// test file.
func discardLog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

type storeHandle struct{ s store.Store }

func (h storeHandle) Get() store.Store { return h.s }

// runFor starts r.Run(ctx) and stops it (bounded) once fn returns, giving fn
// a window during which the runner's own immediate-on-start tick (and, if
// interval is short enough, subsequent ticks) can act. Cleanup guarantees
// the goroutine cannot leak into a later test even if fn or an assertion
// after it fails.
func runFor(t *testing.T, r *jobs.Runner, fn func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Errorf("Runner did not stop within 10s of its context ending")
		}
	}
	t.Cleanup(stop)
	fn()
	stop()
}

func TestRunnerReapsStaleResponseAgainstRealPostgres(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-jobs-reaper"

	resp, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
		Status: store.StatusInProgress, CreatedAt: time.Now().Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("CreateResponse: %v", err)
	}

	r := jobs.New(storeHandle{s: db.Store}, discardLog(), jobs.Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	deadline := time.Now().Add(10 * time.Second)
	runFor(t, r, func() {
		for {
			got, err := db.Store.GetResponse(ctx, owner, resp.ID)
			if err != nil {
				t.Fatalf("GetResponse: %v", err)
			}
			if got.Status == store.StatusFailed {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("response %s was never reaped; last observed status %q", resp.ID, got.Status)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

// TestRunnerCreatesPartitionsBeforeRowsNeedThem proves the property that
// actually matters - a row dated well past migration's own 3-month window
// still lands in a real month partition, not the default one - rather than
// asserting a specific partition table appears, which is not safely
// rerunnable against a database that accumulates partitions across test
// runs the way this project's own local Postgres does (partitions are
// schema, not data testpg.Truncate clears).
func TestRunnerCreatesPartitionsBeforeRowsNeedThem(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-jobs-partition-window"

	r := jobs.New(storeHandle{s: db.Store}, discardLog(), jobs.Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	beforePartitions := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindPartitions})
	deadline := time.Now().Add(10 * time.Second)
	runFor(t, r, func() {
		for {
			if obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindPartitions}) > beforePartitions {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("partition maintenance never completed a successful run")
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	// 5 months out is well beyond migration 00003's own 3-month bootstrap
	// window, so a row this far out landing anywhere but the default
	// partition is attributable to the runner having just extended it.
	future := time.Now().AddDate(0, 5, 0)
	resp, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
		Status: store.StatusCompleted, CreatedAt: future,
	})
	if err != nil {
		t.Fatalf("CreateResponse: %v", err)
	}

	var tableoid string
	if err := db.Pool.QueryRow(ctx,
		"select tableoid::regclass::text from responses where id = $1 and owner_id = $2",
		resp.ID, owner,
	).Scan(&tableoid); err != nil {
		t.Fatalf("query tableoid: %v", err)
	}
	if tableoid == "responses_default" {
		t.Fatalf("a response 5 months in the future landed in responses_default; the runner did not extend the partition window far enough ahead")
	}
}

func TestRunnerRetentionCascadesRealConversation(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-jobs-retention"

	conv, err := db.Store.CreateConversation(ctx, store.NewConversation{
		ID: ids.Mint(ids.PrefixConversation), OwnerID: owner, CreatedAt: time.Now().Add(-48 * time.Hour),
	})
	if err != nil {
		t.Fatalf("CreateConversation: %v", err)
	}
	resp, err := db.Store.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
		Status: store.StatusCompleted, ConversationID: &conv.ID,
	})
	if err != nil {
		t.Fatalf("CreateResponse: %v", err)
	}
	if err := db.Store.AppendItems(ctx, []store.Item{{
		ID: ids.Mint(ids.PrefixMessage), ResponseID: resp.ID, ConversationID: &conv.ID, OwnerID: owner,
		Origin: store.OriginInput, Seq: 0, Type: "message", Payload: json.RawMessage(`{"type":"message","role":"user","content":[]}`),
	}}); err != nil {
		t.Fatalf("AppendItems: %v", err)
	}
	if err := db.Store.PutPrefixBlob(ctx, store.PrefixBlob{
		ResponseID: resp.ID, Kind: store.BlobSnapshot,
		Body: []byte("snapshot"), RawLen: 8, PromptHash: []byte("hash-" + resp.ID),
	}); err != nil {
		t.Fatalf("PutPrefixBlob: %v", err)
	}

	r := jobs.New(storeHandle{s: db.Store}, discardLog(), jobs.Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 1,
	})

	deadline := time.Now().Add(10 * time.Second)
	runFor(t, r, func() {
		for {
			_, err := db.Store.GetConversation(ctx, owner, conv.ID)
			if errors.Is(err, store.ErrNotFound) {
				return
			}
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("GetConversation: %v", err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("conversation %s was never removed by retention", conv.ID)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	if _, err := db.Store.GetResponse(ctx, owner, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetResponse(after retention) = %v, want ErrNotFound", err)
	}
	items, err := db.Store.ListResponseItems(ctx, owner, resp.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(after retention): %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("ListResponseItems(after retention) = %v, want empty", items)
	}
	if _, err := db.Store.GetPrefixBlob(ctx, resp.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(after retention) = %v, want ErrNotFound", err)
	}
}

// TestRunnerMetricsAdvanceAfterFullCycle proves package 3's own closing
// criterion end to end: driving a real Runner through one cycle moves every
// job metric this build writes, not merely the store-layer counters
// underneath it.
func TestRunnerMetricsAdvanceAfterFullCycle(t *testing.T) {
	db := testpg.Open(t)

	beforeReaper := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	beforePartitions := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindPartitions})
	beforeRetention := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindRetention})

	r := jobs.New(storeHandle{s: db.Store}, discardLog(), jobs.Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	deadline := time.Now().Add(10 * time.Second)
	runFor(t, r, func() {
		for {
			reaper := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
			partitions := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindPartitions})
			retention := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindRetention})
			if reaper > beforeReaper && partitions > beforePartitions && retention > beforeRetention {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("not every kind's last-success clock advanced: reaper %v->%v partitions %v->%v retention %v->%v",
					beforeReaper, reaper, beforePartitions, partitions, beforeRetention, retention)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	for _, kind := range []string{obs.JobKindReaper, obs.JobKindPartitions, obs.JobKindRetention} {
		if got := obstest.GaugeValue(t, "jobs_running", map[string]string{"kind": kind}); got != 0 {
			t.Fatalf("jobs_running{kind=%s} = %v after the runner stopped, want 0", kind, got)
		}
	}
}

// TestTwoRunnersConcurrentReplicasDoNotDoubleReap replays this package's own
// unit-level shutdown proof at the level an operator actually deploys at:
// two independent *jobs.Runner instances, each with its own Postgres
// connection pool - the closest a single test process gets to two replica
// pods - started against the same seeded stale rows at once.
func TestTwoRunnersConcurrentReplicasDoNotDoubleReap(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	const owner = "owner-jobs-two-replicas"

	const rowCount = 20
	want := make(map[string]bool, rowCount)
	for range rowCount {
		resp, err := db.Store.CreateResponse(ctx, store.NewResponse{
			ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "m",
			Status: store.StatusInProgress, CreatedAt: time.Now().Add(-1 * time.Hour),
		})
		if err != nil {
			t.Fatalf("CreateResponse: %v", err)
		}
		want[resp.ID] = true
	}

	replicaB, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: db.DSN})
	if err != nil {
		t.Fatalf("OpenPostgres (replica B): %v", err)
	}
	defer replicaB.Close()

	opts := jobs.Options{Enabled: true, PollInterval: 50 * time.Millisecond, ReaperTimeout: time.Minute, RetentionDays: 30}
	runnerA := jobs.New(storeHandle{s: db.Store}, discardLog(), opts)
	runnerB := jobs.New(storeHandle{s: replicaB}, discardLog(), opts)

	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); runnerA.Run(ctxA) }()
	go func() { defer wg.Done(); runnerB.Run(ctxB) }()

	deadline := time.Now().Add(10 * time.Second)
	for {
		allFailed := true
		for id := range want {
			got, err := db.Store.GetResponse(ctx, owner, id)
			if err != nil {
				t.Fatalf("GetResponse(%s): %v", id, err)
			}
			if got.Status != store.StatusFailed {
				allFailed = false
				break
			}
		}
		if allFailed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not every seeded response was reaped by either replica within the deadline")
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancelA()
	cancelB()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("both runners did not stop within 10s")
	}
}

// detachmentProbeStore wraps a real *store.Postgres so a tick's own store
// call does genuine, slow work against a real connection: a raw pg_sleep
// issued on the tick's own context, immediately followed - still on that
// same context - by an insert that only a caller whose connection survived
// the sleep could ever reach. Wrapping the real store rather than faking it
// is the whole point: internal/jobs' own unit suite already proves
// detachment against a fake whose ctx.Err() it reads back directly, which
// cannot rule out a real driver treating a caller-supplied context
// differently once real network I/O is involved.
type detachmentProbeStore struct {
	*store.Postgres
	pool     *pgxpool.Pool
	sleep    time.Duration
	marker   string
	started  chan struct{}
	finished chan error
}

func (s *detachmentProbeStore) DropExpiredPartitions(ctx context.Context, retention time.Duration) ([]string, error) {
	close(s.started)
	_, sleepErr := s.pool.Exec(ctx, "select pg_sleep($1)", s.sleep.Seconds())
	if sleepErr != nil {
		s.finished <- sleepErr
		return nil, sleepErr
	}
	_, insertErr := s.pool.Exec(ctx, "insert into jobs (response_id, state) values ($1, 'done')", s.marker)
	s.finished <- insertErr
	if insertErr != nil {
		return nil, insertErr
	}
	return s.Postgres.DropExpiredPartitions(ctx, retention)
}

// TestTickDetachmentSurvivesRealCancelledContextAgainstRealPostgres closes
// the one gap internal/jobs' own fake-backed shutdown tests cannot: this
// drives an actual pg_sleep and a real insert against a live Postgres
// connection, cancels the Runner's own outer context mid-sleep (exactly
// what SIGTERM does to ctx in cmd/server), and confirms both the sleep and
// the insert that follows it complete anyway - the real backend never sees
// the outer cancellation, not merely a fake's ctx.Err() reading nil.
func TestTickDetachmentSurvivesRealCancelledContextAgainstRealPostgres(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()

	marker := "resp-detachment-probe-" + time.Now().Format("150405.000000000")
	probe := &detachmentProbeStore{
		Postgres: db.Store,
		pool:     db.Pool,
		sleep:    1500 * time.Millisecond,
		marker:   marker,
		started:  make(chan struct{}),
		finished: make(chan error, 1),
	}

	r := jobs.New(storeHandle{s: probe}, discardLog(), jobs.Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		r.Run(runCtx)
	}()
	t.Cleanup(func() {
		cancelRun()
		select {
		case <-runDone:
		case <-time.After(10 * time.Second):
			t.Errorf("Run leaked past test cleanup")
		}
	})

	select {
	case <-probe.started:
	case <-time.After(5 * time.Second):
		t.Fatalf("DropExpiredPartitions was never reached")
	}

	// Cancel the OUTER context well before the sleep would finish on its
	// own - the exact mid-statement moment shutdown's SIGTERM handling
	// produces - and confirm the sleep is not cut short by it.
	start := time.Now()
	time.Sleep(300 * time.Millisecond)
	cancelRun()

	var probeErr error
	select {
	case probeErr = <-probe.finished:
	case <-time.After(10 * time.Second):
		t.Fatalf("probe never finished after the outer context was cancelled mid-sleep")
	}
	elapsed := time.Since(start)

	if probeErr != nil {
		t.Fatalf("probe's sleep+insert failed: %v (elapsed %s) - the outer context cancellation reached the real connection", probeErr, elapsed)
	}
	if elapsed < probe.sleep {
		t.Fatalf("probe finished after only %s, want at least the full %s sleep: the outer cancellation appears to have cut it short", elapsed, probe.sleep)
	}

	if !jobExistsGlobal(t, ctx, db, marker) {
		t.Fatalf("marker row %s was never inserted: the real connection was aborted before the insert that follows the sleep", marker)
	}
}

func jobExistsGlobal(t *testing.T, ctx context.Context, db *testpg.DB, responseID string) bool {
	t.Helper()
	var exists bool
	if err := db.Pool.QueryRow(ctx, "select exists(select 1 from jobs where response_id = $1)", responseID).Scan(&exists); err != nil {
		t.Fatalf("query jobs row %s: %v", responseID, err)
	}
	return exists
}
