package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestAttachStoreNoDSNServesWithoutStore(t *testing.T) {
	readiness := obs.NewReadiness()

	persistence, closeStore, err := attachStore(context.Background(), discardLog(), readiness, config.Postgres{})
	if err != nil {
		t.Fatalf("attachStore(no dsn) = %v, want nil error", err)
	}
	if persistence == nil {
		t.Fatal("attachStore(no dsn) handle = nil, want a live (but empty) *api.StoreHandle: the caller must always get something to poll, never a nil it has to special-case")
	}
	if got := persistence.Get(); got != nil {
		t.Fatalf("attachStore(no dsn) handle.Get() = %v, want nil", got)
	}
	closeStore()
}

// A malformed DSN never resolves itself, so it is the one case this policy
// still treats as fatal: attachStore must reject it synchronously, before
// run() reaches readiness.Set(true) or opens either listener.
func TestAttachStoreMalformedDSNFailsBeforeReadiness(t *testing.T) {
	readiness := obs.NewReadiness()

	_, closeStore, err := attachStore(context.Background(), discardLog(), readiness, config.Postgres{
		DSN: "not a valid dsn ::",
	})
	if err == nil {
		t.Fatal("attachStore(malformed dsn) = nil error, want a parse failure")
	}
	if errors.Is(err, store.ErrUnreachable) {
		t.Fatalf("attachStore(malformed dsn) = %v, want an error that does not classify as a retryable outage", err)
	}
	if readiness.Ready() {
		t.Fatal("attachStore(malformed dsn) left readiness marked ready")
	}
	// run() defers closeStore unconditionally before checking the error, so
	// this must be safe to call even though nothing ever connected.
	closeStore()
}

// stubOpenStore replaces the package-level openStore with fn for the
// duration of the test, restoring the original afterward. Every caller
// below wants a fake dialer it can count calls on and control the outcome
// of, without a real network attempt or a real database - the same
// separation stubBackoff draws for internal/upstream's own retry loop.
func stubOpenStore(t *testing.T, fn func(context.Context, config.Postgres) (store.Store, error)) {
	t.Helper()
	orig := openStore
	openStore = fn
	t.Cleanup(func() { openStore = orig })
}

// stubPostgresRetrySleep replaces postgresRetrySleep with a stand-in that
// fires immediately and records every duration it was asked to wait,
// mirroring internal/upstream's stubBackoff: a test asserting on
// retryStoreConnection's own attempt cadence must not spend real wall time
// waiting out a schedule measured in seconds, and a test counting attempts
// must not be racing a real clock to decide how many "should" have
// happened by now.
func stubPostgresRetrySleep(t *testing.T) *[]time.Duration {
	t.Helper()
	orig := postgresRetrySleep
	var got []time.Duration
	postgresRetrySleep = func(d time.Duration) <-chan time.Time {
		got = append(got, d)
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch
	}
	t.Cleanup(func() { postgresRetrySleep = orig })
	return &got
}

// waitForAtLeast polls got until it reaches want or deadline elapses,
// rather than sleeping a fixed guess: the number of iterations
// retryStoreConnection's own goroutine has managed to run by any given
// wall-clock instant is not something this test controls directly, so
// asserting on it needs to wait for the actual condition, not a duration
// picked to probably be enough.
func waitForAtLeast(t *testing.T, got *atomic.Int64, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got.Load() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("attempts = %d after %s, want at least %d", got.Load(), timeout, want)
}

// TestRetryStoreConnectionAttemptsRepeatedlyThenStopsOnCancel replaces a
// test that only slept past an assumption: sleeping 35ms and asserting the
// goroutine eventually exits with a nil handle is satisfied by a function
// that attempts once and returns immediately, just as well as by one that
// genuinely retries - nothing about that shape depends on more than one
// attempt ever having happened. This counts real attempts through a fake
// dialer instead: the loop must keep calling openStore, repeatedly, right
// up until ctx is cancelled, and never again after.
func TestRetryStoreConnectionAttemptsRepeatedlyThenStopsOnCancel(t *testing.T) {
	stubPostgresRetrySleep(t)

	var attempts atomic.Int64
	stubOpenStore(t, func(context.Context, config.Postgres) (store.Store, error) {
		attempts.Add(1)
		return nil, errors.New("store: unreachable: stubbed failure")
	})

	ctx, cancel := context.WithCancel(context.Background())
	handle := &api.StoreHandle{}
	cfg := config.Postgres{DSN: "postgres://user:pass@127.0.0.1:1/db?sslmode=disable"}

	done := make(chan struct{})
	go func() {
		retryStoreConnection(ctx, discardLog(), cfg, handle)
		close(done)
	}()

	waitForAtLeast(t, &attempts, 5, time.Second)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retryStoreConnection did not stop within 2s of context cancellation")
	}

	countAtStop := attempts.Load()
	time.Sleep(20 * time.Millisecond) // give a wrongly-still-running loop a chance to attempt again
	if got := attempts.Load(); got != countAtStop {
		t.Fatalf("openStore was called %d more time(s) after context cancellation (had %d at cancel): retryStoreConnection must stop attempting the instant ctx ends", got-countAtStop, countAtStop)
	}
	if handle.Get() != nil {
		t.Fatal("retryStoreConnection published a store despite openStore always failing")
	}
}

// TestRetryStoreConnectionSucceedsAndStopsAttempting is
// TestRetryStoreConnectionAttemptsRepeatedlyThenStopsOnCancel's positive
// twin: once openStore finally succeeds, the loop must publish into handle
// and return on its own, without needing ctx cancelled at all, and must not
// call openStore again afterward.
func TestRetryStoreConnectionSucceedsAndStopsAttempting(t *testing.T) {
	stubPostgresRetrySleep(t)

	var attempts atomic.Int64
	const succeedOnAttempt = 3
	fake := testpg.PanicStore{}
	stubOpenStore(t, func(context.Context, config.Postgres) (store.Store, error) {
		n := attempts.Add(1)
		if n < succeedOnAttempt {
			return nil, errors.New("store: unreachable: stubbed failure")
		}
		return fake, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handle := &api.StoreHandle{}
	cfg := config.Postgres{DSN: "postgres://user:pass@127.0.0.1:1/db?sslmode=disable"}

	done := make(chan struct{})
	go func() {
		retryStoreConnection(ctx, discardLog(), cfg, handle)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retryStoreConnection did not return within 2s of openStore succeeding")
	}

	if got := attempts.Load(); got != succeedOnAttempt {
		t.Fatalf("openStore was called %d time(s), want exactly %d: the loop must stop the instant it succeeds, neither early nor with an extra call after", got, succeedOnAttempt)
	}
	if handle.Get() != fake {
		t.Fatalf("handle.Get() = %v, want the exact store openStore returned on success", handle.Get())
	}
}

// TestPostgresRetryBackoffBaseSchedule pins the exact doubling-to-ceiling
// schedule at every attempt where its shape changes, the same table shape
// internal/upstream's TestBackoffDurationSchedule uses for its own retry
// loop: the last unclamped step, the first clamped one, one further step
// still clamped, and a much larger attempt to confirm the ceiling holds
// indefinitely rather than only for a few attempts past it.
func TestPostgresRetryBackoffBaseSchedule(t *testing.T) {
	restore := setRetryInterval(t, 100*time.Millisecond)
	defer restore()

	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		// postgresRetryCeilingFactor is 8, so the ceiling is 800ms; attempt 3
		// is the first attempt clamped to it.
		{3, 800 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, 800 * time.Millisecond},
		{20, 800 * time.Millisecond},
	}
	for _, c := range cases {
		if got := postgresRetryBackoffBase(c.attempt); got != c.want {
			t.Errorf("postgresRetryBackoffBase(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}
}

// TestJitterStaysInRangeAndVaries proves jitter actually randomises rather
// than merely satisfying the bound a no-op "return d unchanged" would also
// satisfy: a fixed number of calls at the same input must land on more than
// one distinct value, and the spread across them must cover a meaningful
// portion of [d/2, d], not two adjacent nanoseconds a rounding quirk could
// produce.
func TestJitterStaysInRangeAndVaries(t *testing.T) {
	const d = 1000 * time.Millisecond
	seen := map[time.Duration]bool{}
	minGot, maxGot := d, time.Duration(0)
	for i := 0; i < 200; i++ {
		got := jitter(d)
		if got < d/2 || got > d {
			t.Fatalf("jitter(%v) = %v, want within [%v, %v]", d, got, d/2, d)
		}
		seen[got] = true
		if got < minGot {
			minGot = got
		}
		if got > maxGot {
			maxGot = got
		}
	}
	if len(seen) < 2 {
		t.Fatalf("jitter(%v) returned the same value on all 200 calls (%v): no randomisation is happening", d, minGot)
	}
	if maxGot-minGot < d/4 {
		t.Fatalf("jitter(%v) spread was only %v across 200 calls, want at least %v: too narrow to be real jitter", d, maxGot-minGot, d/4)
	}
}

func TestJitterZeroInputReturnsZero(t *testing.T) {
	if got := jitter(0); got != 0 {
		t.Fatalf("jitter(0) = %v, want 0", got)
	}
}

// setRetryInterval and assertReadyz/readyzCode live in this untagged file,
// not the integration-tagged one, because callers outside this file need
// them too - auth_lifecycle_test.go asserts readyz transitions without ever
// touching a store, and this file's own context-cancellation test above
// needs a fast retry interval without a database. Splitting a real-Postgres
// test into its own build-tagged file must not drag its non-database
// siblings' shared helpers along with it.
func setRetryInterval(t *testing.T, d time.Duration) func() {
	t.Helper()
	old := postgresRetryInterval
	postgresRetryInterval = d
	return func() { postgresRetryInterval = old }
}

func assertReadyz(t *testing.T, readiness *obs.Readiness, want int) {
	t.Helper()
	if got := readyzCode(readiness); got != want {
		t.Fatalf("/readyz = %d, want %d", got, want)
	}
}

func readyzCode(readiness *obs.Readiness) int {
	rec := httptest.NewRecorder()
	obs.AdminHandler(readiness, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rec.Code
}
