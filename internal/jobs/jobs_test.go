package jobs

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// discardLog is a logger tests can pass without printing to the test's own
// stdout on every maintenance failure they deliberately trigger.
func discardLog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// fakeStore embeds testpg.PanicStore so any Store method this file does not
// explicitly wire panics by name rather than silently succeeding: a runner
// bug that calls the wrong method, or an untested one, fails loudly instead
// of passing by accident.
type fakeStore struct {
	testpg.PanicStore

	failStale   func(ctx context.Context, olderThan time.Duration, cause json.RawMessage) ([]store.StaleResponse, error)
	ensure      func(ctx context.Context, aheadMonths int) ([]string, error)
	dropExpired func(ctx context.Context, retention time.Duration) ([]string, error)
	deleteExp   func(ctx context.Context, retention time.Duration, batch int) (int64, error)
}

func (f *fakeStore) FailStaleResponses(ctx context.Context, olderThan time.Duration, cause json.RawMessage) ([]store.StaleResponse, error) {
	if f.failStale == nil {
		return nil, nil
	}
	return f.failStale(ctx, olderThan, cause)
}

func (f *fakeStore) EnsurePartitions(ctx context.Context, aheadMonths int) ([]string, error) {
	if f.ensure == nil {
		return nil, nil
	}
	return f.ensure(ctx, aheadMonths)
}

func (f *fakeStore) DropExpiredPartitions(ctx context.Context, retention time.Duration) ([]string, error) {
	if f.dropExpired == nil {
		return nil, nil
	}
	return f.dropExpired(ctx, retention)
}

func (f *fakeStore) DeleteExpiredConversations(ctx context.Context, retention time.Duration, batch int) (int64, error) {
	if f.deleteExp == nil {
		return 0, nil
	}
	return f.deleteExp(ctx, retention, batch)
}

// noopFakeStore is a fakeStore whose four wired methods all succeed doing
// nothing, for tests that only care about scheduling, not about what each
// kind reports.
func noopFakeStore() *fakeStore {
	return &fakeStore{
		failStale:   func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) { return nil, nil },
		ensure:      func(context.Context, int) ([]string, error) { return nil, nil },
		dropExpired: func(context.Context, time.Duration) ([]string, error) { return nil, nil },
		deleteExp:   func(context.Context, time.Duration, int) (int64, error) { return 0, nil },
	}
}

// fixedPick is a storeSource that always returns the same store.Store,
// including nil.
type fixedPick struct{ s store.Store }

func (f fixedPick) Get() store.Store { return f.s }

// startRunner starts r.Run(ctx) in its own goroutine - the only call to Run
// any single test in this file makes - and returns stop, which cancels ctx
// and blocks until Run returns, failing the test if that takes longer than
// budget. Callers that need to observe behaviour while Run is still running
// do so between startRunner and stop. stop is also registered as a
// t.Cleanup, guarded by sync.Once, so a t.Fatalf between startRunner and an
// explicit stop() call still stops the goroutine before the next test runs,
// rather than leaking it into shared package-level state (ActiveJobs, the
// obs.Registry counters every test here reads).
func startRunner(t *testing.T, r *Runner, ctx context.Context, cancel context.CancelFunc, budget time.Duration) (stop func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	var once sync.Once
	stopFn := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(budget):
				t.Errorf("Run did not return within %s of its context ending", budget)
			}
		})
	}
	t.Cleanup(stopFn)
	return stopFn
}

func TestRunDisabledReturnsImmediatelyAndTouchesNoStore(t *testing.T) {
	// fixedPick wraps testpg.PanicStore directly (no overrides at all): if a
	// disabled runner touched the store in any way, this would panic rather
	// than pass.
	r := New(fixedPick{s: testpg.PanicStore{}}, discardLog(), Options{Enabled: false})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, time.Second)
	stop()
}

func TestRunInvokesEveryKindImmediatelyOnStart(t *testing.T) {
	var reaperCalls, partitionCalls, retentionDropCalls, retentionDeleteCalls atomic.Int64
	fs := &fakeStore{
		failStale: func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
			reaperCalls.Add(1)
			return nil, nil
		},
		ensure: func(context.Context, int) ([]string, error) {
			partitionCalls.Add(1)
			return nil, nil
		},
		dropExpired: func(context.Context, time.Duration) ([]string, error) {
			retentionDropCalls.Add(1)
			return nil, nil
		},
		deleteExp: func(context.Context, time.Duration, int) (int64, error) {
			retentionDeleteCalls.Add(1)
			return 0, nil
		},
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour, // long enough that only the immediate run fires
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, 2*time.Second)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if reaperCalls.Load() >= 1 && partitionCalls.Load() >= 1 && retentionDropCalls.Load() >= 1 && retentionDeleteCalls.Load() >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not every kind ran immediately: reaper=%d partitions=%d retentionDrop=%d retentionDelete=%d",
				reaperCalls.Load(), partitionCalls.Load(), retentionDropCalls.Load(), retentionDeleteCalls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	stop()
}

func TestRunNilStoreSkipsWithoutTouchingAnything(t *testing.T) {
	r := New(fixedPick{s: nil}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	before := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, time.Second)
	// Give the immediate run a moment to have happened (or not) before
	// stopping; stop's own bounded wait is what actually proves Run ends.
	time.Sleep(20 * time.Millisecond)
	stop()

	after := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	if after != before {
		t.Fatalf("jobs_last_success_unix_seconds{kind=reaper} moved from %v to %v with no store configured", before, after)
	}
}

// TestRunTicksRepeatOverTime proves the scheduling loop actually re-fires on
// its own interval, not merely once at start: a mutant that breaks out of
// scheduleLoop's for-select after the first iteration would pass every other
// test in this file (they all only need the immediate run) but not this one.
func TestRunTicksRepeatOverTime(t *testing.T) {
	original := minTickInterval
	minTickInterval = 5 * time.Millisecond
	t.Cleanup(func() { minTickInterval = original })

	calls := make(chan struct{}, 64)
	fs := noopFakeStore()
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		select {
		case calls <- struct{}{}:
		default:
		}
		return nil, nil
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  5 * time.Millisecond,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, 2*time.Second)

	const wantAtLeast = 5
	deadline := time.After(2 * time.Second)
	seen := 0
	for seen < wantAtLeast {
		select {
		case <-calls:
			seen++
		case <-deadline:
			t.Fatalf("only observed %d reaper ticks within the deadline, want at least %d: the ticker does not appear to be repeating", seen, wantAtLeast)
		}
	}
	stop()
}

// TestRunDoesNotAbandonAnInFlightTickOnShutdown is the direct evidence for
// this package's shutdown guarantee: cancelling Run's context while a tick's
// underlying store call is in flight must not make Run return until that
// call itself returns. Ordering is pinned by channels, never by a sleep.
func TestRunDoesNotAbandonAnInFlightTickOnShutdown(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	var ctxErrAtRelease atomic.Value // error, possibly nil

	fs := noopFakeStore()
	fs.failStale = func(ctx context.Context, _ time.Duration, _ json.RawMessage) ([]store.StaleResponse, error) {
		startedOnce.Do(func() { close(started) })
		<-release
		// Captured the instant this call is unblocked, well after the
		// outer Run context was cancelled below: a non-detached context
		// would already report ctx.Err() != nil here, which is exactly
		// the "abandoned mid-call" shape this test exists to rule out.
		ctxErrAtRelease.Store(errValue{ctx.Err()})
		return nil, nil
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()

	// t.Cleanup, not a deferred close at the bottom of the test: a t.Fatalf
	// anywhere below jumps straight past the rest of this function, and
	// without this the reaper's fake would block on <-release forever,
	// leaking a goroutine that keeps mutating shared package-level state
	// (ActiveJobs, the obs.Registry counters) for the rest of the test
	// binary. sync.Once makes it safe to also close release on the normal
	// path below.
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("Run leaked past test cleanup: never returned even after release")
		}
	})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("reaper tick never started")
	}

	// The partition and retention kinds also run immediately on start; both
	// are no-ops that return instantly, but nothing guarantees they have
	// already decremented ActiveJobs the instant the reaper's own start
	// signal fires, so this polls for the count to settle rather than
	// asserting it on the first read.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if got := r.ActiveJobs(); got == 1 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("ActiveJobs() never settled to 1 with only the reaper tick blocked; last read %d", got)
		}
		time.Sleep(time.Millisecond)
	}

	cancel()

	select {
	case <-done:
		t.Fatalf("Run returned while its own in-flight tick was still blocked: the tick was abandoned instead of allowed to finish")
	case <-time.After(200 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(release) })

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Run did not return after its in-flight tick was released")
	}

	if got := r.ActiveJobs(); got != 0 {
		t.Fatalf("ActiveJobs() = %d after Run returned, want 0", got)
	}

	got, _ := ctxErrAtRelease.Load().(errValue)
	if got.err != nil {
		t.Fatalf("the tick's own context reported %v at the moment it unblocked, well after the outer Run context was cancelled: it was not detached from that cancellation", got.err)
	}
}

// errValue wraps an error so it can be stored in an atomic.Value: the bare
// error interface cannot round-trip a nil value through Store/Load
// consistently, since atomic.Value requires every stored value to share one
// concrete type.
type errValue struct{ err error }

// TestRunTickExecutionTimeoutBoundsAWedgedCall proves the other half of the
// shutdown guarantee: a tick's own detached context is bounded, so a call
// that never returns on its own cannot hold the runner (and therefore
// shutdown) open forever. Cancelling the OUTER context here does nothing to
// the fake, which only reacts to the detached one it is actually handed.
func TestRunTickExecutionTimeoutBoundsAWedgedCall(t *testing.T) {
	original := tickExecutionTimeout
	tickExecutionTimeout = 50 * time.Millisecond
	t.Cleanup(func() { tickExecutionTimeout = original })

	fs := noopFakeStore()
	fs.failStale = func(ctx context.Context, _ time.Duration, _ json.RawMessage) ([]store.StaleResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	before := obstest.CounterValue(t, "jobs_failed_total", map[string]string{"kind": obs.JobKindReaper, "reason": obs.JobFailureTimeout})

	// runCtx is never cancelled by this test itself: only
	// tickExecutionTimeout's own bound can end the blocked call, and only
	// afterwards does cancelling runCtx let the scheduling loop return.
	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(runCtx)
	}()
	// Guards every early-return path below (a failed assertion) against
	// leaking this goroutine into later tests, the same reason
	// TestRunDoesNotAbandonAnInFlightTickOnShutdown registers one.
	t.Cleanup(func() {
		cancelRun()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("Run leaked past test cleanup")
		}
	})

	select {
	case <-done:
		t.Fatalf("Run returned before its context was ever cancelled")
	case <-time.After(20 * time.Millisecond):
	}

	deadline := time.Now().Add(2 * time.Second)
	for r.ActiveJobs() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ActiveJobs() never returned to 0: tickExecutionTimeout does not appear to have bounded the wedged call")
		}
		time.Sleep(time.Millisecond)
	}

	cancelRun()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Run did not return after its context was cancelled")
	}

	after := obstest.CounterValue(t, "jobs_failed_total", map[string]string{"kind": obs.JobKindReaper, "reason": obs.JobFailureTimeout})
	if after != before+1 {
		t.Fatalf("jobs_failed_total{kind=reaper,reason=timeout} moved by %v, want +1", after-before)
	}
}

func TestRunRecordsSuccessMetricsPerKind(t *testing.T) {
	fs := noopFakeStore()
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		return []store.StaleResponse{{ID: "resp_a"}, {ID: "resp_b"}}, nil
	}
	fs.ensure = func(context.Context, int) ([]string, error) { return []string{"responses_p209901"}, nil }
	fs.deleteExp = func(context.Context, time.Duration, int) (int64, error) { return 3, nil }

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	beforeReaperSuccess := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	beforeRetentionDeleted := obstest.CounterValue(t, "retention_deleted_rows_total", map[string]string{"table": "conversations"})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, time.Second)
	time.Sleep(50 * time.Millisecond) // let the immediate run complete
	stop()

	if got := obstest.GaugeValue(t, "jobs_queue_depth", map[string]string{"kind": obs.JobKindReaper}); got != 2 {
		t.Fatalf("jobs_queue_depth{kind=reaper} = %v, want 2 (the two stale responses the fake reported)", got)
	}
	if got := obstest.GaugeValue(t, "jobs_queue_depth", map[string]string{"kind": obs.JobKindPartitions}); got != 1 {
		t.Fatalf("jobs_queue_depth{kind=partitions} = %v, want 1 (the one partition the fake reported creating)", got)
	}
	if got := obstest.GaugeValue(t, "jobs_running", map[string]string{"kind": obs.JobKindReaper}); got != 0 {
		t.Fatalf("jobs_running{kind=reaper} = %v after the tick returned, want 0", got)
	}
	afterReaperSuccess := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	if afterReaperSuccess <= beforeReaperSuccess {
		t.Fatalf("jobs_last_success_unix_seconds{kind=reaper} = %v, want it to have advanced past %v", afterReaperSuccess, beforeReaperSuccess)
	}
	afterRetentionDeleted := obstest.CounterValue(t, "retention_deleted_rows_total", map[string]string{"table": "conversations"})
	if afterRetentionDeleted != beforeRetentionDeleted+3 {
		t.Fatalf("retention_deleted_rows_total{table=conversations} moved by %v, want +3", afterRetentionDeleted-beforeRetentionDeleted)
	}
}

func TestRunRecordsFailureAndDoesNotAdvanceLastSuccess(t *testing.T) {
	wantErr := errRunFake("simulated store failure")
	fs := noopFakeStore()
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		return nil, wantErr
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled:       true,
		PollInterval:  time.Hour,
		ReaperTimeout: time.Minute,
		RetentionDays: 30,
	})

	beforeSuccess := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	beforeFailed := obstest.CounterValue(t, "jobs_failed_total", map[string]string{"kind": obs.JobKindReaper, "reason": obs.JobFailureStore})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, time.Second)
	time.Sleep(50 * time.Millisecond)
	stop()

	afterSuccess := obstest.GaugeValue(t, "jobs_last_success_unix_seconds", map[string]string{"kind": obs.JobKindReaper})
	if afterSuccess != beforeSuccess {
		t.Fatalf("jobs_last_success_unix_seconds{kind=reaper} moved from %v to %v on a failed run", beforeSuccess, afterSuccess)
	}
	afterFailed := obstest.CounterValue(t, "jobs_failed_total", map[string]string{"kind": obs.JobKindReaper, "reason": obs.JobFailureStore})
	if afterFailed != beforeFailed+1 {
		t.Fatalf("jobs_failed_total{kind=reaper,reason=store_error} moved by %v, want +1", afterFailed-beforeFailed)
	}
}

type errRunFake string

func (e errRunFake) Error() string { return string(e) }

// TestDrainReturnsZeroOnceTickFinishes proves Drain's happy path: once the
// in-flight tick it is waiting on completes, Drain notices within its own
// poll interval and returns 0, well inside the deadline it was given.
func TestDrainReturnsZeroOnceTickFinishes(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once

	fs := noopFakeStore()
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		startedOnce.Do(func() { close(started) })
		<-release
		return nil, nil
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled: true, PollInterval: time.Hour, ReaperTimeout: time.Minute, RetentionDays: 30,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("Run leaked past test cleanup")
		}
	})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("reaper tick never started")
	}

	drainDone := make(chan int64, 1)
	go func() { drainDone <- r.Drain(context.Background()) }()

	// Give Drain a moment to have started polling before releasing, so this
	// cannot pass merely because the tick happened to finish before Drain
	// was even called.
	time.Sleep(20 * time.Millisecond)
	close(release)
	cancel()

	select {
	case got := <-drainDone:
		if got != 0 {
			t.Fatalf("Drain() = %d, want 0 once the tick finished", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Drain did not return after the tick finished")
	}
}

// TestDrainReturnsRemainingCountWhenItsOwnContextEndsFirst proves the
// bounded half: Drain must not wait for the tick to finish if its own ctx
// ends first - it reports how many are still running and returns
// immediately, which is what lets cmd/server close its HTTP listeners
// promptly instead of blocking on a wedged tick.
func TestDrainReturnsRemainingCountWhenItsOwnContextEndsFirst(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once

	fs := noopFakeStore()
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		startedOnce.Do(func() { close(started) })
		<-release
		return nil, nil
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled: true, PollInterval: time.Hour, ReaperTimeout: time.Minute, RetentionDays: 30,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	// release is closed exactly once, here: the test body never releases
	// the blocked tick itself, since the whole point is to observe Drain
	// returning while it is still blocked.
	t.Cleanup(func() {
		close(release)
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("Run leaked past test cleanup")
		}
	})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("reaper tick never started")
	}

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelDrain()

	start := time.Now()
	got := r.Drain(drainCtx)
	elapsed := time.Since(start)

	if got != 1 {
		t.Fatalf("Drain(bounded ctx) = %d while the tick is still blocked, want 1", got)
	}
	if elapsed > time.Second {
		t.Fatalf("Drain took %s to return after its own ctx ended at 100ms; it waited on the tick instead of its own bound", elapsed)
	}
}

// TestObserveJobWaitRecordsRealDelayNotZero pins jobs_wait_seconds against a
// mutant that neuters ObserveJobWait's own argument (for example, always
// passing 0 instead of time.Since(due)): every other test in this file
// drives the scheduling loop fast enough that a real wait and a hardcoded
// zero are indistinguishable by coincidence, not by any assertion. Here the
// reaper's own fake sleeps longer than the poll interval, so
// time.Ticker.C's own single-slot buffer accumulates real, measurable delay
// between a tick becoming due and the previous one finally returning -
// exactly the ordinary way a scheduling loop falls behind, not a
// contrived one.
func TestObserveJobWaitRecordsRealDelayNotZero(t *testing.T) {
	originalMin := minTickInterval
	minTickInterval = 5 * time.Millisecond
	t.Cleanup(func() { minTickInterval = originalMin })

	const pollInterval = 20 * time.Millisecond
	const tickWork = 80 * time.Millisecond

	fs := noopFakeStore()
	var calls atomic.Int64
	fs.failStale = func(context.Context, time.Duration, json.RawMessage) ([]store.StaleResponse, error) {
		calls.Add(1)
		time.Sleep(tickWork)
		return nil, nil
	}

	r := New(fixedPick{s: fs}, discardLog(), Options{
		Enabled: true, PollInterval: pollInterval, ReaperTimeout: time.Minute, RetentionDays: 30,
	})

	before := obstest.HistogramSum(t, "jobs_wait_seconds", map[string]string{"kind": obs.JobKindReaper})

	ctx, cancel := context.WithCancel(context.Background())
	stop := startRunner(t, r, ctx, cancel, 2*time.Second)

	const wantCalls = 3 // the immediate call plus at least two delayed ticker ones
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < wantCalls {
		if time.Now().After(deadline) {
			t.Fatalf("only observed %d reaper ticks within the deadline, want at least %d", calls.Load(), wantCalls)
		}
		time.Sleep(time.Millisecond)
	}
	stop()

	after := obstest.HistogramSum(t, "jobs_wait_seconds", map[string]string{"kind": obs.JobKindReaper})
	delta := after - before

	// Each delayed tick after the first contributes roughly tickWork-
	// pollInterval of real wait; two such ticks alone clear 50ms even with
	// generous scheduling slack, while a mutant recording a hardcoded 0
	// leaves delta at exactly 0 regardless of how many ticks ran.
	const wantAtLeastSeconds = 0.05
	if delta < wantAtLeastSeconds {
		t.Fatalf("jobs_wait_seconds{kind=reaper} sum moved by only %vs over %d calls, want at least %vs: ObserveJobWait does not appear to be recording real timing", delta, calls.Load(), wantAtLeastSeconds)
	}
}

// TestOptionsRetentionFloorsAtOneDayStandalone pins jobs.Options.retention's
// own RetentionDays<1 floor directly against the method itself, with no
// path through config.Load. Every other test in this package (and every
// production call) supplies RetentionDays>=1 already validated by
// config.go's own, independent intMin floor, which is exactly why a mutant
// deleting this method's floor survived the full suite: nothing exercised
// the floor as this package's own, standalone safety net rather than as a
// property inherited from a caller that happens to already enforce it.
func TestOptionsRetentionFloorsAtOneDayStandalone(t *testing.T) {
	cases := []struct {
		name string
		days int
		want time.Duration
	}{
		{"zero", 0, 24 * time.Hour},
		{"negative", -30, 24 * time.Hour},
		{"exactly one", 1, 24 * time.Hour},
		{"thirty", 30, 30 * 24 * time.Hour},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Options{RetentionDays: c.days}.retention()
			if got != c.want {
				t.Fatalf("Options{RetentionDays: %d}.retention() = %v, want %v", c.days, got, c.want)
			}
		})
	}
}
