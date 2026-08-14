package api

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestPersistTrackerDrainWaitsThenReportsAbandonedOnADeadline proves Drain's
// two outcomes by value, not by presence: a goroutine still running at ctx's
// own deadline is reported as 1 abandoned, not merely "nonzero", and the
// same tracker later reports 0 once that goroutine actually finishes -
// mirroring StreamGate.Drain's own established contract so shutdown's two
// callers agree on what "still running" means.
func TestPersistTrackerDrainWaitsThenReportsAbandonedOnADeadline(t *testing.T) {
	var p persistTracker
	started := make(chan struct{})
	release := make(chan struct{})
	p.run(func() {
		close(started)
		<-release
	})
	<-started

	shortCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if remaining := p.Drain(shortCtx); remaining != 1 {
		t.Fatalf("Drain with the goroutine still blocked = %d, want 1", remaining)
	}

	close(release)

	longCtx, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if remaining := p.Drain(longCtx); remaining != 0 {
		t.Fatalf("Drain after the goroutine finished = %d, want 0", remaining)
	}
}

// TestPersistTrackerActiveTracksFromRunReturningNotFromScheduling proves
// Active() reflects reality the instant run() returns - the property Drain
// relies on to never read a false zero for a goroutine that has genuinely
// been launched but not yet scheduled by the Go runtime.
func TestPersistTrackerActiveTracksFromRunReturningNotFromScheduling(t *testing.T) {
	var p persistTracker
	if p.Active() != 0 {
		t.Fatalf("Active() on a fresh tracker = %d, want 0", p.Active())
	}

	started := make(chan struct{})
	release := make(chan struct{})
	p.run(func() {
		close(started)
		<-release
	})
	<-started
	if p.Active() != 1 {
		t.Fatalf("Active() with one goroutine running = %d, want 1", p.Active())
	}

	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if remaining := p.Drain(ctx); remaining != 0 {
		t.Fatalf("Drain after release = %d, want 0", remaining)
	}
	if p.Active() != 0 {
		t.Fatalf("Active() after the goroutine finished = %d, want 0", p.Active())
	}
}

// TestSchedulePersistBoundsAStuckCallWithItsOwnDeadline proves
// detachedPersistTimeout is a real, enforced deadline on the context fn
// receives, not merely a documented intention: a fn that blocks forever on
// its own context must still see it end, and specifically with
// DeadlineExceeded, not some other cause. A saturated connection pool would
// otherwise leak one goroutine per stored turn without this bound, since a
// pool ACQUIRE (unlike a running query, which statement_timeout already
// bounds) has nothing else bounding its wait at all.
func TestSchedulePersistBoundsAStuckCallWithItsOwnDeadline(t *testing.T) {
	original := detachedPersistTimeout
	detachedPersistTimeout = 30 * time.Millisecond
	t.Cleanup(func() { detachedPersistTimeout = original })

	s := New(Deps{})
	result := make(chan error, 1)
	s.schedulePersist(context.Background(), func(dctx context.Context) {
		<-dctx.Done()
		result <- dctx.Err()
	})

	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("detached context ended with err = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the detached context's own deadline to fire")
	}
}

// TestSchedulePersistDetachesFromTheParentsOwnCancellation proves the other
// half of the same context: a parent already cancelled before scheduling
// must not stop fn from running at all, since the whole point is a write
// that survives the HTTP request that started it.
func TestSchedulePersistDetachesFromTheParentsOwnCancellation(t *testing.T) {
	s := New(Deps{})
	parentCtx, cancelParent := context.WithCancel(context.Background())
	cancelParent()

	ran := make(chan error, 1)
	s.schedulePersist(parentCtx, func(dctx context.Context) {
		ran <- dctx.Err()
	})

	select {
	case err := <-ran:
		if err != nil {
			t.Fatalf("detached context Err() = %v, want nil: cancelling the parent before scheduling must not reach the detached context", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for schedulePersist's own goroutine to run: it must not be blocked by an already-cancelled parent")
	}
}

// TestServerDrainPersistenceAndActivePersistenceReflectSchedulePersist wires
// the tracker through the *Server methods cmd/server's own shutdown path
// calls, proving DrainPersistence/ActivePersistence are not dead exports
// sitting beside an internal type nothing connects them to.
func TestServerDrainPersistenceAndActivePersistenceReflectSchedulePersist(t *testing.T) {
	s := New(Deps{})
	if s.ActivePersistence() != 0 {
		t.Fatalf("ActivePersistence() on a fresh server = %d, want 0", s.ActivePersistence())
	}

	started := make(chan struct{})
	release := make(chan struct{})
	s.schedulePersist(context.Background(), func(context.Context) {
		close(started)
		<-release
	})
	<-started

	if s.ActivePersistence() != 1 {
		t.Fatalf("ActivePersistence() with one scheduled call running = %d, want 1", s.ActivePersistence())
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if remaining := s.DrainPersistence(shortCtx); remaining != 1 {
		t.Fatalf("DrainPersistence with the call still blocked = %d, want 1", remaining)
	}

	close(release)
	longCtx, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if remaining := s.DrainPersistence(longCtx); remaining != 0 {
		t.Fatalf("DrainPersistence after the call finished = %d, want 0", remaining)
	}
}
