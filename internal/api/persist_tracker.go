package api

import (
	"context"
	"sync/atomic"
	"time"
)

// detachedPersistTimeout bounds one detached persistence goroutine's own
// context, on top of stripping the request's cancellation. A pool's
// statement_timeout bounds a running query, never the wait to acquire a
// connection in the first place, so a saturated or wedged pool would
// otherwise leak one goroutine per stored turn, unbounded, with nothing left
// to hold it back once the client has already read its response. This is
// generous enough that no turn against a healthy pool should ever reach it.
// A var, not a const, so a test can shorten it and observe the deadline
// actually firing without waiting out a production-sized interval - the same
// technique cmd/server's own postgresRetryInterval uses.
var detachedPersistTimeout = 30 * time.Second

// persistTracker counts the goroutines createSync (and, once it exists, the
// streaming path) detaches to finish persisting a turn after its own HTTP
// handler has already returned. Nothing else in this process tracks that
// goroutine's lifetime: it is not a stream (StreamGate never sees it, by
// design - see StreamGate's own doc comment on what it bounds), and the
// handler that launched it is already gone by the time shutdown runs. Without
// this, a client already told "completed" can have that turn's row still
// in_progress the instant the store closes, for the reaper to later retire as
// failed - not a rare race, but the ordinary shape of every rollout, since
// the goroutine's own first write typically has not landed yet the moment the
// process starts shutting down.
type persistTracker struct {
	active    atomic.Int64
	scheduled atomic.Int64
}

// run launches fn as a tracked goroutine: active counts it from the instant
// this returns, not from whenever the goroutine happens to be scheduled, so a
// drain call that reads Active() immediately afterward never sees a false
// zero. scheduled increments in the same call and never decrements again,
// unlike active: a goroutine that finishes near-instantly (a store:false
// turn's own finishTurn, which returns before doing any real work) can drop
// active back to zero before a caller ever gets to observe it having been
// there at all, racing a check that only samples concurrency rather than
// counting events. scheduled has no such window - it is a monotonic count
// of how many times this method has ever been called - so a caller that
// wants to prove NO call happened at all, not merely "none happen to be
// running right now", reads Scheduled() instead of Active().
func (p *persistTracker) run(fn func()) {
	p.scheduled.Add(1)
	p.active.Add(1)
	go func() {
		defer p.active.Add(-1)
		fn()
	}()
}

// Active reports how many tracked goroutines are currently running.
func (p *persistTracker) Active() int64 { return p.active.Load() }

// Scheduled reports how many goroutines this tracker has ever launched,
// regardless of whether they have already finished. See run's own doc
// comment for why this, not Active, is the deterministic way to prove a
// call site never scheduled anything at all.
func (p *persistTracker) Scheduled() int64 { return p.scheduled.Load() }

// Drain waits for every tracked goroutine to finish or ctx to end, whichever
// comes first, and returns how many were still running at that point - the
// same shape StreamGate.Drain already established, so a caller waiting on
// both during shutdown reads one consistent kind of answer from either.
func (p *persistTracker) Drain(ctx context.Context) int64 {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		if remaining := p.active.Load(); remaining <= 0 {
			return 0
		}
		select {
		case <-ctx.Done():
			return p.active.Load()
		case <-ticker.C:
		}
	}
}

// schedulePersist detaches fn from ctx's own cancellation (the request that
// is about to return must not be able to cut a write short a moment later)
// while still bounding it: context.WithoutCancel alone strips cancellation
// without adding a replacement deadline, which is exactly the gap
// detachedPersistTimeout closes. fn is tracked by s.persist for the whole of
// this call, so DrainPersistence sees it from the instant schedulePersist
// returns.
func (s *Server) schedulePersist(ctx context.Context, fn func(context.Context)) {
	s.persist.run(func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedPersistTimeout)
		defer cancel()
		fn(dctx)
	})
}

// DrainPersistence waits for every in-flight detached persistence goroutine
// to finish, bounded by ctx, and reports how many were still running at the
// deadline - shutdown's own signal that a client already told "completed"
// may still read back in_progress until the reaper retires it.
func (s *Server) DrainPersistence(ctx context.Context) int64 {
	return s.persist.Drain(ctx)
}

// ActivePersistence reports how many detached persistence goroutines are
// currently running, for the same reason StreamGate.Active is exposed:
// visibility into shutdown's own starting point before Drain is called.
func (s *Server) ActivePersistence() int64 {
	return s.persist.Active()
}

// ScheduledPersistence reports how many detached persistence goroutines
// this server has ever scheduled, monotonically. See persistTracker.Scheduled's
// own doc comment for why a caller proving a code path never calls
// schedulePersist at all needs this rather than ActivePersistence.
func (s *Server) ScheduledPersistence() int64 {
	return s.persist.Scheduled()
}
