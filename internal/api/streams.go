package api

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// StreamGate caps concurrent streams per pod and lets shutdown wait for the
// ones in flight. It is the same object the HPA scales on: active streams, not
// CPU, is what a pod runs out of.
type StreamGate struct {
	sem    chan struct{}
	active atomic.Int64
}

func NewStreamGate(max int) *StreamGate {
	g := &StreamGate{}
	if max > 0 {
		g.sem = make(chan struct{}, max)
	}
	return g
}

// TryAcquire takes a slot without blocking.
func (g *StreamGate) TryAcquire() bool {
	if g.sem != nil {
		select {
		case g.sem <- struct{}{}:
		default:
			return false
		}
	}
	g.active.Add(1)
	// Inc, not Set(float64(g.active.Load())): a Set here would still be a
	// separate, unordered step from the Add above, so two concurrent
	// Releases could publish their own reads of g.active in the wrong
	// order and leave the gauge stuck above the truth (see Release's own
	// comment). Inc/Dec apply their own delta directly to the published
	// value, so the gauge's own total is the sum of every call regardless
	// of which order they land in - the same guarantee g.active's Add
	// already has, extended to what gets published.
	obs.ActiveStreams.Inc()
	return true
}

func (g *StreamGate) Release() {
	g.active.Add(-1)
	obs.ActiveStreams.Dec()
	if g.sem != nil {
		select {
		case <-g.sem:
		default:
		}
	}
}

func (g *StreamGate) Active() int64 { return g.active.Load() }

// Drain waits for in-flight streams to finish and returns how many were still
// running when the deadline expired. Those never reached a terminating event.
func (g *StreamGate) Drain(ctx context.Context) int64 {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		if remaining := g.active.Load(); remaining <= 0 {
			return 0
		}
		select {
		case <-ctx.Done():
			return g.active.Load()
		case <-ticker.C:
		}
	}
}

// TryAcquireOrReject takes a slot, or writes the 429 a caller that could not
// get one owes its client and reports false. This is the one place
// "rejected" is defined for this gate - the message, the status and the
// rejected_over_limit reason all live here once, so a caller acquiring
// inline (createResponse's own streaming branch) and Middleware below answer
// a rejection identically rather than keeping two copies of the same wire
// shape in step by convention.
func (g *StreamGate) TryAcquireOrReject(w http.ResponseWriter) bool {
	if g.TryAcquire() {
		return true
	}
	obs.StreamTerminationsTotal.WithLabelValues(obs.TerminationRejectedOverLimit).Inc()
	writeTooManyStreams(w, "1")
	return false
}

// Middleware admits a request only if a stream slot is free, answering 429
// otherwise. The slot is held for the whole handler, which for a stream is the
// whole stream. This is right only for a route that is UNAMBIGUOUSLY always a
// stream for every request it serves - router.go wires neither of this
// service's own routes through it today, for exactly that reason (see its own
// comment on why a route serving both shapes must acquire inside the
// handler instead), but it stays available, and covered by its own test,
// for the route that is.
func (g *StreamGate) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !g.TryAcquireOrReject(w) {
			return
		}
		defer g.Release()
		next.ServeHTTP(w, r)
	})
}
