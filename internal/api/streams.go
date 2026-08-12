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
	obs.ActiveStreams.Set(float64(g.active.Add(1)))
	return true
}

func (g *StreamGate) Release() {
	obs.ActiveStreams.Set(float64(g.active.Add(-1)))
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

// Middleware admits a request only if a stream slot is free, answering 429
// otherwise. The slot is held for the whole handler, which for a stream is the
// whole stream.
func (g *StreamGate) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !g.TryAcquire() {
			obs.StreamTerminationsTotal.WithLabelValues(obs.TerminationRejectedOverLimit).Inc()
			writeTooManyStreams(w, "1")
			return
		}
		defer g.Release()
		next.ServeHTTP(w, r)
	})
}
