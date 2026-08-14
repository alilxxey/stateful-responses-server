package api

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// TestStreamGateMiddlewareRecordsRejectedOverLimit exercises the real
// rejection path, not a copy of it: a request turned away by
// StreamGate.Middleware because the one slot is already held must record
// TerminationRejectedOverLimit specifically, not some other reason sharing
// the same label, and must never reach the wrapped handler at all.
func TestStreamGateMiddlewareRecordsRejectedOverLimit(t *testing.T) {
	gate := NewStreamGate(1)
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	holder := gate.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
	}))
	go holder.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	<-started

	labels := map[string]string{"reason": obs.TerminationRejectedOverLimit}
	before := obstest.CounterValue(t, "stream_terminations_total", labels)

	rejected := gate.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("wrapped handler ran, want the request rejected before reaching it: the one slot was already held")
	}))
	rec := httptest.NewRecorder()
	rejected.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusTooManyRequests)
	}

	after := obstest.CounterValue(t, "stream_terminations_total", labels)
	if after != before+1 {
		t.Fatalf("stream_terminations_total{reason=rejected_over_limit} = %v, want %v", after, before+1)
	}
}

// TestStreamGateActiveStreamsGaugeSettlesAtZeroUnderConcurrentReleases is
// M13/M21's own reproduction, reproduced the same shape the finding itself
// measured: workers concurrent acquires, then workers concurrent releases,
// released together off one barrier rather than each goroutine acquiring
// and releasing its own slot independently - interleaving unrelated
// acquire/release pairs rarely lands two Releases on top of each other,
// while every goroutine hitting Release at once reliably does. obs.
// ActiveStreams is the documented HPA scaling signal, "the same object the
// HPA scales on" per StreamGate's own doc comment, so a value that settles
// above the truth once a burst ends blocks a scale-down for as long as
// nothing else happens to correct it - on a pod that has just gone quiet,
// potentially forever. Before TryAcquire and Release published via
// Set(g.active.Add(...)), the Add was atomic but the Set that published it
// was a separate, unordered step: two concurrent Releases could compute 1
// and 0 and then publish them in the wrong order, leaving the gauge stuck
// at 1 with zero streams actually open. This requires the gauge to read
// exactly 0 at the one unambiguous moment every round: once every release
// goroutine has fully returned and the internal counter itself, g.active,
// already reads 0. -race does not catch this on its own (neither Add nor
// Set is individually racy; only their composition is wrong), which is why
// the assertion is a value check, not a race-detector run alone.
func TestStreamGateActiveStreamsGaugeSettlesAtZeroUnderConcurrentReleases(t *testing.T) {
	const rounds = 3000
	const workers = 64

	gate := NewStreamGate(0) // unbounded: this is about the gauge publish race, not the semaphore

	for round := 0; round < rounds; round++ {
		for i := 0; i < workers; i++ {
			if !gate.TryAcquire() {
				t.Fatalf("round %d: TryAcquire refused on an unbounded gate", round)
			}
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				<-start
				gate.Release()
			}()
		}
		close(start)
		wg.Wait()

		if active := gate.Active(); active != 0 {
			t.Fatalf("round %d: StreamGate's own internal counter = %d, want 0: the semaphore accounting itself is broken, not merely the gauge publish this test exists to check", round, active)
		}
		if got := obstest.GaugeValue(t, "active_streams", nil); got != 0 {
			t.Fatalf("round %d: active_streams gauge = %v, want exactly 0 with zero streams open and the internal counter already confirmed at 0: the gauge publish is not atomic with the count change", round, got)
		}
	}
}
