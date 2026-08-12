package api

import (
	"net/http"
	"net/http/httptest"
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
