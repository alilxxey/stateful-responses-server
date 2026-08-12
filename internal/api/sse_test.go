package api

import (
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// TestTerminationReasonMatchesObsConstants pins the private mapping
// terminationReason performs against obs's own Termination* constants,
// including the default branch: a future EventResponse* addition that
// forgets to extend this switch falls through to TerminationUnknown rather
// than silently reusing one of the other three.
func TestTerminationReasonMatchesObsConstants(t *testing.T) {
	cases := []struct {
		name      string
		eventType string
		want      string
	}{
		{"completed", translate.EventResponseCompleted, obs.TerminationCompleted},
		{"failed", translate.EventResponseFailed, obs.TerminationFailed},
		{"incomplete", translate.EventResponseIncomplete, obs.TerminationIncomplete},
		{"unrecognised", "response.something_new", obs.TerminationUnknown},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := terminationReason(c.eventType); got != c.want {
				t.Fatalf("terminationReason(%q) = %q, want %q", c.eventType, got, c.want)
			}
		})
	}
}

// TestEmitRecordsTerminationUnderObsConstant exercises the real path, not a
// copy of it: Emit is what internal/api actually calls in production, and
// this proves the metric it increments carries the same reason
// terminationReason and obs both name for that event, not merely that the
// two agree in isolation.
func TestEmitRecordsTerminationUnderObsConstant(t *testing.T) {
	cases := []struct {
		name      string
		eventType string
		reason    string
	}{
		{"completed", translate.EventResponseCompleted, obs.TerminationCompleted},
		{"failed", translate.EventResponseFailed, obs.TerminationFailed},
		{"incomplete", translate.EventResponseIncomplete, obs.TerminationIncomplete},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			labels := map[string]string{"reason": c.reason}
			before := obstest.CounterValue(t, "stream_terminations_total", labels)

			e := NewEmitter(httptest.NewRecorder(), slog.Default())
			if err := e.Emit(c.eventType, 1, map[string]string{"ok": "true"}); err != nil {
				t.Fatalf("Emit(%s): %v", c.eventType, err)
			}

			after := obstest.CounterValue(t, "stream_terminations_total", labels)
			if after != before+1 {
				t.Fatalf("stream_terminations_total{reason=%s} = %v, want %v", c.reason, after, before+1)
			}
		})
	}
}
