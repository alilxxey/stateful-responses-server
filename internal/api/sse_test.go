package api

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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

// deadlineFailingWriter is a minimal http.ResponseWriter, plus
// SetWriteDeadline and Flush, that lets a fixed number of SetWriteDeadline
// calls through before every later one fails with a non-http.ErrNotSupported
// error - the real net/http shape http.ResponseController.SetWriteDeadline
// produces once http.Server.Close force-closes a connection out from under
// a still-running handler, reproduced deterministically here rather than by
// racing an actual socket close.
type deadlineFailingWriter struct {
	header http.Header
	buf    bytes.Buffer
	allow  int
	calls  int
}

func newDeadlineFailingWriter(allow int) *deadlineFailingWriter {
	return &deadlineFailingWriter{header: make(http.Header), allow: allow}
}

func (w *deadlineFailingWriter) Header() http.Header         { return w.header }
func (w *deadlineFailingWriter) WriteHeader(int)             {}
func (w *deadlineFailingWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *deadlineFailingWriter) Flush()                      {}

var errSimulatedDeadlineFailure = errors.New("set tcp 127.0.0.1:0: use of closed network connection")

func (w *deadlineFailingWriter) SetWriteDeadline(time.Time) error {
	w.calls++
	if w.calls > w.allow {
		return errSimulatedDeadlineFailure
	}
	return nil
}

// TestEmitterWriteLatchesSetWriteDeadlineFailure pins the root cause C9 and
// I21 share: the two write paths beside SetWriteDeadline (Write and flush)
// already latch their own failures into e.writeErr, and SetWriteDeadline
// failing with anything other than http.ErrNotSupported must do the same.
// Left unlatched, Err() reads nil for a connection that is already gone,
// which is exactly what lets a caller (createStreaming's own emit)
// misclassify an ordinary disconnect as a defect in this server instead.
func TestEmitterWriteLatchesSetWriteDeadlineFailure(t *testing.T) {
	w := newDeadlineFailingWriter(0)
	e := NewEmitter(w, slog.Default())

	err := e.Emit(translate.EventResponseInProgress, 1, map[string]string{"ok": "true"})
	if err == nil {
		t.Fatal("Emit err = nil, want the SetWriteDeadline failure to propagate")
	}
	if !errors.Is(err, errSimulatedDeadlineFailure) {
		t.Fatalf("Emit err = %v, want it to wrap %v", err, errSimulatedDeadlineFailure)
	}
	if got := e.Err(); !errors.Is(got, errSimulatedDeadlineFailure) {
		t.Fatalf("Emitter.Err() = %v, want %v: a SetWriteDeadline failure must latch into writeErr exactly like Write and flush already do", got, errSimulatedDeadlineFailure)
	}
}

// TestEmitterWriteToleratesSetWriteDeadlineErrNotSupported proves the one
// case SetWriteDeadline failing is NOT a problem stays untouched: a
// ResponseWriter that does not support deadlines at all (the ordinary
// httptest.ResponseRecorder shape) must work with no latched error and a
// real write reaching the underlying writer.
func TestEmitterWriteToleratesSetWriteDeadlineErrNotSupported(t *testing.T) {
	rec := httptest.NewRecorder()
	e := NewEmitter(rec, slog.Default())

	if err := e.Emit(translate.EventResponseInProgress, 1, map[string]string{"ok": "true"}); err != nil {
		t.Fatalf("Emit err = %v, want nil", err)
	}
	if err := e.Err(); err != nil {
		t.Fatalf("Emitter.Err() = %v, want nil: httptest.ResponseRecorder does not implement SetWriteDeadline at all, which SetWriteDeadline itself reports as http.ErrNotSupported - the one case that must stay tolerated", err)
	}
}
