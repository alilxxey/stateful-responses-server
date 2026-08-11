package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// Terminating event types. Every stream ends with exactly one of them followed
// by the [DONE] sentinel; a stream that just stops is treated as a hard error
// by strict clients.
const (
	EventResponseCompleted  = "response.completed"
	EventResponseFailed     = "response.failed"
	EventResponseIncomplete = "response.incomplete"
	EventError              = "error"
)

var doneFrame = []byte("data: [DONE]\n\n")

// ErrStreamClosed is returned once the emitter has written [DONE].
var ErrStreamClosed = errors.New("sse: stream already closed")

// Emitter writes the Responses event stream. It emits both the SSE event field
// and the type inside the JSON payload, because deployed clients read one or
// the other and no single choice satisfies all of them.
type Emitter struct {
	w   http.ResponseWriter
	rc  *http.ResponseController
	log *slog.Logger

	started    bool
	terminated bool
	closed     bool
	lastSeq    int64
	startedAt  time.Time
	writeErr   error

	// WriteTimeout bounds a single frame write so a stalled client cannot hold
	// a stream slot forever.
	WriteTimeout time.Duration

	// FallbackPayload supplies the response object for the terminator the
	// emitter has to synthesise when a handler ends without emitting one.
	FallbackPayload any
}

func NewEmitter(w http.ResponseWriter, log *slog.Logger) *Emitter {
	if log == nil {
		log = slog.Default()
	}
	return &Emitter{
		w:            w,
		rc:           http.NewResponseController(w),
		log:          log,
		WriteTimeout: 30 * time.Second,
	}
}

// Start writes the SSE response headers and flushes them, so the client sees
// an open stream before the first upstream token arrives.
func (e *Emitter) Start() error {
	if e.started {
		return nil
	}
	h := e.w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache, no-store, must-revalidate")
	h.Set("Connection", "keep-alive")
	// Defeats proxy response buffering, which otherwise holds every event until
	// the stream ends.
	h.Set("X-Accel-Buffering", "no")

	e.w.WriteHeader(http.StatusOK)
	e.started = true
	e.startedAt = time.Now()
	return e.flush()
}

// LastSequence returns the highest sequence number written so far.
func (e *Emitter) LastSequence() int64 { return e.lastSeq }

// Terminated reports whether a terminating event has been written.
func (e *Emitter) Terminated() bool { return e.terminated }

// Emit writes one event. The sequence number comes from the caller because it
// is a durable cursor for stream resumption, not a per-pod counter.
func (e *Emitter) Emit(eventType string, seq int64, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("sse: marshal %s: %w", eventType, err)
	}
	return e.EmitRaw(eventType, seq, data)
}

// EmitRaw writes an event whose payload is already JSON. The payload must be a
// JSON object and must not carry its own type or sequence_number fields: the
// emitter owns both.
func (e *Emitter) EmitRaw(eventType string, seq int64, payload []byte) error {
	if e.closed {
		return ErrStreamClosed
	}
	if err := e.Start(); err != nil {
		return err
	}

	if seq <= e.lastSeq && e.lastSeq > 0 {
		// Monotonicity is what makes starting_after resumable, so repair it and
		// make the bug loud rather than silently shipping a broken cursor.
		e.log.Error("sse sequence number not monotonic",
			slog.String("event", eventType),
			slog.Int64("got", seq),
			slog.Int64("last", e.lastSeq),
		)
		seq = e.lastSeq + 1
	}

	frame, err := buildFrame(eventType, seq, payload)
	if err != nil {
		return err
	}
	if err := e.write(frame); err != nil {
		return err
	}

	e.lastSeq = seq
	obs.EventsEmittedTotal.WithLabelValues(eventType).Inc()

	switch eventType {
	case EventResponseCompleted, EventResponseFailed, EventResponseIncomplete:
		e.terminated = true
		obs.StreamTerminationsTotal.WithLabelValues(terminationReason(eventType)).Inc()
	}
	return nil
}

// Comment writes an SSE comment frame, used as a keepalive that no client
// parses as an event.
func (e *Emitter) Comment(text string) error {
	if e.closed {
		return ErrStreamClosed
	}
	if err := e.Start(); err != nil {
		return err
	}
	return e.write([]byte(": " + text + "\n\n"))
}

// Close finishes the stream. If the handler never emitted a terminator, one is
// synthesised so the client is never left waiting on a truncated stream.
func (e *Emitter) Close() error {
	if e.closed {
		return nil
	}

	if !e.terminated {
		obs.StreamsUnterminatedTotal.Inc()
		payload := e.FallbackPayload
		if payload == nil {
			payload = map[string]any{
				"error": map[string]any{
					"message": "The server closed the stream before it completed.",
					"type":    ErrorTypeServer,
					"code":    CodeServerError,
				},
			}
		}
		if err := e.Emit(EventResponseFailed, e.lastSeq+1, payload); err != nil {
			e.closed = true
			e.observeDuration()
			return err
		}
	}

	err := e.write(doneFrame)
	e.closed = true
	e.observeDuration()
	return err
}

// Err returns the first write error seen on the stream.
func (e *Emitter) Err() error { return e.writeErr }

func (e *Emitter) observeDuration() {
	if !e.startedAt.IsZero() {
		obs.StreamDurationSeconds.Observe(time.Since(e.startedAt).Seconds())
	}
}

func (e *Emitter) write(frame []byte) error {
	if e.writeErr != nil {
		return e.writeErr
	}
	if e.WriteTimeout > 0 {
		if err := e.rc.SetWriteDeadline(time.Now().Add(e.WriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
	}
	if _, err := e.w.Write(frame); err != nil {
		e.writeErr = err
		return err
	}
	return e.flush()
}

func (e *Emitter) flush() error {
	if err := e.rc.Flush(); err != nil {
		if errors.Is(err, http.ErrNotSupported) {
			return nil
		}
		e.writeErr = err
		return err
	}
	return nil
}

// buildFrame splices type and sequence_number into the payload object instead
// of decoding it, which keeps key order stable and costs one copy.
func buildFrame(eventType string, seq int64, payload []byte) ([]byte, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, payload); err != nil {
		return nil, fmt.Errorf("sse: payload for %s is not valid json: %w", eventType, err)
	}
	body := compact.Bytes()
	if len(body) < 2 || body[0] != '{' || body[len(body)-1] != '}' {
		return nil, fmt.Errorf("sse: payload for %s must be a json object", eventType)
	}

	typeJSON, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}

	var frame bytes.Buffer
	frame.Grow(len(body) + len(eventType) + 64)
	frame.WriteString("event: ")
	frame.WriteString(eventType)
	frame.WriteString("\ndata: ")
	frame.WriteString(`{"type":`)
	frame.Write(typeJSON)
	frame.WriteString(`,"sequence_number":`)
	frame.WriteString(strconv.FormatInt(seq, 10))
	if len(body) > 2 {
		frame.WriteByte(',')
		frame.Write(body[1 : len(body)-1])
	}
	frame.WriteString("}\n\n")
	return frame.Bytes(), nil
}

func terminationReason(eventType string) string {
	switch eventType {
	case EventResponseCompleted:
		return "completed"
	case EventResponseFailed:
		return "failed"
	case EventResponseIncomplete:
		return "incomplete"
	default:
		return "unknown"
	}
}
