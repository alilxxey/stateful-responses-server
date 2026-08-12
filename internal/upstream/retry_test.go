package upstream

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// TestStreamOpenRetrySucceedsThenTruncatesWithoutThirdCall proves the two
// retry mechanisms this package owns stay on their own side of the
// established/not-established line even chained back to back: a first
// attempt fails with a retryable 503 before any byte of a body ever
// existed, so retrying it is exactly what the policy is for; the retried
// attempt establishes and delivers two real frames; then the connection
// closes without the done marker. That third failure must never open a
// third connection, no matter how much retry budget remains, because by
// the time it is observed the two frames it did send have already reached
// the caller.
func TestStreamOpenRetrySucceedsThenTruncatesWithoutThirdCall(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"error":{"message":"down"}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		io.WriteString(w, "data: partial one\n\n")
		flusher.Flush()
		io.WriteString(w, "data: partial two\n\n")
		flusher.Flush()
	}))
	defer server.Close()

	stubBackoff(t)
	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 2 // budget for one more retry than this scenario should ever use
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if got := hits.Load(); got != 2 {
		t.Fatalf("upstream received %d requests establishing the stream, want exactly 2 (the failed 503 plus the retry that succeeded)", got)
	}

	if !st.Next() {
		t.Fatalf("Next() = false, want the first delivered frame; Err = %v", st.Err())
	}
	if !bytes.Equal(st.Data(), []byte("partial one")) {
		t.Fatalf("Data() = %q, want %q", st.Data(), "partial one")
	}
	if !st.Next() {
		t.Fatalf("Next() = false, want the second delivered frame; Err = %v", st.Err())
	}
	if !bytes.Equal(st.Data(), []byte("partial two")) {
		t.Fatalf("Data() = %q, want %q", st.Data(), "partial two")
	}
	if st.FirstByteAt().IsZero() {
		t.Fatal("FirstByteAt() is zero, want a real timestamp: two frames were delivered before the truncation")
	}

	if st.Next() {
		t.Fatal("Next() = true, want false: the server closed without the done marker")
	}
	if !errors.Is(st.Err(), ErrTruncated) {
		t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
	}

	if got := hits.Load(); got != 2 {
		t.Fatalf("upstream received %d requests total, want still exactly 2: the truncation discovered while draining an already-established stream must never open a third connection, however much retry budget remains", got)
	}
	if !slices.Equal(reasons, []string{"503", "truncated"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"503\" \"truncated\"]", reasons)
	}
}

// TestStreamMaxRetriesOneOnPermanentFailureIsTwoCalls pins MaxRetries'
// literal meaning against the streaming establishment loop, the same
// boundary chat_test.go's TestCompleteExhaustsRetriesAndReturnsLastError
// pins for Complete: a budget of one RETRY is two ATTEMPTS, not three and
// not one, when every attempt fails the same retryable way.
func TestStreamMaxRetriesOneOnPermanentFailureIsTwoCalls(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":{"message":"down"}}`))
	}))
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 1
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if err == nil {
		t.Fatal("Stream: got nil error, want the last classified failure")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.StatusCode != 503 {
		t.Errorf("StatusCode = %d, want 503", cerr.StatusCode)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("upstream received %d requests, want exactly 2 (the first attempt plus one retry, MaxRetries=1)", got)
	}
	if !slices.Equal(reasons, []string{"503", "503"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"503\" \"503\"]", reasons)
	}
	if !slices.Equal(*durations, []time.Duration{100 * time.Millisecond}) {
		t.Fatalf("sleepBackoff schedule = %v, want exactly one 100ms wait", *durations)
	}
}

// TestStreamZeroRetriesStillClassifiesRetryable is the distinction the
// retry loop's own "attempt >= MaxRetries || !IsRetryable" check depends
// on: MaxRetries=0 spends the whole budget on the first attempt, so a
// retryable failure still only ever produces one request, but the
// classification returned must still say retryable -- the caller is out of
// budget, not looking at a failure that was wrong to retry in the first
// place. Conflating the two would hide, from any caller inspecting
// IsRetryable on its own, that raising MaxRetries would actually have
// helped here.
func TestStreamZeroRetriesStillClassifiesRetryable(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":{"message":"down"}}`))
	}))
	defer server.Close()

	durations := stubBackoff(t)
	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if err == nil {
		t.Fatal("Stream: got nil error, want the classified 503")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("upstream received %d requests, want exactly 1: MaxRetries=0 leaves no budget for a second attempt", got)
	}
	if !IsRetryable(err) {
		t.Fatal("IsRetryable(err) = false, want true: a 503 is retryable by classification even though this call had no budget left to act on it")
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none: there is no budget left to wait for", *durations)
	}
}

// TestSleepBackoffCancelledContextAndAttemptTenCeiling pins sleepBackoff's
// two edge behaviours the retry loop leans on directly: a caller whose
// context has already ended must not be held for even the shortest real
// backoff step, and an attempt far past where the schedule's own doubling
// would otherwise keep growing must still request the fixed 2s ceiling.
func TestSleepBackoffCancelledContextAndAttemptTenCeiling(t *testing.T) {
	t.Run("cancelled_context_returns_immediately", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		start := time.Now()
		err := sleepBackoff(ctx, 0)
		elapsed := time.Since(start)

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("sleepBackoff error = %v, want context.Canceled", err)
		}
		if elapsed > 20*time.Millisecond {
			t.Fatalf("elapsed = %v, want well under the real 100ms attempt-0 backoff: a cancelled context must not be waited out", elapsed)
		}
	})

	t.Run("attempt_ten_stays_at_two_second_ceiling", func(t *testing.T) {
		durations := stubBackoff(t)
		if err := sleepBackoff(context.Background(), 10); err != nil {
			t.Fatalf("sleepBackoff(10): %v", err)
		}
		if !slices.Equal(*durations, []time.Duration{2 * time.Second}) {
			t.Fatalf("sleepBackoff(10) asked timeAfter for %v, want exactly [2s]: attempt 10 is far past the doubling schedule's own reach and must clamp to the ceiling, not exceed it", *durations)
		}
	})
}

// hijackedRawSSEServer hijacks the connection to send exactly raw as the
// SSE body -- no Content-Length, no chunked framing, so the client reads it
// close-delimited -- then ends the connection either with an ordinary FIN
// (reset false) or a hard RST via SetLinger(0) (reset true). Neither ending
// is the [DONE] sentinel or the blank-line contract a well-behaved upstream
// keeps. hits counts every request that actually reaches the handler; wrote
// is set only once raw has been handed to the kernel, so a caller can tell
// "the server genuinely attempted delivery" apart from "the handler never
// ran at all" (a hijack failure, a routing mistake, ...).
func hijackedRawSSEServer(t *testing.T, raw string, reset bool) (*httptest.Server, *atomic.Int64, *atomic.Bool) {
	t.Helper()
	var hits atomic.Int64
	var wrote atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("ResponseWriter does not support hijacking")
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
		buf.WriteString(raw)
		buf.Flush()
		wrote.Store(true)
		if reset {
			if tc, ok := conn.(*net.TCPConn); ok {
				tc.SetLinger(0)
			}
		}
	}))
	return srv, &hits, &wrote
}

// countingSSEServer is sseServer plus request/delivery instrumentation: how
// many requests actually reached the handler, and whether it genuinely
// attempted to write at least one byte before returning -- both needed to
// tell a scenario that actually exercised delivery apart from a test whose
// server-side setup silently never ran.
func countingSSEServer(t *testing.T, frames []string, done bool) (*httptest.Server, *atomic.Int64, *atomic.Bool) {
	t.Helper()
	var hits atomic.Int64
	var wrote atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("ResponseWriter does not support flushing")
			return
		}
		for _, f := range frames {
			io.WriteString(w, f)
			flusher.Flush()
			wrote.Store(true)
			time.Sleep(time.Millisecond)
		}
		if done {
			io.WriteString(w, "data: "+wireDoneMarker+"\n\n")
			flusher.Flush()
			wrote.Store(true)
		}
	}))
	return srv, &hits, &wrote
}

// countingStallingSSEServer is newStallingSSEServer plus a request counter:
// it sends firstFrame, then blocks forever, so it only ever answers one
// request no matter how the test that eventually gives up on it behaves.
func countingStallingSSEServer(t *testing.T, firstFrame string) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	stall := make(chan struct{})
	t.Cleanup(func() { close(stall) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("ResponseWriter does not support hijacking")
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 4096\r\n\r\n")
		buf.WriteString(firstFrame)
		buf.Flush()
		<-stall
	}))
	return srv, &hits
}

// TestStreamNeverReissuesRequestOnceA2xxResponseExists is the direct proof
// for the property the establishment loop's own doc comment describes but
// does not, by itself, guarantee against a future edit: once a 2xx response
// exists, the request is never re-issued, regardless of how many body
// bytes arrived before whatever failure is discovered afterward -- however
// it is discovered, however much retry budget remains. The upstream begins
// generating, and may already be billed for, output the instant it answers
// with a 2xx status line, before this package has read a single body byte
// and independent of whether any of that output ever actually reaches the
// client; a second request would both pay for that generation twice and
// hand the caller a duplicated event sequence starting over from nothing.
// Every subtest below leaves real retry budget unspent (MaxRetries well
// above zero) specifically so a violation would be free to use it -- a
// suite that only ran with MaxRetries=0 would prove nothing about this
// property, since no retry could happen regardless of what triggered it.
//
// headers_only_no_body_byte_still_forbids_retry is included, and pinned
// with the same exactness as the others, because the reasoning above never
// mentioned a body byte in the first place: it turns on the 2xx response
// existing, which is already true the instant the status line is read.
// The production code matches this exactly -- established is set before
// the body is ever touched, so the zero-byte and many-byte cases travel
// the identical, single code path, and there is no boundary here for a
// byte count to draw.
func TestStreamNeverReissuesRequestOnceA2xxResponseExists(t *testing.T) {
	t.Run("mid_frame_kill_no_complete_frame_ever_arrives", func(t *testing.T) {
		server, hits, wrote := hijackedRawSSEServer(t, "data: partial fr", false)
		defer server.Close()

		c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 3 })
		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		defer st.Close()

		if st.Next() {
			t.Fatal("Next() = true, want false: the connection died mid-line, no frame ever completed")
		}
		if !errors.Is(st.Err(), ErrTruncated) {
			t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
		}
		if IsRetryable(st.Err()) {
			t.Fatal("IsRetryable(Err()) = true, want false")
		}
		if !wrote.Load() {
			t.Fatal("server never reached its own write: this setup did not genuinely attempt delivery, so a passing assertion below would prove nothing")
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("upstream received %d requests, want exactly 1: a mid-frame kill must never reissue the request", got)
		}
	})

	t.Run("complete_frame_then_connection_reset", func(t *testing.T) {
		server, hits, wrote := hijackedRawSSEServer(t, "data: complete frame\n\ndata: pa", true)
		defer server.Close()

		c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 3 })
		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		defer st.Close()

		if !st.Next() {
			t.Fatalf("Next() = false, want the one complete frame sent before the reset; Err = %v", st.Err())
		}
		if !bytes.Equal(st.Data(), []byte("complete frame")) {
			t.Fatalf("Data() = %q, want %q", st.Data(), "complete frame")
		}
		if st.FirstByteAt().IsZero() {
			t.Fatal("FirstByteAt() is zero, want a real timestamp: a frame was genuinely delivered")
		}
		if !wrote.Load() {
			t.Fatal("server never reached its own write: this setup did not genuinely attempt delivery, so a passing assertion below would prove nothing")
		}

		if st.Next() {
			t.Fatal("Next() = true, want false: the connection was reset mid-way through the next frame")
		}
		if !errors.Is(st.Err(), ErrTruncated) {
			t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
		}
		if IsRetryable(st.Err()) {
			t.Fatal("IsRetryable(Err()) = true, want false")
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("upstream received %d requests, want exactly 1: a body read error arriving after a complete frame was already delivered must never reissue the request", got)
		}
	})

	t.Run("oversized_frame_after_established_2xx", func(t *testing.T) {
		frame := eventOfTotalSize(maxEventBytes + 1)
		server, hits, wrote := countingSSEServer(t, []string{frame}, false)
		defer server.Close()

		c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 3 })
		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		defer st.Close()

		if st.Next() {
			t.Fatal("Next() = true, want false: the frame exceeds maxEventBytes")
		}
		if !errors.Is(st.Err(), bufio.ErrTooLong) {
			t.Fatalf("errors.Is(Err(), bufio.ErrTooLong) = false, err = %v", st.Err())
		}
		if IsRetryable(st.Err()) {
			t.Fatal("IsRetryable(Err()) = true, want false")
		}
		if !wrote.Load() {
			t.Fatal("server never reached its own write: this setup did not genuinely attempt delivery, so a passing assertion below would prove nothing")
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("upstream received %d requests, want exactly 1: an oversized frame already streamed a megabyte-plus over the wire, it must never reissue the request", got)
		}
	})

	t.Run("context_cancelled_after_one_frame", func(t *testing.T) {
		server, hits := countingStallingSSEServer(t, "data: only frame\n\n")
		defer server.Close()

		c := newTestClient(t, server.URL+"/v1", func(o *Options) {
			o.MaxRetries = 3
			o.Timeout = 30 * time.Millisecond
		})
		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		defer st.Close()

		if !st.Next() {
			t.Fatalf("Next() = false, want the one frame sent before the stall; Err = %v", st.Err())
		}
		if !bytes.Equal(st.Data(), []byte("only frame")) {
			t.Fatalf("Data() = %q, want %q", st.Data(), "only frame")
		}
		if st.FirstByteAt().IsZero() {
			t.Fatal("FirstByteAt() is zero, want a real timestamp: a frame was genuinely delivered")
		}

		if st.Next() {
			t.Fatal("Next() = true, want false: the deadline must expire while the connection is stalled")
		}
		if !errors.Is(st.Err(), context.DeadlineExceeded) {
			t.Fatalf("errors.Is(Err(), context.DeadlineExceeded) = false, err = %v", st.Err())
		}
		if IsRetryable(st.Err()) {
			t.Fatal("IsRetryable(Err()) = true, want false")
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("upstream received %d requests, want exactly 1: a context cancellation arriving after a frame was already delivered must never reissue the request", got)
		}
	})

	t.Run("headers_only_no_body_byte_still_forbids_retry", func(t *testing.T) {
		server, hits, wrote := hijackedRawSSEServer(t, "", false)
		defer server.Close()

		c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 3 })
		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			t.Fatalf("Stream: %v, want establishment to succeed on a bare 2xx status line regardless of what the body ever delivers", err)
		}
		defer st.Close()

		if !wrote.Load() {
			t.Fatal("server never reached its own write: this setup did not genuinely attempt a response")
		}
		if st.Next() {
			t.Fatal("Next() = true, want false: the server sent no body at all")
		}
		if st.Err() == nil {
			t.Fatal("Err() = nil, want a classified failure for the empty body")
		}
		if IsRetryable(st.Err()) {
			t.Fatal("IsRetryable(Err()) = true, want false")
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("upstream received %d requests, want exactly 1: the 2xx status line already existed before the body ever failed to deliver anything, and that alone is enough to forbid reissuing the request", got)
		}
	})
}
