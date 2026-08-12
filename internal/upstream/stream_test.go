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
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// wireDoneMarker is the literal SSE done sentinel every server-side
// fixture in this file sends, spelled out independently of stream.go's own
// doneMarker constant. A fixture built from that constant instead would
// still "pass" even if its value silently drifted from the real
// OpenAI-compatible wire contract, since the fixture and the production
// check being compared would drift together; repeating the literal here is
// what keeps them two separate claims.
const wireDoneMarker = "[DONE]"

// sseServer writes each element of frames to the response body, flushed
// individually with a short real-time gap in between, then optionally
// appends wireDoneMarker before closing the connection normally. The gap
// is what keeps each flushed write landing as its own HTTP chunk (and, in
// practice, its own client-side read) instead of several getting bundled
// into one by the time the client gets around to reading — the mechanism
// every chunk-boundary test below depends on to control exactly where a
// read cuts, and the reason frames are NOT required to align with SSE
// frame boundaries at all: a caller can hand this a byte at a time, or a
// split that lands mid-line or mid-rune, to prove Next reconstructs the
// same logical events regardless.
func sseServer(t *testing.T, frames []string, done bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			time.Sleep(time.Millisecond)
		}
		if done {
			io.WriteString(w, "data: "+wireDoneMarker+"\n\n")
			flusher.Flush()
		}
	}))
}

// newStallingSSEServer sends valid headers and one complete SSE frame under
// a Content-Length far larger than what it actually writes, then blocks
// forever without sending more or closing the connection — the same
// technique chat_test.go's own newStallingBodyServer uses for the
// non-streaming path, reused here so the client's own context, not the
// peer's behaviour, is what ends the read.
func newStallingSSEServer(t *testing.T, firstFrame string) *httptest.Server {
	t.Helper()
	stall := make(chan struct{})
	t.Cleanup(func() { close(stall) })
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
}

// splitBytes cuts s into consecutive n-byte pieces (the last one shorter if
// len(s) is not a multiple of n), preserving byte order exactly. Used to
// build the most adversarial read granularity for a buffering bug: one
// byte per write, which never lets two logical events land in the same
// read.
func splitBytes(s string, n int) []string {
	b := []byte(s)
	out := make([]string, 0, (len(b)+n-1)/n)
	for len(b) > 0 {
		k := min(n, len(b))
		out = append(out, string(b[:k]))
		b = b[k:]
	}
	return out
}

// TestStreamRoundTripYieldsFramesVerbatimSkippingCommentsBlanksAndEmptyData
// pins the whole success shape at once, in order: a comment frame and a
// blank keepalive contribute nothing at all (sse.Read itself never yields
// either), a frame carrying only an "event:" field with no data line is
// skipped by Next (empty Data), a well-formed-looking data frame comes back
// byte for byte, and a frame whose data is deliberately not JSON at all
// ("not-json-at-all !!! {{", missing braces, stray punctuation) comes back
// exactly as sent too — proving Data never attempts to parse or validate
// what it hands back, only frames it. The full ordered sequence is
// compared, not a count or a presence check, so a mutation that dropped,
// reordered or substituted one of the two real frames would be caught.
func TestStreamRoundTripYieldsFramesVerbatimSkippingCommentsBlanksAndEmptyData(t *testing.T) {
	frames := []string{
		": keep-alive ping\n\n",
		"\n",
		"data: {\"id\":1}\n\n",
		"event: message\n\n",
		"data: not-json-at-all !!! {{\n\n",
	}
	server := sseServer(t, frames, true)
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{"stream":true}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	var got [][]byte
	for st.Next() {
		got = append(got, append([]byte(nil), st.Data()...))
	}

	want := [][]byte{
		[]byte(`{"id":1}`),
		[]byte("not-json-at-all !!! {{"),
	}
	if len(got) != len(want) {
		t.Fatalf("got %d frames %q, want %d frames %q", len(got), got, len(want), want)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("frame %d = %q, want %q", i, got[i], want[i])
		}
	}

	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil: the stream ended on the done marker", st.Err())
	}
	if st.FirstByteAt().IsZero() {
		t.Fatal("FirstByteAt() is zero, want a real timestamp: frames were delivered")
	}
}

// TestStreamRetriesTransientStatusBeforeEstablishingThenSucceeds proves the
// retry loop chat.go's Complete uses also governs establishing a Stream:
// the first attempt fails with a retryable 503, is retried once under the
// exact same backoff schedule, and the SECOND attempt's 2xx response is
// what a caller actually gets frames from — not merely that Stream
// eventually succeeds.
func TestStreamRetriesTransientStatusBeforeEstablishingThenSucceeds(t *testing.T) {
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
		io.WriteString(w, "data: hello\n\n")
		flusher.Flush()
		io.WriteString(w, "data: "+wireDoneMarker+"\n\n")
		flusher.Flush()
	}))
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 2
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if got := hits.Load(); got != 2 {
		t.Fatalf("server received %d requests, want exactly 2 (the failed attempt plus the retry that succeeded)", got)
	}
	if !slices.Equal(reasons, []string{"503"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"503\"]", reasons)
	}
	if !slices.Equal(*durations, []time.Duration{100 * time.Millisecond}) {
		t.Fatalf("sleepBackoff schedule = %v, want exactly one 100ms wait", *durations)
	}

	if !st.Next() {
		t.Fatalf("Next() = false, want the established stream's frame; Err = %v", st.Err())
	}
	if !bytes.Equal(st.Data(), []byte("hello")) {
		t.Fatalf("Data() = %q, want %q", st.Data(), "hello")
	}
	if st.Next() {
		t.Fatal("Next() = true, want false after the done marker")
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}
}

// TestStream401BeforeAnyFrameReturnsClassifiedErrorAndNilStream pins the
// shape a rejection arriving before any SSE frame at all must take: it
// must never even construct a *Stream, must classify like any other
// non-retryable status Classify already covers, and must not retry (401 is
// not in the retryable set). It also pins Stream's OnLatency parity with
// Complete: a call that never establishes a connection still has no
// *Stream to fire OnLatency from later, so Complete fires it directly from
// its own defer for an identical rejection, and Stream must do the same —
// exactly once, streaming true — rather than silently reporting zero
// observations for every failed establishment.
func TestStream401BeforeAnyFrameReturnsClassifiedErrorAndNilStream(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"error":{"message":"bad key","type":"authentication_error"}}`))
	}))
	defer server.Close()

	var reasons []string
	var latencyCalls int
	var gotStreaming bool
	var gotLatency time.Duration
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 2
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
		o.OnLatency = func(streaming bool, d time.Duration) {
			latencyCalls++
			gotStreaming = streaming
			gotLatency = d
		}
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if err == nil {
		t.Fatal("Stream: got nil error, want a classified 401")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.StatusCode != 401 {
		t.Errorf("StatusCode = %d, want 401", cerr.StatusCode)
	}
	if cerr.Code != "invalid_api_key" {
		t.Errorf("Code = %q, want %q", cerr.Code, "invalid_api_key")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server received %d requests, want exactly 1: 401 is not retryable", got)
	}
	if !slices.Equal(reasons, []string{"401"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"401\"]", reasons)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times, want exactly 1: a failed establishment must still report one observation, the same as Complete reports for an identical rejection", latencyCalls)
	}
	if !gotStreaming {
		t.Fatal("OnLatency streaming = false, want true: Stream is the streaming call path")
	}
	if gotLatency < 0 {
		t.Fatalf("OnLatency duration = %v, want >= 0", gotLatency)
	}
}

// TestStreamTransportErrorBeforeAnyResponseReturnsClassifiedErrorAndNilStream
// covers the branch none of the status-based tests reach: httpClient.Do
// itself failing (a dial error, here a closed local port) before any HTTP
// response exists at all, distinct from a 401/503 response arriving and
// then being classified by status. A dial failure ClassifyTransport cannot
// place in one of its named classes falls to its fail-open "connection"
// default, which is exactly what OnUnknownTransportError exists to
// surface — checked here alongside OnUpstreamError's own bounded label,
// the same pairing chat_test.go's TestCompleteUnknownTransportErrorIsReported
// pins for the non-streaming path.
func TestStreamTransportErrorBeforeAnyResponseReturnsClassifiedErrorAndNilStream(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	stubBackoff(t)
	var reasons []string
	var unknownErrs []error
	c := newTestClient(t, "http://"+addr+"/v1", func(o *Options) {
		o.MaxRetries = 0
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
		o.OnUnknownTransportError = func(err error) { unknownErrs = append(unknownErrs, err) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if err == nil {
		t.Fatal("Stream: got nil error, want a dial failure")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.Reason() != "connection" {
		t.Fatalf("Reason() = %q, want %q", cerr.Reason(), "connection")
	}
	if !slices.Equal(reasons, []string{"connection"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"connection\"]", reasons)
	}
	if len(unknownErrs) != 1 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 1", len(unknownErrs))
	}
	var opErr *net.OpError
	if !errors.As(unknownErrs[0], &opErr) {
		t.Fatalf("OnUnknownTransportError error = %v (%T), want it to unwrap to a *net.OpError dial failure", unknownErrs[0], unknownErrs[0])
	}
}

// TestStreamTransportErrorIsRetriedThenExhausted covers the branch none of
// the other transport-failure tests reach: a permanent dial failure
// retried through the successful-backoff-then-continue path (not merely
// failing immediately, and not cut short by the context expiring first),
// mirroring chat_test.go's TestCompleteTransportErrorIsRetriedThenExhausted.
func TestStreamTransportErrorIsRetriedThenExhausted(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	durations := stubBackoff(t)
	var reasons []string
	c := newTestClient(t, "http://"+addr+"/v1", func(o *Options) {
		o.MaxRetries = 2
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if !slices.Equal(reasons, []string{"connection", "connection", "connection"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want three \"connection\" entries (the first attempt plus two retries)", reasons)
	}
	if !slices.Equal(*durations, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}) {
		t.Fatalf("sleepBackoff schedule = %v, want two waits between three attempts", *durations)
	}
}

// TestStreamBackoffCancelledDuringHTTPStatusRetry covers the branch none of
// the status-retry tests above reach: the overall call deadline expiring
// WHILE sleepBackoff waits between attempts, on the HTTP-status retry path
// (mirrors chat_test.go's TestCompleteBackoffCancelledDuringHTTPStatusRetry
// for Stream's own copy of this loop). Timeout is short enough that it
// cannot survive sleepBackoff's real (unstubbed) 100ms wait after a fast
// 503, so a second attempt must never start.
func TestStreamBackoffCancelledDuringHTTPStatusRetry(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{}`))
	}))
	defer server.Close()

	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.Timeout = 30 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server received %d requests, want exactly 1: the deadline must expire during the backoff wait before a second attempt starts", got)
	}
	wantReasons := []string{"503", "timeout"}
	if !slices.Equal(reasons, wantReasons) {
		t.Fatalf("OnUpstreamError reasons = %v, want %v", reasons, wantReasons)
	}
}

// TestStreamBackoffCancelledDuringTransportRetry is
// TestStreamBackoffCancelledDuringHTTPStatusRetry's counterpart for the
// Do()-error retry path, mirroring chat_test.go's own
// TestCompleteBackoffCancelledDuringTransportRetry.
func TestStreamBackoffCancelledDuringTransportRetry(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	var reasons []string
	c := newTestClient(t, "http://"+addr+"/v1", func(o *Options) {
		o.Timeout = 30 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v", err)
	}
	wantReasons := []string{"connection", "timeout"}
	if !slices.Equal(reasons, wantReasons) {
		t.Fatalf("OnUpstreamError reasons = %v, want %v", reasons, wantReasons)
	}
}

// TestStreamMalformedEndpointFailsWithoutRetry exercises Stream's own copy
// of Complete's defensive fallback for newRequest failing to construct the
// *http.Request at all — unreachable through the public New constructor
// (which already validates the same endpoint shape), reached here only by
// building a *Client directly, the same technique chat_test.go's
// TestCompleteMalformedEndpointFailsWithoutRetry uses.
func TestStreamMalformedEndpointFailsWithoutRetry(t *testing.T) {
	durations := stubBackoff(t)
	var reasons []string
	c := &Client{
		httpClient: http.DefaultClient,
		opts: Options{
			MaxRetries:      3,
			OnUpstreamError: func(r string) { reasons = append(reasons, r) },
		},
		endpoint: "http://example.invalid/v1\x00bad",
	}

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if st != nil {
		t.Fatalf("Stream() = %v alongside an error, want a nil *Stream", st)
	}
	if err == nil {
		t.Fatal("Stream: got nil error, want a request-construction failure")
	}
	var cerr *Error
	if errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want a raw error, not *Error: a local construction failure is deliberately not classified", err, err)
	}
	if len(reasons) != 0 {
		t.Fatalf("OnUpstreamError reasons = %v, want none: a local construction failure is deliberately not metered", reasons)
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none", *durations)
	}
}

// TestStreamMissingDoneMarkerYieldsTruncatedNotRetryableAndCountsOnce pins
// the shape a stream that stops without the done marker must take: the two
// real frames the server does send still come back to the caller, in
// order, before Next reports the failure — a truncated stream still
// delivers what it managed to deliver, it does not discard it. errors.Is,
// Reason() and IsRetryable are all checked (not just "an error came
// back"), OnUpstreamError is asserted to fire exactly once with exactly
// "truncated", and a further Next call is checked to neither reclassify
// nor recount.
func TestStreamMissingDoneMarkerYieldsTruncatedNotRetryableAndCountsOnce(t *testing.T) {
	frames := []string{"data: partial one\n\n", "data: partial two\n\n"}
	server := sseServer(t, frames, false)
	defer server.Close()

	var reasons []string
	var unknownCount int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 2
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
		o.OnUnknownTransportError = func(error) { unknownCount++ }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	var got [][]byte
	for st.Next() {
		got = append(got, append([]byte(nil), st.Data()...))
	}
	want := [][]byte{[]byte("partial one"), []byte("partial two")}
	if len(got) != len(want) {
		t.Fatalf("got %d frames %q, want %d frames %q", len(got), got, len(want), want)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("frame %d = %q, want %q", i, got[i], want[i])
		}
	}

	if !errors.Is(st.Err(), ErrTruncated) {
		t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
	}
	var cerr *Error
	if !errors.As(st.Err(), &cerr) {
		t.Fatalf("Err() = %v (%T), want *Error", st.Err(), st.Err())
	}
	if cerr.Reason() != "truncated" {
		t.Fatalf("Reason() = %q, want %q", cerr.Reason(), "truncated")
	}
	if IsRetryable(st.Err()) {
		t.Fatal("IsRetryable(Err()) = true, want false: frames already reached the caller, resending would duplicate them")
	}
	if !slices.Equal(reasons, []string{"truncated"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want exactly [\"truncated\"]", reasons)
	}
	if unknownCount != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: ErrTruncated is a named reason, not the fail-open default", unknownCount)
	}

	if st.Next() {
		t.Fatal("Next() = true after already failing, want it to keep returning false")
	}
	if !slices.Equal(reasons, []string{"truncated"}) {
		t.Fatalf("OnUpstreamError reasons after a second Next() = %v, want still exactly [\"truncated\"]: a failure must be counted once, not once per Next call", reasons)
	}
}

// TestStreamCloseWithoutAnyFrameSkipsTTFT covers the truncation branch
// where nothing ever arrived at all (immediate close, no frames, no done
// marker): still classified ErrTruncated as usual, and OnLatency fires the
// moment Next itself classifies that failure (see fail's call to finish),
// not later from Close, while OnTTFT must never fire at all, since no
// time-to-first-byte ever happened.
func TestStreamCloseWithoutAnyFrameSkipsTTFT(t *testing.T) {
	server := sseServer(t, nil, false)
	defer server.Close()

	var ttftCalls int
	var latencyCalls int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.OnTTFT = func(time.Duration) { ttftCalls++ }
		o.OnLatency = func(bool, time.Duration) { latencyCalls++ }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if st.Next() {
		t.Fatal("Next() = true, want false: the server sent nothing")
	}
	if !errors.Is(st.Err(), ErrTruncated) {
		t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
	}
	if !st.FirstByteAt().IsZero() {
		t.Fatalf("FirstByteAt() = %v, want the zero Time: nothing ever arrived", st.FirstByteAt())
	}
	if ttftCalls != 0 {
		t.Fatalf("OnTTFT fired %d times once Next classified the failure, want 0: no frame ever arrived", ttftCalls)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times once Next classified the failure, want exactly 1", latencyCalls)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if ttftCalls != 0 {
		t.Fatalf("OnTTFT fired %d times after Close, want still 0", ttftCalls)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times after Close, want still exactly 1: Close must not re-report what Next already reported", latencyCalls)
	}
}

// TestStreamCloseIsIdempotentAndRecordsTTFTAndLatency pins Close's
// idempotency contract end to end, now that a successful stream's own
// latency observation fires the moment Next exhausts it (see finish), not
// whenever Close eventually runs: both callbacks are already at their
// final count of 1 by the time the draining loop returns, before Close is
// ever called, and TWO Close calls afterward (not merely "no panic" on
// the second) must not add a second observation of either. OnLatency's own
// duration is checked against OnTTFT's rather than only against zero,
// since a mutation that fed the same instant into both callbacks
// identically would still pass a bare ">= 0" check on each alone.
func TestStreamCloseIsIdempotentAndRecordsTTFTAndLatency(t *testing.T) {
	server := sseServer(t, []string{"data: only\n\n"}, true)
	defer server.Close()

	var ttftCalls int
	var gotTTFT time.Duration
	var latencyCalls int
	var gotStreaming bool
	var gotLatency time.Duration
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.OnTTFT = func(d time.Duration) { ttftCalls++; gotTTFT = d }
		o.OnLatency = func(streaming bool, d time.Duration) { latencyCalls++; gotStreaming = streaming; gotLatency = d }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if latencyCalls != 0 {
		t.Fatalf("OnLatency fired %d times before the stream was exhausted, want 0", latencyCalls)
	}
	for st.Next() {
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}

	if ttftCalls != 1 {
		t.Fatalf("OnTTFT fired %d times once the stream was exhausted, want exactly 1", ttftCalls)
	}
	if gotTTFT < 0 {
		t.Fatalf("OnTTFT duration = %v, want >= 0", gotTTFT)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times once the stream was exhausted, want exactly 1", latencyCalls)
	}
	if !gotStreaming {
		t.Fatal("OnLatency streaming = false, want true: Stream is the streaming call path")
	}
	if gotLatency < gotTTFT {
		t.Fatalf("OnLatency duration %v is shorter than OnTTFT duration %v, want the whole call to be at least as long as its own first byte", gotLatency, gotTTFT)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close: %v, want idempotent nil", err)
	}

	if ttftCalls != 1 {
		t.Fatalf("OnTTFT fired %d times after two Close calls, want still exactly 1: Close must not re-report what exhaustion already reported", ttftCalls)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times after two Close calls, want still exactly 1: Close must not re-report what exhaustion already reported", latencyCalls)
	}
}

// TestStreamLatencyObservedAtExhaustionNotInflatedByIdleBeforeClose is the
// direct proof for the property that motivates finish existing at all: a
// long idle between the stream's own exhaustion and whenever the caller
// gets around to calling Close must not inflate the reported duration,
// because OnLatency has already fired, with an already-fixed value,
// before that idle even begins.
func TestStreamLatencyObservedAtExhaustionNotInflatedByIdleBeforeClose(t *testing.T) {
	server := sseServer(t, []string{"data: only\n\n"}, true)
	defer server.Close()

	var latencyCalls int
	var gotLatency time.Duration
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.OnLatency = func(streaming bool, d time.Duration) { latencyCalls++; gotLatency = d }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for st.Next() {
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times at exhaustion, want exactly 1", latencyCalls)
	}
	observedAtExhaustion := gotLatency

	// The idle this test is pinning: nothing happens on the stream at all
	// between exhaustion and the caller finally calling Close.
	time.Sleep(150 * time.Millisecond)

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times total, want still exactly 1: Close must not add a second, inflated observation after a long idle", latencyCalls)
	}
	if gotLatency != observedAtExhaustion {
		t.Fatalf("OnLatency duration changed from %v (at exhaustion) to %v (after the idle and Close), want unchanged", observedAtExhaustion, gotLatency)
	}
	if gotLatency >= 100*time.Millisecond {
		t.Fatalf("OnLatency duration = %v, want well under the 150ms idle that followed exhaustion: the idle must not be included", gotLatency)
	}
}

// TestStreamCloseIsFallbackLatencyObservationWhenNeverExhausted covers
// finish's other call site: a stream Next has pulled one frame from, but
// that the caller abandons via Close before it is ever exhausted (the
// done marker never arrives, no failure is ever classified). OnLatency
// must still fire, exactly once, from Close itself — proving Close really
// is the fallback finish's own doc comment describes, not a path that
// only ever finds the work already done.
func TestStreamCloseIsFallbackLatencyObservationWhenNeverExhausted(t *testing.T) {
	server := newStallingSSEServer(t, "data: only frame\n\n")
	defer server.Close()

	var latencyCalls int
	var gotStreaming bool
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 0
		o.OnLatency = func(streaming bool, d time.Duration) { latencyCalls++; gotStreaming = streaming }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if !st.Next() {
		t.Fatalf("Next() = false, want the one frame sent before the stall; Err = %v", st.Err())
	}
	if latencyCalls != 0 {
		t.Fatalf("OnLatency fired %d times before the stream was ever exhausted, want 0: it has not ended yet", latencyCalls)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times after Close abandoned an unexhausted stream, want exactly 1: Close must be the fallback observation", latencyCalls)
	}
	if !gotStreaming {
		t.Fatal("OnLatency streaming = false, want true")
	}
}

// TestStreamContextDeadlineDuringReadReportsTimeoutNotTruncated is the
// third distinguishable ending Next's own doc comment names: the context
// expiring mid-read must never be mistaken for a plain unterminated body.
// One frame arrives well inside the deadline (proving Do succeeded and the
// SECOND Next call, not the first, is what actually blocks), then the
// server stalls forever; the deadline must expire during that read.
// errors.Is is checked in BOTH directions — present for
// context.DeadlineExceeded, explicitly absent for ErrTruncated — since a
// mutation that classified every Next failure as ErrTruncated regardless
// of cause would still make the positive check alone pass.
func TestStreamContextDeadlineDuringReadReportsTimeoutNotTruncated(t *testing.T) {
	server := newStallingSSEServer(t, "data: only frame\n\n")
	defer server.Close()

	var reasons []string
	var unknownCount int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.Timeout = 30 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
		o.OnUnknownTransportError = func(error) { unknownCount++ }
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
		t.Fatal("FirstByteAt() is zero, want a real timestamp: one frame did arrive")
	}

	if st.Next() {
		t.Fatal("Next() = true, want false: the deadline must expire while the connection is stalled")
	}
	if !errors.Is(st.Err(), context.DeadlineExceeded) {
		t.Fatalf("errors.Is(Err(), context.DeadlineExceeded) = false, err = %v", st.Err())
	}
	if errors.Is(st.Err(), ErrTruncated) {
		t.Fatal("errors.Is(Err(), ErrTruncated) = true, want false: a context deadline ending the read must never also read as a truncation")
	}
	var cerr *Error
	if !errors.As(st.Err(), &cerr) {
		t.Fatalf("Err() = %v (%T), want *Error", st.Err(), st.Err())
	}
	if cerr.Reason() != "timeout" {
		t.Fatalf("Reason() = %q, want %q", cerr.Reason(), "timeout")
	}
	if IsRetryable(st.Err()) {
		t.Fatal("IsRetryable(Err()) = true, want false")
	}
	if !slices.Equal(reasons, []string{"timeout"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"timeout\"], not [\"truncated\"]", reasons)
	}
	if unknownCount != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: context.DeadlineExceeded is a named transport class", unknownCount)
	}
}

// TestStreamOneByteAtATimeReconstructsFrameAndSkipsCommentAndBlank is the
// most adversarial split hazard: every single byte of the wire payload —
// including inside the comment line, the blank keepalive line, and the
// done marker itself — arrives as its own read. It never puts two logical
// events in one read, which is exactly what makes it useless for ordering
// bugs but merciless for any buffering bug that assumes a read boundary
// means anything.
func TestStreamOneByteAtATimeReconstructsFrameAndSkipsCommentAndBlank(t *testing.T) {
	raw := ": ping\n\ndata: hello\n\ndata: " + wireDoneMarker + "\n\n"
	frames := splitBytes(raw, 1)
	server := sseServer(t, frames, false)
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", nil)
	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the single data frame; Err = %v", st.Err())
	}
	if !bytes.Equal(st.Data(), []byte("hello")) {
		t.Fatalf("Data() = %q, want %q", st.Data(), "hello")
	}
	if st.Next() {
		t.Fatal("Next() = true, want false after the done marker")
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}
}

// TestStreamMiddleGranularitySplitsEventDataBoundaryAndUTF8Rune covers the
// granularity hazard #1 (one byte per read) is explicitly the WRONG tool
// for: a split that lands INSIDE a frame at two specific, deliberately
// chosen points rather than at every byte — between the "event:" line and
// its "data:" line, and between the two bytes of a multi-byte UTF-8 rune
// ('é', U+00E9, encoded 0xC3 0xA9) — reassembled into one frame across
// three reads.
func TestStreamMiddleGranularitySplitsEventDataBoundaryAndUTF8Rune(t *testing.T) {
	full := "event: message\ndata: héllo\n\ndata: " + wireDoneMarker + "\n\n"
	b := []byte(full)

	split1 := len("event: message\n") // ends the event line, right before the data line starts
	idx := split1 + len("data: h")    // the lead byte of 'é' (0xC3)
	split2 := idx + 1                 // cuts the two-byte rune between its own bytes

	frames := []string{
		string(b[:split1]),
		string(b[split1:split2]),
		string(b[split2:]),
	}

	server := sseServer(t, frames, false)
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", nil)
	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the reassembled frame; Err = %v", st.Err())
	}
	want := "héllo"
	if string(st.Data()) != want {
		t.Fatalf("Data() = %q, want %q: a rune split across two reads must reassemble intact", st.Data(), want)
	}
	if st.Next() {
		t.Fatal("Next() = true, want false after the done marker")
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}
}

// TestStreamFailClassifiesContextBeforeErrTruncated unit-tests the private
// classification Next relies on directly, for full coverage of its 2x2
// branch matrix (context live/dead crossed with the underlying read error
// nil/non-nil) without needing four separate real network races to force
// each combination deterministically. The two "dead ctx" cases are the
// ones that matter most here: both must report "canceled", NOT
// "truncated", proving the context check really does outrank ErrTruncated
// in this file's own classification regardless of whether a raw read error
// also happened to be present.
func TestStreamFailClassifiesContextBeforeErrTruncated(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	readErr := errors.New("connection reset by peer")

	cases := []struct {
		name       string
		ctx        context.Context
		raw        error
		wantReason string
	}{
		{"clean_exhaustion_live_ctx", context.Background(), nil, "truncated"},
		{"read_error_live_ctx", context.Background(), readErr, "truncated"},
		{"clean_exhaustion_dead_ctx", canceledCtx, nil, "canceled"},
		{"read_error_dead_ctx", canceledCtx, readErr, "canceled"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var reasons []string
			s := &Stream{ctx: c.ctx, opts: Options{OnUpstreamError: func(r string) { reasons = append(reasons, r) }}}
			s.fail(c.raw)

			var cerr *Error
			if !errors.As(s.err, &cerr) {
				t.Fatalf("s.err = %v (%T), want *Error", s.err, s.err)
			}
			if cerr.Reason() != c.wantReason {
				t.Fatalf("Reason() = %q, want %q", cerr.Reason(), c.wantReason)
			}

			if c.wantReason == "truncated" {
				if !errors.Is(s.err, ErrTruncated) {
					t.Fatal("errors.Is(s.err, ErrTruncated) = false, want true")
				}
				if errors.Is(s.err, context.Canceled) {
					t.Fatal("errors.Is(s.err, context.Canceled) = true, want false: the context was never actually dead here")
				}
			} else {
				if errors.Is(s.err, ErrTruncated) {
					t.Fatal("errors.Is(s.err, ErrTruncated) = true, want false: a context-caused ending must never also claim to be a truncation")
				}
				if !errors.Is(s.err, context.Canceled) {
					t.Fatal("errors.Is(s.err, context.Canceled) = false, want true")
				}
			}
			if c.raw != nil && !errors.Is(s.err, c.raw) {
				t.Fatal("errors.Is(s.err, raw) = false, want the underlying read error still reachable through Unwrap")
			}
			if !slices.Equal(reasons, []string{c.wantReason}) {
				t.Fatalf("OnUpstreamError reasons = %v, want [%q]", reasons, c.wantReason)
			}
		})
	}
}

// TestDoneMarkerIsWireLiteral pins doneMarker's own value against an
// independent literal, not against itself: every server-side fixture in
// this file already builds its own done signal from wireDoneMarker, a
// second literal repeated for exactly the same reason (see that constant's
// own doc comment), so this test and those fixtures together catch a
// change to either one drifting from the real OpenAI-compatible wire
// contract, rather than both silently agreeing with whatever the other one
// says.
func TestDoneMarkerIsWireLiteral(t *testing.T) {
	if doneMarker != "[DONE]" {
		t.Fatalf("doneMarker = %q, want %q", doneMarker, "[DONE]")
	}
}

// TestMaxEventBytesIsOneMebibyte pins the constant's own value against an
// independent literal: the two boundary tests below only exercise whatever
// maxEventBytes currently holds, so a change to that value alone would
// silently redefine what "at the limit" and "one byte over" mean to them
// without either test noticing.
func TestMaxEventBytesIsOneMebibyte(t *testing.T) {
	if maxEventBytes != 1048576 {
		t.Fatalf("maxEventBytes = %d, want %d (1 MiB)", maxEventBytes, 1048576)
	}
}

// eventOfTotalSize returns one SSE data frame — "data: " plus a payload of
// 'x' characters plus the terminating blank line — whose on-wire length is
// exactly total bytes.
func eventOfTotalSize(total int) string {
	const prefix = "data: "
	const suffix = "\n\n"
	return prefix + strings.Repeat("x", total-len(prefix)-len(suffix)) + suffix
}

// TestStreamFrameExactlyAtMaxEventBytesIsAccepted pins the boundary's
// accepting side: a frame whose full on-wire size equals maxEventBytes
// exactly must still be parsed and delivered, not treated as one byte too
// many.
func TestStreamFrameExactlyAtMaxEventBytesIsAccepted(t *testing.T) {
	frame := eventOfTotalSize(maxEventBytes)
	server := sseServer(t, []string{frame}, true)
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })
	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the at-limit frame accepted; Err = %v", st.Err())
	}
	wantLen := maxEventBytes - len("data: ") - len("\n\n")
	if got := len(st.Data()); got != wantLen {
		t.Fatalf("len(Data()) = %d, want %d", got, wantLen)
	}
	if st.Next() {
		t.Fatal("Next() = true, want false after the done marker")
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil", st.Err())
	}
}

// TestStreamFrameOneByteOverMaxEventBytesFailsAsFrameTooLarge pins the
// boundary's refusing side, and that refusal's own label: a frame one byte
// past maxEventBytes must fail, and that failure must be diagnosable as a
// sizing problem (reason "frame_too_large"), not folded into the same
// "truncated" bucket a genuinely unterminated stream reports under.
func TestStreamFrameOneByteOverMaxEventBytesFailsAsFrameTooLarge(t *testing.T) {
	frame := eventOfTotalSize(maxEventBytes + 1)
	server := sseServer(t, []string{frame}, false)
	defer server.Close()

	var reasons []string
	var unknownCount int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 0
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
		o.OnUnknownTransportError = func(error) { unknownCount++ }
	})
	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if st.Next() {
		t.Fatal("Next() = true, want false: the frame exceeds maxEventBytes")
	}
	if errors.Is(st.Err(), ErrTruncated) {
		t.Fatal("errors.Is(Err(), ErrTruncated) = true, want false: an oversized frame is a distinct condition from a truncated stream")
	}
	if !errors.Is(st.Err(), bufio.ErrTooLong) {
		t.Fatalf("errors.Is(Err(), bufio.ErrTooLong) = false, err = %v", st.Err())
	}
	var cerr *Error
	if !errors.As(st.Err(), &cerr) {
		t.Fatalf("Err() = %v (%T), want *Error", st.Err(), st.Err())
	}
	if cerr.Reason() != "frame_too_large" {
		t.Fatalf("Reason() = %q, want %q", cerr.Reason(), "frame_too_large")
	}
	if IsRetryable(st.Err()) {
		t.Fatal("IsRetryable(Err()) = true, want false")
	}
	if !slices.Equal(reasons, []string{"frame_too_large"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"frame_too_large\"]", reasons)
	}
	if unknownCount != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: frame_too_large is a named reason, not the fail-open default", unknownCount)
	}
}

// TestStreamCloseUnblocksAConcurrentlyBlockedNextWithoutRacing is the
// proof Close is actually safe to call from a different goroutine while a
// Next call on the same Stream is still blocked reading the network: one
// frame arrives before the server stalls forever, a second Next call is
// started on its own goroutine (so it blocks on the stalled read), and
// Close then runs concurrently with it from this goroutine. Both must
// return within the bound below rather than deadlock, and the blocked
// Next call must observe the cancellation Close triggers, not hang
// forever waiting for bytes that will never arrive.
func TestStreamCloseUnblocksAConcurrentlyBlockedNextWithoutRacing(t *testing.T) {
	server := newStallingSSEServer(t, "data: only frame\n\n")
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })
	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}

	if !st.Next() {
		t.Fatalf("Next() = false, want the one frame sent before the stall; Err = %v", st.Err())
	}

	nextDone := make(chan bool, 1)
	go func() {
		nextDone <- st.Next()
	}()

	// Gives the goroutine above a chance to actually enter the blocked
	// network read before Close races it. Close's own correctness does
	// not depend on this: the interleaving where Close instead wins the
	// race to run first is also exercised, incidentally, by every other
	// test in this file that calls Close after Next has already returned
	// false — this sleep is only what makes THIS run actually exercise
	// the concurrent-with-a-blocked-read case rather than a lucky
	// ordering that never does.
	time.Sleep(20 * time.Millisecond)

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- st.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close never returned: it must not block waiting on a Next call it is meant to unblock")
	}

	select {
	case got := <-nextDone:
		if got {
			t.Fatal("blocked Next() = true, want false: the server never sent a second frame")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Next() never returned after Close: Close must interrupt a Next call still reading the network")
	}

	if !errors.Is(st.Err(), context.Canceled) {
		t.Fatalf("errors.Is(Err(), context.Canceled) = false, err = %v", st.Err())
	}
}

// TestStreamConcurrentCloseCallsAreIdempotentAndRaceFree drives ten
// concurrent Close calls on the same, already-drained (and by now already
// exhausted, so already reported by finish) Stream: every call must
// return nil, and both callbacks must still have fired exactly once
// between all ten combined, not once per caller — whether that one firing
// already happened during the drain or is triggered by whichever Close
// call gets there first.
func TestStreamConcurrentCloseCallsAreIdempotentAndRaceFree(t *testing.T) {
	server := sseServer(t, []string{"data: only\n\n"}, true)
	defer server.Close()

	var ttftCalls atomic.Int32
	var latencyCalls atomic.Int32
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.OnTTFT = func(time.Duration) { ttftCalls.Add(1) }
		o.OnLatency = func(bool, time.Duration) { latencyCalls.Add(1) }
	})

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for st.Next() {
	}

	const n = 10
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = st.Close()
		}(i)
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("Close() call %d = %v, want nil", i, e)
		}
	}
	if got := ttftCalls.Load(); got != 1 {
		t.Fatalf("OnTTFT fired %d times across %d concurrent Close calls, want exactly 1", got, n)
	}
	if got := latencyCalls.Load(); got != 1 {
		t.Fatalf("OnLatency fired %d times across %d concurrent Close calls, want exactly 1", got, n)
	}
}

// closeCountingBody wraps a response body, counting how many times Close
// is actually invoked on it — a direct, timing-independent signal for "did
// Close call resp.Body.Close()", unlike inferring it from a subsequent
// Read's error: a body that already reached EOF on its own returns that
// same EOF from Read whether or not Close was ever separately called on
// it, so Read-after-Close cannot tell the two apart for a stream that
// completed normally.
type closeCountingBody struct {
	io.ReadCloser
	closed *atomic.Int64
}

func (b *closeCountingBody) Close() error {
	b.closed.Add(1)
	return b.ReadCloser.Close()
}

// closeCountingTransport performs a real round trip through rt, then wraps
// the response body in closeCountingBody so Close calls on it can be
// counted.
type closeCountingTransport struct {
	rt     http.RoundTripper
	closed *atomic.Int64
}

func (t *closeCountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.rt.RoundTrip(req)
	if err != nil || resp == nil {
		return resp, err
	}
	resp.Body = &closeCountingBody{ReadCloser: resp.Body, closed: t.closed}
	return resp, nil
}

// TestStreamCloseClosesResponseBody pins the resource-safety half of
// Close's own contract no earlier test in this file exercised: the
// underlying response body is actually closed, exactly once, measured
// directly by counting Close calls on it through a wrapping RoundTripper.
func TestStreamCloseClosesResponseBody(t *testing.T) {
	server := sseServer(t, []string{"data: only\n\n"}, true)
	defer server.Close()

	var closed atomic.Int64
	c := &Client{
		httpClient: &http.Client{Transport: &closeCountingTransport{rt: http.DefaultTransport, closed: &closed}},
		opts:       Options{MaxRetries: 0},
		endpoint:   server.URL + "/v1/chat/completions",
	}

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for st.Next() {
	}
	if got := closed.Load(); got != 0 {
		t.Fatalf("response body Close count = %d before Close, want 0", got)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := closed.Load(); got != 1 {
		t.Fatalf("response body Close count = %d after Close, want exactly 1", got)
	}
}

// panicOnCloseBody's Close panics instead of returning an error, standing
// in for a body implementation that fails catastrophically rather than
// gracefully — exactly the shape that exposes whether pullMu's own unlock
// survives a panic partway through Close's locked section.
type panicOnCloseBody struct {
	io.ReadCloser
}

func (b *panicOnCloseBody) Close() error {
	panic("simulated panic from Body.Close")
}

type panicOnCloseTransport struct {
	rt http.RoundTripper
}

func (t *panicOnCloseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.rt.RoundTrip(req)
	if err != nil || resp == nil {
		return resp, err
	}
	resp.Body = &panicOnCloseBody{ReadCloser: resp.Body}
	return resp, nil
}

// TestStreamClosePanicDoesNotWedgePullMu pins the one nit an explicit,
// non-deferred pullMu.Unlock would leave open: Close's own resp.Body.Close
// call panicking must not skip the unlock, or every later Next or Close
// call on this same Stream would block on that lock forever, with
// closeOnce already spent and nothing left able to run the cleanup that
// would otherwise release it. The stream is deliberately left mid-flight
// (one frame pulled, not drained to the done marker) before the panicking
// Close, since an already-exhausted stream's own Next would return early
// on its completed guard without ever touching pullMu at all, proving
// nothing about the lock itself.
func TestStreamClosePanicDoesNotWedgePullMu(t *testing.T) {
	server := newStallingSSEServer(t, "data: only frame\n\n")
	defer server.Close()

	c := &Client{
		httpClient: &http.Client{Transport: &panicOnCloseTransport{rt: http.DefaultTransport}},
		opts:       Options{MaxRetries: 0},
		endpoint:   server.URL + "/v1/chat/completions",
	}

	st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if !st.Next() {
		t.Fatalf("Next() = false, want the one frame sent before the stall; Err = %v", st.Err())
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("Close did not panic, want the simulated Body.Close panic to propagate")
			}
		}()
		st.Close()
	}()

	done := make(chan bool, 1)
	go func() {
		done <- st.Next()
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Next never returned after a panic inside Close: pullMu must not stay locked across that panic")
	}
}

// goroutineCount lets already-finished goroutines actually unwind before
// counting, so this test is sensitive to whether this package itself
// leaked a goroutine rather than to how quickly the runtime happens to
// reclaim ones that already exited.
func goroutineCount(t *testing.T) int {
	t.Helper()
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	return runtime.NumGoroutine()
}

// TestStreamCloseReleasesPullIteratorGoroutine pins the other resource-
// safety half of Close's contract: sse.Read's own pull iterator runs on a
// goroutine that iter.Pull2 parks between calls, not one that exits on its
// own just because the caller stops asking for more — a stream Next has
// pulled only one frame from is still parked mid-sequence, waiting for a
// call that will never come unless something ends it explicitly. Twenty
// streams, each read once and then closed without being drained to
// completion, must not leave the process holding onto goroutines those
// streams no longer need. Each iteration also closes its own Client, so
// pooled idle-connection goroutines — an unrelated cost of opening twenty
// separate Clients rather than of anything this package leaks — settle out
// before the final count, isolating the measurement to the pull iterator
// this test actually targets.
func TestStreamCloseReleasesPullIteratorGoroutine(t *testing.T) {
	const n = 20
	before := goroutineCount(t)

	for i := 0; i < n; i++ {
		server := sseServer(t, []string{"data: hello\n\n"}, true)
		c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })

		st, err := c.Stream(context.Background(), ChatOptions{Body: []byte(`{}`)})
		if err != nil {
			server.Close()
			t.Fatalf("Stream: %v", err)
		}
		if !st.Next() {
			server.Close()
			t.Fatalf("Next() = false, want one frame before the done marker; Err = %v", st.Err())
		}
		if err := st.Close(); err != nil {
			server.Close()
			t.Fatalf("Close: %v", err)
		}
		c.Close()
		server.Close()
	}

	after := goroutineCount(t)
	if after > before+5 {
		t.Fatalf("goroutine count grew from %d to %d after %d closed-but-not-fully-drained streams, want it back near baseline", before, after, n)
	}
}
