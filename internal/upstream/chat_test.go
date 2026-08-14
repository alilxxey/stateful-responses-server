package upstream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestClient builds a Client against baseURL with defaults sized for a
// fast, deterministic test: two retries and a generous 5s timeout so a
// slow CI runner never trips the deadline tests care about accidentally.
// mutate, when non-nil, runs after the defaults are set and before New is
// called, so a test can override exactly the fields it cares about.
func newTestClient(t *testing.T, baseURL string, mutate func(*Options)) *Client {
	t.Helper()
	opts := Options{
		BaseURL:    baseURL,
		MaxRetries: 2,
		Timeout:    5 * time.Second,
	}
	if mutate != nil {
		mutate(&opts)
	}
	c, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// stubBackoff replaces timeAfter with a stand-in that fires immediately and
// records every duration it was asked to wait, restoring the real timer
// when the test ends. This is how every retry-driving test below avoids
// spending real wall time on sleepBackoff's schedule: the schedule itself
// is asserted from the recorded durations, never from how long the test
// took to run.
func stubBackoff(t *testing.T) *[]time.Duration {
	t.Helper()
	orig := timeAfter
	var got []time.Duration
	timeAfter = func(d time.Duration) <-chan time.Time {
		got = append(got, d)
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch
	}
	t.Cleanup(func() { timeAfter = orig })
	return &got
}

// assertJitteredSchedule checks that got - the exact durations sleepBackoff
// asked timeAfter for - has the same length as base (backoffDuration's own
// unjittered schedule) and that each entry falls inside [base[i]/2, base[i]],
// the range jitter can produce. Asserting a range here, not equality, is
// what lets every test below survive jitter deterministically instead of
// occasionally flaking on whichever sample the RNG picked; the schedule
// itself is still pinned exactly by TestBackoffDurationSchedule, which
// calls backoffDuration directly and never sees jitter at all.
func assertJitteredSchedule(t *testing.T, got, base []time.Duration) {
	t.Helper()
	if len(got) != len(base) {
		t.Fatalf("sleepBackoff schedule length = %d, want %d (got %v, unjittered schedule %v)", len(got), len(base), got, base)
	}
	for i, b := range base {
		lo := b / 2
		if got[i] < lo || got[i] > b {
			t.Fatalf("sleepBackoff schedule[%d] = %v, want within [%v, %v] (jitter around backoffDuration(%d)=%v)", i, got[i], lo, b, i, b)
		}
	}
}

// TestCompleteRoundTripPassthrough exercises one successful call end to
// end against a real HTTP server: the request lands on /v1/chat/completions
// with Accept: application/json, the caller's bearer is forwarded as-is
// (passthrough mode, the zero-value APIKeyMode), the request body reaches
// the server unchanged, and the response body comes back from Complete
// unchanged too. Both bodies are asserted byte for byte against a literal
// carrying deliberately non-canonical JSON (mixed whitespace, an escaped
// quote, a non-ASCII character) — a passthrough that decoded and
// re-encoded either side would still look "the same" under a loose
// key-presence check but would fail this byte comparison.
func TestCompleteRoundTripPassthrough(t *testing.T) {
	const bearer = "user-bearer-héllo-9f3c"
	reqBody := []byte(`{"model":"test-model","messages":[{"role":"user","content":"héllo \"world\""}]}`)
	wantRespBody := []byte("{\n  \"id\": \"chatcmpl-abc123\",\n  \"choices\": [ ]\n}\n")

	var gotMethod, gotPath, gotAccept, gotAuth string
	var gotReqBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAccept = r.Header.Get("Accept")
		gotAuth = r.Header.Get("Authorization")
		gotReqBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		w.Write(wantRespBody)
	}))
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", nil)
	got, err := c.Complete(context.Background(), ChatOptions{Bearer: bearer, Body: reqBody})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %q, want %q", gotMethod, http.MethodPost)
	}
	if gotPath != "/v1/chat/completions" {
		t.Errorf("path = %q, want %q", gotPath, "/v1/chat/completions")
	}
	if gotAccept != "application/json" {
		t.Errorf("Accept = %q, want %q", gotAccept, "application/json")
	}
	wantAuth := "Bearer " + bearer
	if gotAuth != wantAuth {
		t.Errorf("Authorization = %q, want %q", gotAuth, wantAuth)
	}
	if !bytes.Equal(gotReqBody, reqBody) {
		t.Errorf("request body = %q, want %q", gotReqBody, reqBody)
	}
	if !bytes.Equal(got, wantRespBody) {
		t.Errorf("response body = %q, want %q byte for byte (must not be decoded and re-encoded)", got, wantRespBody)
	}
}

// TestCompleteStaticKeyOverridesCallerBearer configures APIKeyMode static
// and gives Complete a caller bearer that must never reach the wire, then
// checks the server actually receives the configured service credential
// instead. It also pins OnLatency: fired exactly once, with streaming
// asserted false (Complete is the non-streaming path); the duration itself
// is real wall time, so it cannot be pinned to an exact value, but it must
// be strictly positive - a client that always reports 0 for this call's
// latency is exactly the regression the histogram behind OnLatency exists
// to catch, and 0 is not a value a real round trip over a live socket ever
// actually produces.
func TestCompleteStaticKeyOverridesCallerBearer(t *testing.T) {
	const serviceKey = "svc-static-key-77"
	const callerBearer = "caller-supplied-should-be-ignored"

	var gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	var latencyCalls int
	var gotStreaming bool
	var gotLatency time.Duration
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.APIKeyMode = APIKeyStatic
		o.APIKey = serviceKey
		o.OnLatency = func(streaming bool, d time.Duration) {
			latencyCalls++
			gotStreaming = streaming
			gotLatency = d
		}
	})

	if _, err := c.Complete(context.Background(), ChatOptions{Bearer: callerBearer, Body: []byte(`{}`)}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	wantAuth := "Bearer " + serviceKey
	if gotAuth != wantAuth {
		t.Fatalf("Authorization = %q, want %q: static mode must present the service key, not the caller's bearer", gotAuth, wantAuth)
	}
	if latencyCalls != 1 {
		t.Fatalf("OnLatency fired %d times, want 1", latencyCalls)
	}
	if gotStreaming != false {
		t.Fatalf("OnLatency streaming = %v, want false: Complete is the non-streaming call path", gotStreaming)
	}
	if gotLatency <= 0 {
		t.Fatalf("OnLatency duration = %v, want > 0: a real round trip to server took measurable wall time, and a client that always reports 0 must fail this", gotLatency)
	}
}

// TestCompleteRetriesTwo429sThenSucceeds asserts the two-failures-then-a-
// success scenario as a full payload rather than spot-checked: exactly
// three requests reach
// the server, in order 429, 429, 200; OnUpstreamError fires exactly twice
// with reason "429" each time, in that order (the final success never
// reports a reason, since it never fails); OnUnknownTransportError never
// fires (429 is an HTTP-status classification, which never touches
// ClassifyTransport's fail-open default at all); and sleepBackoff's
// recorded schedule is exactly the two waits a two-retry sequence takes
// (100ms then 200ms), captured without spending any real time on them.
func TestCompleteRetriesTwo429sThenSucceeds(t *testing.T) {
	reqBody := []byte(`{"model":"test-model","n":1,"messages":[{"role":"user","content":"retry me"}]}`)
	wantRespBody := []byte(`{"id":"chatcmpl-final","choices":[]}`)
	rateLimitBody := []byte(`{"error":{"message":"slow down","type":"rate_limit_error"}}`)

	var hits atomic.Int64
	var mu sync.Mutex
	var gotReqBodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotReqBodies = append(gotReqBodies, b)
		mu.Unlock()
		if n <= 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write(rateLimitBody)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write(wantRespBody)
	}))
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	var unknownCount int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 2
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
		o.OnUnknownTransportError = func(error) { unknownCount++ }
	})

	got, err := c.Complete(context.Background(), ChatOptions{Body: reqBody})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if !bytes.Equal(got, wantRespBody) {
		t.Fatalf("response body = %q, want %q", got, wantRespBody)
	}
	if got := hits.Load(); got != 3 {
		t.Fatalf("server received %d requests, want exactly 3 (two failed attempts plus the success)", got)
	}
	mu.Lock()
	gotBodiesCopy := append([][]byte(nil), gotReqBodies...)
	mu.Unlock()
	if len(gotBodiesCopy) != 3 {
		t.Fatalf("captured %d request bodies, want 3", len(gotBodiesCopy))
	}
	for i, b := range gotBodiesCopy {
		if !bytes.Equal(b, reqBody) {
			t.Fatalf("attempt %d request body = %q, want %q: a retry must resend the exact same bytes, not an empty or truncated body", i, b, reqBody)
		}
	}
	wantReasons := []string{"429", "429"}
	if !slices.Equal(reasons, wantReasons) {
		t.Fatalf("OnUpstreamError reasons = %v, want %v in that order", reasons, wantReasons)
	}
	if unknownCount != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: a 429 is a named HTTP-status classification, never the transport fail-open default", unknownCount)
	}
	assertJitteredSchedule(t, *durations, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond})
}

// TestCompleteExhaustsRetriesAndReturnsLastError pins the loop's other
// boundary: MaxRetries bounds the number of RETRIES, not attempts, so
// MaxRetries=1 must produce exactly 2 calls (the first attempt plus one
// retry) when every response keeps failing, then return that second
// failure rather than looping again or returning the first one. An
// off-by-one on the "attempt >= MaxRetries" check would show up here as
// either 1 or 3 requests instead of 2.
func TestCompleteExhaustsRetriesAndReturnsLastError(t *testing.T) {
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
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want the last classified failure")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.StatusCode != 503 {
		t.Errorf("StatusCode = %d, want 503", cerr.StatusCode)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("server received %d requests, want exactly 2 (the first attempt plus one retry, MaxRetries=1)", got)
	}
	if !slices.Equal(reasons, []string{"503", "503"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"503\" \"503\"]", reasons)
	}
	assertJitteredSchedule(t, *durations, []time.Duration{100 * time.Millisecond})
}

// TestCompleteBadRequestIsNotRetried asserts the full shape of a
// non-retryable HTTP failure: exactly one request reaches the server, the
// returned error is an *Error carrying literal, independently-typed
// expectations (not references to the codeInvalidRequest/typeInvalidRequest
// symbols that classifyStatus itself uses, so a drift in either symbol
// would actually be caught here instead of trivially agreeing with
// itself), and no backoff wait is ever scheduled.
func TestCompleteBadRequestIsNotRetried(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error":{"message":"bad shape","type":"invalid_request_error"}}`))
	}))
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want a classified 400")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.StatusCode != 400 {
		t.Errorf("StatusCode = %d, want 400", cerr.StatusCode)
	}
	if cerr.Code != "invalid_request_error" {
		t.Errorf("Code = %q, want %q", cerr.Code, "invalid_request_error")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server received %d requests, want exactly 1: 400 is not retryable", got)
	}
	if !slices.Equal(reasons, []string{"400"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"400\"]", reasons)
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none", *durations)
	}
}

// TestCompleteContextDeadlineIsNotRetried forces Complete's own derived
// context to expire while a request is in flight (the server sleeps far
// longer than the configured Timeout) and checks the failure this produces
// is treated as non-retryable even though MaxRetries leaves budget for
// more attempts. "One call, not retried" is measured through
// OnUpstreamError's own recorded reason rather than a server-side request
// counter, because that callback fires synchronously inside Complete's own
// call stack and so carries no cross-goroutine timing uncertainty the way
// counting server hits immediately after a client-side timeout would.
func TestCompleteContextDeadlineIsNotRetried(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{}`))
	}))
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	var unknownCount int
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.Timeout = 20 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
		o.OnUnknownTransportError = func(error) { unknownCount++ }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want a deadline failure")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v", err)
	}
	if !slices.Equal(reasons, []string{"timeout"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"timeout\"]: a mutation making reasonTimeout retryable would show a second attempt here", reasons)
	}
	if unknownCount != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: context.DeadlineExceeded is a named transport class, not the fail-open default", unknownCount)
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none: a non-retryable failure must never wait to retry", *durations)
	}
}

// TestCompleteStatus300IsClassifiedNotSucceeded pins the success range's
// upper boundary at the one status number next to it: 300 is one past the
// last 2xx code, so it must be classified as a failure through Classify,
// not accepted as a successful body the way 200-299 are.
func TestCompleteStatus300IsClassifiedNotSucceeded(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(300)
		w.Write([]byte(`{"error":{"message":"multiple choices"}}`))
	}))
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want status 300 classified as a failure")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.StatusCode != 300 {
		t.Errorf("StatusCode = %d, want 300", cerr.StatusCode)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server received %d requests, want exactly 1", got)
	}
}

// TestCompleteNonStandard2xxIsStillSuccess pins the success range's other
// side: every other success test in this file uses exactly 200, so a
// mutation narrowing the range to that one literal status would survive
// them all. 201 exercises a real, meaningfully different 2xx a
// /v1/chat/completions-shaped upstream could plausibly send (a proxy or
// gateway echoing its own "created" semantics) rather than an arbitrary
// number chosen only to sit inside the range.
func TestCompleteNonStandard2xxIsStillSuccess(t *testing.T) {
	wantBody := []byte(`{"id":"chatcmpl-201","choices":[]}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.Write(wantBody)
	}))
	defer server.Close()

	c := newTestClient(t, server.URL+"/v1", func(o *Options) { o.MaxRetries = 0 })

	got, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err != nil {
		t.Fatalf("Complete: %v, want status 201 accepted as success", err)
	}
	if !bytes.Equal(got, wantBody) {
		t.Fatalf("response body = %q, want %q", got, wantBody)
	}
}

// TestCompleteBackoffCancelledDuringHTTPStatusRetry covers the branch none
// of the other retry tests reach: the overall call deadline expiring
// WHILE sleepBackoff is waiting between attempts, on the HTTP-status retry
// path, rather than during the HTTP round trip itself. Timeout is set
// short enough that it cannot survive sleepBackoff's real (unstubbed)
// 100ms wait after a fast 429, so the second attempt must never start.
// Both hits (a real network round trip) and reasons are asserted: hits
// alone would stay 1 even if the sleepBackoff-cancellation exit forgot to
// meter itself, since that exit never dials — only the second reasons
// entry proves the cancellation cause itself gets counted, not only the
// 429 that preceded it.
func TestCompleteBackoffCancelledDuringHTTPStatusRetry(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{}`))
	}))
	defer server.Close()

	var reasons []string
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.Timeout = 30 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want the deadline expiring mid-backoff")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("server received %d requests, want exactly 1: the deadline must expire during the backoff wait before a second attempt starts", got)
	}
	wantReasons := []string{"429", "timeout"}
	if !slices.Equal(reasons, wantReasons) {
		t.Fatalf("OnUpstreamError reasons = %v, want %v: the 429 that triggered the wait, then the deadline that cut it short — both are failed attempts worth counting", reasons, wantReasons)
	}
}

// TestCompleteBackoffCancelledDuringTransportRetry is
// TestCompleteBackoffCancelledDuringHTTPStatusRetry's counterpart for the
// Do()-error retry path: a dial failure that would normally be retried,
// except the same short Timeout expires during sleepBackoff's real wait
// first.
func TestCompleteBackoffCancelledDuringTransportRetry(t *testing.T) {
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
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
	})

	_, err = c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want the deadline expiring mid-backoff")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v", err)
	}
	wantReasons := []string{"connection", "timeout"}
	if !slices.Equal(reasons, wantReasons) {
		t.Fatalf("OnUpstreamError reasons = %v, want %v: the dial failure that triggered the wait, then the deadline that cut it short — both are failed attempts worth counting", reasons, wantReasons)
	}
}

// newTruncatingServer hijacks the connection and declares a Content-Length
// far larger than the bytes it actually writes before closing, which is
// how to make a real net/http client's body read fail partway through
// without any cooperation from Complete's own code: resp.Body.Read returns
// io.ErrUnexpectedEOF once the connection closes short of the promised
// length.
func newTruncatingServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			// t.Fatal is not legal from this goroutine (the HTTP server
			// runs the handler on its own goroutine, not the test's), so
			// this reports and returns rather than failing the test
			// directly; the client-side read then fails on its own,
			// which the test's own assertions catch.
			t.Error("ResponseWriter does not support hijacking")
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n")
		buf.WriteString(`{"id":"partial"`)
		buf.Flush()
	}))
}

// TestCompleteIncompleteBodyIsNeverRetried is the proof for the one case
// where retrying is actively wrong: the request was delivered and the
// upstream may already have produced the full generation before the read
// broke, so resending it risks paying for the same completion twice. There
// is no server-side hit counter here — the oracle is OnUpstreamError's
// recorded reasons plus the empty backoff schedule, both of which a second
// attempt would necessarily grow.
//
// chat.go's unconditional early return on this path is redundant defence
// in depth, not a second independently falsifiable guard: ErrIncompleteBody
// is now classified onto reasonIncompleteBody, which errors.go itself
// lists as non-retryable, so removing the early return (falling through to
// the normal attempt/IsRetryable check) leaves this test green — IsRetryable
// alone already returns immediately on attempt 0. That is the point of
// carrying both: either one failing on its own still leaves the other
// standing. OnUnknownTransportError must never fire for this sentinel: it
// is a condition this package names and classifies explicitly, not an
// unrecognised one.
func TestCompleteIncompleteBodyIsNeverRetried(t *testing.T) {
	server := newTruncatingServer(t)
	defer server.Close()

	durations := stubBackoff(t)
	var reasons []string
	var unknownErrs []error
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.MaxRetries = 3
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
		o.OnUnknownTransportError = func(err error) { unknownErrs = append(unknownErrs, err) }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want ErrIncompleteBody")
	}
	if !errors.Is(err, ErrIncompleteBody) {
		t.Fatalf("errors.Is(err, ErrIncompleteBody) = false, err = %v", err)
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.Reason() != "incomplete_body" {
		t.Errorf("Reason() = %q, want %q: ErrIncompleteBody must have its own named reason, not the fail-open default", cerr.Reason(), "incomplete_body")
	}
	if IsRetryable(err) {
		t.Error("IsRetryable(err) = true, want false: the package's own public predicate must agree with Complete's own terminal treatment, or any other caller consulting it (a streaming path, a handler, a middleware) retries exactly what this sentinel forbids")
	}
	if !slices.Equal(reasons, []string{"incomplete_body"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"incomplete_body\"] fired exactly once: a retried attempt would report a second entry", reasons)
	}
	if len(unknownErrs) != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: ErrIncompleteBody is a condition this package classifies explicitly, not an unrecognised transport shape", len(unknownErrs))
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none: a terminal failure must never wait to retry", *durations)
	}
}

// newStallingBodyServer sends valid headers and a few real body bytes,
// well under its declared Content-Length, then blocks without writing more
// or closing the connection until the test tears the server down. Unlike
// newTruncatingServer (the peer closes, which is a permanent, retry-unsafe
// signal), this leaves the client's OWN context, not the peer's behaviour,
// as the reason the read eventually stops — the shape a client that gave
// up or a request that hit its deadline actually produces.
func newStallingBodyServer(t *testing.T) *httptest.Server {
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
		buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n")
		buf.WriteString(`{"id":"stalled"`)
		buf.Flush()
		<-stall
	}))
}

// TestCompleteContextDeadlineDuringBodyReadReportsCancellationNotIncompleteBody
// is the end-to-end proof that a body read broken by the call's own
// expiring context must report as the context cause, not as
// incomplete_body, even though the read failure and the sentinel are still
// both genuinely present. The stalling server guarantees headers and a
// partial body arrive well inside the deadline (so Do succeeds and
// io.ReadAll is what actually blocks), then never sends the rest, so the
// deadline expires while resp.Body.Read is in progress rather than while
// waiting for a response at all — the one path that only a broken body
// read, not an ordinary request timeout, can reach.
func TestCompleteContextDeadlineDuringBodyReadReportsCancellationNotIncompleteBody(t *testing.T) {
	server := newStallingBodyServer(t)
	defer server.Close()

	var reasons []string
	var unknownErrs []error
	c := newTestClient(t, server.URL+"/v1", func(o *Options) {
		o.Timeout = 30 * time.Millisecond
		o.MaxRetries = 3
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
		o.OnUnknownTransportError = func(err error) { unknownErrs = append(unknownErrs, err) }
	})

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want the deadline expiring mid-body-read")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false, err = %v: the context cause must survive the wrap into the error chain", err)
	}
	if !errors.Is(err, ErrIncompleteBody) {
		t.Fatalf("errors.Is(err, ErrIncompleteBody) = false, err = %v: the sentinel must still identify WHAT happened (the body never finished) even though a different reason wins the label", err)
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if cerr.Reason() != "timeout" {
		t.Errorf("Reason() = %q, want %q: a context deadline expiring mid-read is an ordinary timeout, not the \"may already be billed\" bucket", cerr.Reason(), "timeout")
	}
	if !slices.Equal(reasons, []string{"timeout"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want [\"timeout\"] fired exactly once", reasons)
	}
	if len(unknownErrs) != 0 {
		t.Fatalf("OnUnknownTransportError fired %d times, want 0: context.DeadlineExceeded is a named transport class", len(unknownErrs))
	}
}

// TestCompleteTransportErrorIsRetriedThenExhausted dials a closed local
// port that stays closed for the whole test, so every attempt fails the
// same way: a real dial failure, retried through the Do()-error branch's
// own sleepBackoff-and-continue path (never exercised by the MaxRetries=0
// case TestCompleteUnknownTransportErrorIsReported uses), and finally
// returned once MaxRetries is exhausted.
func TestCompleteTransportErrorIsRetriedThenExhausted(t *testing.T) {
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
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
	})

	_, err = c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want a dial failure")
	}
	var cerr *Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want *Error", err, err)
	}
	if !slices.Equal(reasons, []string{"connection", "connection", "connection"}) {
		t.Fatalf("OnUpstreamError reasons = %v, want three \"connection\" entries (the first attempt plus two retries)", reasons)
	}
	assertJitteredSchedule(t, *durations, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond})
}

// TestCompleteMalformedEndpointFailsWithoutRetry exercises Complete's
// defensive fallback for newRequest failing to build the *http.Request at
// all, bypassing New's own validation (TestNewRejectsMalformedBaseURL, in
// client_test.go, is what a caller going through the public constructor
// actually hits) by constructing a *Client directly — legal from a test in
// the same package, and the only way left to reach this branch, since New
// now rejects this exact shape before a Client ever exists. What remains
// worth pinning is that if this branch is ever reached despite that
// validation, it still behaves as documented: no retry, no classification,
// no metering, not merely that some error comes back.
func TestCompleteMalformedEndpointFailsWithoutRetry(t *testing.T) {
	durations := stubBackoff(t)
	var reasons []string
	c := &Client{
		httpClient: http.DefaultClient,
		opts: Options{
			MaxRetries:      3,
			OnUpstreamError: func(reason string) { reasons = append(reasons, reason) },
		},
		endpoint: "http://example.invalid/v1\x00bad",
	}

	_, err := c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want a request-construction failure")
	}
	var cerr *Error
	if errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want a raw error, not *Error: a local construction failure is deliberately not classified", err, err)
	}
	if len(reasons) != 0 {
		t.Fatalf("OnUpstreamError reasons = %v, want none: a local construction failure is deliberately not metered", reasons)
	}
	if len(*durations) != 0 {
		t.Fatalf("sleepBackoff schedule = %v, want none: a deterministic, always-identical failure must never be retried", *durations)
	}
}

// TestCompleteUnknownTransportErrorIsReported dials a closed local port —
// a real dial failure, not a canceled or expired context and not
// ErrIncompleteBody — so ClassifyTransport can only place it via its
// fail-open default. That is precisely the case OnUnknownTransportError
// exists to surface: it must fire, carrying the actual dial error, while
// OnUpstreamError still reports the same event under its bounded "connection"
// label.
func TestCompleteUnknownTransportErrorIsReported(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	// Nothing listens on addr from here on: connecting to it must refuse.

	stubBackoff(t)
	var reasons []string
	var unknownErrs []error
	c := newTestClient(t, "http://"+addr+"/v1", func(o *Options) {
		o.MaxRetries = 0
		o.OnUpstreamError = func(reason string) { reasons = append(reasons, reason) }
		o.OnUnknownTransportError = func(err error) { unknownErrs = append(unknownErrs, err) }
	})

	_, err = c.Complete(context.Background(), ChatOptions{Body: []byte(`{}`)})
	if err == nil {
		t.Fatal("Complete: got nil error, want a dial failure")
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

// TestCountUpstreamErrorToleratesNilCallbacks guards the nil-check every
// callback invocation needs: Options{} is the zero value a caller who
// wires nothing gets by default, and it must never panic through the one
// function every failed attempt runs through.
func TestCountUpstreamErrorToleratesNilCallbacks(t *testing.T) {
	countUpstreamError(Options{}, Classify(500, nil, APIKeyPassthrough))
	countUpstreamError(Options{}, ClassifyTransport(errors.New("boom")))
}

// TestCallContextAppliesConfiguredTimeout pins the actual deadline value a
// positive timeout produces, not merely that Deadline() reports one: a
// mutation swapping in some other fixed duration would still pass a
// presence-only check.
func TestCallContextAppliesConfiguredTimeout(t *testing.T) {
	ctx, cancel := callContext(context.Background(), 50*time.Millisecond)
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("Deadline() ok = false, want a deadline derived from the configured timeout")
	}
	remaining := time.Until(deadline)
	if remaining <= 0 || remaining > 50*time.Millisecond {
		t.Fatalf("time until deadline = %v, want in (0, 50ms]", remaining)
	}
}

// TestCallContextNonPositiveTimeoutKeepsParentDeadline confirms a
// non-positive timeout does not invent a deadline of its own: the derived
// context's Deadline() must equal the parent's, exactly, not merely also
// report ok=true.
func TestCallContextNonPositiveTimeoutKeepsParentDeadline(t *testing.T) {
	parent, cancelParent := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelParent()
	wantDeadline, _ := parent.Deadline()

	ctx, cancel := callContext(parent, 0)
	defer cancel()

	gotDeadline, ok := ctx.Deadline()
	if !ok || !gotDeadline.Equal(wantDeadline) {
		t.Fatalf("Deadline() = (%v, %v), want (%v, true)", gotDeadline, ok, wantDeadline)
	}
}

// TestNewRequestSetsMethodAndFixedHeaders pins the request newRequest
// builds against literal expectations for every header it controls.
func TestNewRequestSetsMethodAndFixedHeaders(t *testing.T) {
	req, err := newRequest(context.Background(), "http://example.invalid/v1/chat/completions",
		[]byte(`{"a":1}`), map[string]string{"X-Request-Id": "req-1"}, "Bearer service-key", true)
	if err != nil {
		t.Fatalf("newRequest: %v", err)
	}
	if req.Method != http.MethodPost {
		t.Errorf("Method = %q, want %q", req.Method, http.MethodPost)
	}
	if got := req.URL.String(); got != "http://example.invalid/v1/chat/completions" {
		t.Errorf("URL = %q, want %q", got, "http://example.invalid/v1/chat/completions")
	}
	if got := req.Header.Get("Accept"); got != "application/json" {
		t.Errorf("Accept = %q, want %q", got, "application/json")
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want %q", got, "application/json")
	}
	if got := req.Header.Get("X-Request-Id"); got != "req-1" {
		t.Errorf("X-Request-Id = %q, want %q", got, "req-1")
	}
	if got := req.Header.Get("Authorization"); got != "Bearer service-key" {
		t.Errorf("Authorization = %q, want %q", got, "Bearer service-key")
	}
}

// TestNewRequestCallerCannotOverrideAuthorization proves the ordering
// claim directly: a caller header that names Authorization is applied
// first, same as any other caller header, and then unconditionally
// overwritten by the package-decided credential.
func TestNewRequestCallerCannotOverrideAuthorization(t *testing.T) {
	req, err := newRequest(context.Background(), "http://example.invalid/v1/chat/completions",
		[]byte(`{}`), map[string]string{"Authorization": "Bearer attacker-supplied"}, "Bearer real-service-key", true)
	if err != nil {
		t.Fatalf("newRequest: %v", err)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer real-service-key" {
		t.Fatalf("Authorization = %q, want %q: a caller-supplied header must never win", got, "Bearer real-service-key")
	}
}

// TestNewRequestNoAuthStripsCallerSuppliedHeader covers APIKeyNone: even a
// caller header naming Authorization must not survive, since the package's
// own decision here is "send no credential at all."
func TestNewRequestNoAuthStripsCallerSuppliedHeader(t *testing.T) {
	req, err := newRequest(context.Background(), "http://example.invalid/v1/chat/completions",
		[]byte(`{}`), map[string]string{"Authorization": "Bearer should-be-stripped"}, "", false)
	if err != nil {
		t.Fatalf("newRequest: %v", err)
	}
	if got := req.Header.Get("Authorization"); got != "" {
		t.Fatalf("Authorization = %q, want empty", got)
	}
}

// TestNewRequestRejectsMalformedEndpoint pins newRequest's own error
// return: a URL http.NewRequestWithContext itself rejects (a control
// character url.Parse will not accept) must surface as an error, not a
// request with a garbage URL silently accepted.
func TestNewRequestRejectsMalformedEndpoint(t *testing.T) {
	_, err := newRequest(context.Background(), "http://example.invalid/\x00bad", []byte(`{}`), nil, "", false)
	if err == nil {
		t.Fatal("newRequest: got nil error, want a URL construction failure")
	}
}

// TestNewRequestGetBodyReplaysExactBytes checks GetBody's actual contract:
// callable more than once (the shape a real replay onto a fresh connection
// needs), each call returning the exact original bytes, not merely
// non-nil.
func TestNewRequestGetBodyReplaysExactBytes(t *testing.T) {
	body := []byte(`{"replay":"me","n":12345}`)
	req, err := newRequest(context.Background(), "http://example.invalid/v1/chat/completions", body, nil, "", false)
	if err != nil {
		t.Fatalf("newRequest: %v", err)
	}
	if req.GetBody == nil {
		t.Fatal("GetBody is nil, want a replay function")
	}
	for i := 0; i < 2; i++ {
		rc, err := req.GetBody()
		if err != nil {
			t.Fatalf("GetBody() call %d: %v", i, err)
		}
		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("reading replay %d: %v", i, err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("replay %d = %q, want %q", i, got, body)
		}
	}
}

// TestBackoffDurationSchedule pins the exact 100ms-doubling-to-2s-ceiling
// schedule at every attempt where its shape changes: the last unclamped
// step (4), the first clamped one (5), one further step still clamped (6),
// and a much larger attempt to confirm the ceiling holds indefinitely
// rather than only for a few attempts past it.
func TestBackoffDurationSchedule(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 800 * time.Millisecond},
		{4, 1600 * time.Millisecond},
		{5, 2 * time.Second},
		{6, 2 * time.Second},
		{20, 2 * time.Second},
	}
	for _, c := range cases {
		if got := backoffDuration(c.attempt); got != c.want {
			t.Errorf("backoffDuration(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}
}

// TestJitterStaysInRangeAndVaries proves jitter actually randomises rather
// than merely satisfying the bound a no-op "return d unchanged" would also
// satisfy: a fixed number of calls at the same input must land on more than
// one distinct value, and the spread across them must cover a meaningful
// portion of [d/2, d], not two adjacent nanoseconds a rounding quirk could
// produce.
func TestJitterStaysInRangeAndVaries(t *testing.T) {
	const d = 1000 * time.Millisecond
	seen := map[time.Duration]bool{}
	minGot, maxGot := d, time.Duration(0)
	for i := 0; i < 200; i++ {
		got := jitter(d)
		if got < d/2 || got > d {
			t.Fatalf("jitter(%v) = %v, want within [%v, %v]", d, got, d/2, d)
		}
		seen[got] = true
		if got < minGot {
			minGot = got
		}
		if got > maxGot {
			maxGot = got
		}
	}
	if len(seen) < 2 {
		t.Fatalf("jitter(%v) returned the same value on all 200 calls (%v): no randomisation is happening", d, minGot)
	}
	if maxGot-minGot < d/4 {
		t.Fatalf("jitter(%v) spread was only %v across 200 calls, want at least %v: too narrow to be real jitter", d, maxGot-minGot, d/4)
	}
}

func TestJitterZeroInputReturnsZero(t *testing.T) {
	if got := jitter(0); got != 0 {
		t.Fatalf("jitter(0) = %v, want 0", got)
	}
}

// TestSleepBackoffRecordsScheduleWithoutRealWaiting asserts
// "sleepBackoff waits the right amount" without ever measuring how long
// the test itself took as the correctness signal: it records the exact
// durations sleepBackoff asked timeAfter for and compares those, then
// separately checks the whole loop finished fast BECAUSE the stub made it
// so — a sanity bound, not the schedule assertion itself. A wall-clock
// measurement would still pass on a machine slow enough to blur 100ms
// steps together, or fail on transient scheduler jitter unrelated to the
// schedule being tested.
func TestSleepBackoffRecordsScheduleWithoutRealWaiting(t *testing.T) {
	durations := stubBackoff(t)
	start := time.Now()
	for attempt := 0; attempt < 3; attempt++ {
		if err := sleepBackoff(context.Background(), attempt); err != nil {
			t.Fatalf("sleepBackoff(%d): %v", attempt, err)
		}
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("elapsed = %v, want well under the real ~700ms this schedule would take unstubbed", elapsed)
	}
	assertJitteredSchedule(t, *durations, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond})
}

// TestSleepBackoffHonoursCancellation uses the real timer (no stub): ctx is
// canceled before sleepBackoff is even called, so if cancellation were
// ignored this would block for the real 100ms attempt-0 wait. Returning in
// well under that is the falsifiable signal, not a measurement of the
// schedule itself.
func TestSleepBackoffHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := sleepBackoff(ctx, 0)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("sleepBackoff error = %v, want context.Canceled", err)
	}
	if elapsed > 20*time.Millisecond {
		t.Fatalf("elapsed = %v, want well under the 100ms real backoff for attempt 0: cancellation must not be waited out", elapsed)
	}
}
