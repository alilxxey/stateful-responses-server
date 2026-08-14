package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// --- requestID ---

// TestRequestIDGeneratesAndEchoesWhenClientSuppliesNone proves both halves
// of requestID's contract on the path with no client input to trust: the
// response header must carry an id, the handler must see that SAME id
// through RequestIDFrom (not a second, independently generated one), and
// the id must actually look minted (the "req_" + ULID shape this package
// uses), not merely be present - a header set to any non-empty placeholder
// would pass a presence check but fail this.
func TestRequestIDGeneratesAndEchoesWhenClientSuppliesNone(t *testing.T) {
	var sawInContext string
	handler := requestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawInContext = RequestIDFrom(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/no-client-id", nil))

	gotHeader := rec.Header().Get(requestIDHeader)
	if gotHeader == "" {
		t.Fatal("X-Request-Id response header is empty, want a minted id: this is the only handle a caller gets for correlating an opaque failure with a server-side log line")
	}
	if !strings.HasPrefix(gotHeader, "req_") {
		t.Fatalf("X-Request-Id response header = %q, want a minted id starting with \"req_\"", gotHeader)
	}
	if sawInContext != gotHeader {
		t.Fatalf("RequestIDFrom(handler's context) = %q, response header = %q, want the same value: the handler and the caller must agree on this request's id", sawInContext, gotHeader)
	}
}

// TestRequestIDEchoesValidClientSuppliedIDExactly proves requestID does not
// always mint its own id: a client-supplied id within the length bound must
// come back byte for byte, in both the response header and the handler's
// own context - not a "req_"-prefixed replacement, and not a truncated or
// otherwise altered copy.
func TestRequestIDEchoesValidClientSuppliedIDExactly(t *testing.T) {
	const clientID = "client-chosen-request-id-4471"

	var sawInContext string
	handler := requestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawInContext = RequestIDFrom(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/client-supplied-id", nil)
	req.Header.Set(requestIDHeader, clientID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if got := rec.Header().Get(requestIDHeader); got != clientID {
		t.Fatalf("X-Request-Id response header = %q, want the client-supplied %q echoed back exactly", got, clientID)
	}
	if sawInContext != clientID {
		t.Fatalf("RequestIDFrom(handler's context) = %q, want the client-supplied %q", sawInContext, clientID)
	}
}

// TestRequestIDReplacesClientSuppliedIDPastLengthCap reproduces the second
// survival the finding this test closes named: removing the 128-char cap
// on a client-supplied id (e.g. narrowing the guard to `id == ""`) lets an
// arbitrarily long, attacker-controlled string flow straight into every log
// line this request produces via slog.String("request_id", ...). A
// oversized id must be replaced with a freshly minted one, in both the
// response header and the handler's own context, not merely rejected or
// truncated - truncating it would still let a client choose most of what
// ends up in the log.
func TestRequestIDReplacesClientSuppliedIDPastLengthCap(t *testing.T) {
	oversized := strings.Repeat("a", 129)

	var sawInContext string
	handler := requestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawInContext = RequestIDFrom(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/oversized-client-id", nil)
	req.Header.Set(requestIDHeader, oversized)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	gotHeader := rec.Header().Get(requestIDHeader)
	if gotHeader == oversized {
		t.Fatalf("X-Request-Id response header echoed the 129-byte client-supplied id verbatim, want it replaced with a minted one: an unbounded client-controlled value must not reach the response header or the logs it seeds")
	}
	if !strings.HasPrefix(gotHeader, "req_") {
		t.Fatalf("X-Request-Id response header = %q, want a freshly minted id starting with \"req_\" once the client-supplied one exceeded the length cap", gotHeader)
	}
	if len(gotHeader) > 128 {
		t.Fatalf("X-Request-Id response header is %d bytes, want at most 128: a minted replacement must itself respect the same bound it exists to enforce", len(gotHeader))
	}
	if sawInContext != gotHeader {
		t.Fatalf("RequestIDFrom(handler's context) = %q, response header = %q, want the same value", sawInContext, gotHeader)
	}
}

// TestRequestIDAcceptsIDExactlyAtLengthCap pins the boundary itself: 128
// bytes is the last length requestID's own guard (len(id) > 128) still
// accepts, not the first it rejects. Off-by-one on that comparison would
// only be caught here, one byte on either side of the cap being tested by
// TestRequestIDEchoesValidClientSuppliedIDExactly (well under it) and
// TestRequestIDReplacesClientSuppliedIDPastLengthCap (one byte over it).
func TestRequestIDAcceptsIDExactlyAtLengthCap(t *testing.T) {
	exactly128 := strings.Repeat("b", 128)

	handler := requestID(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/exactly-128-byte-id", nil)
	req.Header.Set(requestIDHeader, exactly128)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if got := rec.Header().Get(requestIDHeader); got != exactly128 {
		t.Fatalf("X-Request-Id response header = %q, want the 128-byte client-supplied id echoed back exactly (128 is the boundary, not yet over the cap)", got)
	}
}

// TestRequestStateCarriesOwnerAndBearer exercises context.go's own storage
// contract directly, with no HTTP layer in between: markOwner is the only
// marker that touches OwnerID and Bearer, and both fields must come back
// out of ownerSnapshot exactly as given, not merely non-empty.
func TestRequestStateCarriesOwnerAndBearer(t *testing.T) {
	st := &requestState{}
	ctx := withRequestState(context.Background(), st)

	markOwner(ctx, "owner-77", "sk-test-bearer-91")

	if requestStateFrom(ctx) == nil {
		t.Fatal("requestStateFrom returned nil after withRequestState attached a state")
	}
	ownerID, bearer := st.ownerSnapshot()
	if ownerID != "owner-77" {
		t.Fatalf("OwnerID = %q, want %q", ownerID, "owner-77")
	}
	if bearer != "sk-test-bearer-91" {
		t.Fatalf("Bearer = %q, want %q", bearer, "sk-test-bearer-91")
	}
}

// TestMarkersNoOpOnBareContext proves a handler exercised without the full
// middleware chain does not misbehave: none of the three markers may
// assume withRequestState has already run. It also checks that a marker
// call on an unrelated bare context cannot be reaching some package-level
// fallback instead of ctx's own value — a mutant that swapped the nil
// check for a shared package variable would still leave requestStateFrom
// on the bare context returning nil, but would corrupt the unrelated
// state's fields, which the second block below would catch.
func TestMarkersNoOpOnBareContext(t *testing.T) {
	bare := context.Background()
	st := &requestState{}
	unrelated := withRequestState(context.Background(), st)

	markOwner(bare, "owner-should-not-attach", "bearer-should-not-attach")
	markStore(bare, true)
	markStreaming(bare, true)

	if got := requestStateFrom(bare); got != nil {
		t.Fatalf("requestStateFrom(bare context) = %+v, want nil: nothing ever attached a state to it", got)
	}
	if got := requestStateFrom(unrelated); got != st {
		t.Fatalf("requestStateFrom(unrelated) = %p, want %p: the marker calls on bare must not have redirected this context's own lookup", got, st)
	}

	ownerID, bearer := st.ownerSnapshot()
	store, storeSet := st.storeSnapshot()
	streaming, streamingSet := st.streamingSnapshot()
	if ownerID != "" || bearer != "" || store || storeSet || streaming || streamingSet {
		t.Fatalf("unrelated context's state changed after marking a bare one: owner=%q bearer=%q store=%v/%v streaming=%v/%v, want every field at its zero value",
			ownerID, bearer, store, storeSet, streaming, streamingSet)
	}
}

// TestAccessLogRecordsMarkedStoreAndStreamingLabels exercises the real
// production wiring, not a copy of it: accessLog is what attaches the
// state in the first place, and storeLabel/streamingLabel are what read it
// back in accessLog's own deferred func after the handler returns. A
// handler that calls markOwner, markStore(false) and markStreaming(true)
// before returning must produce a requests_total{store="false"}
// observation and a ttfb_seconds{streaming="true"} observation, not the
// labels accessLog would have guessed at entry.
func TestAccessLogRecordsMarkedStoreAndStreamingLabels(t *testing.T) {
	handler := accessLog(slog.Default())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		markOwner(r.Context(), "owner-mark", "bearer-mark")
		markStore(r.Context(), false)
		markStreaming(r.Context(), true)
		w.WriteHeader(http.StatusOK)
	}))

	requestsLabels := map[string]string{"endpoint": "POST other", "code": "200", "store": "false"}
	ttfbLabels := map[string]string{"endpoint": "POST other", "streaming": "true"}

	requestsBefore := obstest.CounterValue(t, "requests_total", requestsLabels)
	ttfbBefore := obstest.HistogramCount(t, "ttfb_seconds", ttfbLabels)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/mark-store-streaming", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	requestsAfter := obstest.CounterValue(t, "requests_total", requestsLabels)
	if requestsAfter != requestsBefore+1 {
		t.Fatalf("requests_total{endpoint=POST other,code=200,store=false} = %v, want %v: markStore(false) must reach the store label",
			requestsAfter, requestsBefore+1)
	}

	ttfbAfter := obstest.HistogramCount(t, "ttfb_seconds", ttfbLabels)
	if ttfbAfter != ttfbBefore+1 {
		t.Fatalf("ttfb_seconds{endpoint=POST other,streaming=true} count = %v, want %v: markStreaming(true) must reach the streaming label",
			ttfbAfter, ttfbBefore+1)
	}
}

// TestAccessLogStoreLabelFallsBackToQueryOnlyForGET is the storeLabel
// counterpart of TestAccessLogRecordsMarkedStoreAndStreamingLabels: a
// handler that never calls markStore, because it says nothing (the
// GET routes in this tree today) or because it errored before parsing far
// enough to know, must not get a guessed "true" or "false". The query
// string is consulted only for GET, since a POST route keeps store in the
// body the handler alone reads, and a stray "?store=" on such a request
// must not be believed over the unset state.
func TestAccessLogStoreLabelFallsBackToQueryOnlyForGET(t *testing.T) {
	silent := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	cases := []struct {
		name   string
		method string
		target string
		want   string
	}{
		{"post with no query, handler said nothing", http.MethodPost, "/fallback-post-plain", "unset"},
		{"post with store query, still ignored: body owns store", http.MethodPost, "/fallback-post-query?store=true", "unset"},
		{"get with store=true query", http.MethodGet, "/fallback-get-true?store=true", "true"},
		{"get with store=false query", http.MethodGet, "/fallback-get-false?store=false", "false"},
		{"get with no query", http.MethodGet, "/fallback-get-plain", "unset"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			endpoint := c.method + " other"
			labels := map[string]string{"endpoint": endpoint, "code": "200", "store": c.want}
			before := obstest.CounterValue(t, "requests_total", labels)

			handler := accessLog(slog.Default())(silent)
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(c.method, c.target, nil))

			after := obstest.CounterValue(t, "requests_total", labels)
			if after != before+1 {
				t.Fatalf("requests_total{endpoint=%s,code=200,store=%s} = %v, want %v", endpoint, c.want, after, before+1)
			}
		})
	}
}

// TestRoutePatternBoundsUnrecognisedHTTPMethods proves the bound holds at
// the middleware level, not only inside BoundedHTTPMethod in isolation:
// routePattern runs inside accessLog, the outermost middleware, so it sees
// a raw method token before authentication or routing ever gets a say.
// Three distinct, never-before-seen verbs all land under the same bounded
// endpoint label; none creates a series of its own, which is the property
// that actually bounds how much a raw socket sending arbitrary method
// tokens can grow this process's own memory through this metric alone.
func TestRoutePatternBoundsUnrecognisedHTTPMethods(t *testing.T) {
	silent := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := accessLog(slog.Default())(silent)

	rawVerbs := []string{"RAWVERB0", "RAWVERB1", "SCRATCHVERB25"}
	boundedLabels := map[string]string{"endpoint": "other other", "code": "200"}
	before := obstest.CounterValue(t, "requests_total", boundedLabels)

	for _, verb := range rawVerbs {
		req := httptest.NewRequest(verb, "/v1/responses", nil)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}

	after := obstest.CounterValue(t, "requests_total", boundedLabels)
	if after != before+float64(len(rawVerbs)) {
		t.Fatalf("requests_total{endpoint=other other,code=200} = %v, want %v: every unrecognised method must collapse onto the same bounded endpoint", after, before+float64(len(rawVerbs)))
	}
	for _, verb := range rawVerbs {
		labels := map[string]string{"endpoint": verb + " other", "code": "200"}
		if got := obstest.CounterValue(t, "requests_total", labels); got != 0 {
			t.Fatalf("requests_total{endpoint=%s other,code=200} = %v, want 0: a raw method token must never become a label of its own", verb, got)
		}
	}
}

// TestAccessLogStreamingLabelDistinguishesFalseFromUnset is streamingLabel's
// counterpart to storeLabel's tri-state coverage. A handler that decodes a
// body naming stream=false and calls markStreaming(false) has genuinely
// decided; a handler that never gets that far — an authentication failure
// or a validation error ahead of the field that would have supplied the
// answer, modelled here by a handler that just answers without calling any
// marker — has not decided anything. The two must land in different
// ttfb_seconds buckets, not the same "false" one: collapsing them was
// exactly the bug this metric existed to fix for store, left open here
// until now.
func TestAccessLogStreamingLabelDistinguishesFalseFromUnset(t *testing.T) {
	decided := accessLog(slog.Default())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		markStreaming(r.Context(), false)
		w.WriteHeader(http.StatusOK)
	}))
	neverAsked := accessLog(slog.Default())(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))

	falseLabels := map[string]string{"endpoint": "POST other", "streaming": "false"}
	unsetLabels := map[string]string{"endpoint": "POST other", "streaming": "unset"}

	falseBefore := obstest.HistogramCount(t, "ttfb_seconds", falseLabels)
	unsetBefore := obstest.HistogramCount(t, "ttfb_seconds", unsetLabels)

	decided.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/streaming-decided-false", nil))
	neverAsked.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/streaming-never-asked", nil))

	falseAfter := obstest.HistogramCount(t, "ttfb_seconds", falseLabels)
	unsetAfter := obstest.HistogramCount(t, "ttfb_seconds", unsetLabels)

	if falseAfter != falseBefore+1 {
		t.Fatalf("ttfb_seconds{streaming=false} count = %v, want %v: an explicit markStreaming(false) must land in the false bucket",
			falseAfter, falseBefore+1)
	}
	if unsetAfter != unsetBefore+1 {
		t.Fatalf("ttfb_seconds{streaming=unset} count = %v, want %v: a handler that never called markStreaming must land in the unset bucket, not false",
			unsetAfter, unsetBefore+1)
	}
}

// TestRequestStateLateMarkerFromDetachedGoroutineIsRefusedAndCounted
// reproduces the shape a background persistence task is expected to use: a
// goroutine spawned from inside the handler, not waited on before the
// handler returns, holding a context.WithoutCancel derived from the
// request's own context. WithoutCancel strips cancellation but not value
// lookups, so the exact *requestState accessLog attached stays reachable
// through it — including after accessLog's own deferred func has already
// sealed and read that state back for this request's metrics, which by
// the time ServeHTTP returns to this test has already happened. A marker
// call arriving on that pointer this late must not silently apply, and
// must show up as a LateRequestStateWriteTotal observation rather than
// vanish.
func TestRequestStateLateMarkerFromDetachedGoroutineIsRefusedAndCounted(t *testing.T) {
	var detachedCtx context.Context

	handler := accessLog(slog.Default())(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		detachedCtx = context.WithoutCancel(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	before := obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": "store"})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/detached-marker", nil))
	// accessLog's deferred func has already run to completion by the time
	// ServeHTTP returns here — sealing state is the first thing it does,
	// synchronously, in the same goroutine, before this call returns.

	st := requestStateFrom(detachedCtx)
	if st == nil {
		t.Fatal("requestStateFrom(detachedCtx) = nil, want the same state accessLog attached: this is what makes the hazard real")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		markStore(detachedCtx, true)
	}()
	<-done

	store, ok := st.storeSnapshot()
	if ok || store {
		t.Fatalf("storeSnapshot() = (%v, %v), want (false, false): a marker call arriving after sealing must not apply", store, ok)
	}

	after := obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": "store"})
	if after != before+1 {
		t.Fatalf("late_request_state_write_total{field=store} = %v, want %v: a marker call after sealing must be counted, not silently dropped",
			after, before+1)
	}
}

// TestRequestStateSealAndMarkersAreRaceFreeUnderConcurrency hammers a
// single requestState from many goroutines racing an actual seal call —
// the shape -race needs to exercise the locks this file takes under real
// contention, rather than the deterministically sequenced-after call in
// TestRequestStateLateMarkerFromDetachedGoroutineIsRefusedAndCounted. It
// does not assert which markers land before or after seal: that split is
// legitimately nondeterministic by construction. What must hold regardless
// of how the race resolves is that every marker call is accounted for
// exactly once — either it applied (StoreSet ends up true) or it was
// counted late — and that storeSnapshot's own answer agrees with the
// counter about which of those happened.
func TestRequestStateSealAndMarkersAreRaceFreeUnderConcurrency(t *testing.T) {
	const n = 50
	st := &requestState{}
	ctx := withRequestState(context.Background(), st)

	before := obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": "store"})

	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			markStore(ctx, true)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		st.seal()
	}()

	close(start)
	wg.Wait()

	after := obstest.CounterValue(t, "late_request_state_write_total", map[string]string{"field": "store"})
	lateCount := after - before
	if lateCount < 0 || lateCount > n {
		t.Fatalf("late_request_state_write_total{field=store} grew by %v, want between 0 and %d", lateCount, n)
	}

	store, ok := st.storeSnapshot()
	if lateCount == n {
		if ok {
			t.Fatalf("storeSnapshot() = (%v, %v), want ok=false: every one of %d marker calls was counted as late, so none should have applied", store, ok, n)
		}
	} else if !ok || !store {
		t.Fatalf("storeSnapshot() = (%v, %v), want (true, true): only %v of %d marker calls were counted as late, so at least one must have applied",
			store, ok, lateCount, n)
	}
}
