package api

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// TestRequestStateCarriesOwnerAndBearer exercises context.go's own storage
// contract directly, with no HTTP layer in between: markOwner is the only
// marker that touches OwnerID and Bearer, and both fields must come back
// out of requestStateFrom exactly as given, not merely non-empty.
func TestRequestStateCarriesOwnerAndBearer(t *testing.T) {
	ctx := withRequestState(context.Background(), &requestState{})

	markOwner(ctx, "owner-77", "sk-test-bearer-91")

	st := requestStateFrom(ctx)
	if st == nil {
		t.Fatal("requestStateFrom returned nil after withRequestState attached a state")
	}
	if st.OwnerID != "owner-77" {
		t.Fatalf("OwnerID = %q, want %q", st.OwnerID, "owner-77")
	}
	if st.Bearer != "sk-test-bearer-91" {
		t.Fatalf("Bearer = %q, want %q", st.Bearer, "sk-test-bearer-91")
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
	unrelated := withRequestState(context.Background(), &requestState{})

	markOwner(bare, "owner-should-not-attach", "bearer-should-not-attach")
	markStore(bare, true)
	markStreaming(bare, true)

	if st := requestStateFrom(bare); st != nil {
		t.Fatalf("requestStateFrom(bare context) = %+v, want nil: nothing ever attached a state to it", st)
	}

	st := requestStateFrom(unrelated)
	if st.OwnerID != "" || st.Bearer != "" || st.Store || st.StoreSet || st.Streaming {
		t.Fatalf("unrelated context's state changed after marking a bare one: %+v, want the zero value", st)
	}
}

// TestAccessLogRecordsMarkedStoreAndStreamingLabels exercises the real
// production wiring, not a copy of it: accessLog is what attaches the
// state in the first place, and storeLabel/isStreamingRequest are what
// read it back in accessLog's own deferred func after the handler
// returns. A handler that calls markOwner, markStore(false) and
// markStreaming(true) before returning must produce a
// requests_total{store="false"} observation and a
// ttfb_seconds{streaming="true"} observation, not the labels accessLog
// would have guessed at entry.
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
