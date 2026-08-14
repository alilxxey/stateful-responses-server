package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// serveRouter drives one request through h - the real chi mux, or a scratch
// router built from the same middleware stack - without depending on
// doJSON, which lives behind the integration build tag in
// harness_integration_test.go and is unavailable to this file's own fast,
// no-database suite.
func serveRouter(h http.Handler, method, path, bearer string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestStoreHandleGetOnNilReceiverReturnsNilNotPanic pins the one property
// (*Server).store depends on without checking Deps.Store for nil itself: a
// Deps built without ever setting Store carries a nil *StoreHandle, and
// calling Get on it must answer "no store" rather than dereference a nil
// pointer.
func TestStoreHandleGetOnNilReceiverReturnsNilNotPanic(t *testing.T) {
	var h *StoreHandle
	if got := h.Get(); got != nil {
		t.Fatalf("(*StoreHandle)(nil).Get() = %v, want nil", got)
	}
}

// TestStoreHandleSetThenGetReturnsWhatWasSet pins the ordinary path: a
// handle nothing has published into yet returns nil, and the exact value
// Set was called with is what Get returns afterward, not a copy or a
// wrapper around it.
func TestStoreHandleSetThenGetReturnsWhatWasSet(t *testing.T) {
	h := &StoreHandle{}
	if got := h.Get(); got != nil {
		t.Fatalf("Get() before any Set = %v, want nil", got)
	}

	// testpg.PanicStore{} is a comparable (empty-struct) store.Store, which
	// is what lets this assert identity - the exact value Set received -
	// rather than merely that Get returns something non-nil.
	st := testpg.PanicStore{}
	h.Set(st)
	if got := h.Get(); got != st {
		t.Fatalf("Get() after Set(st) = %v, want %v (the exact value Set received)", got, st)
	}
}

// TestNewDefaultsTheThreeBoundsWhenUnset pins the trap a Deps left at its
// zero value would fall into: a zero PrefixWalkDepth reaches
// WalkPrefixChain's own "max depth must be positive" guard as a genuine
// error rather than store.ErrPrefixIncomplete, so rebuildFromPrefix would
// hard-fail instead of falling back to items, and a zero MaxHistoryItems
// rejects every non-empty history outright. New must default all three the
// same way it already defaults Logger and Streams.
func TestNewDefaultsTheThreeBoundsWhenUnset(t *testing.T) {
	s := New(Deps{})
	if s.deps.MaxChainDepth != defaultMaxChainDepth {
		t.Fatalf("MaxChainDepth = %d, want the default %d", s.deps.MaxChainDepth, defaultMaxChainDepth)
	}
	if s.deps.MaxHistoryItems != defaultMaxHistoryItems {
		t.Fatalf("MaxHistoryItems = %d, want the default %d", s.deps.MaxHistoryItems, defaultMaxHistoryItems)
	}
	if s.deps.PrefixWalkDepth != defaultPrefixWalkDepth {
		t.Fatalf("PrefixWalkDepth = %d, want the default %d", s.deps.PrefixWalkDepth, defaultPrefixWalkDepth)
	}
}

// TestNewLeavesExplicitBoundsUntouched proves the defaulting is a
// zero-value fallback, not an override: a caller that set these fields on
// purpose, including to a small positive value a test relies on to exercise
// a bound, must get exactly that value back.
func TestNewLeavesExplicitBoundsUntouched(t *testing.T) {
	s := New(Deps{MaxChainDepth: 3, MaxHistoryItems: 7, PrefixWalkDepth: 2})
	if s.deps.MaxChainDepth != 3 {
		t.Fatalf("MaxChainDepth = %d, want 3 (explicitly set, must not be defaulted over)", s.deps.MaxChainDepth)
	}
	if s.deps.MaxHistoryItems != 7 {
		t.Fatalf("MaxHistoryItems = %d, want 7 (explicitly set, must not be defaulted over)", s.deps.MaxHistoryItems)
	}
	if s.deps.PrefixWalkDepth != 2 {
		t.Fatalf("PrefixWalkDepth = %d, want 2 (explicitly set, must not be defaulted over)", s.deps.PrefixWalkDepth)
	}
}

// --- router error paths: unknown routes, wrong methods, a panicking
// handler, and the ten conversations/cancel routes whose only stated
// purpose is a shaped 400 rather than a bare, indistinguishable 404 ---

// discardTestLogger builds a *slog.Logger that writes nowhere, so a test
// that deliberately drives a real panic through accessLog/recoverer does
// not spray an ERROR line into the test binary's own stderr on every run.
func discardTestLogger() *slog.Logger {
	return obs.NewLogger(io.Discard, slog.LevelDebug, obs.LogFormatText)
}

// TestRouterUnknownPathAnswers404 pins the router's own NotFound handler
// (r.NotFound in Handler()) against a URL that matches no route at all -
// distinct from errNotFound, the tenancy-hiding 404 every /v1/responses/{id}
// handler answers for a foreign or missing id, which every other 404 test in
// this package already exercises.
func TestRouterUnknownPathAnswers404(t *testing.T) {
	s := New(Deps{Logger: discardTestLogger()})
	rec := serveRouter(s.Handler(), http.MethodGet, "/this/route/does/not/exist/anywhere", "")
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound,
		"Unknown request URL or object.", "")
}

// TestRouterWrongMethodOnKnownPathAnswers405 pins the router's own
// MethodNotAllowed handler: PUT is not one of the methods /v1/responses
// answers (POST to create, GET/DELETE on /{response_id}), so chi's own
// method-matching, not this package's NotFound, is what must answer here.
func TestRouterWrongMethodOnKnownPathAnswers405(t *testing.T) {
	s := New(Deps{Logger: discardTestLogger()})
	rec := serveRouter(s.Handler(), http.MethodPut, "/v1/responses", "")
	assertErrorEnvelope(t, rec, http.StatusMethodNotAllowed, ErrorTypeInvalidRequest, CodeInvalidRequest,
		"Method not allowed for this URL.", "")
}

// panicProbeRouter wires the exact middleware stack Handler() uses -
// requestID, accessLog, recoverer, in that order - around one handler that
// always panics, so a test built on it proves the PRODUCTION chain converts
// a panic into writeInternal's opaque 500, not a hand-rolled call to
// recoverer in isolation with no requestID/accessLog wrapping it the way a
// real request never reaches it unwrapped.
func panicProbeRouter(s *Server) http.Handler {
	r := chi.NewRouter()
	r.Use(requestID)
	r.Use(accessLog(s.log))
	r.Use(recoverer(s.log))
	r.Get("/panic-probe", func(http.ResponseWriter, *http.Request) {
		panic("router_test: deliberate probe panic, never a real fault")
	})
	return r
}

// TestRouterPanicRecoveredAnswersOpaqueInternalError drives a genuine panic
// through the real middleware chain and pins every part of what a caller
// actually sees: writeInternal's own opaque status/body, a real JSON
// Content-Type (not Go's own default plain-text 500 a bare panic would
// otherwise produce), and the X-Request-Id header still present - the one
// handle this response leaves a caller for correlating with a server-side
// log line, which must survive a panic exactly as it survives every other
// failure this package answers.
func TestRouterPanicRecoveredAnswersOpaqueInternalError(t *testing.T) {
	s := New(Deps{Logger: discardTestLogger()})
	rec := serveRouter(panicProbeRouter(s), http.MethodGet, "/panic-probe", "")

	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json: a recovered panic must not fall through to Go's own default plain-text 500", ct)
	}
	if rec.Header().Get(requestIDHeader) == "" {
		t.Fatal("X-Request-Id header missing on a panic-recovered response: the one handle a caller gets for an opaque 500 must still be present")
	}
}

// notImplementedRoute is one route this build answers with writeNotImplemented
// rather than a real implementation: method, path (with any {param} filled
// in so chi actually matches it) and the exact feature string handlers.go
// passes to writeNotImplemented, which this test asserts appears verbatim in
// the response body - not merely that SOME 400 came back, which a route
// wired to the wrong handler could also produce.
type notImplementedRoute struct {
	method, path, feature string
}

// notImplementedRoutes is every route handlers.go answers with
// writeNotImplemented: the whole /v1/conversations group plus
// /v1/responses/{response_id}/cancel. Deleting any one of these from
// router.go leaves chi's own NotFound to answer instead - a bare 404,
// indistinguishable from a wrong base URL - which is exactly the regression
// TestAllNotImplementedRoutesReachTheirShapedHandler below exists to catch.
var notImplementedRoutes = []notImplementedRoute{
	{http.MethodPost, "/v1/responses/resp_probe/cancel", "POST /v1/responses/{response_id}/cancel"},
	{http.MethodPost, "/v1/conversations", "POST /v1/conversations"},
	{http.MethodGet, "/v1/conversations/conv_probe", "GET /v1/conversations/{conversation_id}"},
	{http.MethodPost, "/v1/conversations/conv_probe", "POST /v1/conversations/{conversation_id}"},
	{http.MethodDelete, "/v1/conversations/conv_probe", "DELETE /v1/conversations/{conversation_id}"},
	{http.MethodGet, "/v1/conversations/conv_probe/items", "GET /v1/conversations/{conversation_id}/items"},
	{http.MethodPost, "/v1/conversations/conv_probe/items", "POST /v1/conversations/{conversation_id}/items"},
	{http.MethodGet, "/v1/conversations/conv_probe/items/item_probe", "GET /v1/conversations/{conversation_id}/items/{item_id}"},
	{http.MethodDelete, "/v1/conversations/conv_probe/items/item_probe", "DELETE /v1/conversations/{conversation_id}/items/{item_id}"},
}

// TestAllNotImplementedRoutesReachTheirShapedHandler is I9/I34's own
// regression test: every one of the ten routes above must answer
// writeNotImplemented's shaped 400 naming itself, not chi's own bare
// NotFound. Ten routes are asserted individually, by name, rather than
// merely counting successes, so deleting any single one fails this test by
// name instead of the whole table silently tolerating one fewer match.
func TestAllNotImplementedRoutesReachTheirShapedHandler(t *testing.T) {
	if len(notImplementedRoutes) != 9 {
		t.Fatalf("notImplementedRoutes has %d entries, want 9: this table itself must list every writeNotImplemented route handlers.go defines", len(notImplementedRoutes))
	}
	s := New(Deps{Logger: discardTestLogger()})
	h := s.Handler()
	for _, rt := range notImplementedRoutes {
		t.Run(rt.method+" "+rt.path, func(t *testing.T) {
			rec := serveRouter(h, rt.method, rt.path, "")
			assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, CodeInvalidRequest,
				rt.feature+" is not implemented by this build", "")
		})
	}
}

// TestNotImplementedRoutesAreNotRetriedByOfficialSDKRetryPredicate pins the
// actual client-visible consequence, not merely the status code in
// isolation: the openai-python/openai-node retry predicate retries any
// response whose status is 429 or >= 500. 400 must fall outside both.
func TestNotImplementedRoutesAreNotRetriedByOfficialSDKRetryPredicate(t *testing.T) {
	s := New(Deps{Logger: discardTestLogger()})
	h := s.Handler()
	for _, rt := range notImplementedRoutes {
		rec := serveRouter(h, rt.method, rt.path, "")
		if rec.Code == http.StatusTooManyRequests || rec.Code >= 500 {
			t.Fatalf("%s %s: status = %d: an unimplemented route must not answer a status the official SDKs retry (429 or >=500)", rt.method, rt.path, rec.Code)
		}
		if rec.Code < 400 || rec.Code >= 500 {
			t.Fatalf("%s %s: status = %d, want a 4xx (terminal, non-retryable)", rt.method, rt.path, rec.Code)
		}
	}
}
