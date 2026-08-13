//go:build integration

// This file is the one place every later integration test in this package
// gets its server, its owners and its stream-contract check from, so a test
// asserting on a real Postgres and a real fake upstream never has to decide
// those questions for itself. sseFrame and parseSSE, the wire-level pieces
// every stream assertion here builds on, are not declared in this file -
// see sseFrame's own doc comment in create_stream_test.go for why a build
// tag makes that the only place they can live.
//
// A harness earns no trust from the tests it merely lets pass: if a fixture
// were never actually created, a request never actually sent, or a wait
// timed out and got ignored, every suite built on top would stay green for
// the wrong reason. Every helper below that can fail, does - loudly, through
// the testing.TB it was handed - and the tests in this file exist to prove
// that failure path fires on exactly the condition it names, not merely
// that the helper can be made to fail somehow.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// testOwner/testBearer and otherOwner/otherBearer are the harness's own
// fixed, two-tenant identity: testAuth resolves the first pair, and the
// second exists purely so a tenancy assertion has a real, distinct second
// owner to name without minting one of its own every time. They are
// deliberately spelled differently from goodBearer/"owner-1" (create_test.go),
// the fast suite's own identity - the two are unrelated fixtures answering
// unrelated questions, and giving them different literal values means a
// test that accidentally mixes the two fails on a wrong owner id instead of
// silently working by coincidence.
const (
	testOwner   = "owner-harness-primary"
	testBearer  = "bearer-harness-primary"
	otherOwner  = "owner-harness-secondary"
	otherBearer = "bearer-harness-secondary"
)

// testLogger builds a *slog.Logger that discards everything it is given,
// reusing obs.NewLogger rather than constructing a handler by hand. Writing
// through t.Log instead would panic the first time a detached persistence
// goroutine - see finishTurn's own doc comment on schedulePersist - logs
// anything after the test that started it has already returned, which is
// exactly the shape a harness meant to be reused by tests with real
// detached writes cannot risk.
func testLogger(t testing.TB) *slog.Logger {
	t.Helper()
	return obs.NewLogger(io.Discard, slog.LevelDebug, obs.LogFormatText)
}

// testAuth builds the authenticator newIntegrationServer wires by default:
// testBearer resolves to testOwner, otherBearer to otherOwner. Building it
// as its own helper, rather than inlining the map at every call site the
// way the fast suite's own constructors each do, is what makes testOwner
// and otherOwner trustworthy constants for a caller to assert against
// instead of a literal that only happens to agree with whichever
// auth.NewStatic call was copied into that particular test.
func testAuth(t testing.TB) auth.Authenticator {
	t.Helper()
	a, err := auth.NewStatic(map[string]string{
		testBearer:  testOwner,
		otherBearer: otherOwner,
	})
	if err != nil {
		t.Fatalf("testAuth: auth.NewStatic: %v", err)
	}
	return a
}

// authForOwner mints a single-credential authenticator for an owner id the
// caller names itself, and returns the one bearer token that resolves to
// it. testAuth's own two identities cover the ordinary two-tenant shape;
// a test that needs a third owner, or one whose id itself matters to the
// assertion (a tenancy sweep over several owners, say), calls this instead
// of hand-rolling its own auth.NewStatic map.
func authForOwner(t testing.TB, owner string) (auth.Authenticator, string) {
	t.Helper()
	bearer := "bearer-for-" + owner
	a, err := auth.NewStatic(map[string]string{bearer: owner})
	if err != nil {
		t.Fatalf("authForOwner(%s): auth.NewStatic: %v", owner, err)
	}
	return a, bearer
}

// newFakeUpstream wraps handler in a real *httptest.Server and returns a
// real *upstream.Client pointed at it with APIKeyPassthrough, so a caller's
// own Authorization header reaches handler unchanged - the only credential
// mode a caller driving requests under different bearers (testBearer vs
// otherBearer, say) can use to tell them apart on the wire. handler is
// whatever the caller already built - a *fakeupstream.Server's own
// ServeHTTP, a hand-rolled scripted responder, anything - so this stays a
// thin wrapper around the two pieces of boilerplate (a listener, a client)
// every such caller would otherwise repeat.
func newFakeUpstream(t testing.TB, handler http.HandlerFunc) *upstream.Client {
	t.Helper()
	hs := httptest.NewServer(handler)
	t.Cleanup(hs.Close)

	client, err := upstream.New(upstream.Options{
		BaseURL: hs.URL, APIKeyMode: upstream.APIKeyPassthrough, MaxRetries: 0, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("newFakeUpstream: upstream.New: %v", err)
	}
	return client
}

// newIntegrationServer wires a *Server against st and up with the bounds a
// real deployment runs (defaultMaxChainDepth, defaultMaxHistoryItems and
// defaultPrefixWalkDepth mirror New's own production defaults;
// productionSnapshotInterval, defined in create_sync_integration_test.go,
// mirrors config's own STORE_PREFIX_SNAPSHOT_INTERVAL default) rather than
// the small, deliberately synthetic bounds this package's other test
// constructors reach for to isolate one boundary condition cheaply
// (MaxChainDepth: 1, say). A caller after that kind of narrow probe still
// wants one of those, not this: this constructor exists for a test whose
// own point is closer to a smoke test of the real shape end to end.
//
// st takes a store.Store directly rather than a *testpg.DB: the ordinary
// caller passes db.Store, but a caller that needs a store this constructor's
// own body never had a reason to require - an independently closeable pool
// nothing else in the binary depends on, or a store that turns any touch
// into a panic - can hand in that instead without a second, near-identical
// constructor to keep in sync with this one. Nothing below this line ever
// reads anything but st and up, so the wider parameter costs the ordinary
// db.Store caller nothing.
func newIntegrationServer(t testing.TB, st store.Store, up *upstream.Client) *Server {
	t.Helper()
	return New(Deps{
		Logger: testLogger(t), Auth: testAuth(t), Store: storeHandleFor(st), Upstream: up,
		MaxRequestBytes:  8 << 20,
		SnapshotInterval: productionSnapshotInterval,
		MaxChainDepth:    defaultMaxChainDepth,
		MaxHistoryItems:  defaultMaxHistoryItems,
		PrefixWalkDepth:  defaultPrefixWalkDepth,
	})
}

// doJSON drives one request through h - the real chi mux a *Server's own
// Handler() returns, never a handler function called directly - and hands
// back the recorder so a caller can read status, body and headers however
// its own assertion needs to. This is doHTTP's (get_response_integration_test.go)
// in-process counterpart, not a replacement for it: doHTTP drives a genuine
// TCP round trip on purpose, for the tests whose own point is a live
// connection's semantics (a streaming body read live, a socket that can be
// half-closed), while every test that only cares what the router answers
// for a given request can skip standing up a listener at all.
func doJSON(t testing.TB, h http.Handler, method, path, body, bearer string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// createOneTurn drives one ordinary, stored, non-streaming turn against
// fakeupstream.ModelText through h under the harness's own default identity
// (testBearer, resolving to testOwner) and returns the id a real client
// would have received. It assumes h is wired to an upstream that recognises
// fakeupstream.ModelText - fakeupstream.Default() or an equivalent single-
// model Register call - the same assumption every other model-naming
// helper in this package already makes about whichever fake it is handed.
func createOneTurn(t testing.TB, h http.Handler) string {
	t.Helper()
	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"harness probe turn"}]}`, fakeupstream.ModelText)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("createOneTurn: create status = %d, want %d (body=%s)", rec.Code, http.StatusOK, rec.Body.String())
		return ""
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("createOneTurn: decode response: %v (body=%s)", err, rec.Body.String())
		return ""
	}
	if resp.ID == "" {
		t.Fatalf("createOneTurn: response carries an empty id (body=%s)", rec.Body.String())
		return ""
	}
	return resp.ID
}

// waitForDefaultTimeout and waitForPollInterval are vars, not consts, so a
// test proving waitFor's own timeout path fires can shrink both first
// rather than paying the real bound out in wall-clock time; every ordinary
// caller gets the real values since nothing else in this package ever
// touches them.
var (
	waitForDefaultTimeout = 5 * time.Second
	waitForPollInterval   = 20 * time.Millisecond
)

// waitFor polls predicate until it returns true or waitForDefaultTimeout
// elapses, failing t loudly in the second case rather than returning
// silently: a caller that forgets to check waitFor's return value (it has
// none) must not be able to fall through to an assertion against state that
// never actually arrived. This exists because the prefix blob and the
// terminal status finishTurn writes both happen on a context detached from
// the request that triggered them (see persist_tracker.go); a fixed sleep
// long enough to be reliable would make every test that needs one slow, and
// one short enough to be fast would make the whole suite flaky under load.
func waitFor(t testing.TB, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitForDefaultTimeout)
	for {
		if predicate() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitFor: predicate never became true within %s", waitForDefaultTimeout)
			return
		}
		time.Sleep(waitForPollInterval)
	}
}

// validStreamEventTypes is the closed set of every real Responses stream
// event name: exactly the translate.Event* constants
// internal/translate/types_events.go declares, no more and no less.
// assertStreamContract checks every non-[DONE] frame's own Type against
// this set, so an invented name (a typo, a renamed constant on only one
// side of a future refactor) is rejected even when its own event: line and
// sequence_number both look internally consistent.
var validStreamEventTypes = map[string]bool{
	translate.EventResponseCreated:            true,
	translate.EventResponseInProgress:         true,
	translate.EventOutputItemAdded:            true,
	translate.EventOutputItemDone:             true,
	translate.EventContentPartAdded:           true,
	translate.EventContentPartDone:            true,
	translate.EventOutputTextDelta:            true,
	translate.EventOutputTextDone:             true,
	translate.EventFunctionCallArgumentsDelta: true,
	translate.EventFunctionCallArgumentsDone:  true,
	translate.EventReasoningSummaryPartAdded:  true,
	translate.EventReasoningSummaryPartDone:   true,
	translate.EventReasoningSummaryTextDelta:  true,
	translate.EventReasoningSummaryTextDone:   true,
	translate.EventReasoningTextDelta:         true,
	translate.EventReasoningTextDone:          true,
	translate.EventResponseCompleted:          true,
	translate.EventResponseFailed:             true,
	translate.EventResponseIncomplete:         true,
	translate.EventError:                      true,
}

// assertStreamContract is the one place the wire contract every streaming
// response must satisfy is written down: the first frame is
// response.created; every frame's own type is a real Responses stream event
// name (validStreamEventTypes above), never an invented one; every frame's
// event: line agrees with its own payload's "type" (parseSSE already
// enforces this at parse time, so this only ever fires here for a
// []sseFrame assembled some other way); sequence_number is strictly
// increasing; the body's own last frame is the "[DONE]" sentinel - checked
// at the frame level, since that is the only form of "ends with data:
// [DONE]\n\n" a []sseFrame retains once parseSSE has already reduced the raw
// bytes to frames; exactly one frame - the one immediately before [DONE],
// never any other - carries one of the three terminator types, so a stream
// that answers twice is caught the same as one that never answers at all;
// and that one terminator's own response.usage is a real, non-null object
// carrying numeric input_tokens/output_tokens/total_tokens and both of the
// nested detail objects Usage's own doc comment says a client dereferences
// unconditionally. Every failure returns immediately after its own
// t.Fatalf so a caller driving this through a stub TB - see this file's own
// mutation tests - observes exactly one failure per broken input, not
// whichever check happened to run last.
func assertStreamContract(t testing.TB, frames []sseFrame) {
	t.Helper()

	if len(frames) == 0 {
		t.Fatalf("assertStreamContract: no frames at all, want at least one real event and the [DONE] sentinel")
		return
	}
	if frames[0].Type != translate.EventResponseCreated {
		t.Fatalf("assertStreamContract: frames[0].Type = %q, want %q (the first frame off the wire)", frames[0].Type, translate.EventResponseCreated)
		return
	}
	if frames[len(frames)-1].Type != "[DONE]" {
		t.Fatalf("assertStreamContract: last frame Type = %q, want the [DONE] sentinel: the body must end \"data: [DONE]\\n\\n\"", frames[len(frames)-1].Type)
		return
	}
	// frames[0].Type == EventResponseCreated and frames[len(frames)-1].Type ==
	// "[DONE]" already both hold at this point; the only way len(frames) could
	// still be 1 is a single element equal to two different string constants
	// at once, which is impossible, so indexing frames[len(frames)-2] below
	// never runs out of bounds.
	terminatorIndex := len(frames) - 2

	terminator := frames[terminatorIndex]
	switch terminator.Type {
	case translate.EventResponseCompleted, translate.EventResponseFailed, translate.EventResponseIncomplete:
	default:
		t.Fatalf("assertStreamContract: terminator type = %q, want one of %q, %q, %q",
			terminator.Type, translate.EventResponseCompleted, translate.EventResponseFailed, translate.EventResponseIncomplete)
		return
	}

	var haveSeq bool
	var lastSeq int64
	for i, f := range frames {
		if f.Type == "[DONE]" {
			continue
		}
		if !validStreamEventTypes[f.Type] {
			t.Fatalf("assertStreamContract: frame[%d] carries type %q, which is not one of the real Responses stream event names", i, f.Type)
			return
		}
		if i != terminatorIndex {
			switch f.Type {
			case translate.EventResponseCompleted, translate.EventResponseFailed, translate.EventResponseIncomplete:
				t.Fatalf("assertStreamContract: frame[%d] carries terminator type %q, but the stream's own terminator is frame[%d]: a stream may answer exactly once",
					i, f.Type, terminatorIndex)
				return
			}
		}
		if f.EventLine != f.Type {
			t.Fatalf("assertStreamContract: frame[%d] event: line %q disagrees with its own payload type %q", i, f.EventLine, f.Type)
			return
		}
		if haveSeq && f.Seq <= lastSeq {
			t.Fatalf("assertStreamContract: frame[%d] (%s) sequence_number = %d, want strictly greater than the previous frame's %d", i, f.Type, f.Seq, lastSeq)
			return
		}
		lastSeq, haveSeq = f.Seq, true
	}

	rawResp, ok := terminator.Fields["response"]
	if !ok {
		t.Fatalf("assertStreamContract: terminator %q carries no \"response\" field", terminator.Type)
		return
	}
	var respFields map[string]json.RawMessage
	if err := json.Unmarshal(rawResp, &respFields); err != nil {
		t.Fatalf("assertStreamContract: terminator %q response is not a JSON object: %v (raw=%s)", terminator.Type, err, rawResp)
		return
	}
	usageRaw, ok := respFields["usage"]
	if !ok || len(usageRaw) == 0 || string(usageRaw) == "null" {
		t.Fatalf("assertStreamContract: terminator %q response.usage = %s, want a non-null usage object", terminator.Type, usageRaw)
		return
	}
	var usageFields map[string]json.RawMessage
	if err := json.Unmarshal(usageRaw, &usageFields); err != nil {
		t.Fatalf("assertStreamContract: terminator %q response.usage is not a JSON object: %v (raw=%s)", terminator.Type, err, usageRaw)
		return
	}
	for _, key := range []string{"input_tokens", "output_tokens", "total_tokens"} {
		raw, ok := usageFields[key]
		if !ok {
			t.Fatalf("assertStreamContract: terminator %q response.usage carries no %q key", terminator.Type, key)
			return
		}
		var n float64
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Fatalf("assertStreamContract: terminator %q response.usage.%s = %s, want a JSON number: %v", terminator.Type, key, raw, err)
			return
		}
	}
	for _, key := range []string{"input_tokens_details", "output_tokens_details"} {
		raw, ok := usageFields[key]
		if !ok || len(raw) == 0 || string(raw) == "null" {
			t.Fatalf("assertStreamContract: terminator %q response.usage.%s = %s, want a non-null nested object", terminator.Type, key, raw)
			return
		}
		var nested map[string]json.RawMessage
		if err := json.Unmarshal(raw, &nested); err != nil {
			t.Fatalf("assertStreamContract: terminator %q response.usage.%s is not a JSON object: %v (raw=%s)", terminator.Type, key, err, raw)
			return
		}
	}
}

// recordingTB lets a test observe that a helper called Fatalf without that
// call reaching the real *testing.T and aborting the test doing the
// observing - the same technique internal/obs/obstest's own gather_test.go
// uses to prove ITS helpers fail loudly, reproduced here rather than
// imported since the type itself is unexported there. Overriding only
// Fatalf leaves every other method (Helper, Name, Cleanup, ...) forwarded to
// the real *testing.T untouched, which matters here specifically because
// waitFor and assertStreamContract both call t.Cleanup-adjacent and
// t.Helper() through the embedded value in their own real-*testing.T path.
type recordingTB struct {
	testing.TB
	fatalMessages []string
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatalMessages = append(r.fatalMessages, fmt.Sprintf(format, args...))
}

// --- newIntegrationServer, newFakeUpstream, createOneTurn, waitFor, doJSON,
// testAuth and the four identity constants, proven together end to end
// against a real Postgres and a real fake upstream: the shape every later
// integration test in this package will actually drive. ---

// TestNewIntegrationServerWiresRealPostgresAndFakeUpstreamEndToEnd is the
// harness's own positive-path proof: a turn created through h actually
// reaches the fake upstream over a real HTTP round trip, actually lands in
// real Postgres once waitFor stops polling, and testOwner/otherOwner are
// real, distinct, working identities rather than constants that merely
// compile - a request under otherBearer for testOwner's own response must
// answer the same tenancy-hiding 404 any other foreign owner gets, and the
// owner's own bearer must still read it back afterward, proving the
// foreign attempt had no side effect.
func TestNewIntegrationServerWiresRealPostgresAndFakeUpstreamEndToEnd(t *testing.T) {
	db := testpg.Open(t)
	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	id := createOneTurn(t, h)

	// This waitFor call is not what proves waitFor itself polls rather than
	// sleeping or no-opping: against a real, fast local Postgres the direct
	// GetResponse two lines below tends to already observe the row completed
	// by the time it runs, waitFor call or not, so a mutant that turned
	// waitFor into a no-op would not reliably fail this test. That guarantee
	// belongs to, and is proven by, the two dedicated TestWaitFor* tests
	// below; this call stays here only because it is the correct, honest way
	// to depend on the detached write in a test that is not about waitFor.
	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(context.Background(), testOwner, id)
		return err == nil && got.Status == store.StatusCompleted
	})

	got, err := db.Store.GetResponse(context.Background(), testOwner, id)
	if err != nil {
		t.Fatalf("GetResponse(testOwner, %s): %v", id, err)
	}
	if got.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusCompleted)
	}

	if got := fake.RequestCount(); got == 0 {
		t.Fatal("the fake upstream received no request at all: either newFakeUpstream's own client never reached it, or createOneTurn/doJSON never actually sent the request")
	}
	last, ok := fake.LastRequest()
	if !ok {
		t.Fatal("fake.LastRequest() reports no request, contradicting a nonzero RequestCount")
	}
	if want := "Bearer " + testBearer; last.Auth != want {
		t.Fatalf("upstream Authorization = %q, want %q: newFakeUpstream must pass the caller's own bearer through, not substitute one of its own", last.Auth, want)
	}

	foreign := doJSON(t, h, http.MethodGet, "/v1/responses/"+id, "", otherBearer)
	if foreign.Code != http.StatusNotFound {
		t.Fatalf("GET by otherBearer for testOwner's own response status = %d, want %d: otherBearer must authenticate as a genuinely different, unprivileged owner, not a second copy of testBearer",
			foreign.Code, http.StatusNotFound)
	}

	own := doJSON(t, h, http.MethodGet, "/v1/responses/"+id, "", testBearer)
	if own.Code != http.StatusOK {
		t.Fatalf("GET by testBearer for its own response, after a foreign attempt, status = %d, want 200 (body=%s)", own.Code, own.Body.String())
	}
}

// TestNewFakeUpstreamWrapsAnArbitraryHandlerNotOnlyFakeupstreamServer
// proves newFakeUpstream's own generality against a handler that has
// nothing to do with the fakeupstream package at all: the returned client's
// own request actually reaches that exact handler, at the exact path
// internal/upstream.Client always posts to, rather than newFakeUpstream
// silently building a client pointed at nothing.
func TestNewFakeUpstreamWrapsAnArbitraryHandlerNotOnlyFakeupstreamServer(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	up := newFakeUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, `{"id":"probe","object":"chat.completion","created":1,"model":"probe",`+
			`"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],`+
			`"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	})

	req, err := http.NewRequest(http.MethodPost, up.Endpoint(), strings.NewReader(`{"model":"probe"}`))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	res, err := up.HTTPClient().Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer res.Body.Close()

	mu.Lock()
	path := gotPath
	mu.Unlock()
	if path != "/chat/completions" {
		t.Fatalf("the wrapped handler observed path = %q, want %q: newFakeUpstream must point the client at the handler it was given, not silently no-op", path, "/chat/completions")
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
}

// TestDoJSONActuallyDrivesTheHandler proves doJSON's own contract in
// isolation rather than only by composition through createOneTurn's own
// body-decode failure or parseSSE's empty-body handling, both of which
// happen to backstop every call site this package currently has: the exact
// method, path, body and bearer doJSON was given actually reach h.ServeHTTP,
// and the *httptest.ResponseRecorder it returns is the very one ServeHTTP
// wrote into. StatusTeapot, not 200, is the handler's own response code
// specifically because *httptest.ResponseRecorder.Code already reads 200 at
// its zero value - a caller that only checked rec.Code == 200 would not
// notice doJSON silently never calling ServeHTTP at all, so this asserts a
// status that value could never produce by accident.
func TestDoJSONActuallyDrivesTheHandler(t *testing.T) {
	var mu sync.Mutex
	var called bool
	var gotMethod, gotPath, gotBody, gotAuth, gotContentType string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		called = true
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		mu.Unlock()
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("handler: read request body: %v", err)
		}
		mu.Lock()
		gotBody = string(raw)
		mu.Unlock()
		w.WriteHeader(http.StatusTeapot)
		io.WriteString(w, "probe-response-body")
	})

	rec := doJSON(t, h, http.MethodPost, "/probe/path", `{"probe":true}`, "probe-bearer")

	mu.Lock()
	defer mu.Unlock()
	if !called {
		t.Fatal("the wrapped handler was never invoked at all: doJSON must have built a recorder nobody's own ServeHTTP ever wrote to")
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("handler observed method = %q, want %q", gotMethod, http.MethodPost)
	}
	if gotPath != "/probe/path" {
		t.Fatalf("handler observed path = %q, want %q", gotPath, "/probe/path")
	}
	if gotBody != `{"probe":true}` {
		t.Fatalf("handler observed body = %q, want %q", gotBody, `{"probe":true}`)
	}
	if want := "Bearer probe-bearer"; gotAuth != want {
		t.Fatalf("handler observed Authorization = %q, want %q", gotAuth, want)
	}
	if gotContentType != "application/json" {
		t.Fatalf("handler observed Content-Type = %q, want %q for a non-empty body", gotContentType, "application/json")
	}
	if rec.Code != http.StatusTeapot {
		t.Fatalf("recorder Code = %d, want %d: doJSON must hand back the very recorder ServeHTTP wrote its response into, not a fresh one still at its own zero-value 200", rec.Code, http.StatusTeapot)
	}
	if rec.Body.String() != "probe-response-body" {
		t.Fatalf("recorder Body = %q, want %q", rec.Body.String(), "probe-response-body")
	}
}

// TestAuthForOwnerAuthenticatesExactlyTheNamedOwner proves the bearer
// authForOwner mints resolves to the owner it was minted for, and only that
// owner - not testOwner, not a placeholder that happened to let the create
// call through. A Server built from a genuinely wrong authenticator would
// still answer 200 to the create call below (ownerFor only needs SOME
// resolvable owner), so the proof has to read the row back under both
// owner ids, not merely check the HTTP status.
func TestAuthForOwnerAuthenticatesExactlyTheNamedOwner(t *testing.T) {
	db := testpg.Open(t)
	up := newFakeUpstream(t, fakeupstream.Default().ServeHTTP)
	const thirdOwner = "owner-harness-third"
	thirdAuth, thirdBearer := authForOwner(t, thirdOwner)
	if thirdBearer == "" {
		t.Fatal("authForOwner returned an empty bearer")
	}

	s := New(Deps{
		Logger: testLogger(t), Auth: thirdAuth, Store: storeHandleFor(db.Store), Upstream: up,
		MaxRequestBytes:  8 << 20,
		SnapshotInterval: productionSnapshotInterval,
		MaxChainDepth:    defaultMaxChainDepth,
		MaxHistoryItems:  defaultMaxHistoryItems,
		PrefixWalkDepth:  defaultPrefixWalkDepth,
	})
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"third owner probe"}]}`, fakeupstream.ModelText)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, thirdBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode create response: %v (body=%s)", err, rec.Body.String())
	}

	// As in the end-to-end smoke test above, this call is not what proves
	// waitFor itself polls rather than no-opping - the dedicated TestWaitFor*
	// tests own that guarantee - it is here only because it is the correct,
	// honest way for a test that is not about waitFor to depend on a
	// detached write.
	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(context.Background(), thirdOwner, resp.ID)
		return err == nil && got.Status == store.StatusCompleted
	})

	if _, err := db.Store.GetResponse(context.Background(), thirdOwner, resp.ID); err != nil {
		t.Fatalf("GetResponse(%s, %s): %v: authForOwner's own bearer did not authenticate as the owner it was minted for", thirdOwner, resp.ID, err)
	}
	if _, err := db.Store.GetResponse(context.Background(), testOwner, resp.ID); err == nil {
		t.Fatal("the row is also visible under testOwner: authForOwner minted a credential that collided with the harness's own default identity instead of a genuinely distinct owner")
	}
}

// TestCreateOneTurnFailsLoudlyWhenTheUpstreamDoesNotKnowTheModel is the
// direct counterpart to the positive-path proof above: driven against a
// fake upstream with no models registered at all, fakeupstream.ModelText
// can only 404, and createOneTurn must surface that as exactly one loud
// failure through the testing.TB it was handed, never a quiet empty string
// a caller could mistake for "no id yet" rather than "the setup already
// failed".
func TestCreateOneTurnFailsLoudlyWhenTheUpstreamDoesNotKnowTheModel(t *testing.T) {
	db := testpg.Open(t)
	up := newFakeUpstream(t, fakeupstream.New().ServeHTTP)
	s := newIntegrationServer(t, db.Store, up)

	stub := &recordingTB{TB: t}
	id := createOneTurn(stub, s.Handler())

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v (returned id=%q)", len(stub.fatalMessages), stub.fatalMessages, id)
	}
}

// --- waitFor: proven from both directions, since a harness wait helper
// that is wrong in either one produces a suite that is wrong in the same
// direction every single time it is used. ---

// TestWaitForReturnsAsSoonAsThePredicateBecomesTrue proves waitFor is a
// genuine poll, not disguised sequencing on a fixed sleep: the predicate is
// asked repeatedly, and waitFor returns the moment it answers true rather
// than waiting out its own configured deadline regardless.
func TestWaitForReturnsAsSoonAsThePredicateBecomesTrue(t *testing.T) {
	origTimeout, origPoll := waitForDefaultTimeout, waitForPollInterval
	waitForDefaultTimeout, waitForPollInterval = 5*time.Second, 5*time.Millisecond
	t.Cleanup(func() { waitForDefaultTimeout, waitForPollInterval = origTimeout, origPoll })

	const becomesTrueAt = 3
	var calls int
	start := time.Now()
	waitFor(t, func() bool {
		calls++
		return calls >= becomesTrueAt
	})
	elapsed := time.Since(start)

	if calls != becomesTrueAt {
		t.Fatalf("predicate invoked %d time(s), want exactly %d: waitFor must return the instant the predicate turns true, not keep polling past it", calls, becomesTrueAt)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("waitFor took %s to observe a predicate that turned true after %d short polls, want it to return promptly rather than sequencing on a longer wait regardless of the predicate", elapsed, becomesTrueAt)
	}
}

// TestWaitForFailsLoudlyWhenThePredicateNeverBecomesTrue is the negative
// direction: a predicate that never turns true must produce exactly one
// loud failure through the testing.TB waitFor was handed, and the
// predicate must genuinely have been polled more than once before that
// failure fires - a single check followed by an immediate, silent give-up
// would be indistinguishable from a real poll to any test that only checked
// "did it eventually fail".
func TestWaitForFailsLoudlyWhenThePredicateNeverBecomesTrue(t *testing.T) {
	origTimeout, origPoll := waitForDefaultTimeout, waitForPollInterval
	waitForDefaultTimeout, waitForPollInterval = 100*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { waitForDefaultTimeout, waitForPollInterval = origTimeout, origPoll })

	var calls int
	stub := &recordingTB{TB: t}
	waitFor(stub, func() bool {
		calls++
		return false
	})

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	if !strings.Contains(stub.fatalMessages[0], "waitFor") {
		t.Errorf("failure message %q does not name waitFor", stub.fatalMessages[0])
	}
	if calls < 2 {
		t.Fatalf("predicate was invoked %d time(s), want at least 2: waitFor must actually poll, not check once and declare defeat", calls)
	}
}

// --- assertStreamContract: proven positive against a real stream off a
// real handler, then proven to catch every named violation exactly once
// and by the right check, never a different one. ---

// TestAssertStreamContractAcceptsARealCleanStream drives an actual
// streaming turn through a real *Server and a real fake upstream, parses
// its own wire bytes with parseSSE, and feeds the result straight into
// assertStreamContract - the guarantee proven against the path itself, not
// against a hand-built stand-in for what that path is assumed to produce.
func TestAssertStreamContractAcceptsARealCleanStream(t *testing.T) {
	db := testpg.Open(t)
	up := newFakeUpstream(t, fakeupstream.Default().ServeHTTP)
	s := newIntegrationServer(t, db.Store, up)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"contract probe"}]}`, fakeupstream.ModelText)
	rec := doJSON(t, s.Handler(), http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	frames := parseSSE(t, rec.Body.String())
	assertStreamContract(t, frames)
}

// contractUsage renders a terminator's own response.usage field: the real
// translate.Usage wire shape (both nested detail objects always present,
// per Usage's own doc comment) when withDetails is true, or a hand-built
// object missing both when it is false - the one shape the real type can
// never itself produce, needed to prove assertStreamContract's own nested-
// object check is doing real work rather than being trivially satisfied by
// every value translate.Usage's Go type can hold.
func contractUsage(t testing.TB, withDetails bool) json.RawMessage {
	t.Helper()
	var v any
	if withDetails {
		v = translate.Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}
	} else {
		v = map[string]any{"input_tokens": 10, "output_tokens": 5, "total_tokens": 15}
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("contractUsage: %v", err)
	}
	return b
}

// contractFrame builds one synthetic, internally consistent sseFrame -
// event: line agreeing with payload type, by construction - carrying
// "response":{"usage":usage} when usage is non-nil, the shape a terminator
// frame needs and a non-terminator frame must not carry.
func contractFrame(t testing.TB, typ string, seq int64, usage json.RawMessage) sseFrame {
	t.Helper()
	fields := map[string]json.RawMessage{}
	typJSON, err := json.Marshal(typ)
	if err != nil {
		t.Fatalf("contractFrame: marshal type: %v", err)
	}
	fields["type"] = typJSON
	seqJSON, err := json.Marshal(seq)
	if err != nil {
		t.Fatalf("contractFrame: marshal seq: %v", err)
	}
	fields["sequence_number"] = seqJSON
	if usage != nil {
		respFields := map[string]json.RawMessage{"usage": usage}
		respJSON, err := json.Marshal(respFields)
		if err != nil {
			t.Fatalf("contractFrame: marshal response: %v", err)
		}
		fields["response"] = respJSON
	}
	return sseFrame{EventLine: typ, Type: typ, Seq: seq, Fields: fields}
}

// contractBaseline is the minimal three-frame stream that satisfies every
// clause of assertStreamContract at once: created, a completed terminator
// with a genuinely valid usage object, then [DONE]. Every mutation test
// below starts from a fresh copy of exactly this and breaks exactly one
// clause, so a failure it reports can only ever be attributed to the one
// thing that test changed.
func contractBaseline(t testing.TB) []sseFrame {
	t.Helper()
	return []sseFrame{
		contractFrame(t, translate.EventResponseCreated, 1, nil),
		contractFrame(t, translate.EventResponseCompleted, 2, contractUsage(t, true)),
		{Type: "[DONE]"},
	}
}

// TestAssertStreamContractRejectsNoFramesAtAll is the harness's own defence
// against the exact shape a silently-failed setup produces: a caller whose
// request was never actually sent, or whose response body was never
// actually read, hands assertStreamContract a nil or empty slice - not a
// broken stream, but no stream at all - and this must be a loud, named
// failure rather than a vacuous pass over zero frames.
func TestAssertStreamContractRejectsNoFramesAtAll(t *testing.T) {
	for _, frames := range [][]sseFrame{nil, {}} {
		stub := &recordingTB{TB: t}
		assertStreamContract(stub, frames)
		if len(stub.fatalMessages) != 1 {
			t.Fatalf("frames=%#v: Fatalf calls = %d, want exactly 1; messages: %v", frames, len(stub.fatalMessages), stub.fatalMessages)
		}
	}
}

// TestAssertStreamContractCatchesEachContractViolation is the mutation
// suite: contractBaseline passes cleanly (checked first, as its own setup
// check, so a broken fixture cannot be mistaken for a working check), and
// each case below breaks exactly one clause and asserts both that
// assertStreamContract fails exactly once, not silently and not more than
// once, and that the one message it produces names the clause that case
// actually broke - proving each guarantee fails for its own reason, not
// merely that some input exists that makes the function fail at all.
func TestAssertStreamContractCatchesEachContractViolation(t *testing.T) {
	setupCheck := &recordingTB{TB: t}
	assertStreamContract(setupCheck, contractBaseline(t))
	if len(setupCheck.fatalMessages) != 0 {
		t.Fatalf("setup check: a genuinely valid synthetic stream failed assertStreamContract: %v", setupCheck.fatalMessages)
	}

	cases := []struct {
		name          string
		mutate        func(t *testing.T, frames []sseFrame) []sseFrame
		wantSubstring string
	}{
		{
			name: "first frame is not response.created",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				frames[0] = contractFrame(t, translate.EventResponseInProgress, 1, nil)
				return frames
			},
			wantSubstring: translate.EventResponseCreated,
		},
		{
			name: "the stream never carries the DONE sentinel",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				return frames[:len(frames)-1]
			},
			wantSubstring: "[DONE]",
		},
		{
			name: "the terminator is not one of the three terminal types",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				frames[1] = contractFrame(t, translate.EventResponseInProgress, 2, contractUsage(t, true))
				return frames
			},
			wantSubstring: "terminator type",
		},
		{
			name: "a second real terminator event appears before the actual one",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				// frames is [created, terminator, DONE]; splice in an extra,
				// equally well-formed terminator ahead of the real one so two
				// real terminator events both precede [DONE], not merely a
				// non-terminator frame that happens to sit in the same slot
				// the sibling case above already covers.
				extra := contractFrame(t, translate.EventResponseCompleted, 2, contractUsage(t, true))
				real := contractFrame(t, translate.EventResponseCompleted, 3, contractUsage(t, true))
				return []sseFrame{frames[0], extra, real, frames[2]}
			},
			wantSubstring: "may answer exactly once",
		},
		{
			name: "a mid-stream frame carries an invented event type",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				invented := contractFrame(t, "response.this_type_does_not_exist_anywhere", 2, nil)
				real := contractFrame(t, translate.EventResponseCompleted, 3, contractUsage(t, true))
				return []sseFrame{frames[0], invented, real, frames[2]}
			},
			wantSubstring: "not one of the real Responses stream event names",
		},
		{
			name: "a frame's own event: line disagrees with its payload type",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				mismatched := frames[0]
				mismatched.EventLine = "response.something_else"
				frames[0] = mismatched
				return frames
			},
			wantSubstring: "disagrees with its own payload type",
		},
		{
			name: "sequence_number does not strictly increase",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				frames[1] = contractFrame(t, translate.EventResponseCompleted, 1, contractUsage(t, true))
				return frames
			},
			wantSubstring: "sequence_number",
		},
		{
			name: "the terminator's own usage is null",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				frames[1] = contractFrame(t, translate.EventResponseCompleted, 2, json.RawMessage("null"))
				return frames
			},
			wantSubstring: "response.usage",
		},
		{
			name: "the terminator's own usage is missing both nested detail objects",
			mutate: func(t *testing.T, frames []sseFrame) []sseFrame {
				frames[1] = contractFrame(t, translate.EventResponseCompleted, 2, contractUsage(t, false))
				return frames
			},
			wantSubstring: "input_tokens_details",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frames := tc.mutate(t, contractBaseline(t))
			stub := &recordingTB{TB: t}
			assertStreamContract(stub, frames)

			if len(stub.fatalMessages) != 1 {
				t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
			}
			if !strings.Contains(stub.fatalMessages[0], tc.wantSubstring) {
				t.Errorf("failure message %q does not contain %q", stub.fatalMessages[0], tc.wantSubstring)
			}
		})
	}
}
