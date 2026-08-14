//go:build integration

// This file closes two gaps neither create_stream_test.go (the streaming
// wire contract, against a hand-driven store) nor create_sync_integration_test.go
// (replay, against real Postgres) covers on its own: whether a streaming
// turn's own detached write actually lands in real Postgres without an
// operator ever having to wait for the reaper to notice a stuck row, and
// what a client asking for nothing to be stored is owed when persistence
// itself is unavailable or would refuse to cooperate. The second question
// only has a real answer when the store cannot merely fail cleanly but
// cannot be touched at all - see testpg.PanicStore's own doc comment - so
// every test below that claims "store:false touches nothing" pairs that
// claim with a store that turns any touch into a loud, unrecoverable
// failure rather than a silently absorbed one.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// --- a streaming turn's own detached write reaches real Postgres unaided ---

// TestStreamingTurnIsPersisted drives a real streaming create through the
// real handler and real Postgres, then checks every part of the persistence
// contract finishTurn's own doc comment claims: the wire contract itself
// (assertStreamContract), the terminal event's own status, that the stored
// row reaches store.StatusCompleted by itself - waitFor polls, it never
// calls FailStaleResponses, so a row this test observes as completed got
// there through finishTurn's own detached write, not through the reaper
// retiring a row that was left stuck - that the usage finishTurn wrote
// matches the usage the client already read off the stream, and that a
// follow-up GET on the same id answers with the assistant's own rendered
// text, not merely with a 200.
func TestStreamingTurnIsPersisted(t *testing.T) {
	db := testpg.Open(t)
	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"stream persistence probe"}]}`, fakeupstream.ModelText)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	frames := parseSSE(t, rec.Body.String())
	assertStreamContract(t, frames)

	terminator := frames[len(frames)-2]
	if terminator.Type != translate.EventResponseCompleted {
		t.Fatalf("terminal event type = %q, want %q", terminator.Type, translate.EventResponseCompleted)
	}
	terminal := decodeResponse(t, terminator)
	if terminal.Status != translate.StatusCompleted {
		t.Fatalf("terminal response.status = %q, want %q", terminal.Status, translate.StatusCompleted)
	}
	if terminal.Usage == nil {
		t.Fatal("terminal response.usage = nil, want a real usage object off the wire before this test can compare it against what got stored")
	}

	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(context.Background(), testOwner, terminal.ID)
		return err == nil && got.Status == store.StatusCompleted
	})

	got, err := db.Store.GetResponse(context.Background(), testOwner, terminal.ID)
	if err != nil {
		t.Fatalf("GetResponse(%s): %v", terminal.ID, err)
	}
	if got.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusCompleted)
	}

	var storedUsage translate.Usage
	if err := json.Unmarshal(got.Usage, &storedUsage); err != nil {
		t.Fatalf("unmarshal stored usage %s: %v", got.Usage, err)
	}
	if storedUsage != *terminal.Usage {
		t.Fatalf("stored usage = %+v, want %+v (the exact usage the client already read off the terminal event)", storedUsage, *terminal.Usage)
	}

	getRec := doJSON(t, h, http.MethodGet, "/v1/responses/"+terminal.ID, "", testBearer)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (body=%s)", getRec.Code, getRec.Body.String())
	}
	if !strings.Contains(getRec.Body.String(), "output_text") {
		t.Fatalf("GET body = %s, want it to contain %q", getRec.Body.String(), "output_text")
	}

	var retrieved translate.Response
	if err := json.Unmarshal(getRec.Body.Bytes(), &retrieved); err != nil {
		t.Fatalf("decode GET response: %v (body=%s)", err, getRec.Body.String())
	}
	if len(retrieved.Output) != 1 || retrieved.Output[0].Message == nil || len(retrieved.Output[0].Message.Content) != 1 {
		t.Fatalf("GET output = %+v, want exactly one message with one content part", retrieved.Output)
	}
	if len(terminal.Output) != 1 || terminal.Output[0].Message == nil || len(terminal.Output[0].Message.Content) != 1 {
		t.Fatalf("terminal output = %+v, want exactly one message with one content part", terminal.Output)
	}
	if got, want := retrieved.Output[0].Message.Content[0].Text, terminal.Output[0].Message.Content[0].Text; got != want {
		t.Fatalf("GET output_text = %q, want %q (the same text the client already read off the stream)", got, want)
	}
}

// --- store:false is unaffected by a database that is genuinely gone ---

// TestStoreFalseSurvivesAClosedDatabase reproduces the chaos case store:false
// exists to survive: Postgres is not merely slow or returning errors on some
// unrelated query, its own connection pool is closed, and the stateless path
// must still work end to end regardless. It opens its own, independent
// *store.Postgres against the same database testpg.Open already migrated,
// rather than closing db.Store itself: db.Store's own pool is the one
// *pgxpool.Pool every other test in this binary shares for the whole run
// (testpg.Open's own doc comment), and closing that pool out from under one
// test would leave every later test in the binary without a working
// database, not merely this one. newIntegrationServer's own st parameter
// accepts a store.Store directly for exactly this reason - this test can
// hand it the independent pool below without a second constructor to keep
// in sync - so this test's own fault only ever affects the one server built
// on it, never any other test sharing the same binary.
//
// A pool being reported closed is not the same fact as a request that
// depends on it actually failing: proving the fault fired means observing
// the store-dependent path break, not merely calling Ping and trusting the
// result. This does both - Ping directly, and a store:true create through
// the real handler - before trusting that a store:false request succeeding
// afterward means anything at all.
func TestStoreFalseSurvivesAClosedDatabase(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()

	pg, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: db.DSN})
	if err != nil {
		t.Fatalf("open an independent pool against the harness's own database: %v", err)
	}

	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, pg, up)
	h := s.Handler()

	pg.Close()

	if err := pg.Ping(ctx); err == nil {
		t.Fatal("Ping after Close = nil, want an error: the pool this test closed must actually be unusable before anything below can prove what it claims to")
	}

	storedBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"must never reach a closed pool"}]}`, fakeupstream.ModelText)
	failRec := doJSON(t, h, http.MethodPost, "/v1/responses", storedBody, testBearer)
	assertErrorEnvelope(t, failRec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	streamBody := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"closed database, streaming"}]}`, fakeupstream.ModelText)
	streamRec := doJSON(t, h, http.MethodPost, "/v1/responses", streamBody, testBearer)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("store:false streaming create against a closed pool status = %d, want 200 (body=%s)", streamRec.Code, streamRec.Body.String())
	}
	frames := parseSSE(t, streamRec.Body.String())
	assertStreamContract(t, frames)
	terminator := frames[len(frames)-2]
	if terminator.Type != translate.EventResponseCompleted {
		t.Fatalf("terminal event type = %q, want %q", terminator.Type, translate.EventResponseCompleted)
	}

	syncBody := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"closed database, synchronous"}]}`, fakeupstream.ModelText)
	syncRec := doJSON(t, h, http.MethodPost, "/v1/responses", syncBody, testBearer)
	if syncRec.Code != http.StatusOK {
		t.Fatalf("store:false synchronous create against a closed pool status = %d, want 200 (body=%s)", syncRec.Code, syncRec.Body.String())
	}
	if !strings.Contains(syncRec.Body.String(), `"status":"completed"`) {
		t.Fatalf("store:false synchronous body = %s, want it to contain %q", syncRec.Body.String(), `"status":"completed"`)
	}
	var syncResp translate.Response
	if err := json.Unmarshal(syncRec.Body.Bytes(), &syncResp); err != nil {
		t.Fatalf("decode store:false synchronous response: %v (body=%s)", err, syncRec.Body.String())
	}
	if syncResp.Status != translate.StatusCompleted {
		t.Fatalf("store:false synchronous response.status = %q, want %q", syncResp.Status, translate.StatusCompleted)
	}
}

// --- store:false touches no store call at all, proven rather than assumed ---

// TestStoreFalsePerformsZeroQueries builds a server whose only store is
// testpg.PanicStore - every method panics unconditionally - and posts both a
// streaming and a non-streaming store:false request through it. Neither
// request names anything this layer could special-case: a passing run means
// the whole call chain (openTurn, persistInput, finishTurn or its absence)
// never reached a single one of PanicStore's methods, not merely that the
// particular calls this test happened to think of were skipped. This needs
// no real Postgres at all - PanicStore is the only store either request can
// reach - so it is included here as the direct pairing to
// TestStoreFalseSurvivesAClosedDatabase above: one proves store:false
// survives a database that answers with failure, this one proves it never
// asks in the first place.
func TestStoreFalsePerformsZeroQueries(t *testing.T) {
	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, testpg.PanicStore{}, up)
	h := s.Handler()

	streamBody := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"panic-guarded stream"}]}`, fakeupstream.ModelText)
	streamRec := doJSON(t, h, http.MethodPost, "/v1/responses", streamBody, testBearer)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("streaming store:false status = %d, want 200 (body=%s): a non-200 here means some call reached PanicStore and was recovered into a failure instead of a clean stream",
			streamRec.Code, streamRec.Body.String())
	}
	frames := parseSSE(t, streamRec.Body.String())
	assertStreamContract(t, frames)

	syncBody := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"panic-guarded sync"}]}`, fakeupstream.ModelText)
	syncRec := doJSON(t, h, http.MethodPost, "/v1/responses", syncBody, testBearer)
	if syncRec.Code != http.StatusOK {
		t.Fatalf("synchronous store:false status = %d, want 200 (body=%s): a non-200 here means some call reached PanicStore and was recovered into a failure instead of a clean response",
			syncRec.Code, syncRec.Body.String())
	}
	var syncResp translate.Response
	if err := json.Unmarshal(syncRec.Body.Bytes(), &syncResp); err != nil {
		t.Fatalf("decode synchronous store:false response: %v (body=%s)", err, syncRec.Body.String())
	}
	if syncResp.Status != translate.StatusCompleted {
		t.Fatalf("synchronous store:false response.status = %q, want %q", syncResp.Status, translate.StatusCompleted)
	}
}

// --- store:false under failure and disconnect, not only the clean finish ---
//
// Every create path funnels the decision "may this turn's own outcome be
// scheduled onto finishTurn at all" through one `if t.Req.Store` check at
// its own call site - createSync's happy path, failCreate, and
// createStreaming's terminate closure each own one, independently. A clean
// completion exercises exactly one value of every OTHER condition nearby
// (no error, no disconnect, no truncation), so a defect that widens only
// ONE call site's own gate to also fire on a specific failure or disconnect
// shape - and only that shape - produces a clean completion identical to
// today's, on both stream and sync, store:false or not. testpg.PanicStore
// alone cannot even prove such a defect landed: finishTurn's own leading
// `if !t.Req.Store { return }` (persist.go) still stops it before any store
// method is ever called, so the observable symptom is not a touched store
// but a goroutine scheduled for no reason. ScheduledPersistence - a
// monotonic count of every schedulePersist call this server has ever made,
// not a snapshot of how many happen to still be running - is what actually
// discriminates a widened gate from a correctly closed one, and is the
// assertion every test below is built around.
func newStoreFalsePanicServer(t testing.TB) *Server {
	t.Helper()
	up := newFakeUpstream(t, fakeupstream.Default().ServeHTTP)
	return newIntegrationServer(t, testpg.PanicStore{}, up)
}

// TestFailCreateStoreFalseNeverSchedulesPersistenceOnInternalTranslateError
// closes the one persistence gate no real chat.completions reply can ever
// reach: translateCompletion's own internal failure - an *accumulator*
// invariant, never an *upstream.Error - the exact shape
// TestFailCreateNonUpstreamErrorStillAnswers500AndMarksTurnFailed already
// drives for store:true (create_sync_test.go), and for the same reason that
// test gives: translateCompletion opens one brand new, never-yet-flushed
// splitter and calls Ingest on it exactly once before Close, so the one
// condition that error class depends on (Split called after Flush already
// ran) can never actually occur through this call pattern - no real
// upstream body, malformed or otherwise, can manufacture it. failCreate is
// driven directly here for that reason, not as a shortcut: it is the real,
// production failCreate, the same function create_sync.go's own call site
// reaches on this exact error class, just reached the one way this error
// class is ever reachable at all.
func TestFailCreateStoreFalseNeverSchedulesPersistenceOnInternalTranslateError(t *testing.T) {
	s := New(Deps{Store: storeHandleFor(testpg.PanicStore{})})

	tr := &turn{
		ID: "resp_internal_store_false", OwnerID: "owner-1", Bearer: "bearer-1",
		CreatedAt: time.Now().UTC(),
		Req:       &createRequest{Store: false, Stream: false, Req: &translate.ResponseRequest{Model: "m"}},
		Assemble:  translate.AssembleOptions{ID: "resp_internal_store_false", Model: "m"},
	}

	rec := httptest.NewRecorder()
	s.failCreate(context.Background(), rec, tr, fmt.Errorf("accumulator: invariant violated"))

	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: failCreate must never schedule a write for a store:false turn, on this error class or any other", got)
	}
}

// TestCreateSyncStoreFalseNeverSchedulesPersistenceOnIncompleteFinish drives
// a real, synchronous store:false create against fakeupstream.ModelLength -
// a completion genuinely cut short by the token budget, the same fixture
// TestCreateSyncStoreTrueLengthFinishPersistsIncompleteDetails already
// proves persists correctly for store:true - and checks that an incomplete
// outcome earns no more persistence than a clean one does.
func TestCreateSyncStoreFalseNeverSchedulesPersistenceOnIncompleteFinish(t *testing.T) {
	s := newStoreFalsePanicServer(t)
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelLength)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, rec.Body.String())
	}
	// Ground truth that the fixture actually did what this test depends on,
	// not merely that the request answered 200: a mutant (or a future
	// change to fakeupstream.ModelLength) that quietly turned this into an
	// ordinary clean completion would make the assertion below vacuous.
	if resp.Status != translate.StatusIncomplete {
		t.Fatalf("response.status = %q, want %q: fakeupstream.ModelLength must genuinely truncate before this test's own gate assertion means anything", resp.Status, translate.StatusIncomplete)
	}
	if resp.IncompleteDetails == nil || resp.IncompleteDetails.Reason != translate.IncompleteReasonMaxOutputTokens {
		t.Fatalf("response.incomplete_details = %+v, want reason %q", resp.IncompleteDetails, translate.IncompleteReasonMaxOutputTokens)
	}

	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: an incomplete finish must not persist a store:false turn any more than a clean one does", got)
	}
}

// TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnDisconnect reuses
// failAfterWriter (create_stream_test.go) - a deterministic client-side
// write failure, not a race against how quickly an OS notices a closed
// socket - the same technique
// TestCreateStreamingClientDisconnectMidGenerationStopsCleanly already uses
// to force a real disconnect for store:true. allow=2 lets exactly
// response.created and response.in_progress through, guaranteeing the
// failure lands on the first real content-bearing event fakeupstream's own
// textScenario produces, mid-generation, on every run rather than most.
func TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnDisconnect(t *testing.T) {
	s := newStoreFalsePanicServer(t)

	disconnectBefore := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelText)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testBearer)

	fw := newFailAfterWriter(2)
	s.Handler().ServeHTTP(fw, req)

	// Ground truth the disconnect actually fired, not merely that the
	// handler returned: the counter this server increments exactly once per
	// disconnected stream (create_stream.go's own markDisconnected) must
	// have moved, and the buffer this simulated client actually received
	// must never carry a clean finish.
	disconnectAfter := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	if disconnectAfter != disconnectBefore+1 {
		t.Fatalf("client_disconnect_midstream_total moved by %v, want 1: the disconnect this test depends on never actually fired", disconnectAfter-disconnectBefore)
	}
	if bytes.Contains(fw.buf.Bytes(), []byte(translate.EventResponseCompleted)) {
		t.Fatalf("a disconnected client's own buffer carries response.completed: %s", fw.buf.Bytes())
	}

	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: a disconnected store:false stream must never schedule a write, the same as a clean one", got)
	}
}

// TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnTruncatedUpstream
// drives a real, streaming store:false create against
// fakeupstream.ModelTruncate - a connection that closes mid-reply without
// ever sending the "[DONE]" sentinel, the same fixture
// TestCreateStreamingTruncatedUpstreamReportsFailedNotCompleted already
// proves persists correctly for store:true - while the CLIENT stays fully
// connected throughout, the direct complement to the disconnect test above:
// there the client goes away and the upstream is healthy, here the upstream
// breaks and the client is still reading normally.
func TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnTruncatedUpstream(t *testing.T) {
	s := newStoreFalsePanicServer(t)
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelTruncate)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	frames := parseSSE(t, rec.Body.String())
	if len(frames) < 2 {
		t.Fatalf("frames = %v, want at least a terminator and the [DONE] sentinel", frames)
	}
	terminator := frames[len(frames)-2]
	// Ground truth the upstream connection genuinely broke mid-reply, not
	// merely that the request answered 200: a mutant that quietly let this
	// read as a clean finish would make the gate assertion below vacuous.
	if terminator.Type != translate.EventResponseFailed {
		t.Fatalf("terminal event type = %q, want %q: fakeupstream.ModelTruncate must genuinely break mid-stream before this test's own gate assertion means anything", terminator.Type, translate.EventResponseFailed)
	}
	resp := decodeResponse(t, terminator)
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError {
		t.Fatalf("terminal response.error = %+v, want a server_error object", resp.Error)
	}

	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: a truncated upstream must not persist a store:false turn any more than a clean one does", got)
	}
}

// TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnUpstreamFailureBeforeFirstFrame
// drives a real, streaming store:false create against
// fakeupstream.ModelUnavailable, which answers every call with a plain 503
// and never opens a stream at all: internal/upstream.Client.Stream's own
// retry loop is configured at MaxRetries:0 (newFakeUpstream's own
// construction), so the classified failure returns before createStreaming
// ever calls stream.Next a single time. This is the one streaming failure
// shape distinct from both other streaming tests above: no client
// disconnect, no upstream connection that opened and then broke - the
// upstream connection never opens at all, so the exact event sequence,
// checked below, must carry no real content frame whatsoever, only the two
// skeleton events every stream opens with, the terminator and the sentinel.
func TestCreateStreamingStoreFalseNeverSchedulesPersistenceOnUpstreamFailureBeforeFirstFrame(t *testing.T) {
	s := newStoreFalsePanicServer(t)
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelUnavailable)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	frames := parseSSE(t, rec.Body.String())
	wantTypes := []string{translate.EventResponseCreated, translate.EventResponseInProgress, translate.EventResponseFailed, "[DONE]"}
	if got := eventTypes(frames); !stringSlicesEqual(got, wantTypes) {
		t.Fatalf("event type sequence = %v, want %v: the upstream failure must land before any real content frame, not merely end the stream in failure somehow", got, wantTypes)
	}
	terminator := frames[len(frames)-2]
	resp := decodeResponse(t, terminator)
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError {
		t.Fatalf("terminal response.error = %+v, want a server_error object", resp.Error)
	}

	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: an upstream failure before the first frame must not persist a store:false turn any more than a clean one does", got)
	}
}

// --- an item type this layer never learned to model still gets through ---

// unknownToolCallItem is a well-formed JSON object of a type nothing in
// internal/translate models: not a message, not a function call, not
// reasoning, not an item_reference. translate.Item's own UnmarshalJSON keeps
// bytes like these verbatim in its Unknown field precisely so a client that
// replays its whole history on every turn never has this item silently
// dropped or rewritten just because this deployment has not learned its
// shape yet.
const unknownToolCallItem = `{"type":"custom_tool_call","call_id":"call_unknown_1","name":"opaque_tool","input":"{\"x\":1}"}`

// TestUnknownInputItemNeverFails mixes an ordinary user message with
// unknownToolCallItem in one turn's own input and checks the four things
// that must all hold at once for "an unmodelled item type never fails a
// turn" to be more than a claim: the turn completes normally, the unmodelled
// item is durably stored and comes back from a real GET on input_items
// byte-for-byte identical to what was sent, it never appears anywhere in the
// completed turn's own output, and the drift counter this deployment would
// alert on actually moved. The counter is read by an exact delta rather than
// merely "moved upward at all" - decodeCreate observes this exact item once
// while parsing the request, the one place this metric counts a genuine
// arrival (see persist.go's openTurn, which deliberately leaves its own
// render-time OnUnknownItem unwired to this counter so re-rendering the
// same item within the same request, or replaying it on a later cold
// rebuild, cannot inflate an arrival-rate signal with no new arrival behind
// it), so a single unmodelled item in one request contributes exactly one,
// and a test that only checked "greater than before" would not notice that
// count drifting from what an operator's own rate comparison depends on.
// "custom_tool_call" is itself outside obs's own bounded item-type
// vocabulary (see obs.CountUnknownItemType), so it is read back under the
// bounded "other" label, not its own raw string.
func TestUnknownInputItemNeverFails(t *testing.T) {
	db := testpg.Open(t)
	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	labels := map[string]string{"type": "other"}
	before := obstest.CounterValue(t, "unknown_item_type_total", labels)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"mixed input probe"},%s]}`,
		fakeupstream.ModelText, unknownToolCallItem)
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	frames := parseSSE(t, rec.Body.String())
	assertStreamContract(t, frames)

	terminator := frames[len(frames)-2]
	if terminator.Type != translate.EventResponseCompleted {
		t.Fatalf("terminal event type = %q, want %q: a turn carrying an unmodelled input item must still complete normally", terminator.Type, translate.EventResponseCompleted)
	}
	terminal := decodeResponse(t, terminator)

	after := obstest.CounterValue(t, "unknown_item_type_total", labels)
	if after != before+1 {
		t.Fatalf("unknown_item_type_total{type=other} moved by %v, want exactly 1 (one arrival, counted once at decode time)",
			after-before)
	}

	for _, item := range terminal.Output {
		if item.Type == "custom_tool_call" {
			t.Fatalf("terminal response.output carries a custom_tool_call item: %+v, want the unmodelled INPUT item never echoed into output", terminal.Output)
		}
	}
	if len(terminal.Output) != 1 || terminal.Output[0].Message == nil {
		t.Fatalf("terminal response.output = %+v, want exactly the one assistant message the model actually produced", terminal.Output)
	}

	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(context.Background(), testOwner, terminal.ID)
		return err == nil && got.Status == store.StatusCompleted
	})

	listRec := doJSON(t, h, http.MethodGet, "/v1/responses/"+terminal.ID+"/input_items", "", testBearer)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list input_items status = %d, want 200 (body=%s)", listRec.Code, listRec.Body.String())
	}
	env := decodeListEnvelope(t, listRec.Body.Bytes())
	if len(env.Data) != 2 {
		t.Fatalf("list input_items returned %d item(s), want 2 (the user message and the unmodelled item)", len(env.Data))
	}

	var found bool
	var storedRaw json.RawMessage
	for _, raw := range env.Data {
		var probe struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil {
			t.Fatalf("decode listed item: %v (raw=%s)", err, raw)
		}
		if probe.Type == "custom_tool_call" {
			found = true
			storedRaw = raw
		}
	}
	if !found {
		t.Fatalf("no custom_tool_call item among %d listed input items", len(env.Data))
	}

	var wantCompact, gotCompact bytes.Buffer
	if err := json.Compact(&wantCompact, []byte(unknownToolCallItem)); err != nil {
		t.Fatalf("compact the sent item for comparison: %v", err)
	}
	if err := json.Compact(&gotCompact, storedRaw); err != nil {
		t.Fatalf("compact the listed item for comparison: %v", err)
	}
	if wantCompact.String() != gotCompact.String() {
		t.Fatalf("listed unmodelled item = %s, want exactly %s (verbatim, not merely the same type)", gotCompact.String(), wantCompact.String())
	}
}
