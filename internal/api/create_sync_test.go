package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// newCreateSyncTestServer wires a *Server against a real upstream.Client
// pointed at upURL and st as the store handle: the same two dependencies
// createSync actually reads (s.deps.Upstream, s.deps.Store), never a stand-in
// for either. maxRetries is left to the caller so a test scripting a
// permanent failure is not stuck paying internal/upstream's own backoff
// schedule for retries it does not care about.
func newCreateSyncTestServer(t *testing.T, upURL string, maxRetries int, st store.Store) *Server {
	t.Helper()
	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	upClient, err := upstream.New(upstream.Options{
		BaseURL: upURL, APIKeyMode: upstream.APIKeyPassthrough, MaxRetries: maxRetries, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}
	return New(Deps{
		Auth: authenticator, Upstream: upClient, Store: storeHandleFor(st),
		MaxRequestBytes: testMaxRequestBytes, MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50,
	})
}

// startFakeUpstream stands up fakeupstream.Default() behind a real listener,
// closing both in the order fakeupstream.Server.Close's own doc comment
// requires (the fake before the listener that serves it).
func startFakeUpstream(t *testing.T) (*fakeupstream.Server, string) {
	t.Helper()
	fake := fakeupstream.Default()
	hs := httptest.NewServer(fake)
	t.Cleanup(hs.Close)
	t.Cleanup(fake.Close)
	return fake, hs.URL
}

// newSingleStepFakeUpstream registers one model with exactly one scripted
// Step, repeated for every call past the first (fakeupstream.Scenario's own
// stepAt rule): enough for a test that only needs one specific upstream
// answer and does not want fakeupstream.Default's other seven models in
// scope at all.
func newSingleStepFakeUpstream(t *testing.T, model string, step fakeupstream.Step) string {
	t.Helper()
	fake := fakeupstream.New()
	fake.Register(model, fakeupstream.Scenario{Steps: []fakeupstream.Step{step}})
	hs := httptest.NewServer(fake)
	t.Cleanup(hs.Close)
	t.Cleanup(fake.Close)
	return hs.URL
}

// syncStore is a store.Store recording every response row createSync's own
// call chain writes through openTurn and the detached finishTurn goroutine,
// with a channel a test can wait on instead of polling. finishTurn's own
// last store call is PutPrefixBlob for a turn whose outcome is one
// historyReplayable allows (savePrefix runs), but SetResponseStatus for one
// it does not (savePrefix never runs at all - see finishTurn's own doc
// comment on why a failed turn must never cache a prefix): waiting on
// PutPrefixBlob alone would time out forever on exactly the failure
// scenarios this store exists to observe, so the signal fires from
// whichever of the two calls turns out to be finishTurn's actual last one,
// decided the same way finishTurn itself decides it.
type syncStore struct {
	testpg.PanicStore

	mu       sync.Mutex
	created  []store.NewResponse
	statuses []store.StatusUpdate
	blobs    []store.PrefixBlob
	items    []store.Item
	done     chan struct{}
}

func newSyncStore() *syncStore {
	return &syncStore{done: make(chan struct{}, 1)}
}

func (s *syncStore) CreateResponse(_ context.Context, in store.NewResponse) (store.Response, error) {
	s.mu.Lock()
	s.created = append(s.created, in)
	s.mu.Unlock()
	return store.Response{ID: in.ID, OwnerID: in.OwnerID, Status: in.Status}, nil
}

// AppendItems records every row it is called with, not merely that it was
// called: a caller that persists a stored turn's own output must be able to
// tell that its own item rows - not merely its terminal status or its
// materialised prefix blob - actually reached the store.
func (s *syncStore) AppendItems(_ context.Context, items []store.Item) error {
	s.mu.Lock()
	s.items = append(s.items, items...)
	s.mu.Unlock()
	return nil
}

func (s *syncStore) SetResponseUsage(_ context.Context, _, _ string, _ json.RawMessage) error {
	return nil
}

func (s *syncStore) SetResponseStatus(_ context.Context, _, _ string, upd store.StatusUpdate) error {
	s.mu.Lock()
	s.statuses = append(s.statuses, upd)
	s.mu.Unlock()
	if !historyReplayable(string(upd.Status)) {
		// finishTurn's own historyReplayable gate means savePrefix - and
		// therefore PutPrefixBlob, this store's other signal - never runs
		// for this outcome at all, so this status write is the last call
		// finishTurn will ever make; nothing after this point could send
		// the signal otherwise.
		select {
		case s.done <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s *syncStore) PutPrefixBlob(_ context.Context, blob store.PrefixBlob) error {
	s.mu.Lock()
	s.blobs = append(s.blobs, blob)
	s.mu.Unlock()
	select {
	case s.done <- struct{}{}:
	default:
	}
	return nil
}

// waitForFinishTurn blocks until PutPrefixBlob has been called at least
// once, or fails the test: every case that constructs a syncStore drives a
// store:true call whose finishTurn goroutine must reach that write, so a
// timeout here means the goroutine never ran (or the guard that should have
// scheduled it silently didn't) rather than merely ran slowly.
func (s *syncStore) waitForFinishTurn(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for finishTurn's detached goroutine to finish (PutPrefixBlob never ran)")
	}
}

func (s *syncStore) lastStatus() store.StatusUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statuses[len(s.statuses)-1]
}

func (s *syncStore) statusCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.statuses)
}

func (s *syncStore) lastBlob() store.PrefixBlob {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.blobs[len(s.blobs)-1]
}

func (s *syncStore) createdResponses() []store.NewResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]store.NewResponse(nil), s.created...)
}

func (s *syncStore) appendedItems() []store.Item {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]store.Item(nil), s.items...)
}

// --- the whole path, over real HTTP, against the scriptable fake upstream ---

// TestCreateSyncOverRealHTTPStoreFalseFullResponseBody drives createResponse
// the only way a real client ever reaches it: a genuine TCP round trip
// through s.Handler(), not a direct call into createSync or a hand-built
// *http.Request. store:false is paired with testpg.PanicStore so any store
// call at all - not merely the wrong one - fails this test loudly instead of
// quietly succeeding on a code path the guard was supposed to close.
// Every field of the response body a client would actually parse is checked
// by value against fakeupstream's own textScenario fixture, not merely
// checked for presence.
func TestCreateSyncOverRealHTTPStoreFalseFullResponseBody(t *testing.T) {
	fake, upURL := startFakeUpstream(t)
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	httpReq.Header.Set("Content-Type", "application/json")

	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}

	var resp translate.Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, raw)
	}

	if !strings.HasPrefix(resp.ID, "resp_") {
		t.Fatalf("ID = %q, want a resp_ prefixed id", resp.ID)
	}
	if resp.Object != "response" {
		t.Fatalf("Object = %q, want %q", resp.Object, "response")
	}
	if resp.Status != translate.StatusCompleted {
		t.Fatalf("Status = %q, want %q", resp.Status, translate.StatusCompleted)
	}
	if resp.Model != fakeupstream.ModelText {
		t.Fatalf("Model = %q, want %q", resp.Model, fakeupstream.ModelText)
	}
	if resp.Store {
		t.Fatalf("Store = %v, want false", resp.Store)
	}
	if resp.Background {
		t.Fatalf("Background = %v, want false", resp.Background)
	}
	if !resp.ParallelToolCalls {
		t.Fatalf("ParallelToolCalls = %v, want true (the invented default for an unset request field)", resp.ParallelToolCalls)
	}
	if resp.PreviousResponseID != nil {
		t.Fatalf("PreviousResponseID = %v, want nil (a new conversation)", resp.PreviousResponseID)
	}
	if resp.Error != nil {
		t.Fatalf("Error = %+v, want nil on a completed response", resp.Error)
	}
	if resp.IncompleteDetails != nil {
		t.Fatalf("IncompleteDetails = %+v, want nil on a completed response", resp.IncompleteDetails)
	}
	if string(resp.ToolsRaw) != "[]" {
		t.Fatalf("ToolsRaw = %s, want []", resp.ToolsRaw)
	}
	if string(resp.Metadata) != "{}" {
		t.Fatalf("Metadata = %s, want {}", resp.Metadata)
	}
	if resp.Usage == nil {
		t.Fatal("Usage = nil, want the real usage object the upstream reported")
	}
	if resp.Usage.InputTokens != 12 || resp.Usage.OutputTokens != 4 || resp.Usage.TotalTokens != 16 {
		t.Fatalf("Usage = %+v, want input=12 output=4 total=16 (fakeupstream's own textScenario usage)", resp.Usage)
	}
	if resp.Usage.InputTokensDetails.CachedTokens != 0 || resp.Usage.OutputTokensDetails.ReasoningTokens != 0 {
		t.Fatalf("Usage details = %+v, want zero cached and reasoning tokens", resp.Usage)
	}

	if len(resp.Output) != 1 {
		t.Fatalf("len(Output) = %d, want 1 (body=%s)", len(resp.Output), raw)
	}
	out := resp.Output[0]
	if out.Message == nil {
		t.Fatalf("Output[0] = %+v, want a message item", out)
	}
	if !strings.HasPrefix(out.Message.ID, "msg_") {
		t.Fatalf("Output[0].ID = %q, want a msg_ prefixed id", out.Message.ID)
	}
	if out.Message.Role != translate.ChatRoleAssistant {
		t.Fatalf("Output[0].Role = %q, want %q", out.Message.Role, translate.ChatRoleAssistant)
	}
	if out.Message.Status != translate.ItemStatusCompleted {
		t.Fatalf("Output[0].Status = %q, want %q", out.Message.Status, translate.ItemStatusCompleted)
	}
	if len(out.Message.Content) != 1 || out.Message.Content[0].Type != translate.PartTypeOutputText || out.Message.Content[0].Text != "Hello" {
		t.Fatalf("Output[0].Content = %+v, want one output_text part carrying %q", out.Message.Content, "Hello")
	}

	// What the fake upstream actually received, not only what the client got
	// back: the caller's own bearer must reach it unchanged (APIKeyPassthrough),
	// against the exact model and non-streaming shape this request asked for.
	upReq, ok := fake.LastRequest()
	if !ok {
		t.Fatal("fake upstream received no request at all")
	}
	if upReq.Auth != "Bearer "+goodBearer {
		t.Fatalf("upstream Authorization = %q, want %q (passthrough of the caller's own bearer)", upReq.Auth, "Bearer "+goodBearer)
	}
	if upReq.Model != fakeupstream.ModelText {
		t.Fatalf("upstream request model = %q, want %q", upReq.Model, fakeupstream.ModelText)
	}
	if upReq.Stream {
		t.Fatal("upstream request Stream = true, want false: this is the non-streaming path")
	}
}

// TestCreateSyncUpstreamNonRetryableFailureAnswersClassifiedErrorNotStub
// proves a client whose call reaches a real (if fake) upstream that answers
// with a definite 400 sees THAT classification on the wire - status, type,
// code and message all independently checked - not this service's own
// generic 500, and that the failure never touches the store on the
// store:false path.
func TestCreateSyncUpstreamNonRetryableFailureAnswersClassifiedErrorNotStub(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "bad-request-model", fakeupstream.Step{
		Status:     http.StatusBadRequest,
		StatusBody: `{"error":{"message":"the request was rejected","type":"invalid_request_error","code":"invalid_request_error"}}`,
	})
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	rec := serveCreateResponse(s, `{"model":"bad-request-model","store":false,"input":"hi"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, CodeInvalidRequest,
		"The request could not be processed.", "")
}

// TestCreateSyncUpstreamFailureStoreTrueMarksTurnFailedWithClassifiedError is
// the guarantee this whole task exists to prove for the failure side: a
// client that receives an error must never see the SAME turn recorded as
// completed. It drives the real handler against a fake upstream scripted to
// fail every call, waits for the detached finishTurn goroutine through
// syncStore rather than a sleep, and checks the stored terminal status and
// error object by value against the exact classification the client itself
// received - not merely that some status or some error landed.
func TestCreateSyncUpstreamFailureStoreTrueMarksTurnFailedWithClassifiedError(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "always-503", fakeupstream.Step{
		Status:     http.StatusServiceUnavailable,
		StatusBody: `{"error":{"message":"backend down","type":"server_error","code":"server_error"}}`,
	})
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	rec := serveCreateResponse(s, `{"model":"always-503","store":true,"input":[{"role":"user","content":"hi"}]}`)
	assertErrorEnvelope(t, rec, http.StatusServiceUnavailable, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	st.waitForFinishTurn(t)
	got := st.lastStatus()
	if got.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q: a client that received an error must not see its turn recorded as completed", got.Status, store.StatusFailed)
	}
	if got.CompletedAt == nil {
		t.Fatal("stored CompletedAt = nil, want a real completion time")
	}

	var errObj translate.ResponseError
	if err := json.Unmarshal(got.Error, &errObj); err != nil {
		t.Fatalf("decode stored error object: %v (raw=%s)", err, got.Error)
	}
	if errObj.Code != translate.CodeServerError {
		t.Fatalf("stored error.code = %q, want %q (the same closed-enum code the client's own response carried)", errObj.Code, translate.CodeServerError)
	}
	if errObj.Message != "The server had an error while processing your request." {
		t.Fatalf("stored error.message = %q, want the exact message the client received", errObj.Message)
	}

	created := st.createdResponses()
	if len(created) != 1 {
		t.Fatalf("CreateResponse called %d times, want 1", len(created))
	}
	if created[0].Status != store.StatusInProgress {
		t.Fatalf("openTurn's own initial write had Status = %q, want %q", created[0].Status, store.StatusInProgress)
	}
}

// TestCreateSyncSuccessStoreTrueMarksTurnCompletedMatchingClientResponse is
// the success-side half of the same guarantee: a client that receives a 200
// must have its turn persisted, and persisted as completed, not left
// in_progress or marked some other status than the one the client's own
// response body reports.
func TestCreateSyncSuccessStoreTrueMarksTurnCompletedMatchingClientResponse(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	rec := serveCreateResponse(s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusCompleted {
		t.Fatalf("client-visible Status = %q, want %q", resp.Status, translate.StatusCompleted)
	}

	st.waitForFinishTurn(t)
	got := st.lastStatus()
	if got.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q: a client that got 200 must have its turn persisted as completed", got.Status, store.StatusCompleted)
	}
	if len(got.Error) != 0 {
		t.Fatalf("stored Error = %s, want empty on a completed turn", got.Error)
	}

	created := st.createdResponses()
	if len(created) != 1 || created[0].ID != resp.ID {
		t.Fatalf("CreateResponse rows = %+v, want exactly one row for the id the client received (%q)", created, resp.ID)
	}
}

// TestCreateSyncFollowedByDrainPersistenceLeavesNoAcknowledgedTurnUnfinished
// is the end-to-end evidence for the shutdown fix: it drives a real
// store:true create through the real handler, then immediately calls
// DrainPersistence the same way cmd/server's own shutdown path does - not
// after an arbitrary wait, but at the earliest instant shutdown could
// plausibly start, which is exactly when the detached finishTurn goroutine
// is least likely to have already landed. Before persistTracker existed,
// nothing stood between "the HTTP handler returned" and "the store closed";
// this proves that gap is closed: DrainPersistence must report zero
// abandoned, and the stored row must read back completed, never in_progress,
// once it does.
func TestCreateSyncFollowedByDrainPersistenceLeavesNoAcknowledgedTurnUnfinished(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	rec := serveCreateResponse(s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if remaining := s.DrainPersistence(drainCtx); remaining != 0 {
		t.Fatalf("DrainPersistence abandoned %d goroutines, want 0: shutdown must wait for a turn already acknowledged to the client", remaining)
	}

	// Checked before reading lastStatus so a schedulePersist that bypassed
	// the tracker entirely (DrainPersistence would then report 0 abandoned
	// immediately, having tracked nothing at all, racing the still-running
	// write instead of waiting for it) fails here with a clear message
	// rather than an index-out-of-range panic on an empty slice.
	if st.statusCount() == 0 {
		t.Fatal("no terminal status was recorded even though DrainPersistence reported zero abandoned: the write was never actually tracked, so the drain returned without waiting for it")
	}
	got := st.lastStatus()
	if got.Status != store.StatusCompleted {
		t.Fatalf("stored Status once DrainPersistence returned = %q, want %q: a client that read 200 must never find its turn still in_progress once shutdown has finished draining", got.Status, store.StatusCompleted)
	}
}

// TestCreateSyncMalformedCompletionAnswers200WithFailedStatusAndDefaultError
// pins the OTHER kind of upstream failure: a 2xx HTTP response whose body
// carries no usable choice at all. That is not a transport or classification
// failure - the call succeeded - so the client gets 200 with a response
// object whose own status field says failed, never an HTTP-level error. The
// expected error message is a literal here, not a reference to the
// unexported package default it happens to match, so a change to that
// default's wording would fail this test rather than pass it vacuously.
func TestCreateSyncMalformedCompletionAnswers200WithFailedStatusAndDefaultError(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "empty-choices", fakeupstream.Step{
		Completion: `{"id":"x","object":"chat.completion","choices":[]}`,
	})
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	rec := serveCreateResponse(s, `{"model":"empty-choices","store":false,"input":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: a malformed but successfully-received completion is a 200 whose body says failed, not an HTTP-level error (body=%s)", rec.Code, rec.Body.String())
	}

	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("Status = %q, want %q", resp.Status, translate.StatusFailed)
	}
	if resp.Error == nil {
		t.Fatal("Error = nil, want the default failure error")
	}
	if resp.Error.Code != translate.CodeServerError {
		t.Fatalf("Error.Code = %q, want %q", resp.Error.Code, translate.CodeServerError)
	}
	if resp.Error.Message != "the upstream did not return a usable response" {
		t.Fatalf("Error.Message = %q, want the literal default failure message", resp.Error.Message)
	}
	if len(resp.Output) != 0 {
		t.Fatalf("Output = %+v, want empty: nothing was produced", resp.Output)
	}
	if resp.Usage == nil || resp.Usage.InputTokens != 0 {
		t.Fatalf("Usage = %+v, want a real, zeroed usage object: the malformed body carried none", resp.Usage)
	}
}

// TestCreateSyncStoreTrueMalformedCompletionPersistsFailedTurn is the
// store:true sibling TestCreateSyncMalformedCompletionAnswers200WithFailedStatusAndDefaultError
// never covered: a 200-that-says-failed turn must still be PERSISTED, as
// failed, exactly like any other failure - "a client that gets a 200 must
// have its turn persisted" does not carve out an exception for the one 200
// shape whose own body says the turn did not complete. Before this test, a
// mutant that skipped finishTurn's scheduling specifically on this branch
// survived both suites: the client-visible body was still checked, but
// nothing asked the store whether the row was ever written at all.
func TestCreateSyncStoreTrueMalformedCompletionPersistsFailedTurn(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "empty-choices-stored", fakeupstream.Step{
		Completion: `{"id":"x","object":"chat.completion","choices":[]}`,
	})
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	rec := serveCreateResponse(s, `{"model":"empty-choices-stored","store":true,"input":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("client Status = %q, want %q", resp.Status, translate.StatusFailed)
	}

	st.waitForFinishTurn(t)

	created := st.createdResponses()
	if len(created) != 1 || created[0].ID != resp.ID {
		t.Fatalf("CreateResponse rows = %+v, want exactly one row for the id the client received (%q): a 200-that-says-failed turn must still be opened and persisted", created, resp.ID)
	}
	if st.statusCount() != 1 {
		t.Fatalf("SetResponseStatus called %d times, want 1: this turn must actually be marked, not left in_progress because its own status happened to be failed rather than completed", st.statusCount())
	}
	got := st.lastStatus()
	if got.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusFailed)
	}
	if got.CompletedAt == nil {
		t.Fatal("stored CompletedAt = nil, want a real completion time")
	}
	var errObj translate.ResponseError
	if err := json.Unmarshal(got.Error, &errObj); err != nil {
		t.Fatalf("decode stored error: %v (raw=%s)", err, got.Error)
	}
	if errObj.Code != translate.CodeServerError {
		t.Fatalf("stored error.code = %q, want %q", errObj.Code, translate.CodeServerError)
	}
}

// TestCreateSyncStoreTrueLengthFinishPersistsIncompleteDetails is the other
// path with no test in either suite before this one: a completion cut short
// by the token budget (finish_reason "length") must reach the client AND the
// store with incomplete_details actually populated, not merely with
// status:"incomplete" and a null reason. fakeupstream.ModelLength already
// scripts exactly this fixture, so nothing new had to be built to script it -
// only to check it, end to end, against a real persisted row.
func TestCreateSyncStoreTrueLengthFinishPersistsIncompleteDetails(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelLength)
	rec := serveCreateResponse(s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusIncomplete {
		t.Fatalf("client Status = %q, want %q", resp.Status, translate.StatusIncomplete)
	}
	if resp.IncompleteDetails == nil || resp.IncompleteDetails.Reason != translate.IncompleteReasonMaxOutputTokens {
		t.Fatalf("client IncompleteDetails = %+v, want reason %q", resp.IncompleteDetails, translate.IncompleteReasonMaxOutputTokens)
	}

	st.waitForFinishTurn(t)

	got := st.lastStatus()
	if got.Status != store.StatusIncomplete {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusIncomplete)
	}
	if len(got.IncompleteDetails) == 0 {
		t.Fatal("stored IncompleteDetails is empty, want the same reason the client received: a mutant dropping AssembleOptions.Incomplete must fail here")
	}
	var details translate.IncompleteDetails
	if err := json.Unmarshal(got.IncompleteDetails, &details); err != nil {
		t.Fatalf("decode stored incomplete_details: %v (raw=%s)", err, got.IncompleteDetails)
	}
	if details.Reason != translate.IncompleteReasonMaxOutputTokens {
		t.Fatalf("stored incomplete_details.reason = %q, want %q", details.Reason, translate.IncompleteReasonMaxOutputTokens)
	}
}

// TestCreateSyncObservesCachedTokenRatio proves createSync actually wires
// obs.ObserveCachedTokens off the upstream's own reported usage, by value:
// a scripted 40-of-100 cached prompt tokens must move cached_tokens_ratio's
// sum by exactly that ratio, not merely move its count.
func TestCreateSyncObservesCachedTokenRatio(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "cached-tokens-model", fakeupstream.Step{
		Completion: `{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":5,"total_tokens":105,"prompt_tokens_details":{"cached_tokens":40}}}`,
	})
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	countBefore := obstest.HistogramCount(t, "cached_tokens_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "cached_tokens_ratio", nil)

	rec := serveCreateResponse(s, `{"model":"cached-tokens-model","store":false,"input":"hi"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	countAfter := obstest.HistogramCount(t, "cached_tokens_ratio", nil)
	if countAfter != countBefore+1 {
		t.Fatalf("cached_tokens_ratio count = %d, want %d: createSync must record obs.ObserveCachedTokens", countAfter, countBefore+1)
	}
	const wantRatio = 40.0 / 100.0
	gotRatio := obstest.HistogramSum(t, "cached_tokens_ratio", nil) - sumBefore
	if diff := gotRatio - wantRatio; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("cached_tokens_ratio observed = %v, want %v (40 of 100 input tokens reported cached)", gotRatio, wantRatio)
	}
}

// TestCreateSyncEchoesUpstreamResolvedModelNotRequested drives a request
// naming an alias while the scripted upstream answers with a different,
// concrete model in its own "model" field - the shape a gateway that
// resolves aliases or model groups actually produces. Both the immediate
// response body and the row this turn persists must carry the RESOLVED
// name, never the alias the client happened to type: a client that reads
// either back learns what actually generated its answer, not what it asked
// for.
func TestCreateSyncEchoesUpstreamResolvedModelNotRequested(t *testing.T) {
	const requested = "team-alias"
	const resolved = "concrete-model-v7"
	upURL := newSingleStepFakeUpstream(t, requested, fakeupstream.Step{
		Completion: fmt.Sprintf(`{"id":"x","object":"chat.completion","model":%q,`+
			`"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`, resolved),
	})
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	rec := serveCreateResponse(s, fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, requested))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Model != resolved {
		t.Fatalf("response Model = %q, want the upstream-resolved %q, not the requested alias %q", resp.Model, resolved, requested)
	}

	st.waitForFinishTurn(t)
	created := st.createdResponses()
	if len(created) != 1 {
		t.Fatalf("len(createdResponses) = %d, want 1", len(created))
	}
	if created[0].Model != requested {
		t.Fatalf("CreateResponse's own Model = %q, want the requested alias %q: nothing is resolved before the upstream call runs", created[0].Model, requested)
	}
	gotStatus := st.lastStatus()
	if gotStatus.Model == nil || *gotStatus.Model != resolved {
		t.Fatalf("stored StatusUpdate.Model = %v, want a pointer to the resolved %q: the row must settle on the true model once the reply names one", gotStatus.Model, resolved)
	}
}

// TestFinishTurnAlsoStampsTheResolvedModelOnAFailedTurn is the finishTurn
// sibling of TestCreateSyncEchoesUpstreamResolvedModelNotRequested: a
// COMPLETED turn's terminal status is written by persistTurnOutcomeSync, but
// a FAILED one (historyReplayable's own false branch) is written by
// finishTurn's separate, detached path instead. Model is captured on the
// same footing as Usage in TranslateCompletion - before the malformed-input
// guard, not after - specifically so a reply that names a real model but
// carries no usable choice still reports which model declined to answer,
// and this pins that finishTurn's own StatusUpdate actually carries it
// through, not only persistTurnOutcomeSync's.
func TestFinishTurnAlsoStampsTheResolvedModelOnAFailedTurn(t *testing.T) {
	const requested = "team-alias-malformed"
	const resolved = "concrete-model-malformed"
	upURL := newSingleStepFakeUpstream(t, requested, fakeupstream.Step{
		Completion: fmt.Sprintf(`{"id":"x","object":"chat.completion","model":%q,"choices":[]}`, resolved),
	})
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	rec := serveCreateResponse(s, fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, requested))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("Status = %q, want %q: this scenario must exercise finishTurn's own non-replayable path", resp.Status, translate.StatusFailed)
	}
	if resp.Model != resolved {
		t.Fatalf("response Model = %q, want the upstream-resolved %q even on a malformed reply", resp.Model, resolved)
	}

	st.waitForFinishTurn(t)
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q", gotStatus.Status, store.StatusFailed)
	}
	if gotStatus.Model == nil || *gotStatus.Model != resolved {
		t.Fatalf("stored StatusUpdate.Model = %v, want a pointer to the resolved %q: finishTurn must carry Model through exactly like persistTurnOutcomeSync does", gotStatus.Model, resolved)
	}
}

// TestCreateSyncNonJSONCompletionBodyGetsTheSameContractAsEmptyChoices covers
// the sibling malformed shape to TestCreateSyncMalformedCompletionAnswers200:
// a 2xx response whose body is not even JSON at all. This must answer
// EXACTLY like a 2xx carrying an empty choices array - 200, status:"failed",
// the same default error object - not a 500. Both are the identical fault
// from a client's point of view (the upstream answered 2xx and produced
// nothing usable); before this test, they diverged into two different
// contracts purely because one body happened to be syntactically valid JSON
// and the other did not, a distinction no client can act on.
func TestCreateSyncNonJSONCompletionBodyGetsTheSameContractAsEmptyChoices(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "garbage-body", fakeupstream.Step{
		Completion: `not json at all`,
	})
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	rec := serveCreateResponse(s, `{"model":"garbage-body","store":false,"input":"hi"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: a non-JSON 2xx body is the same client-visible fault as an empty choices array, not an HTTP-level error (body=%s)", rec.Code, rec.Body.String())
	}

	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("Status = %q, want %q", resp.Status, translate.StatusFailed)
	}
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError {
		t.Fatalf("Error = %+v, want the default failure error", resp.Error)
	}
	if resp.Error.Message != "the upstream did not return a usable response" {
		t.Fatalf("Error.Message = %q, want the literal default failure message", resp.Error.Message)
	}
	if len(resp.Output) != 0 {
		t.Fatalf("Output = %+v, want empty", resp.Output)
	}
}

// TestFailResponseNarrowsUpstream404ErrorCodeToClosedEnum covers a
// store:true turn whose upstream call itself returns 404: the immediate
// HTTP failure the client sees legitimately carries the wider envelope
// vocabulary's own not_found code (assertErrorEnvelope below), the same as
// any other request-shaped error this service answers directly. What must
// NOT carry that code is the row failResponse builds for storage: a later
// GET of this turn would echo Response.error.code back on the wire, and
// not_found is not a member of that field's own, narrower closed enum - see
// translate.NewResponseError's own doc comment.
func TestFailResponseNarrowsUpstream404ErrorCodeToClosedEnum(t *testing.T) {
	upURL := newSingleStepFakeUpstream(t, "missing-model", fakeupstream.Step{
		Status:     http.StatusNotFound,
		StatusBody: `{"error":{"message":"no such model","type":"invalid_request_error","code":"model_not_found"}}`,
	})
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	rec := serveCreateResponse(s, `{"model":"missing-model","store":true,"input":[{"role":"user","content":"hi"}]}`)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound,
		"The requested resource was not found.", "")

	st.waitForFinishTurn(t)
	got := st.lastStatus()
	if got.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusFailed)
	}
	var errObj translate.ResponseError
	if err := json.Unmarshal(got.Error, &errObj); err != nil {
		t.Fatalf("decode stored error: %v (raw=%s)", err, got.Error)
	}
	// The literal "server_error", not the CodeServerError symbol: this
	// assertion exists to catch NewResponseError narrowing to the wrong
	// value, so it must not be pinned through the very constant that
	// function is built from.
	if errObj.Code != "server_error" {
		t.Fatalf("stored Error.Code = %q, want %q: %q is not a member of Response.error.code's own closed enum",
			errObj.Code, "server_error", translate.CodeNotFound)
	}
}

// TestFailCreateNonUpstreamErrorStillAnswers500AndMarksTurnFailed drives
// failCreate directly against a plain error - never an *upstream.Error - the
// exact shape TranslateCompletion's own internal failure (an accumulator
// invariant violation on an otherwise well-formed reply) produces. This is
// the negative control for the 200-with-failed unification above: not every
// completion failure gets the 200 treatment, only the two shapes
// translateCompletion itself folds into a nil chunk. errorFromUpstream's own
// fallback for a non-*upstream.Error input is what answers 500 here, proving
// that fallback is reachable through this package's own call site rather
// than only a defensive possibility (see that function's own doc comment).
func TestFailCreateNonUpstreamErrorStillAnswers500AndMarksTurnFailed(t *testing.T) {
	st := newSyncStore()
	s := New(Deps{Store: storeHandleFor(st)})

	tr := &turn{
		ID: "resp_internal_1", OwnerID: "owner-1", Bearer: "bearer-1",
		CreatedAt: time.Now().UTC(),
		Req:       &createRequest{Store: true, Stream: false, Req: &translate.ResponseRequest{Model: "m"}},
		Assemble:  translate.AssembleOptions{ID: "resp_internal_1", Model: "m"},
	}

	rec := httptest.NewRecorder()
	s.failCreate(context.Background(), rec, tr, fmt.Errorf("accumulator: invariant violated"))

	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	st.waitForFinishTurn(t)
	got := st.lastStatus()
	if got.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q", got.Status, store.StatusFailed)
	}
	var errObj translate.ResponseError
	if err := json.Unmarshal(got.Error, &errObj); err != nil {
		t.Fatalf("decode stored error: %v (raw=%s)", err, got.Error)
	}
	if errObj.Code != translate.CodeServerError {
		t.Fatalf("stored error.code = %q, want %q", errObj.Code, translate.CodeServerError)
	}
}

// failingAppendInputStore succeeds at opening a turn's row but fails every
// AppendItems call, standing in for a store whose input-item write breaks -
// the exact shape TestCreateSyncPersistInputFailureAbortsBeforeCallingUpstream
// needs: a mutant that ignored persistInput's own returned error would sail
// past this and go on to call the fake upstream regardless.
type failingAppendInputStore struct {
	testpg.PanicStore
	appendErr error
}

func (s *failingAppendInputStore) CreateResponse(_ context.Context, in store.NewResponse) (store.Response, error) {
	return store.Response{ID: in.ID, OwnerID: in.OwnerID, Status: in.Status}, nil
}

func (s *failingAppendInputStore) AppendItems(_ context.Context, _ []store.Item) error {
	return s.appendErr
}

// TestCreateSyncPersistInputFailureAbortsBeforeCallingUpstream proves
// persistInput's own error is load-bearing, not merely propagated as a value
// nothing checks: a store failure writing the input items must stop the
// request before the upstream is ever called at all. Without this, a mutant
// that ignores that error (`_ = s.persistInput(...)`) would still answer the
// client with SOMETHING - the request would proceed, call upstream, and
// likely still succeed - so a body-only assertion cannot catch it; only
// "upstream was never reached" can.
func TestCreateSyncPersistInputFailureAbortsBeforeCallingUpstream(t *testing.T) {
	fake, upURL := startFakeUpstream(t)
	st := &failingAppendInputStore{appendErr: errors.New("boom: append input items failed")}
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	rec := serveCreateResponse(s, body)

	if rec.Code < 500 || rec.Code >= 600 {
		t.Fatalf("status = %d, want a 5xx server error (body=%s)", rec.Code, rec.Body.String())
	}
	if got := fake.RequestCount(); got != 0 {
		t.Fatalf("fake upstream received %d requests, want 0: a persistInput failure must abort before ever calling upstream", got)
	}
}

// TestCreateSyncToolCallScenarioProducesTheUpstreamsOwnFunctionCall drives
// fakeupstream's tools scenario end to end and checks the resulting
// function_call item's name, arguments and call id by value against the
// upstream's own scripted fixture, plus that a tool_calls finish reason maps
// to a completed response rather than an incomplete one.
func TestCreateSyncToolCallScenarioProducesTheUpstreamsOwnFunctionCall(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	s := newCreateSyncTestServer(t, upURL, 0, testpg.PanicStore{})

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"weather in paris?"}]}`, fakeupstream.ModelTools)
	rec := serveCreateResponse(s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Status != translate.StatusCompleted {
		t.Fatalf("Status = %q, want %q (finish_reason tool_calls maps to completed, not incomplete)", resp.Status, translate.StatusCompleted)
	}
	if len(resp.Output) != 1 || resp.Output[0].FunctionCall == nil {
		t.Fatalf("Output = %+v, want exactly one function_call item", resp.Output)
	}
	fc := resp.Output[0].FunctionCall
	if fc.Name != "get_weather" {
		t.Fatalf("FunctionCall.Name = %q, want %q", fc.Name, "get_weather")
	}
	if fc.Arguments != `{"city":"Paris"}` {
		t.Fatalf("FunctionCall.Arguments = %q, want %q", fc.Arguments, `{"city":"Paris"}`)
	}
	if fc.CallID != "call_fake_1" {
		t.Fatalf("FunctionCall.CallID = %q, want %q (the upstream's own id, forwarded verbatim)", fc.CallID, "call_fake_1")
	}
	if !strings.HasPrefix(fc.ID, "fc_") {
		t.Fatalf("FunctionCall.ID = %q, want a fc_ prefixed item id (distinct from the call id above)", fc.ID)
	}
}

// TestCreateSyncPhaseTranslateExcludesUpstreamRoundTripLatency proves
// obs.PhaseTranslate times only this server's own JSON decode and
// accumulation, not the upstream round trip: the seven phases
// obs/phases.go names are meant to sum to a request's server-side cost
// OUTSIDE upstream time (see that file's own doc comment), and
// internal/upstream's own Complete call already reports its latency through
// a separate callback, so folding a slow generation into "translate" too
// would make that series track upstream latency instead of this server's
// own cost. fakeupstream cannot script a delay on its non-streaming path (see
// Timing's own doc comment - it only ever applies to writeStream), so this
// uses a small hand-rolled slow handler instead.
func TestCreateSyncPhaseTranslateExcludesUpstreamRoundTripLatency(t *testing.T) {
	const upstreamDelay = 150 * time.Millisecond
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(upstreamDelay)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"slow"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	})
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)

	s := newCreateSyncTestServer(t, hs.URL, 0, testpg.PanicStore{})

	label := map[string]string{"phase": obs.PhaseTranslate, "streaming": "false"}
	sumBefore := obstest.HistogramSum(t, "overhead_seconds", label)
	countBefore := obstest.HistogramCount(t, "overhead_seconds", label)

	start := time.Now()
	rec := serveCreateResponse(s, `{"model":"slow-model","store":false,"input":"hi"}`)
	wallElapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if wallElapsed < upstreamDelay {
		t.Fatalf("wall elapsed = %v, want at least the scripted upstream delay %v: this test's own slow handler did not actually run", wallElapsed, upstreamDelay)
	}

	countAfter := obstest.HistogramCount(t, "overhead_seconds", label)
	if countAfter != countBefore+1 {
		t.Fatalf("overhead_seconds{phase=translate,streaming=false} count = %d, want %d", countAfter, countBefore+1)
	}
	sumAfter := obstest.HistogramSum(t, "overhead_seconds", label)
	translateDuration := sumAfter - sumBefore
	if translateDuration >= upstreamDelay.Seconds() {
		t.Fatalf("translate phase duration = %.3fs, want well under the %v upstream delay: PhaseTranslate must time only this server's own decode and accumulation, not the upstream round trip",
			translateDuration, upstreamDelay)
	}
}

// TestCreateSyncStoreTruePutsPrefixBlobContainingTheAssistantsAnswer asserts
// directly, at this fast suite's own level, on the one argument this test's
// syncStore fixture captures from PutPrefixBlob: the messages a stored
// prefix blob actually carries must include the assistant's own answer, not
// only the caller's input. "A stored prefix, walked back through a real
// database, reconstructs the previous turn verbatim" genuinely needs
// Postgres and belongs to create_sync_integration_test.go alone - but
// "assistantMessagesFor turns this turn's own output into what savePrefix is
// handed" is a pure function of an in-memory slice, and asserting on it here
// does not depend on a database at all. A mutant that makes
// assistantMessagesFor always return nil is caught by this test without
// needing the `integration` build tag.
func TestCreateSyncStoreTruePutsPrefixBlobContainingTheAssistantsAnswer(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	rec := serveCreateResponse(s, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	st.waitForFinishTurn(t)

	blob := st.lastBlob()
	raw, err := store.DecompressBlob(nil, blob.Body)
	if err != nil {
		t.Fatalf("decompress stored prefix blob: %v", err)
	}
	messages, err := translate.UnmarshalMessages(raw)
	if err != nil {
		t.Fatalf("unmarshal stored prefix messages: %v (raw=%s)", err, raw)
	}

	var foundAssistantAnswer bool
	for _, m := range messages {
		if m.Role != translate.ChatRoleAssistant {
			continue
		}
		var text string
		if json.Unmarshal(m.Content, &text) == nil && text == "Hello" {
			foundAssistantAnswer = true
		}
	}
	if !foundAssistantAnswer {
		t.Fatalf("PutPrefixBlob's own stored messages = %s, want an assistant message carrying %q: assistantMessagesFor must actually render the turn's own output into what savePrefix persists as the next turn's starting prefix",
			raw, "Hello")
	}
}

// TestFastSuiteDoesNotCoverThePostgresReplayProof exists to be seen, not to
// pass quietly: the byte-exact second-turn replay proof against a real
// database (TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres,
// create_sync_integration_test.go) is excluded from this build entirely by
// its own "integration" tag, so a developer running only `go test ./...`
// gets no line about it at all - not even a skip - and can easily believe
// the fast suite is complete when it is not. internal/store/testpg's own
// package doc comment states the rule this test exists to uphold for this
// one proof specifically: "A skip here must show up as a skip in the run's
// output, because a green run that quietly tested nothing is exactly that
// same failure under a different name." A build tag produces no such line on
// its own; this does.
func TestFastSuiteDoesNotCoverThePostgresReplayProof(t *testing.T) {
	t.Skip("the byte-exact second-turn replay proof against real Postgres " +
		"(TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres) is build-tagged " +
		"`integration` and does not run as part of this suite; run it with: " +
		"TEST_DATABASE_URL=<dsn> go test -tags integration ./internal/api/... " +
		"-run TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres")
}
