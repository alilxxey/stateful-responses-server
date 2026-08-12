//go:build integration

// See internal/store/testpg's own package doc comment: every test below
// drives the real getResponse/deleteResponse/listInputItems handlers, wired
// through the real chi router (s.Handler()) and, for most tests, a genuine
// TCP round trip, against a real Postgres rather than a mock. Keyset
// pagination in particular is exactly the shape this project's own history
// warns against trusting a fake store for: a fake can only ever prove it
// agrees with what the test itself expects, never that its ORDER BY and
// boundary predicate actually behave the way queries/items.sql claims they
// do.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// otherBearer is a second credential newRetrievalIntegrationServer accepts,
// resolving to a different owner than goodBearer: every tenancy test in this
// file needs two real, distinct owners to ask the store to actually enforce
// its own filter, not merely a single owner asking about an id it never had.
const otherBearer = "good-token-owner-2"

// newRetrievalIntegrationServer takes a store.Store directly, rather than
// *testpg.DB, so a caller that needs finishTurn's own detached persistence
// observable (signalingStore, wrapping *store.Postgres) can hand in that
// wrapper instead of the concrete DB handle testpg.Open returns.
func newRetrievalIntegrationServer(t *testing.T, upURL string, st store.Store) *Server {
	t.Helper()
	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1", otherBearer: "owner-2"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	upClient, err := upstream.New(upstream.Options{
		BaseURL: upURL, APIKeyMode: upstream.APIKeyPassthrough, MaxRetries: 0, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}
	return New(Deps{
		Auth: authenticator, Upstream: upClient, Store: storeHandleFor(st), Streams: NewStreamGate(8),
		MaxRequestBytes: testMaxRequestBytes, MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50,
	})
}

// doHTTP drives one real, genuine TCP request against baseURL - never the
// handler function called directly, never a hand-built *http.Request routed
// around chi - and returns the status and raw body for the caller to decode.
func doHTTP(t *testing.T, method, url, bearer, body string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return res.StatusCode, raw
}

// createResponseHTTP drives a real, non-streaming POST /v1/responses over
// real HTTP and decodes the response object a client actually reads.
func createResponseHTTP(t *testing.T, baseURL, bearer, body string) translate.Response {
	t.Helper()
	status, raw := doHTTP(t, http.MethodPost, baseURL+"/v1/responses", bearer, body)
	if status != http.StatusOK {
		t.Fatalf("create status = %d, want 200 (body=%s)", status, raw)
	}
	var resp translate.Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode create response: %v (body=%s)", err, raw)
	}
	return resp
}

// buildUserInputBody assembles a create request whose own input array is n
// distinct user messages, numbered so each turn's own items are individually
// identifiable by content alone.
func buildUserInputBody(model string, n int) string {
	parts := make([]string, n)
	for i := range parts {
		text, _ := json.Marshal(fmt.Sprintf("item-%02d", i))
		parts[i] = fmt.Sprintf(`{"role":"user","content":%s}`, text)
	}
	return fmt.Sprintf(`{"model":%q,"store":true,"input":[%s]}`, model, strings.Join(parts, ","))
}

// listEnvelopeBody is the shape every list_input_items assertion below
// decodes into: translate.Item itself for the typed fields, plus the raw
// bytes for the one test that must prove no untyped field survives either.
type listEnvelopeBody struct {
	Data    []json.RawMessage `json:"data"`
	FirstID *string           `json:"first_id"`
	LastID  *string           `json:"last_id"`
	HasMore bool              `json:"has_more"`
	Object  string            `json:"object"`
}

func decodeListEnvelope(t *testing.T, raw []byte) listEnvelopeBody {
	t.Helper()
	var env listEnvelopeBody
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("decode list envelope: %v (body=%s)", err, raw)
	}
	return env
}

// itemTexts renders each entry's own single input_text content, in the
// order the wire array carried them - the ordering assertion under test.
func itemTexts(t *testing.T, data []json.RawMessage) []string {
	t.Helper()
	out := make([]string, len(data))
	for i, raw := range data {
		var item translate.Item
		if err := json.Unmarshal(raw, &item); err != nil {
			t.Fatalf("decode item %d: %v (raw=%s)", i, err, raw)
		}
		if item.Message == nil || len(item.Message.Content) != 1 {
			t.Fatalf("item %d = %+v, want one message with one content part", i, item)
		}
		out[i] = item.Message.Content[0].Text
	}
	return out
}

// mustDirectItem builds a store row the same way itemRows does (through
// translate.ToStored, id stamped onto both the typed field and the row's own
// ID column), for a fixture written straight through the store rather than
// through a real create call - used only where the scenario needs a shape
// the create path itself cannot produce, such as two rows sharing one seq.
func mustDirectItem(t *testing.T, id, responseID, owner string, origin store.Origin, seq int32, item translate.Item) store.Item {
	t.Helper()
	item.SetID(id)
	stored, err := translate.ToStored(item)
	if err != nil {
		t.Fatalf("ToStored: %v", err)
	}
	return store.Item{
		ID: id, ResponseID: responseID, OwnerID: owner, Origin: origin, Seq: seq,
		Type: stored.Type, Role: stored.Role, CallID: stored.CallID, Payload: stored.Payload,
		CreatedAt: time.Now().UTC(),
	}
}

// --- getResponse: the property this milestone exists to prove ---

// TestGetResponseIntegrationMatchesStreamedTerminalOutputText drives a real
// streaming create over real HTTP, waits for its detached persistence to
// land in real Postgres, then drives a real GET over real HTTP and checks
// the retrieved object's output_text against the terminal SSE event's own
// output_text - not against anything getResponse itself computed along the
// way, which would only prove the mechanism agrees with itself.
func TestGetResponseIntegrationMatchesStreamedTerminalOutputText(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	st := &signalingStore{Postgres: db.Store, done: make(chan struct{}, 8)}
	s := newRetrievalIntegrationServer(t, upURL, st)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	req, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	raw, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil {
		t.Fatalf("read stream body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}
	events := parseSSE(t, raw)

	var completed translate.Response
	var sawCompleted bool
	for _, ev := range events {
		if ev.Type == translate.EventResponseCompleted {
			completed = decodeResponse(t, ev)
			sawCompleted = true
		}
	}
	if !sawCompleted {
		t.Fatalf("no response.completed event in the stream: %v", eventTypes(events))
	}
	if len(completed.Output) != 1 || completed.Output[0].Message == nil || len(completed.Output[0].Message.Content) != 1 {
		t.Fatalf("terminal response.output = %+v, want exactly one message with one content part", completed.Output)
	}
	wantText := completed.Output[0].Message.Content[0].Text
	if wantText == "" {
		t.Fatal("terminal output_text is empty, want fakeupstream's own scripted text")
	}

	st.waitForFinishTurn(t)

	status, getRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+completed.ID, goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (body=%s)", status, getRaw)
	}
	var got translate.Response
	if err := json.Unmarshal(getRaw, &got); err != nil {
		t.Fatalf("decode GET response: %v (body=%s)", err, getRaw)
	}

	if got.ID != completed.ID {
		t.Fatalf("GET id = %q, want %q", got.ID, completed.ID)
	}
	if got.Status != completed.Status {
		t.Fatalf("GET status = %q, want %q", got.Status, completed.Status)
	}
	if len(got.Output) != 1 || got.Output[0].Message == nil || len(got.Output[0].Message.Content) != 1 {
		t.Fatalf("GET output = %+v, want exactly one message with one content part", got.Output)
	}
	if gotText := got.Output[0].Message.Content[0].Text; gotText != wantText {
		t.Fatalf("GET output_text = %q, want %q (the exact text the client already read off the stream)", gotText, wantText)
	}
	if got.Usage == nil || completed.Usage == nil || *got.Usage != *completed.Usage {
		t.Fatalf("GET usage = %+v, want %+v (the same usage the stream's own terminal event reported)", got.Usage, completed.Usage)
	}
}

// --- getResponse: tenancy and lifecycle shapes ---

// TestGetResponseIntegrationMissingAndForeignAnswerByteIdenticalBodies is
// the direct proof behind store's own tenancy rule: a response id that never
// existed and one that exists but belongs to a different owner must be
// indistinguishable to the caller - same status, same bytes - never a 403
// that would itself confirm the id is real.
func TestGetResponseIntegrationMissingAndForeignAnswerByteIdenticalBodies(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	resp := createResponseHTTP(t, hs.URL, goodBearer, body)

	statusForeign, rawForeign := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID, otherBearer, "")
	statusMissing, rawMissing := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/resp_does_not_exist_at_all", goodBearer, "")

	if statusForeign != http.StatusNotFound {
		t.Fatalf("foreign-owner GET status = %d, want %d", statusForeign, http.StatusNotFound)
	}
	if statusMissing != http.StatusNotFound {
		t.Fatalf("missing-id GET status = %d, want %d", statusMissing, http.StatusNotFound)
	}
	if string(rawForeign) != string(rawMissing) {
		t.Fatalf("foreign-owner body = %s, missing-id body = %s, want byte-identical", rawForeign, rawMissing)
	}
}

// TestGetResponseIntegrationFailedTurnIsReadableButNotReplayable answers,
// end to end, the question history.go's own doc comment poses and defers:
// retrieval and replay are different questions. A turn whose own outcome
// was StatusFailed must still answer a GET from its owner with its real
// status and error - it is not gone, and it is not another tenant's - but
// naming it as previous_response_id on a new turn must fail exactly like a
// missing id, since a client never actually received content it could build
// on.
func TestGetResponseIntegrationFailedTurnIsReadableButNotReplayable(t *testing.T) {
	db := testpg.Open(t)
	upURL := newSingleStepFakeUpstream(t, "integration-retrieval-failure", fakeupstream.Step{
		Status:     http.StatusServiceUnavailable,
		StatusBody: `{"error":{"message":"backend down","type":"server_error","code":"server_error"}}`,
	})
	st := &signalingStore{Postgres: db.Store, done: make(chan struct{}, 8)}
	s := newRetrievalIntegrationServer(t, upURL, st)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := `{"model":"integration-retrieval-failure","store":true,"input":[{"role":"user","content":"hi"}]}`
	statusCreate, createRaw := doHTTP(t, http.MethodPost, hs.URL+"/v1/responses", goodBearer, body)
	if statusCreate != http.StatusServiceUnavailable {
		t.Fatalf("create status = %d, want %d (body=%s)", statusCreate, http.StatusServiceUnavailable, createRaw)
	}
	st.waitForFinishTurn(t)

	// The response id never reached the client (create answered an error,
	// not an id), so it is recovered directly, the same way an operator
	// investigating a failed turn would.
	rows, err := db.Pool.Query(context.Background(), "select id from responses where owner_id = $1", "owner-1")
	if err != nil {
		t.Fatalf("query responses: %v", err)
	}
	var failedID string
	for rows.Next() {
		if err := rows.Scan(&failedID); err != nil {
			t.Fatalf("scan: %v", err)
		}
	}
	rows.Close()
	if failedID == "" {
		t.Fatal("no response row found for owner-1")
	}

	getStatus, getRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+failedID, goodBearer, "")
	if getStatus != http.StatusOK {
		t.Fatalf("GET status = %d, want 200: a failed turn is still a readable resource its own owner may retrieve (body=%s)", getStatus, getRaw)
	}
	var got translate.Response
	if err := json.Unmarshal(getRaw, &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Status != translate.StatusFailed {
		t.Fatalf("GET status field = %q, want %q", got.Status, translate.StatusFailed)
	}
	if got.Error == nil || got.Error.Code != translate.CodeServerError {
		t.Fatalf("GET error = %+v, want code %q", got.Error, translate.CodeServerError)
	}

	followUpBody := fmt.Sprintf(`{"model":"integration-retrieval-failure","store":true,"input":[{"role":"user","content":"go on"}],"previous_response_id":%q}`, failedID)
	followUpStatus, followUpRaw := doHTTP(t, http.MethodPost, hs.URL+"/v1/responses", goodBearer, followUpBody)
	if followUpStatus != http.StatusNotFound {
		t.Fatalf("follow-up create status naming a failed previous_response_id = %d, want %d (body=%s): a client must never build a prompt on a turn it never actually received",
			followUpStatus, http.StatusNotFound, followUpRaw)
	}
}

// --- deleteResponse ---

// TestDeleteResponseIntegrationSecondDeleteAndSubsequentGetBothAnswer404
// proves deletion is real (Postgres itself no longer has the row, not merely
// that the handler said so) and idempotent-safe rather than idempotent-lying:
// a second DELETE must not repeat the "deleted":true receipt for a row that
// is already gone.
func TestDeleteResponseIntegrationSecondDeleteAndSubsequentGetBothAnswer404(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	resp := createResponseHTTP(t, hs.URL, goodBearer, body)

	status1, raw1 := doHTTP(t, http.MethodDelete, hs.URL+"/v1/responses/"+resp.ID, goodBearer, "")
	if status1 != http.StatusOK {
		t.Fatalf("first delete status = %d, want 200 (body=%s)", status1, raw1)
	}
	wantReceipt := fmt.Sprintf(`{"id":%q,"object":"response","deleted":true}`, resp.ID)
	if strings.TrimSpace(string(raw1)) != wantReceipt {
		t.Fatalf("first delete body = %s, want %s", raw1, wantReceipt)
	}

	var count int
	if err := db.Pool.QueryRow(context.Background(), "select count(*) from responses where id = $1", resp.ID).Scan(&count); err != nil {
		t.Fatalf("count responses: %v", err)
	}
	if count != 0 {
		t.Fatalf("responses row count for %q = %d, want 0: the row must actually be gone from Postgres, not merely reported deleted", resp.ID, count)
	}

	getStatus, getRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID, goodBearer, "")
	status2, raw2 := doHTTP(t, http.MethodDelete, hs.URL+"/v1/responses/"+resp.ID, goodBearer, "")

	if getStatus != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want %d (body=%s)", getStatus, http.StatusNotFound, getRaw)
	}
	if status2 != http.StatusNotFound {
		t.Fatalf("second delete status = %d, want %d (body=%s): a second delete must not claim to have deleted something twice", status2, http.StatusNotFound, raw2)
	}
	if string(getRaw) != string(raw2) {
		t.Fatalf("GET-after-delete body = %s, second-delete body = %s, want byte-identical: both describe the same gone resource", getRaw, raw2)
	}
}

// --- listInputItems: the four named pagination boundaries ---

func TestListInputItemsIntegrationEmptyList(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true}`, fakeupstream.ModelText) // no "input" at all: zero input items
	resp := createResponseHTTP(t, hs.URL, goodBearer, body)

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items", goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", status, raw)
	}
	want := `{"data":[],"first_id":null,"last_id":null,"has_more":false,"object":"list"}`
	if strings.TrimSpace(string(raw)) != want {
		t.Fatalf("body = %s, want %s", raw, want)
	}
}

func TestListInputItemsIntegrationExactlyOnePage(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, maxListLimit))

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items", goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", status, raw)
	}
	env := decodeListEnvelope(t, raw)
	if len(env.Data) != maxListLimit {
		t.Fatalf("len(Data) = %d, want %d", len(env.Data), maxListLimit)
	}
	if env.HasMore {
		t.Fatal("HasMore = true, want false: exactly one page's worth of items exist")
	}
	// Default order is desc: item-19 (the last one sent) must come first.
	texts := itemTexts(t, env.Data)
	if texts[0] != "item-19" || texts[len(texts)-1] != "item-00" {
		t.Fatalf("texts = %v, want descending from item-19 to item-00", texts)
	}
}

// TestListInputItemsIntegrationOneItemMoreThanAPage is the boundary just
// past a full page: the first call must report has_more and trim to exactly
// the page size, and walking the cursor it hands back must reach the one
// remaining item and nothing else - the union of both pages must equal the
// full set with no id skipped and none repeated.
func TestListInputItemsIntegrationOneItemMoreThanAPage(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	const total = maxListLimit + 1
	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, total))

	status1, raw1 := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items", goodBearer, "")
	if status1 != http.StatusOK {
		t.Fatalf("page 1 status = %d, want 200 (body=%s)", status1, raw1)
	}
	page1 := decodeListEnvelope(t, raw1)
	if len(page1.Data) != maxListLimit {
		t.Fatalf("page 1 len(Data) = %d, want %d", len(page1.Data), maxListLimit)
	}
	if !page1.HasMore {
		t.Fatal("page 1 HasMore = false, want true")
	}
	if page1.LastID == nil {
		t.Fatal("page 1 LastID = nil, want a real cursor")
	}

	status2, raw2 := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?after="+*page1.LastID, goodBearer, "")
	if status2 != http.StatusOK {
		t.Fatalf("page 2 status = %d, want 200 (body=%s)", status2, raw2)
	}
	page2 := decodeListEnvelope(t, raw2)
	if len(page2.Data) != 1 {
		t.Fatalf("page 2 len(Data) = %d, want 1", len(page2.Data))
	}
	if page2.HasMore {
		t.Fatal("page 2 HasMore = true, want false")
	}

	allTexts := append(itemTexts(t, page1.Data), itemTexts(t, page2.Data)...)
	sort.Strings(allTexts)
	wantTexts := make([]string, total)
	for i := range wantTexts {
		wantTexts[i] = fmt.Sprintf("item-%02d", i)
	}
	if len(allTexts) != len(wantTexts) {
		t.Fatalf("combined page item count = %d, want %d", len(allTexts), len(wantTexts))
	}
	for i := range wantTexts {
		if allTexts[i] != wantTexts[i] {
			t.Fatalf("combined pages = %v, want the full set %v with no item skipped or repeated", allTexts, wantTexts)
		}
	}
}

// TestListInputItemsIntegrationCursorPointingAtADeletedItemIsNotFound is the
// fourth named boundary: a cursor naming a row that existed when the client
// first saw it, but was removed before the next page was requested, must
// answer exactly like a cursor that never named a real row at all.
func TestListInputItemsIntegrationCursorPointingAtADeletedItemIsNotFound(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, 3))

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?order=asc", goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", status, raw)
	}
	env := decodeListEnvelope(t, raw)
	if len(env.Data) != 3 {
		t.Fatalf("len(Data) = %d, want 3", len(env.Data))
	}
	var middle translate.Item
	if err := json.Unmarshal(env.Data[1], &middle); err != nil {
		t.Fatalf("decode middle item: %v", err)
	}
	middleID := middle.Message.ID

	if err := db.Store.DeleteItem(context.Background(), "owner-1", middleID); err != nil {
		t.Fatalf("DeleteItem(%s): %v", middleID, err)
	}

	afterStatus, afterRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?after="+middleID, goodBearer, "")
	if afterStatus != http.StatusNotFound {
		t.Fatalf("status after=deleted item = %d, want %d (body=%s)", afterStatus, http.StatusNotFound, afterRaw)
	}
}

// TestListInputItemsIntegrationCursorFromADifferentResponseIsNotFound proves
// the id-shaped cursor still gets resolved against Postgres, not merely
// against an in-memory owner check: a real item belonging to a DIFFERENT
// response, owned by the SAME caller, must still be rejected.
func TestListInputItemsIntegrationCursorFromADifferentResponseIsNotFound(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	respA := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, 1))
	respB := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, 1))

	_, rawA := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+respA.ID+"/input_items", goodBearer, "")
	envA := decodeListEnvelope(t, rawA)
	var itemA translate.Item
	if err := json.Unmarshal(envA.Data[0], &itemA); err != nil {
		t.Fatalf("decode: %v", err)
	}

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+respB.ID+"/input_items?after="+itemA.Message.ID, goodBearer, "")
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body=%s): a real item from response A must not resolve as a cursor into response B's own list", status, http.StatusNotFound, raw)
	}
}

// TestListInputItemsIntegrationCursorOnAnOutputItemIsNotFound seeds a real
// output row directly against the store - mustDirectItem, not mustFinishTurn,
// since mustFinishTurn's own fixture item is never id-stamped and an "after"
// this test's own URL construction would then silently render as absent
// rather than as the deliberately-wrong cursor the test needs to send - then
// proves that real, non-empty id cannot be used to page through the SAME
// response's own input items: origin has its own independent seq numbering,
// so an output row's seq is not a valid boundary over input-only rows.
func TestListInputItemsIntegrationCursorOnAnOutputItemIsNotFound(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)
	const owner = "owner-1"

	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, 1))

	outputRow := mustDirectItem(t, "msg_output_direct", resp.ID, owner, store.OriginOutput, 0, translate.Item{
		Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
			Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("the answer")},
		},
	})
	if err := db.Store.AppendItems(context.Background(), []store.Item{outputRow}); err != nil {
		t.Fatalf("AppendItems: %v", err)
	}

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?after=msg_output_direct", goodBearer, "")
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want %d (body=%s)", status, http.StatusNotFound, raw)
	}
}

// TestListInputItemsIntegrationOrderAscAndDesc checks the full ordered
// sequence both directions produce, not merely that the two differ.
func TestListInputItemsIntegrationOrderAscAndDesc(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, 3))

	_, ascRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?order=asc", goodBearer, "")
	ascTexts := itemTexts(t, decodeListEnvelope(t, ascRaw).Data)
	wantAsc := []string{"item-00", "item-01", "item-02"}
	for i := range wantAsc {
		if ascTexts[i] != wantAsc[i] {
			t.Fatalf("asc = %v, want %v", ascTexts, wantAsc)
		}
	}

	_, descRaw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?order=desc", goodBearer, "")
	descTexts := itemTexts(t, decodeListEnvelope(t, descRaw).Data)
	wantDesc := []string{"item-02", "item-01", "item-00"}
	for i := range wantDesc {
		if descTexts[i] != wantDesc[i] {
			t.Fatalf("desc = %v, want %v", descTexts, wantDesc)
		}
	}
}

func TestListInputItemsIntegrationLimitClampedAndRejected(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	resp := createResponseHTTP(t, hs.URL, goodBearer, buildUserInputBody(fakeupstream.ModelText, maxListLimit+5))

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?limit=1000", goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", status, raw)
	}
	env := decodeListEnvelope(t, raw)
	if len(env.Data) != maxListLimit {
		t.Fatalf("len(Data) with limit=1000 = %d, want %d (clamped)", len(env.Data), maxListLimit)
	}
	if !env.HasMore {
		t.Fatal("HasMore = false, want true")
	}

	for _, q := range []string{"limit=0", "limit=-1", "limit=nope"} {
		status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?"+q, goodBearer, "")
		if status != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want %d (body=%s)", q, status, http.StatusBadRequest, raw)
		}
	}
}

// --- listInputItems: stable, total pagination under a repeatable sort key ---

// TestListInputItemsIntegrationSharedSeqTieBreakDropsNothingAndRepeatsNothing
// pins the property InputItemPage's own doc comment states as a fact about
// the schema, not a hypothetical: (response_id, origin, seq) is not unique,
// so two rows can genuinely share a seq. This forces exactly that (bypassing
// the create path, which never assigns a duplicate seq on its own, to
// isolate the store's own tie-break rather than hoping to reproduce it by
// accident) and walks both one-row pages, checking that the two items appear
// exactly once between them - not zero times each, and not one of them
// twice.
func TestListInputItemsIntegrationSharedSeqTieBreakDropsNothingAndRepeatsNothing(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)
	const owner = "owner-1"

	resp := createResponseHTTP(t, hs.URL, goodBearer, fmt.Sprintf(`{"model":%q,"store":true}`, fakeupstream.ModelText))

	rowA := mustDirectItem(t, "msg_tie_a", resp.ID, owner, store.OriginInput, 0, translate.Item{
		Type: translate.ItemTypeMessage, Message: &translate.MessageItem{Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("tie-a")}},
	})
	rowB := mustDirectItem(t, "msg_tie_b", resp.ID, owner, store.OriginInput, 0, translate.Item{
		Type: translate.ItemTypeMessage, Message: &translate.MessageItem{Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("tie-b")}},
	})
	if err := db.Store.AppendItems(context.Background(), []store.Item{rowA, rowB}); err != nil {
		t.Fatalf("AppendItems: %v", err)
	}

	status1, raw1 := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?limit=1", goodBearer, "")
	if status1 != http.StatusOK {
		t.Fatalf("page 1 status = %d, want 200 (body=%s)", status1, raw1)
	}
	page1 := decodeListEnvelope(t, raw1)
	if len(page1.Data) != 1 || !page1.HasMore {
		t.Fatalf("page 1 = %+v, want exactly one row and has_more=true", page1)
	}

	status2, raw2 := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items?limit=1&after="+*page1.LastID, goodBearer, "")
	if status2 != http.StatusOK {
		t.Fatalf("page 2 status = %d, want 200 (body=%s)", status2, raw2)
	}
	page2 := decodeListEnvelope(t, raw2)
	if len(page2.Data) != 1 || page2.HasMore {
		t.Fatalf("page 2 = %+v, want exactly one row and has_more=false", page2)
	}

	got := append(itemTexts(t, page1.Data), itemTexts(t, page2.Data)...)
	sort.Strings(got)
	want := []string{"tie-a", "tie-b"}
	if got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("combined pages = %v, want exactly %v (each tied row exactly once)", got, want)
	}
}

// --- listInputItems: the content-part fallback this milestone's own
// requirements do not cover (see this package's own report on the subject)
// ---

// TestListInputItemsIntegrationNonTextContentPartLosesUntypedFieldsAtStoreTime
// pins, end to end through a real create call and a real retrieval, exactly
// what a client gets back for a content part this layer only ever types as
// {type, text}: the type survives, and nothing else does. ContentPart carries
// no Unknown-style raw fallback the way a whole unmodelled Item does, so an
// untyped field (image_url, here) is gone from the moment MessageItem first
// unmarshals the client's own request body - long before this endpoint's own
// code runs at all - and retrieval can only ever reproduce what storage
// actually holds.
func TestListInputItemsIntegrationNonTextContentPartLosesUntypedFieldsAtStoreTime(t *testing.T) {
	db := testpg.Open(t)
	_, upURL := startFakeUpstream(t)
	s := newRetrievalIntegrationServer(t, upURL, db.Store)
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":`+
		`[{"type":"input_image","image_url":"https://example.invalid/cat.png","detail":"high"}]}]}`, fakeupstream.ModelText)
	resp := createResponseHTTP(t, hs.URL, goodBearer, body)

	status, raw := doHTTP(t, http.MethodGet, hs.URL+"/v1/responses/"+resp.ID+"/input_items", goodBearer, "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", status, raw)
	}
	env := decodeListEnvelope(t, raw)
	if len(env.Data) != 1 {
		t.Fatalf("len(Data) = %d, want 1", len(env.Data))
	}

	var item translate.Item
	if err := json.Unmarshal(env.Data[0], &item); err != nil {
		t.Fatalf("decode item: %v (raw=%s)", err, env.Data[0])
	}
	if item.Message == nil || len(item.Message.Content) != 1 {
		t.Fatalf("item = %+v, want one message with one content part", item)
	}
	part := item.Message.Content[0]
	if part.Type != "input_image" {
		t.Fatalf("part.Type = %q, want %q: the type itself is a typed field and does survive", part.Type, "input_image")
	}
	if part.Text != "" {
		t.Fatalf("part.Text = %q, want empty: input_image never carried a text field to begin with", part.Text)
	}

	// The stronger, wire-level proof: decode the content array as a bag of
	// keys rather than through ContentPart's own typed fields, so a stray
	// key surviving into the JSON would fail this test even if this package's
	// own Go type never exposed it.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(env.Data[0], &fields); err != nil {
		t.Fatalf("decode item as a bag of fields: %v", err)
	}
	var rawParts []map[string]json.RawMessage
	if err := json.Unmarshal(fields["content"], &rawParts); err != nil {
		t.Fatalf("decode content array: %v (raw=%s)", err, fields["content"])
	}
	if len(rawParts) != 1 {
		t.Fatalf("content array = %+v, want exactly one part", rawParts)
	}
	if len(rawParts[0]) != 1 {
		t.Fatalf("content[0] carries keys %v, want exactly {\"type\"}: image_url and detail must not survive the round trip", keysOf(rawParts[0]))
	}
	if _, present := rawParts[0]["type"]; !present {
		t.Fatalf("content[0] = %+v, want a \"type\" key", rawParts[0])
	}
}

func keysOf(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
