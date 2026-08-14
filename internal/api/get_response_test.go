package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// retrievalFakeStore backs the fast suite for getResponse, deleteResponse
// and listInputItems: it implements only the five store.Store methods those
// three handlers ever call, embedding testpg.PanicStore for every other
// method, so a code path that reaches storage this fixture never configured
// fails loudly (a panic naming the exact method) instead of quietly
// returning a zero value that could mask a bug in which method a handler
// actually calls.
type retrievalFakeStore struct {
	testpg.PanicStore

	response    store.Response
	responseErr error
	items       []store.Item
	itemsErr    error
	getItemFn   func(id string) (store.Item, error)
	listInputFn func(page store.InputItemPage) ([]store.Item, error)

	deleteCalls int
	deleteErrs  []error // consumed in call order; the last entry repeats once exhausted
}

func (f *retrievalFakeStore) GetResponse(_ context.Context, _, _ string) (store.Response, error) {
	return f.response, f.responseErr
}

func (f *retrievalFakeStore) ListResponseItems(_ context.Context, _, _ string) ([]store.Item, error) {
	return f.items, f.itemsErr
}

func (f *retrievalFakeStore) DeleteResponse(_ context.Context, _, _ string) error {
	idx := f.deleteCalls
	f.deleteCalls++
	if idx < len(f.deleteErrs) {
		return f.deleteErrs[idx]
	}
	return f.deleteErrs[len(f.deleteErrs)-1]
}

func (f *retrievalFakeStore) GetItem(_ context.Context, _, id string) (store.Item, error) {
	return f.getItemFn(id)
}

func (f *retrievalFakeStore) ListInputItems(_ context.Context, _ string, page store.InputItemPage) ([]store.Item, error) {
	return f.listInputFn(page)
}

// newRetrievalTestServer wires a *Server whose only accepted credential is
// goodBearer, resolving to owner-1, against st.
func newRetrievalTestServer(t *testing.T, st store.Store) *Server {
	t.Helper()
	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	return New(Deps{Auth: authenticator, Store: storeHandleFor(st), MaxRequestBytes: testMaxRequestBytes})
}

// serveGet and serveDelete route a request through s.Handler() - the real
// chi mux getResponse/deleteResponse/listInputItems are registered on, not
// the handler function called directly with a hand-built response_id -
// so chi's own URL-parameter extraction is exercised exactly as it is in
// production.
func serveGet(s *Server, path, bearer string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func serveDelete(s *Server, path, bearer string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodDelete, path, nil)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

// mustStoredItem renders item through the same translate.ToStored path
// itemRows uses in production, so a fixture built here carries exactly the
// bytes a real write would have produced rather than a hand-rolled
// approximation of them. rowID becomes the store row's own ID column only;
// it is deliberately NOT stamped onto item's own typed id field (unlike
// itemRows, which sets both from the same value for a modelled kind
// stampItemIDs already gave one to) - a caller building a fixture for an
// item that arrived with no id of its own passes an item that still has
// none, so the row column and the payload can legitimately disagree, the
// exact shape listInputItems' own id-stamping step exists to repair.
func mustStoredItem(t *testing.T, rowID, responseID string, origin store.Origin, seq int32, item translate.Item) store.Item {
	t.Helper()
	stored, err := translate.ToStored(item)
	if err != nil {
		t.Fatalf("ToStored: %v", err)
	}
	return store.Item{
		ID: rowID, ResponseID: responseID, OwnerID: "owner-1", Origin: origin, Seq: seq,
		Type: stored.Type, Role: stored.Role, CallID: stored.CallID, Payload: stored.Payload,
		CreatedAt: time.Now().UTC(),
	}
}

// --- parseListParams: a pure function, no store involved ---

func TestParseListParamsDefaultsToCeilingAndDesc(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items", nil)
	got, apiErr := parseListParams(req)
	if apiErr != nil {
		t.Fatalf("parseListParams(no query) apiErr = %+v, want nil", apiErr)
	}
	if got.Limit != maxListLimit {
		t.Fatalf("Limit = %d, want %d (the ceiling doubles as the unset default)", got.Limit, maxListLimit)
	}
	if got.Order != store.OrderDesc {
		t.Fatalf("Order = %v, want %v", got.Order, store.OrderDesc)
	}
	if got.After != nil {
		t.Fatalf("After = %v, want nil", got.After)
	}
}

func TestParseListParamsClampsLimitAboveCeilingRatherThanRejecting(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?limit=500", nil)
	got, apiErr := parseListParams(req)
	if apiErr != nil {
		t.Fatalf("parseListParams(limit=500) apiErr = %+v, want nil", apiErr)
	}
	if got.Limit != maxListLimit {
		t.Fatalf("Limit = %d, want %d (clamped, not rejected)", got.Limit, maxListLimit)
	}
}

func TestParseListParamsRejectsLimitBelowOne(t *testing.T) {
	for _, raw := range []string{"0", "-1", "-100"} {
		t.Run(raw, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?limit="+raw, nil)
			_, apiErr := parseListParams(req)
			if apiErr == nil {
				t.Fatal("apiErr = nil, want a 400: a limit below 1 is not a page this endpoint can serve")
			}
			if apiErr.status != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d", apiErr.status, http.StatusBadRequest)
			}
			if apiErr.param != "limit" {
				t.Fatalf("param = %q, want %q", apiErr.param, "limit")
			}
		})
	}
}

func TestParseListParamsRejectsNonIntegerLimit(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?limit=abc", nil)
	_, apiErr := parseListParams(req)
	if apiErr == nil || apiErr.status != http.StatusBadRequest || apiErr.param != "limit" {
		t.Fatalf("parseListParams(limit=abc) = %+v, want a 400 naming param \"limit\"", apiErr)
	}
}

func TestParseListParamsAcceptsAscAndDesc(t *testing.T) {
	cases := map[string]store.SortOrder{"asc": store.OrderAsc, "desc": store.OrderDesc}
	for raw, want := range cases {
		t.Run(raw, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?order="+raw, nil)
			got, apiErr := parseListParams(req)
			if apiErr != nil {
				t.Fatalf("apiErr = %+v, want nil", apiErr)
			}
			if got.Order != want {
				t.Fatalf("Order = %v, want %v", got.Order, want)
			}
		})
	}
}

func TestParseListParamsRejectsUnknownOrder(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?order=newest_first", nil)
	_, apiErr := parseListParams(req)
	if apiErr == nil || apiErr.status != http.StatusBadRequest || apiErr.param != "order" {
		t.Fatalf("parseListParams(order=newest_first) = %+v, want a 400 naming param \"order\"", apiErr)
	}
}

func TestParseListParamsValidatesAfterShape(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?after=has%20a%20space", nil)
	_, apiErr := parseListParams(req)
	if apiErr == nil || apiErr.status != http.StatusBadRequest || apiErr.param != "after" {
		t.Fatalf("parseListParams(after with a space) = %+v, want a 400 naming param \"after\"", apiErr)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/v1/responses/resp_1/input_items?after=msg_abc123", nil)
	got, apiErr := parseListParams(req2)
	if apiErr != nil {
		t.Fatalf("apiErr = %+v, want nil", apiErr)
	}
	if got.After == nil || *got.After != "msg_abc123" {
		t.Fatalf("After = %v, want %q", got.After, "msg_abc123")
	}
}

// --- id validation short-circuits before any store call ---

func TestGetResponseInvalidIDNeverTouchesStore(t *testing.T) {
	s := newRetrievalTestServer(t, testpg.PanicStore{})
	rec := serveGet(s, "/v1/responses/has%20a%20space", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

func TestDeleteResponseInvalidIDNeverTouchesStore(t *testing.T) {
	s := newRetrievalTestServer(t, testpg.PanicStore{})
	rec := serveDelete(s, "/v1/responses/has%20a%20space", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

func TestListInputItemsInvalidIDNeverTouchesStore(t *testing.T) {
	s := newRetrievalTestServer(t, testpg.PanicStore{})
	rec := serveGet(s, "/v1/responses/has%20a%20space/input_items", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

func TestGetResponseUnauthenticatedNeverTouchesStore(t *testing.T) {
	s := newRetrievalTestServer(t, testpg.PanicStore{})
	rec := serveGet(s, "/v1/responses/resp_01ARZ3NDEKTSV4RRFFQ69G5FAV", "")
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey, "Incorrect API key provided.", "")
}

// --- getResponse: the whole body, by value ---

// TestGetResponseFullBodyAssembledFromStoredFields drives the real handler
// over the real router against a fake store's canned row, and checks EVERY
// field a client would read off the response object - not that a field is
// present, its actual value. This is the root-turn case: PreviousResponseID
// is nil, so instructions is expected on the wire.
func TestGetResponseFullBodyAssembledFromStoredFields(t *testing.T) {
	requestRaw := `{"model":"gpt-fixture","instructions":"be terse","temperature":0.5,"top_p":0.9,` +
		`"max_output_tokens":123,"user":"u1","parallel_tool_calls":false,` +
		`"reasoning":{"effort":"high","summary":"detailed"},` +
		`"text":{"format":{"type":"text"},"verbosity":"low"},` +
		`"tool_choice":{"type":"auto"},"metadata":{"k":"v"}}`
	toolsRaw := `[{"type":"function","function":{"name":"f"}}]`
	usageRaw := `{"input_tokens":10,"input_tokens_details":{"cached_tokens":2},` +
		`"output_tokens":5,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":15}`

	createdAt := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	fake := &retrievalFakeStore{
		response: store.Response{
			ID: "resp_fixture1", OwnerID: "owner-1", Model: "gpt-fixture",
			Status: store.StatusCompleted, Background: false,
			Usage: json.RawMessage(usageRaw), ToolsRaw: []byte(toolsRaw), RequestRaw: []byte(requestRaw),
			CreatedAt: createdAt,
		},
		items: []store.Item{
			mustStoredItem(t, "msg_in1", "resp_fixture1", store.OriginInput, 0, translate.Item{
				Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
					ID: "msg_in1", Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("question")},
				},
			}),
			mustStoredItem(t, "msg_out1", "resp_fixture1", store.OriginOutput, 0, translate.Item{
				Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
					ID: "msg_out1", Role: translate.ChatRoleAssistant, Status: translate.ItemStatusCompleted,
					Content: []translate.ContentPart{translate.NewOutputText("final answer")},
				},
			}),
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/resp_fixture1", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v (body=%s)", err, rec.Body.String())
	}

	if resp.ID != "resp_fixture1" {
		t.Fatalf("ID = %q, want %q", resp.ID, "resp_fixture1")
	}
	if resp.Object != "response" {
		t.Fatalf("Object = %q, want %q", resp.Object, "response")
	}
	if resp.Status != translate.StatusCompleted {
		t.Fatalf("Status = %q, want %q", resp.Status, translate.StatusCompleted)
	}
	if resp.Model != "gpt-fixture" {
		t.Fatalf("Model = %q, want %q", resp.Model, "gpt-fixture")
	}
	if resp.CreatedAt != createdAt.Unix() {
		t.Fatalf("CreatedAt = %d, want %d", resp.CreatedAt, createdAt.Unix())
	}
	if !resp.Store {
		t.Fatal("Store = false, want true: a row read back out of the store was, by construction, stored")
	}
	if resp.Background {
		t.Fatal("Background = true, want false")
	}
	if resp.Instructions == nil || *resp.Instructions != "be terse" {
		t.Fatalf("Instructions = %v, want %q (a root turn always applies its own instructions)", resp.Instructions, "be terse")
	}
	if resp.MaxOutputTokens == nil || *resp.MaxOutputTokens != 123 {
		t.Fatalf("MaxOutputTokens = %v, want 123", resp.MaxOutputTokens)
	}
	if resp.Reasoning == nil || resp.Reasoning.Effort == nil || *resp.Reasoning.Effort != "high" {
		t.Fatalf("Reasoning = %+v, want Effort=\"high\"", resp.Reasoning)
	}
	if resp.Reasoning.Summary != nil {
		t.Fatalf("Reasoning.Summary = %v, want nil: this service never applies a chosen summary verbosity", resp.Reasoning.Summary)
	}
	if resp.Temperature == nil || *resp.Temperature != 0.5 {
		t.Fatalf("Temperature = %v, want 0.5", resp.Temperature)
	}
	if resp.TopP == nil || *resp.TopP != 0.9 {
		t.Fatalf("TopP = %v, want 0.9", resp.TopP)
	}
	if string(resp.Text) != `{"format":{"type":"text"}}` {
		t.Fatalf("Text = %s, want %s (verbosity is never echoed)", resp.Text, `{"format":{"type":"text"}}`)
	}
	if string(resp.ToolChoice) != `{"type":"auto"}` {
		t.Fatalf("ToolChoice = %s, want %s", resp.ToolChoice, `{"type":"auto"}`)
	}
	if resp.User == nil || *resp.User != "u1" {
		t.Fatalf("User = %v, want %q", resp.User, "u1")
	}
	if resp.ParallelToolCalls {
		t.Fatal("ParallelToolCalls = true, want false: the client set it to false explicitly")
	}
	if string(resp.Metadata) != `{"k":"v"}` {
		t.Fatalf("Metadata = %s, want %s", resp.Metadata, `{"k":"v"}`)
	}
	if string(resp.ToolsRaw) != toolsRaw {
		t.Fatalf("ToolsRaw = %s, want %s", resp.ToolsRaw, toolsRaw)
	}
	if resp.PreviousResponseID != nil {
		t.Fatalf("PreviousResponseID = %v, want nil", resp.PreviousResponseID)
	}
	if resp.Conversation != nil {
		t.Fatalf("Conversation = %+v, want nil", resp.Conversation)
	}
	if resp.Error != nil {
		t.Fatalf("Error = %+v, want nil on a completed response", resp.Error)
	}
	if resp.IncompleteDetails != nil {
		t.Fatalf("IncompleteDetails = %+v, want nil", resp.IncompleteDetails)
	}
	if resp.Usage == nil {
		t.Fatal("Usage = nil, want the stored usage object")
	}
	if resp.Usage.InputTokens != 10 || resp.Usage.OutputTokens != 5 || resp.Usage.TotalTokens != 15 {
		t.Fatalf("Usage = %+v, want input=10 output=5 total=15", resp.Usage)
	}
	if resp.Usage.InputTokensDetails.CachedTokens != 2 || resp.Usage.OutputTokensDetails.ReasoningTokens != 1 {
		t.Fatalf("Usage details = %+v, want cached=2 reasoning=1", resp.Usage)
	}

	if len(resp.Output) != 1 {
		t.Fatalf("len(Output) = %d, want 1: only the OUTPUT item, never the input item too (body=%s)", len(resp.Output), rec.Body.String())
	}
	out := resp.Output[0]
	if out.Message == nil {
		t.Fatalf("Output[0] = %+v, want a message item", out)
	}
	if out.Message.ID != "msg_out1" {
		t.Fatalf("Output[0].ID = %q, want %q", out.Message.ID, "msg_out1")
	}
	if out.Message.Role != translate.ChatRoleAssistant {
		t.Fatalf("Output[0].Role = %q, want %q", out.Message.Role, translate.ChatRoleAssistant)
	}
	if len(out.Message.Content) != 1 || out.Message.Content[0].Text != "final answer" {
		t.Fatalf("Output[0].Content = %+v, want one part carrying %q", out.Message.Content, "final answer")
	}
}

// TestGetResponseFollowUpTurnDoesNotEchoResentInstructions pins the other
// half of the InstructionsApplied reconstruction: a stored row whose own
// PreviousResponseID is set must never echo instructions back, even though
// its own Instructions column and its own RequestRaw both still carry the
// value the client resent on that turn (openTurn stores the column
// unconditionally, regardless of whether the render actually used it).
func TestGetResponseFollowUpTurnDoesNotEchoResentInstructions(t *testing.T) {
	fake := &retrievalFakeStore{
		response: store.Response{
			ID: "resp_followup", OwnerID: "owner-1", Model: "m",
			PreviousResponseID: strPtr("resp_root"),
			Status:             store.StatusCompleted,
			RequestRaw:         []byte(`{"model":"m","instructions":"resent instructions"}`),
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/resp_followup", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Instructions != nil {
		t.Fatalf("Instructions = %q, want nil: a follow-up turn's resent instructions were never actually applied", *resp.Instructions)
	}
	if resp.PreviousResponseID == nil || *resp.PreviousResponseID != "resp_root" {
		t.Fatalf("PreviousResponseID = %v, want %q", resp.PreviousResponseID, "resp_root")
	}
}

// TestGetResponseServesAFailedTurnsErrorObject proves retrieval answers a
// failed turn with its real status and error, not a 404: a client that owns
// the row may see exactly what happened, even though (per history.go's own
// historyReplayable) that same row could never be replayed as another
// turn's history. Retrieval and replay are different questions.
func TestGetResponseServesAFailedTurnsErrorObject(t *testing.T) {
	fake := &retrievalFakeStore{
		response: store.Response{
			ID: "resp_failed", OwnerID: "owner-1", Model: "m",
			Status:     store.StatusFailed,
			Error:      json.RawMessage(`{"code":"server_error","message":"the upstream did not return a usable response"}`),
			RequestRaw: []byte(`{"model":"m"}`),
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/resp_failed", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: a failed turn is still a readable resource its own owner may retrieve (body=%s)", rec.Code, rec.Body.String())
	}
	var resp translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("Status = %q, want %q", resp.Status, translate.StatusFailed)
	}
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError {
		t.Fatalf("Error = %+v, want code %q", resp.Error, translate.CodeServerError)
	}
}

func TestGetResponseNotFoundMapsToTheSameEnvelopeAsAnyOtherMissingResource(t *testing.T) {
	fake := &retrievalFakeStore{responseErr: store.ErrNotFound}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/resp_missing", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// --- deleteResponse ---

func TestDeleteResponseSuccessBody(t *testing.T) {
	fake := &retrievalFakeStore{deleteErrs: []error{nil}}
	s := newRetrievalTestServer(t, fake)

	rec := serveDelete(s, "/v1/responses/resp_del1", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	want := `{"id":"resp_del1","object":"response","deleted":true}`
	if got := rec.Body.String(); got != want+"\n" && got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

// TestDeleteResponseSecondCallAnswers404NotASecondSuccess pins the store
// contract deleteResponse depends on: DeleteResponse returns store.ErrNotFound
// on the second call (zero rows matched, per store's own tenancy doc
// comment), and the handler must render that as 404, never repeat the
// deletion receipt for a row that is already gone.
func TestDeleteResponseSecondCallAnswers404NotASecondSuccess(t *testing.T) {
	fake := &retrievalFakeStore{deleteErrs: []error{nil, store.ErrNotFound}}
	s := newRetrievalTestServer(t, fake)

	first := serveDelete(s, "/v1/responses/resp_del2", goodBearer)
	if first.Code != http.StatusOK {
		t.Fatalf("first delete status = %d, want 200 (body=%s)", first.Code, first.Body.String())
	}

	second := serveDelete(s, "/v1/responses/resp_del2", goodBearer)
	assertErrorEnvelope(t, second, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// --- listInputItems: has_more / trimming, cursor validation ---

func TestListInputItemsTrimsTheExtraRowAndReportsHasMore(t *testing.T) {
	respID := "resp_page"
	rows := make([]store.Item, maxListLimit+1)
	for i := range rows {
		id := "msg_" + string(rune('a'+i))
		rows[i] = mustStoredItem(t, id, respID, store.OriginInput, int32(i), translate.Item{
			Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
				ID: id, Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("x")},
			},
		})
	}
	fake := &retrievalFakeStore{
		response: store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		listInputFn: func(page store.InputItemPage) ([]store.Item, error) {
			if page.Limit != maxListLimit+1 {
				t.Fatalf("ListInputItems Limit = %d, want %d (page size + 1)", page.Limit, maxListLimit+1)
			}
			return rows, nil
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var env struct {
		Data    []json.RawMessage `json:"data"`
		HasMore bool              `json:"has_more"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(env.Data) != maxListLimit {
		t.Fatalf("len(Data) = %d, want %d: the (limit+1)-th row must be trimmed off", len(env.Data), maxListLimit)
	}
	if !env.HasMore {
		t.Fatal("HasMore = false, want true")
	}
}

func TestListInputItemsExactlyTheLimitReportsNoMore(t *testing.T) {
	respID := "resp_exact"
	rows := make([]store.Item, maxListLimit)
	for i := range rows {
		id := "msg_" + string(rune('a'+i))
		rows[i] = mustStoredItem(t, id, respID, store.OriginInput, int32(i), translate.Item{
			Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
				ID: id, Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("x")},
			},
		})
	}
	fake := &retrievalFakeStore{
		response:    store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		listInputFn: func(store.InputItemPage) ([]store.Item, error) { return rows, nil },
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items", goodBearer)
	var env struct {
		Data    []json.RawMessage `json:"data"`
		HasMore bool              `json:"has_more"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode: %v (body=%s)", err, rec.Body.String())
	}
	if len(env.Data) != maxListLimit {
		t.Fatalf("len(Data) = %d, want %d", len(env.Data), maxListLimit)
	}
	if env.HasMore {
		t.Fatal("HasMore = true, want false: exactly one page's worth of rows came back")
	}
}

func TestListInputItemsEmptyPage(t *testing.T) {
	respID := "resp_empty"
	fake := &retrievalFakeStore{
		response:    store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		listInputFn: func(store.InputItemPage) ([]store.Item, error) { return nil, nil },
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	want := `{"data":[],"first_id":null,"last_id":null,"has_more":false,"object":"list"}`
	got := rec.Body.String()
	if got != want && got != want+"\n" {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func TestListInputItemsForeignResponseIsNotFoundBeforeCursorIsEverRead(t *testing.T) {
	getItemCalled := false
	fake := &retrievalFakeStore{
		responseErr: store.ErrNotFound,
		getItemFn: func(string) (store.Item, error) {
			getItemCalled = true
			return store.Item{}, nil
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/resp_foreign/input_items?after=msg_whatever", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
	if getItemCalled {
		t.Fatal("GetItem was called: the response must be resolved, and rejected, before any item is ever read")
	}
}

func TestListInputItemsCursorFromADifferentResponseIsNotFound(t *testing.T) {
	respID := "resp_this_one"
	fake := &retrievalFakeStore{
		response: store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		getItemFn: func(id string) (store.Item, error) {
			return store.Item{ID: id, ResponseID: "resp_a_different_one", Origin: store.OriginInput, Seq: 3}, nil
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items?after=msg_foreign", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// TestListInputItemsCursorOnAnOutputItemIsNotFound proves the origin check
// alongside the response-id check: an id that genuinely belongs to THIS
// response, but names an OUTPUT row, must not become the keyset boundary -
// origin has its own independent seq numbering (store.Item's own doc
// comment), so an output row's seq is meaningless as a boundary over the
// input-only rows this endpoint scans.
func TestListInputItemsCursorOnAnOutputItemIsNotFound(t *testing.T) {
	respID := "resp_this_one"
	fake := &retrievalFakeStore{
		response: store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		getItemFn: func(id string) (store.Item, error) {
			return store.Item{ID: id, ResponseID: respID, Origin: store.OriginOutput, Seq: 0}, nil
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items?after=msg_output_item", goodBearer)
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// TestListInputItemsResolvesCursorIntoBothAfterSeqAndAfterID pins that a
// valid, same-response, input-origin cursor is translated into BOTH halves
// of the store's own keyset boundary - AfterSeq alone would degrade back to
// a seq-only comparison that can drop or repeat a row when two items share a
// seq (InputItemPage's own doc comment) - never only one.
func TestListInputItemsResolvesCursorIntoBothAfterSeqAndAfterID(t *testing.T) {
	respID := "resp_cursor"
	var gotPage store.InputItemPage
	fake := &retrievalFakeStore{
		response: store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		getItemFn: func(id string) (store.Item, error) {
			return store.Item{ID: id, ResponseID: respID, Origin: store.OriginInput, Seq: 7}, nil
		},
		listInputFn: func(page store.InputItemPage) ([]store.Item, error) {
			gotPage = page
			return nil, nil
		},
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items?after=msg_cursor", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if gotPage.AfterSeq == nil || *gotPage.AfterSeq != 7 {
		t.Fatalf("AfterSeq = %v, want 7", gotPage.AfterSeq)
	}
	if gotPage.AfterID == nil || *gotPage.AfterID != "msg_cursor" {
		t.Fatalf("AfterID = %v, want %q", gotPage.AfterID, "msg_cursor")
	}
}

// TestListInputItemsStampsTheRowIDOntoAnItemReferenceThatArrivedWithoutOne
// pins the one case SetID's own no-op contract does NOT apply to: an
// item_reference is a modelled kind (Item.Reference is set), so SetID
// genuinely rewrites its ID field, repairing a client-sent reference that
// carried no id of its own into one this endpoint can still list and
// paginate against.
func TestListInputItemsStampsTheRowIDOntoAnItemReferenceThatArrivedWithoutOne(t *testing.T) {
	respID := "resp_stamp"
	row := mustStoredItem(t, "ref_row_id", respID, store.OriginInput, 0, translate.Item{
		Type: translate.ItemTypeItemReference, Reference: &translate.ItemReference{},
	})
	fake := &retrievalFakeStore{
		response:    store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		listInputFn: func(store.InputItemPage) ([]store.Item, error) { return []store.Item{row}, nil },
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var env struct {
		Data    []translate.Item `json:"data"`
		FirstID *string          `json:"first_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode: %v (body=%s)", err, rec.Body.String())
	}
	if len(env.Data) != 1 || env.Data[0].Reference == nil {
		t.Fatalf("Data = %+v, want one item_reference", env.Data)
	}
	if env.Data[0].Reference.ID != "ref_row_id" {
		t.Fatalf("Data[0].Reference.ID = %q, want %q: the row id must be stamped onto a reference that arrived with none", env.Data[0].Reference.ID, "ref_row_id")
	}
	if env.FirstID == nil || *env.FirstID != "ref_row_id" {
		t.Fatalf("first_id = %v, want %q", env.FirstID, "ref_row_id")
	}
}

// TestListInputItemsNeverOverwritesAnItemsOwnNonEmptyIDWithTheRowID is the
// negative control the test above deliberately has none of: an item that
// already carries its own displayed id must keep that EXACT value, even
// though the row it came from now always carries a completely independent,
// internally-minted id (rowID's own doc comment - the two are deliberately
// never the same value once an item has any id of its own at all). A
// mutant that stamped row.ID onto every item unconditionally, dropping the
// `item.ID() == ""` guard, would silently replace a client's own message
// id with an unrelated internal storage key in every list response; this
// is the one test that fails if that guard is ever removed.
func TestListInputItemsNeverOverwritesAnItemsOwnNonEmptyIDWithTheRowID(t *testing.T) {
	respID := "resp_no_overwrite"
	msg := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		ID: "msg_client_visible", Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("hi")},
	}}
	row := mustStoredItem(t, "row_internal_unrelated", respID, store.OriginInput, 0, msg)
	fake := &retrievalFakeStore{
		response:    store.Response{ID: respID, OwnerID: "owner-1", Model: "m"},
		listInputFn: func(store.InputItemPage) ([]store.Item, error) { return []store.Item{row}, nil },
	}
	s := newRetrievalTestServer(t, fake)

	rec := serveGet(s, "/v1/responses/"+respID+"/input_items", goodBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var env struct {
		Data    []translate.Item `json:"data"`
		FirstID *string          `json:"first_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode: %v (body=%s)", err, rec.Body.String())
	}
	if len(env.Data) != 1 || env.Data[0].Message == nil {
		t.Fatalf("Data = %+v, want one message", env.Data)
	}
	if env.Data[0].Message.ID != "msg_client_visible" {
		t.Fatalf("Data[0].Message.ID = %q, want unchanged %q: the row's own internal id must never overwrite an item's own displayed id", env.Data[0].Message.ID, "msg_client_visible")
	}
	// The cursor, by contrast, must carry the row id - the two fields answer
	// different questions and must never be conflated in either direction.
	if env.FirstID == nil || *env.FirstID != "row_internal_unrelated" {
		t.Fatalf("first_id = %v, want the row id %q, not the item's own displayed id", env.FirstID, "row_internal_unrelated")
	}
}
