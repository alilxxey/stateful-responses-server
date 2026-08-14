package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// goodBearer is the one credential newAuthedTestServer accepts, shared by
// every test that needs a request to clear ownerFor without that
// credential itself being what the test is about.
const goodBearer = "good-token"

// decodeCreateRequest builds a POST /v1/responses request carrying body,
// with a requestState attached exactly the way accessLog attaches one in
// production (see context.go), so a test can read back what markStore,
// markStreaming and markOwner actually recorded through st itself, not
// through a second implementation of the same bookkeeping.
func decodeCreateRequest(body string) (*http.Request, *requestState) {
	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body)).WithContext(ctx)
	return req, st
}

// newAuthedTestServer builds a *Server whose only accepted credential is
// goodBearer, for a test that needs ownerFor to succeed on the way to
// exercising decodeCreate or the response createResponse itself writes.
func newAuthedTestServer(t *testing.T, maxRequestBytes int64) *Server {
	t.Helper()
	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	return New(Deps{Auth: authenticator, MaxRequestBytes: maxRequestBytes})
}

// serveCreateResponseWithState drives the real, router-wired createResponse
// handler with a valid bearer credential already attached, rather than
// decodeCreate's own rendering in isolation, so a test asserting on the
// wire shape it produces exercises the full dispatch (ownerFor then
// decodeCreate, in that order) instead of a copy of it. The requestState is
// returned for the rare test that also needs to read back what a marker
// call recorded.
func serveCreateResponseWithState(s *Server, body string) (*httptest.ResponseRecorder, *requestState) {
	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+goodBearer)
	rec := httptest.NewRecorder()
	s.createResponse(rec, req)
	return rec, st
}

func serveCreateResponse(s *Server, body string) *httptest.ResponseRecorder {
	rec, _ := serveCreateResponseWithState(s, body)
	return rec
}

// assertErrorEnvelope asserts every field of an OpenAI-shaped error body,
// never merely that an error field is present: a wrong status, type, code,
// message or param must each independently fail this call.
func assertErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantType, wantCode, wantMessage, wantParam string) {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, wantStatus, rec.Body.String())
	}
	var env ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error body: %v (body=%s)", err, rec.Body.String())
	}
	if env.Error.Type != wantType {
		t.Fatalf("error.type = %q, want %q", env.Error.Type, wantType)
	}
	if env.Error.Message != wantMessage {
		t.Fatalf("error.message = %q, want %q", env.Error.Message, wantMessage)
	}
	if wantCode == "" {
		if env.Error.Code != nil {
			t.Fatalf("error.code = %q, want null", *env.Error.Code)
		}
	} else {
		if env.Error.Code == nil || *env.Error.Code != wantCode {
			t.Fatalf("error.code = %v, want %q", env.Error.Code, wantCode)
		}
	}
	if wantParam == "" {
		if env.Error.Param != nil {
			t.Fatalf("error.param = %q, want null", *env.Error.Param)
		}
	} else {
		if env.Error.Param == nil || *env.Error.Param != wantParam {
			t.Fatalf("error.param = %v, want %q", env.Error.Param, wantParam)
		}
	}
}

func writeAPIError(t *testing.T, apiErr *apiError) *httptest.ResponseRecorder {
	t.Helper()
	if apiErr == nil {
		t.Fatal("apiErr = nil, want a failure to render")
	}
	rec := httptest.NewRecorder()
	apiErr.write(rec)
	return rec
}

// --- decodeCreate, exercised through the real handler wherever a test only
// needs the wire shape of the response and not decodeCreate's own return
// value ---

func TestDecodeCreateRejectsOversizedBody(t *testing.T) {
	s := newAuthedTestServer(t, 32)
	body := `{"model":"` + strings.Repeat("x", 64) + `"}`

	rec := serveCreateResponse(s, body)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"Request body is too large.", "")
}

func TestDecodeCreateRejectsMissingModel(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"input":"hello"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"Missing required parameter: 'model'.", "model")
}

func TestDecodeCreateRejectsPreviousResponseIDWithConversation(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"model":"m","previous_response_id":"resp_1","conversation":"conv_1"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'previous_response_id' and 'conversation' are mutually exclusive.", "conversation")
}

func TestDecodeCreateRejectsConversationAlone(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"model":"m","conversation":"conv_1"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'conversation' is not implemented by this build.", "conversation")
}

// TestDecodeCreateTreatsNullConversationAsAbsent pins jsonFieldPresent's own
// reason for existing: a client that sends an explicit "conversation":null
// is making the same claim as one that omits the field, and must not be
// rejected as if it had asked for the unimplemented feature. It calls
// decodeCreate directly because the assertion is about Req.Model, which the
// handler's own response never exposes.
func TestDecodeCreateTreatsNullConversationAsAbsent(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	req, _ := decodeCreateRequest(`{"model":"m","conversation":null}`)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil: an explicit null conversation must be treated as absent", apiErr)
	}
	if got.Req.Model != "m" {
		t.Fatalf("Req.Model = %q, want %q", got.Req.Model, "m")
	}
}

func TestDecodeCreateRejectsBackground(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"model":"m","background":true}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'background' is not implemented by this build.", "background")
}

// TestDecodeCreateAcceptsValidBodyAndMarksStoreStreamingAndItems is the
// well-formed case every rejection test above is measured against: it must
// decode without error, parse every input item, and mark store/streaming
// with the exact values the caller sent - not merely non-zero ones. It
// calls decodeCreate directly because the assertions are about the decoded
// createRequest, which createResponse's own response never exposes.
func TestDecodeCreateAcceptsValidBodyAndMarksStoreStreamingAndItems(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	body := `{"model":"gpt-mini","store":false,"stream":true,"input":[{"role":"user","content":"hi"},{"role":"assistant","content":"hello"}]}`
	req, st := decodeCreateRequest(body)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil", apiErr)
	}
	if got.Req.Model != "gpt-mini" {
		t.Fatalf("Req.Model = %q, want %q", got.Req.Model, "gpt-mini")
	}
	if got.Store != false {
		t.Fatalf("createRequest.Store = %v, want false", got.Store)
	}
	if got.Stream != true {
		t.Fatalf("createRequest.Stream = %v, want true", got.Stream)
	}
	if len(got.InputItems) != 2 {
		t.Fatalf("len(InputItems) = %d, want 2", len(got.InputItems))
	}
	if got.InputItems[0].Message == nil || got.InputItems[0].Message.Role != translate.ChatRoleUser {
		t.Fatalf("InputItems[0] = %+v, want a user message", got.InputItems[0])
	}
	if got.InputItems[1].Message == nil || got.InputItems[1].Message.Role != translate.ChatRoleAssistant {
		t.Fatalf("InputItems[1] = %+v, want an assistant message", got.InputItems[1])
	}

	store, storeOK := st.storeSnapshot()
	if !storeOK || store != false {
		t.Fatalf("storeSnapshot() = (%v, %v), want (false, true): markStore must record the caller's explicit store:false", store, storeOK)
	}
	streaming, streamingOK := st.streamingSnapshot()
	if !streamingOK || streaming != true {
		t.Fatalf("streamingSnapshot() = (%v, %v), want (true, true): markStreaming must record the caller's explicit stream:true", streaming, streamingOK)
	}
}

// TestDecodeCreateTimesValidatePhaseAsUnsetNotFalse is
// TestOwnerForTimesAuthPhaseAsUnsetNotFalse's decodeCreate counterpart: the
// validate phase starts before the body is decoded, so its own Timer is
// constructed not knowing streaming-ness either, even though decodeCreate
// determines the real answer moments later, further down the same call.
// The observation must still land under streaming=unset, because
// StartPhaseUnset fixes the label at construction time, not at Stop time.
func TestDecodeCreateTimesValidatePhaseAsUnsetNotFalse(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	body := `{"model":"gpt-mini","store":false,"stream":true,"input":"hi"}`
	req, _ := decodeCreateRequest(body)

	unsetBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": obs.Unset})
	falseBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": "false"})
	trueBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": "true"})

	if _, apiErr := s.decodeCreate(req); apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil", apiErr)
	}

	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": obs.Unset}); got != unsetBefore+1 {
		t.Fatalf("overhead_seconds{phase=validate,streaming=unset} count = %d, want %d", got, unsetBefore+1)
	}
	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": "false"}); got != falseBefore {
		t.Fatalf("overhead_seconds{phase=validate,streaming=false} count changed from %d to %d, want unchanged", falseBefore, got)
	}
	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseValidate, "streaming": "true"}); got != trueBefore {
		t.Fatalf("overhead_seconds{phase=validate,streaming=true} count changed from %d to %d, want unchanged: this request's own body was decoded as stream:true, but the Timer's label was already fixed at unset before that was known", trueBefore, got)
	}
}

// TestDecodeCreateDefaultsStoreToTrue pins Stateful()'s documented default
// (store omitted means stateful) all the way through markStore, against an
// independent literal rather than by re-reading translate.ResponseRequest's
// own doc comment.
func TestDecodeCreateDefaultsStoreToTrue(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	req, st := decodeCreateRequest(`{"model":"m"}`)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil", apiErr)
	}
	if got.Store != true {
		t.Fatalf("createRequest.Store = %v, want true (store omitted defaults to stateful)", got.Store)
	}
	store, ok := st.storeSnapshot()
	if !ok || store != true {
		t.Fatalf("storeSnapshot() = (%v, %v), want (true, true)", store, ok)
	}
}

// TestDecodeCreateStoreStreamingStayUnsetOnUnparsableBody proves the other
// half of the "mark as soon as known" rule: a body that never successfully
// decodes at all must leave store and streaming unset, not guessed false,
// because nothing about them was ever actually learned. Driven through the
// real handler, with the authentication that must succeed first for
// decodeCreate to run at all.
func TestDecodeCreateStoreStreamingStayUnsetOnUnparsableBody(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec, st := serveCreateResponseWithState(s, `not json at all`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if _, ok := st.storeSnapshot(); ok {
		t.Fatal("storeSnapshot() ok = true, want false: a body that never parsed must never have decided store")
	}
	if _, ok := st.streamingSnapshot(); ok {
		t.Fatal("streamingSnapshot() ok = true, want false: a body that never parsed must never have decided streaming")
	}
}

// TestDecodeCreateWiresUnknownItemTypeMetric proves this layer actually owns
// the drift callback translate.ParseOptions exposes: an input item of a type
// translate does not model must be counted through obs.UnknownItemTypeTotal,
// not silently dropped. futureType is deliberately client-chosen and never
// in obs's own known-item-type vocabulary, so the metric label it produces
// is the bounded "other", not futureType itself (see obs.CountUnknownItemType);
// InputItems keeps futureType verbatim regardless, since bounding is a
// label-cardinality concern for the metric only, never a rewrite of the
// item translate itself parsed and stored. It reads the metric by delta,
// since the registry is process-global and shared with every other test in
// this package. It calls decodeCreate directly because the assertion needs
// InputItems, which the handler's own response never exposes.
func TestDecodeCreateWiresUnknownItemTypeMetric(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	const futureType = "future_tool_result_v9"
	body := fmt.Sprintf(`{"model":"m","input":[{"type":%q,"payload":"opaque"}]}`, futureType)
	req, _ := decodeCreateRequest(body)

	labels := map[string]string{"type": "other"}
	before := obstest.CounterValue(t, "unknown_item_type_total", labels)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil: an unmodelled item type must degrade, not fail the request", apiErr)
	}
	if len(got.InputItems) != 1 || got.InputItems[0].Type != futureType {
		t.Fatalf("InputItems = %+v, want one item of type %q", got.InputItems, futureType)
	}

	after := obstest.CounterValue(t, "unknown_item_type_total", labels)
	if after != before+1 {
		t.Fatalf("unknown_item_type_total{type=other} = %v, want %v: decodeCreate must wire translate.ParseOptions.OnUnknownType",
			after, before+1)
	}
}

// TestDecodeCreateRejectsNonTextContentPart covers a client sending a
// non-text content part (an image, here): multimodal input is a deliberate
// scope decision this build has not implemented, not an oversight, so this
// must be a loud 400 naming the unsupported type - never a silent 200 that
// dropped the image and answered anyway, and never a row written to
// storage.
func TestDecodeCreateRejectsNonTextContentPart(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	body := `{"model":"m","input":[{"role":"user","content":[` +
		`{"type":"input_image","image_url":"https://example.com/cat.png","detail":"high"}]}]}`
	req, _ := decodeCreateRequest(body)

	got, apiErr := s.decodeCreate(req)
	if apiErr == nil {
		t.Fatalf("decodeCreate(...) = %+v, apiErr = nil: a non-text content part must be rejected, not silently accepted", got)
	}
	if apiErr.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", apiErr.status, http.StatusBadRequest)
	}
	if apiErr.param != "input" {
		t.Fatalf("param = %q, want %q", apiErr.param, "input")
	}
	if !strings.Contains(apiErr.message, "input_image") {
		t.Fatalf("message = %q, want it to name the unsupported type %q", apiErr.message, "input_image")
	}
}

// TestDecodeCreateRejectsMalformedInputArrayEntry covers an input array
// entry that is not a JSON object at all: null, a bare string and a bare
// number can never be a future item type this build will one day model, so
// all three are a 400 the client can act on, before anything is written to
// storage - never a 500 both official SDKs would retry to exhaustion
// against a permanently malformed request. Every case below places the bad
// entry at index 1, and the assertions check that exact index appears in
// both param and message, not merely that SOME 400 came back: a client
// replaying hundreds of items needs to know which one this rejection is
// about, not just that the array as a whole was rejected.
func TestDecodeCreateRejectsMalformedInputArrayEntry(t *testing.T) {
	cases := []struct {
		name  string
		entry string
	}{
		{"null", `null`},
		{"bare string", `"oops"`},
		{"bare number", `7`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New(Deps{MaxRequestBytes: 1 << 20})
			body := fmt.Sprintf(`{"model":"m","input":[{"role":"user","content":"hello"}, %s]}`, tc.entry)
			req, _ := decodeCreateRequest(body)

			got, apiErr := s.decodeCreate(req)
			if apiErr == nil {
				t.Fatalf("decodeCreate(...) = %+v, apiErr = nil: a malformed array entry must be rejected", got)
			}
			if apiErr.status != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d: a client's own malformed request must never be a 500", apiErr.status, http.StatusBadRequest)
			}
			if apiErr.param != "input[1]" {
				t.Fatalf("param = %q, want %q: the offending index must be named, not just the field", apiErr.param, "input[1]")
			}
			if !strings.Contains(apiErr.message, "input[1]") {
				t.Fatalf("message = %q, want it to name the offending index %q", apiErr.message, "input[1]")
			}
		})
	}
}

// TestDecodeCreateDuplicateKeysRawPreservesBothDecodeResolvesLast pins two
// facts about a body that repeats one top-level key, and they disagree on
// purpose: StripInput's token walk has no dedup logic at all, so Raw carries
// every occurrence exactly as the caller sent it, while json.Unmarshal into
// the typed struct - the one place this layer settles on a single meaning -
// resolves the same repetition to whichever occurrence came last, matching
// both Go's own decoder and the reference API. Raw's own doc comment states
// this as the reason nothing may re-parse Raw expecting it to agree with
// Req; this test is what pins that on the actual bytes rather than only on
// Req.Model, which cannot tell "Raw agrees" from "Raw silently disagrees"
// apart.
func TestDecodeCreateDuplicateKeysRawPreservesBothDecodeResolvesLast(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	req, _ := decodeCreateRequest(`{"model":"first","model":"second"}`)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil", apiErr)
	}
	if got.Req.Model != "second" {
		t.Fatalf("Req.Model = %q, want %q: json.Unmarshal must resolve the repeated key to its last occurrence", got.Req.Model, "second")
	}
	wantRaw := `{"model":"first","model":"second"}`
	if string(got.Raw) != wantRaw {
		t.Fatalf("Raw = %s, want %s: StripInput must preserve every occurrence of a repeated key, not only the one Req resolved to", got.Raw, wantRaw)
	}
}

// TestDecodeCreateDuplicateKeysDisagreeingTypeRejected is the hostile sibling
// of the last-wins case above: two occurrences of the same key whose values
// disagree in JSON type, not merely in value, still leave the whole body a
// well-formed JSON object (StripInput's own gate has nothing to reject), so
// the failure surfaces exactly where a single wrong-typed field already
// does, at json.Unmarshal.
func TestDecodeCreateDuplicateKeysDisagreeingTypeRejected(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"model":"m","store":true,"store":"not a bool"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"Request body could not be parsed.", "")
}

// TestDecodeCreateHostileBodies exercises the shapes decodeCreate must
// reject with a 400 rather than panicking or hanging: not JSON at all, a
// document truncated mid-object, a well-formed JSON value whose top level
// is not an object, and a field present but of the wrong JSON type. Driven
// through the real, router-wired createResponse handler rather than
// decodeCreate in isolation, so what is asserted is the response a caller
// actually receives.
func TestDecodeCreateHostileBodies(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		message string
	}{
		{"not json at all", `this is not json {{{`, "Request body must be a JSON object."},
		{"truncated mid object", `{"model": "gpt-m`, "Request body must be a JSON object."},
		{"top level array", `[1,2,3]`, "Request body must be a JSON object."},
		{"top level string", `"just a string"`, "Request body must be a JSON object."},
		{"top level number", `42`, "Request body must be a JSON object."},
		{"empty body", ``, "Request body must be a JSON object."},
		{"model wrong type", `{"model": 123}`, "Request body could not be parsed."},
		{"store wrong type", `{"model": "m", "store": "yes"}`, "Request body could not be parsed."},
	}
	s := newAuthedTestServer(t, 1<<20)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := serveCreateResponse(s, c.body)
			assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "", c.message, "")
		})
	}
}

// TestDecodeCreateStripsInputFromRaw proves Raw is what StripInput promises:
// every field byte-for-byte except input, which is dropped, not the whole
// body handed through untouched. It calls decodeCreate directly because the
// assertion needs Raw, which the handler's own response never exposes.
func TestDecodeCreateStripsInputFromRaw(t *testing.T) {
	s := New(Deps{MaxRequestBytes: 1 << 20})
	req, _ := decodeCreateRequest(`{"model":"m","input":[{"role":"user","content":"hi"}],"store":false}`)

	got, apiErr := s.decodeCreate(req)
	if apiErr != nil {
		t.Fatalf("decodeCreate(...) apiErr = %+v, want nil", apiErr)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got.Raw, &fields); err != nil {
		t.Fatalf("Raw is not valid JSON: %v (raw=%s)", err, got.Raw)
	}
	if _, present := fields["input"]; present {
		t.Fatalf("Raw = %s, want no \"input\" key", got.Raw)
	}
	if string(fields["model"]) != `"m"` {
		t.Fatalf("Raw[\"model\"] = %s, want %q", fields["model"], `"m"`)
	}
	if string(fields["store"]) != "false" {
		t.Fatalf("Raw[\"store\"] = %s, want %q", fields["store"], "false")
	}
}

// --- ownerFor ---

func TestOwnerForRejectsMissingCredential(t *testing.T) {
	s := newAuthedTestServer(t, 0)

	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	rec := httptest.NewRecorder()

	ownerID, bearer, ok := s.ownerFor(rec, req)
	if ok {
		t.Fatalf("ownerFor(...) ok = true, want false: no Authorization header was sent")
	}
	if ownerID != "" || bearer != "" {
		t.Fatalf("ownerFor(...) = (%q, %q), want (\"\", \"\") on failure", ownerID, bearer)
	}
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey,
		"Incorrect API key provided.", "")

	if gotOwner, gotBearer := st.ownerSnapshot(); gotOwner != "" || gotBearer != "" {
		t.Fatalf("ownerSnapshot() = (%q, %q), want (\"\", \"\"): a failed authentication must not mark an owner", gotOwner, gotBearer)
	}
}

func TestOwnerForRejectsWrongCredential(t *testing.T) {
	s := newAuthedTestServer(t, 0)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec := httptest.NewRecorder()

	_, _, ok := s.ownerFor(rec, req)
	if ok {
		t.Fatal("ownerFor(...) ok = true, want false: the presented token is not in the table")
	}
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey,
		"Incorrect API key provided.", "")
}

func TestOwnerForAcceptsValidCredentialAndMarksOwner(t *testing.T) {
	s := newAuthedTestServer(t, 0)

	st := &requestState{}
	ctx := withRequestState(context.Background(), st)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+goodBearer)
	rec := httptest.NewRecorder()

	ownerID, bearer, ok := s.ownerFor(rec, req)
	if !ok {
		t.Fatalf("ownerFor(...) ok = false, want true (body=%s)", rec.Body.String())
	}
	if ownerID != "owner-1" {
		t.Fatalf("ownerID = %q, want %q", ownerID, "owner-1")
	}
	if bearer != goodBearer {
		t.Fatalf("bearer = %q, want %q", bearer, goodBearer)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("body = %q, want empty: ownerFor must not write anything on success", rec.Body.String())
	}

	gotOwner, gotBearer := st.ownerSnapshot()
	if gotOwner != "owner-1" || gotBearer != goodBearer {
		t.Fatalf("ownerSnapshot() = (%q, %q), want (%q, %q)", gotOwner, gotBearer, "owner-1", goodBearer)
	}
}

// TestOwnerForTimesAuthPhaseAsUnsetNotFalse proves ownerFor's own StartPhase
// call site actually uses StartPhaseUnset, not a call site that compiles
// but still hardcodes false: authentication runs before the body is read,
// so nothing about this request's own streaming-ness is knowable yet, and
// a request driven through the real handler, not a bare Timer, is what
// proves the wiring rather than the primitive alone.
func TestOwnerForTimesAuthPhaseAsUnsetNotFalse(t *testing.T) {
	s := newAuthedTestServer(t, 0)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Authorization", "Bearer "+goodBearer)
	rec := httptest.NewRecorder()

	unsetBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseAuth, "streaming": obs.Unset})
	falseBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseAuth, "streaming": "false"})

	if _, _, ok := s.ownerFor(rec, req); !ok {
		t.Fatalf("ownerFor(...) ok = false, want true (body=%s)", rec.Body.String())
	}

	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseAuth, "streaming": obs.Unset}); got != unsetBefore+1 {
		t.Fatalf("overhead_seconds{phase=auth,streaming=unset} count = %d, want %d", got, unsetBefore+1)
	}
	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseAuth, "streaming": "false"}); got != falseBefore {
		t.Fatalf("overhead_seconds{phase=auth,streaming=false} count changed from %d to %d, want unchanged: auth must not report a false answer it never actually determined", falseBefore, got)
	}
}

// stubAuthenticator lets a test choose exactly what Authenticate returns,
// for exercising ownerFor's own error-classification branch: a plugin
// failure that is not the credential itself being rejected must render as
// an opaque 500, distinct from every other test in this file, which only
// ever supplies an Authenticator that succeeds or answers ErrUnauthenticated.
type stubAuthenticator struct {
	err error
}

func (s stubAuthenticator) Authenticate(context.Context, string) (string, error) {
	return "", s.err
}

func (s stubAuthenticator) Mode() string { return "stub" }

// TestOwnerForRendersOpaque500OnPluginFailureNotCredentialRejection pins
// the branch every other ownerFor test in this file leaves untouched: an
// Authenticate error that is not auth.ErrUnauthenticated is this server's
// own trouble, not the caller's, and must render exactly like every other
// internal failure - the same opaque body writeInternal produces - rather
// than being mistaken for a rejected credential.
func TestOwnerForRendersOpaque500OnPluginFailureNotCredentialRejection(t *testing.T) {
	s := New(Deps{Auth: stubAuthenticator{err: auth.ErrNotConfigured}})

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Authorization", "Bearer whatever-the-caller-sent")
	rec := httptest.NewRecorder()

	ownerID, bearer, ok := s.ownerFor(rec, req)
	if ok {
		t.Fatal("ownerFor(...) ok = true, want false: the plugin itself failed")
	}
	if ownerID != "" || bearer != "" {
		t.Fatalf("ownerFor(...) = (%q, %q), want (\"\", \"\") on failure", ownerID, bearer)
	}
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
}

// TestOwnerForTreatsWrappedUnauthenticatedAsCredentialRejection pins that
// ownerFor's classification recognises auth.ErrUnauthenticated wrapped
// inside another error, not only the bare sentinel every plugin shipped
// in this module happens to return today: a future plugin that adds its
// own context around the sentinel must still produce a 401, not a 500.
func TestOwnerForTreatsWrappedUnauthenticatedAsCredentialRejection(t *testing.T) {
	wrapped := fmt.Errorf("credential rejected: %w", auth.ErrUnauthenticated)
	s := New(Deps{Auth: stubAuthenticator{err: wrapped}})

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	req.Header.Set("Authorization", "Bearer whatever-the-caller-sent")
	rec := httptest.NewRecorder()

	_, _, ok := s.ownerFor(rec, req)
	if ok {
		t.Fatal("ownerFor(...) ok = true, want false: the credential was rejected")
	}
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey,
		"Incorrect API key provided.", "")
}

// --- createResponse (the wired handler) ---

// TestCreateResponseHandlerRejectsUnauthenticatedBeforeDecoding pins that
// authentication runs first: an oversized, malformed body must still answer
// 401, not a decode failure, when the caller was never authenticated in the
// first place.
func TestCreateResponseHandlerRejectsUnauthenticatedBeforeDecoding(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`not even json`))
	rec := httptest.NewRecorder()

	s.createResponse(rec, req)

	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey,
		"Incorrect API key provided.", "")
}

// TestCreateResponseHandlerRejectsInvalidBodyOnceAuthenticated proves the
// second half of the handler's composition: once ownerFor succeeds,
// decodeCreate's own failure reaches the client unchanged.
func TestCreateResponseHandlerRejectsInvalidBodyOnceAuthenticated(t *testing.T) {
	s := newAuthedTestServer(t, 1<<20)

	rec := serveCreateResponse(s, `{"input":"hi"}`)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"Missing required parameter: 'model'.", "model")
}

// createResponse's own streaming dispatch (req.Stream == true, once
// decodeCreate and the stream gate have both accepted the request) is
// covered by create_stream_test.go's suite, which drives createStreaming
// end to end against a real upstream rather than asserting on a stub
// answer here; the stream:false counterpart is create_sync_test.go's own
// suite.

// --- failures.go ---

func TestAPIErrorWriteRendersFullEnvelope(t *testing.T) {
	rec := writeAPIError(t, errBadRequest("bad thing happened", "model"))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "", "bad thing happened", "model")

	rec = writeAPIError(t, errBadRequest("bad thing happened", ""))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "", "bad thing happened", "")

	rec = writeAPIError(t, errNotFound())
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")

	rec = writeAPIError(t, errInternal())
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	rec = writeAPIError(t, errUnauthorized("nope"))
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey, "nope", "")
}

// TestErrBadRequestCodeIsAlwaysNull pins the deliberate choice behind every
// 400 this layer produces: a validation failure with no established OpenAI
// code renders code as null on the wire, never as a value that just repeats
// type. param is still present, proving the two fields are independent -
// this is about code specifically, not about errBadRequest losing param.
func TestErrBadRequestCodeIsAlwaysNull(t *testing.T) {
	rec := writeAPIError(t, errBadRequest("irrelevant text for this check", "some_param"))

	var env ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if env.Error.Code != nil {
		t.Fatalf("error.code = %q, want null: errBadRequest must never duplicate type into code", *env.Error.Code)
	}
	if env.Error.Type != "invalid_request_error" {
		t.Fatalf("error.type = %q, want %q", env.Error.Type, "invalid_request_error")
	}
	if env.Error.Param == nil || *env.Error.Param != "some_param" {
		t.Fatalf("error.param = %v, want %q", env.Error.Param, "some_param")
	}
}

func TestErrorFromStoreMapsNotFoundTo404(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(store.ErrNotFound))
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// TestErrorFromStoreMapsStoreUnavailableTo503WithRetryAfter is a degraded
// start's own client-visible shape: 503, not the opaque 500 every other
// unclassified store error gets, and a Retry-After header naming a real
// number of seconds - a client that honours it retries no sooner than the
// next background reconnect attempt could plausibly have succeeded.
func TestErrorFromStoreMapsStoreUnavailableTo503WithRetryAfter(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(errStoreUnavailable))
	assertErrorEnvelope(t, rec, http.StatusServiceUnavailable, ErrorTypeServer, CodeServerError,
		"The server is temporarily unable to process this request. Retry shortly.", "")
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Fatalf("Retry-After = %q, want %q", got, "5")
	}
}

// TestErrorFromStoreUnwrapsStoreUnavailable proves the 503 mapping goes
// through errors.Is rather than a direct equality check, the same as
// TestErrorFromStoreUnwrapsNotFound proves for store.ErrNotFound: a caller
// that wraps errStoreUnavailable with extra context still classifies as
// 503, not the opaque 500 an unrecognised wrapped error would fall through
// to.
func TestErrorFromStoreUnwrapsStoreUnavailable(t *testing.T) {
	wrapped := fmt.Errorf("resolve history: %w", errStoreUnavailable)
	rec := writeAPIError(t, errorFromStore(wrapped))
	assertErrorEnvelope(t, rec, http.StatusServiceUnavailable, ErrorTypeServer, CodeServerError,
		"The server is temporarily unable to process this request. Retry shortly.", "")
}

// TestErrBadRequestNeverSetsRetryAfter pins that retryAfter is
// errServiceUnavailable's own opt-in, not a default every apiError
// carries: a 400 a client should fix, not merely retry, must never carry a
// header that tells it otherwise.
func TestErrBadRequestNeverSetsRetryAfter(t *testing.T) {
	rec := writeAPIError(t, errBadRequest("irrelevant", ""))
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Fatalf("Retry-After = %q, want unset on a 400", got)
	}
}

// TestErrorFromStoreUnwrapsNotFound proves the mapping goes through
// errors.Is rather than a direct equality check, so a store method that
// wraps ErrNotFound with extra context (fmt.Errorf("...: %w", ...)) still
// classifies as 404.
func TestErrorFromStoreUnwrapsNotFound(t *testing.T) {
	wrapped := fmt.Errorf("get response: %w", store.ErrNotFound)
	rec := writeAPIError(t, errorFromStore(wrapped))
	assertErrorEnvelope(t, rec, http.StatusNotFound, ErrorTypeNotFound, CodeNotFound, "Unknown request URL or object.", "")
}

// TestErrorFromStoreMapsConflictTo500NeverBlamesClientInput pins that a
// conflict is never reported as the client's fault: store.ErrConflict is a
// store-layer invariant no current caller can trip from a client's own
// request (every row id is minted independently of the item it carries -
// see rowID's own doc comment), so a real occurrence could only mean this
// server's own id-minting collided with itself. Rendering it as the
// caller's fault would blame a client for a bug entirely on this side;
// this asserts the opaque 500 instead, and specifically that the message
// never mentions "input" the way the caller-facing duplicate-id rejection
// below does.
func TestErrorFromStoreMapsConflictTo500NeverBlamesClientInput(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(store.ErrConflict))
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	wrapped := fmt.Errorf("append items: %w", store.ErrConflict)
	rec = writeAPIError(t, errorFromStore(wrapped))
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
}

// TestErrorFromStoreMapsDuplicateInputItemIDToTruthful400 pins the
// caller-facing half: errDuplicateInputItemID (persistInput's own guard,
// reading a client's req.InputItems directly) must render as a 400 a
// caller can act on, the same unwrap-through-errors.Is discipline
// TestErrorFromStoreUnwrapsNotFound pins for store.ErrNotFound.
func TestErrorFromStoreMapsDuplicateInputItemIDToTruthful400(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(errDuplicateInputItemID))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'input' contains two items with the same id.", "input")

	wrapped := fmt.Errorf("api: persist input: %w: id %q", errDuplicateInputItemID, "msg_dupe")
	rec = writeAPIError(t, errorFromStore(wrapped))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'input' contains two items with the same id.", "input")
}

func TestErrorFromStoreMapsEverythingElseTo500(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(errors.New("connection reset")))
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
}

// TestErrorFromStoreMapsChainBrokenAndBoundExceededToTruthful400sNotOpaque500
// pins the rule errorFromStore's own doc comment states: a 500 is a promise
// this layer only makes when the failure is genuinely its own and a retry
// might work. errChainBroken (a parent response the caller itself deleted)
// and errHistoryBoundExceeded (a conversation past this deployment's own
// configured limit) are both facts about the CALLER's request that no retry
// changes, so both render as a 400 naming previous_response_id with a
// message a caller can act on, never an opaque 500: that status would
// misreport whose fault this is and invite a retry loop that can never
// succeed.
func TestErrorFromStoreMapsChainBrokenAndBoundExceededToTruthful400sNotOpaque500(t *testing.T) {
	rec := writeAPIError(t, errorFromStore(fmt.Errorf("resolve history: %w", errChainBroken)))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'previous_response_id' refers to a chain that is missing an earlier response and cannot be continued.", "previous_response_id")

	rec = writeAPIError(t, errorFromStore(fmt.Errorf("resolve history: %w", errHistoryBoundExceeded)))
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"'previous_response_id' refers to a conversation that is too long to continue.", "previous_response_id")
}

// TestErrorFromUpstreamRelaysClosedEnum pins that errorFromUpstream reads
// Code, Type and StatusCode straight off a classified upstream failure
// rather than re-deriving them, using upstream.Classify - the real
// production classifier - to build the input rather than a hand-built
// *upstream.Error.
func TestErrorFromUpstreamRelaysClosedEnum(t *testing.T) {
	uerr := upstream.Classify(http.StatusUnauthorized, nil, upstream.APIKeyPassthrough)
	rec := writeAPIError(t, errorFromUpstream(uerr))
	assertErrorEnvelope(t, rec, http.StatusUnauthorized, ErrorTypeAuthentication, CodeInvalidAPIKey,
		"Incorrect API key provided.", "")
}

func TestErrorFromUpstreamMapsZeroStatusTo502(t *testing.T) {
	uerr := upstream.ClassifyTransport(errors.New("dial tcp: connection refused"))
	rec := writeAPIError(t, errorFromUpstream(uerr))
	assertErrorEnvelope(t, rec, http.StatusBadGateway, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
}

func TestErrorFromUpstreamFallsBackOnUnclassifiedError(t *testing.T) {
	rec := writeAPIError(t, errorFromUpstream(errors.New("not an upstream.Error at all")))
	assertErrorEnvelope(t, rec, http.StatusInternalServerError, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")
}

func TestNewListEnvelopeEmptyPage(t *testing.T) {
	got, err := json.Marshal(newListEnvelope(nil, nil, false))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `{"data":[],"first_id":null,"last_id":null,"has_more":false,"object":"list"}`
	if string(got) != want {
		t.Fatalf("newListEnvelope(nil, nil, false) = %s, want %s", got, want)
	}
}

func TestNewListEnvelopeEmptyPageHasMoreTrue(t *testing.T) {
	got, err := json.Marshal(newListEnvelope(nil, nil, true))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `{"data":[],"first_id":null,"last_id":null,"has_more":true,"object":"list"}`
	if string(got) != want {
		t.Fatalf("newListEnvelope(nil, nil, true) = %s, want %s", got, want)
	}
}

// TestNewListEnvelopeNonEmptyPage deliberately gives the two items a payload
// id ("item_a"/"item_b") that differs from the row id passed alongside them
// ("row_a"/"row_b"): the cursor fields must track the row ids, never the
// item payload's own id, since a cursor is only ever resolved back against
// a storage row, never against a payload field a client happened to send.
// A mutant that read items[i].ID() instead would still produce a
// non-empty cursor here (both items carry a real id), so this only catches
// the regression because the two values are made to disagree on purpose.
func TestNewListEnvelopeNonEmptyPage(t *testing.T) {
	a := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleUser, Content: []translate.ContentPart{translate.NewInputText("hi")},
	}}
	a.SetID("item_a")
	b := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("hello")},
	}}
	b.SetID("item_b")

	env := newListEnvelope([]translate.Item{a, b}, []string{"row_a", "row_b"}, true).(listEnvelope)
	if len(env.Data) != 2 {
		t.Fatalf("len(Data) = %d, want 2", len(env.Data))
	}
	if env.FirstID == nil || *env.FirstID != "row_a" {
		t.Fatalf("FirstID = %v, want %q", env.FirstID, "row_a")
	}
	if env.LastID == nil || *env.LastID != "row_b" {
		t.Fatalf("LastID = %v, want %q", env.LastID, "row_b")
	}
	if !env.HasMore {
		t.Fatal("HasMore = false, want true")
	}
	if env.Object != "list" {
		t.Fatalf("Object = %q, want %q", env.Object, "list")
	}

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if string(fields["first_id"]) != `"row_a"` {
		t.Fatalf(`first_id = %s, want "row_a"`, fields["first_id"])
	}
	if string(fields["last_id"]) != `"row_b"` {
		t.Fatalf(`last_id = %s, want "row_b"`, fields["last_id"])
	}
}

// --- pin the closed enum against independent literals, never the constant it guards ---

func TestDecodeCreateErrorsPinnedAgainstLiteralConstants(t *testing.T) {
	if obs.PhaseAuth != "auth" {
		t.Fatalf("obs.PhaseAuth = %q, want %q", obs.PhaseAuth, "auth")
	}
	if obs.PhaseValidate != "validate" {
		t.Fatalf("obs.PhaseValidate = %q, want %q", obs.PhaseValidate, "validate")
	}
	if ErrorTypeInvalidRequest != "invalid_request_error" {
		t.Fatalf("ErrorTypeInvalidRequest = %q, want %q", ErrorTypeInvalidRequest, "invalid_request_error")
	}
	if ErrorTypeAuthentication != "authentication_error" {
		t.Fatalf("ErrorTypeAuthentication = %q, want %q", ErrorTypeAuthentication, "authentication_error")
	}
	if CodeInvalidAPIKey != "invalid_api_key" {
		t.Fatalf("CodeInvalidAPIKey = %q, want %q", CodeInvalidAPIKey, "invalid_api_key")
	}
}
