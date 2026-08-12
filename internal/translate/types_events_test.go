package translate

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// payloadStructTypes lists every event payload struct this package declares.
// TestNoPayloadFieldShadowsFrameKeys and the function_call/index-family
// checks below both walk this list directly rather than duplicating it.
// TestPayloadStructListIsSelfExtending is what keeps this list itself
// honest: without it, a payload struct added anywhere in this package,
// in this file or a new one, without a matching entry here would be a
// silent gap rather than a visible omission.
var payloadStructTypes = []reflect.Type{
	reflect.TypeOf(ResponseSnapshotPayload{}),
	reflect.TypeOf(OutputItemPayload{}),
	reflect.TypeOf(ContentPartPayload{}),
	reflect.TypeOf(OutputTextDeltaPayload{}),
	reflect.TypeOf(OutputTextDonePayload{}),
	reflect.TypeOf(FunctionCallArgumentsDeltaPayload{}),
	reflect.TypeOf(FunctionCallArgumentsDonePayload{}),
	reflect.TypeOf(ReasoningSummaryPartPayload{}),
	reflect.TypeOf(ReasoningSummaryTextDeltaPayload{}),
	reflect.TypeOf(ReasoningSummaryTextDonePayload{}),
	reflect.TypeOf(ReasoningTextDeltaPayload{}),
	reflect.TypeOf(ReasoningTextDonePayload{}),
	reflect.TypeOf(ErrorPayload{}),
}

// TestNoPayloadFieldShadowsFrameKeys enforces the single most breakable rule
// in this file: internal/api/sse.go:226 (buildFrame) splices "type" and
// "sequence_number" straight into the SSE data line from the event type
// string and the caller's sequence number, then appends the marshalled
// payload's own object body verbatim after them. A payload struct that also
// carried either json key would produce two occurrences of that key in one
// JSON object; encoding/json does not deduplicate on decode, and different
// client JSON parsers resolve that ambiguity differently, so on the wire it
// is not "harmless duplication," it is an undefined which-one-wins bug that
// varies by client.
func TestNoPayloadFieldShadowsFrameKeys(t *testing.T) {
	for _, typ := range payloadStructTypes {
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			tag := field.Tag.Get("json")
			name := strings.Split(tag, ",")[0]
			if name == "type" || name == "sequence_number" {
				t.Errorf("%s.%s carries json tag %q, which internal/api's emitter already owns; a payload declaring it produces a duplicate key on the wire", typ.Name(), field.Name, name)
			}
		}
	}
}

// TestDeltaPayloadsCarryItemIDOutputIndexAndLayerIndex asserts the exact
// marshalled shape of every event payload that carries item_id and
// output_index, including which of content_index or summary_index (or
// neither, for a function call) rides alongside them. Each case compares
// the full marshalled JSON string rather than checking for substrings or
// key presence: a swapped field name, a swapped value, or a dropped key
// anywhere in the object must fail the exact-string comparison, whereas a
// substring check for e.g. "content_index" would still pass if the value
// under that key were wrong or if an unrelated field leaked in beside it.
func TestDeltaPayloadsCarryItemIDOutputIndexAndLayerIndex(t *testing.T) {
	t.Run("output_text delta carries content_index and defaults logprobs to an empty array", func(t *testing.T) {
		got, err := json.Marshal(OutputTextDeltaPayload{ItemID: "msg_1", OutputIndex: 2, ContentIndex: 3, Delta: "hi"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"msg_1","output_index":2,"content_index":3,"delta":"hi","logprobs":[]}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("output_text delta preserves non-nil logprobs verbatim", func(t *testing.T) {
		got, err := json.Marshal(OutputTextDeltaPayload{
			ItemID:      "msg_1",
			OutputIndex: 0,
			Delta:       "x",
			Logprobs:    []json.RawMessage{json.RawMessage(`{"token":"hi","logprob":-0.25}`)},
		})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"msg_1","output_index":0,"content_index":0,"delta":"x","logprobs":[{"token":"hi","logprob":-0.25}]}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("output_text done carries assembled text, content_index and defaults logprobs", func(t *testing.T) {
		got, err := json.Marshal(OutputTextDonePayload{ItemID: "msg_1", OutputIndex: 1, ContentIndex: 0, Text: "hello world"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"msg_1","output_index":1,"content_index":0,"text":"hello world","logprobs":[]}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("function_call_arguments delta carries no content-part layer index", func(t *testing.T) {
		typ := reflect.TypeOf(FunctionCallArgumentsDeltaPayload{})
		for i := 0; i < typ.NumField(); i++ {
			name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
			if name == "content_index" || name == "summary_index" {
				t.Fatalf("FunctionCallArgumentsDeltaPayload carries %q; a function call has no content-part layer, its argument deltas attach directly to the item", name)
			}
		}

		got, err := json.Marshal(FunctionCallArgumentsDeltaPayload{ItemID: "fc_1", OutputIndex: 0, Delta: `{"q":`})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"fc_1","output_index":0,"delta":"{\"q\":"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("function_call_arguments done carries assembled arguments and no layer index", func(t *testing.T) {
		typ := reflect.TypeOf(FunctionCallArgumentsDonePayload{})
		for i := 0; i < typ.NumField(); i++ {
			name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
			if name == "content_index" || name == "summary_index" {
				t.Fatalf("FunctionCallArgumentsDonePayload carries %q; a function call has no content-part layer", name)
			}
		}

		got, err := json.Marshal(FunctionCallArgumentsDonePayload{ItemID: "fc_1", OutputIndex: 0, Arguments: `{"q":"x"}`})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"fc_1","output_index":0,"arguments":"{\"q\":\"x\"}"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_summary_text delta carries summary_index and no content_index", func(t *testing.T) {
		typ := reflect.TypeOf(ReasoningSummaryTextDeltaPayload{})
		for i := 0; i < typ.NumField(); i++ {
			if strings.Split(typ.Field(i).Tag.Get("json"), ",")[0] == "content_index" {
				t.Fatal("ReasoningSummaryTextDeltaPayload carries content_index; the summary array and the reasoning item's own content array are separate cursors")
			}
		}

		got, err := json.Marshal(ReasoningSummaryTextDeltaPayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 2, Delta: "because"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":2,"delta":"because"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_summary_text done carries summary_index and assembled text", func(t *testing.T) {
		got, err := json.Marshal(ReasoningSummaryTextDonePayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 1, Text: "full paragraph"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":1,"text":"full paragraph"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_text delta carries content_index and no summary_index", func(t *testing.T) {
		typ := reflect.TypeOf(ReasoningTextDeltaPayload{})
		for i := 0; i < typ.NumField(); i++ {
			if strings.Split(typ.Field(i).Tag.Get("json"), ",")[0] == "summary_index" {
				t.Fatal("ReasoningTextDeltaPayload carries summary_index; it belongs to the reasoning item's own content array, not the summary array")
			}
		}

		got, err := json.Marshal(ReasoningTextDeltaPayload{ItemID: "rs_1", OutputIndex: 0, ContentIndex: 0, Delta: "thinking"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"content_index":0,"delta":"thinking"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_text done carries content_index and assembled text", func(t *testing.T) {
		got, err := json.Marshal(ReasoningTextDonePayload{ItemID: "rs_1", OutputIndex: 0, ContentIndex: 0, Text: "done thinking"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"content_index":0,"text":"done thinking"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("content_part payload carries the part verbatim behind item_id and both indices", func(t *testing.T) {
		got, err := json.Marshal(ContentPartPayload{ItemID: "msg_1", OutputIndex: 0, ContentIndex: 0, Part: NewOutputText("hi")})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"msg_1","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hi","annotations":[]}}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_summary_part payload carries the part behind item_id, output_index and summary_index", func(t *testing.T) {
		got, err := json.Marshal(ReasoningSummaryPartPayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 0, Part: SummaryPart{Type: PartTypeSummaryText, Text: "para"}})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"para"}}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("output_item payload carries the full item behind output_index", func(t *testing.T) {
		item := Item{Type: ItemTypeFunctionCall, FunctionCall: &FunctionCallItem{ID: "fc_1", CallID: "call_1", Name: "lookup", Arguments: "", Status: ItemStatusInProgress}}
		got, err := json.Marshal(OutputItemPayload{OutputIndex: 4, Item: item})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"output_index":4,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"","status":"in_progress"}}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("response_snapshot payload carries the full response behind the response key", func(t *testing.T) {
		resp := &Response{ID: "resp_1", Object: "response", Status: StatusInProgress, Model: "m", Output: []Item{}}
		got, err := json.Marshal(ResponseSnapshotPayload{Response: resp})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}

		var decoded struct {
			Response struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"response"`
		}
		if err := json.Unmarshal(got, &decoded); err != nil {
			t.Fatalf("Unmarshal of marshalled output: unexpected error: %v", err)
		}
		if decoded.Response.ID != "resp_1" {
			t.Errorf("response.id = %q, want %q", decoded.Response.ID, "resp_1")
		}
		if decoded.Response.Status != StatusInProgress {
			t.Errorf("response.status = %q, want %q", decoded.Response.Status, StatusInProgress)
		}
	})
}

// TestIndexFieldsPinBothZeroAndNonZeroValues closes a defect class the whole
// index-field family shares: an int field left without omitempty still
// silently drops from the wire the moment omitempty is added back, but only
// when the fixture happens to already carry that field's zero value; a
// fixture pinned at a non-zero value cannot tell "field included" apart
// from "field omitted because it happened to be zero," since a non-zero int
// marshals the same way either way. Zero is not an edge case for these
// fields: the first output item, the first content part and the first
// summary paragraph of nearly every stream all carry index zero, so a
// client that keys off the presence of e.g. output_index would drop or
// misroute exactly the first event of the stream. Every subtest below
// checks the SAME struct at both a zero and a non-zero value for the same
// field, so a regression in either direction fails loudly instead of
// surviving because the other direction happened to be covered elsewhere.
func TestIndexFieldsPinBothZeroAndNonZeroValues(t *testing.T) {
	t.Run("output_item.output_index at zero and non-zero", func(t *testing.T) {
		item := Item{Type: ItemTypeFunctionCall, FunctionCall: &FunctionCallItem{ID: "fc_1", CallID: "call_1", Name: "lookup", Status: ItemStatusInProgress}}

		got, err := json.Marshal(OutputItemPayload{OutputIndex: 0, Item: item})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"","status":"in_progress"}}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}

		got, err = json.Marshal(OutputItemPayload{OutputIndex: 4, Item: item})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want = `{"output_index":4,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"","status":"in_progress"}}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("output_text.done output_index at zero and non-zero", func(t *testing.T) {
		got, err := json.Marshal(OutputTextDonePayload{ItemID: "msg_1", OutputIndex: 0, ContentIndex: 0, Text: "hi"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"msg_1","output_index":0,"content_index":0,"text":"hi","logprobs":[]}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}

		got, err = json.Marshal(OutputTextDonePayload{ItemID: "msg_1", OutputIndex: 1, ContentIndex: 0, Text: "hello world"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want = `{"item_id":"msg_1","output_index":1,"content_index":0,"text":"hello world","logprobs":[]}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	// This is the field the previous round's fix mislabelled: the escaped
	// mutation was omitempty on SummaryIndex, not OutputIndex, and a
	// fixture that only ever varied OutputIndex left SummaryIndex pinned at
	// a non-zero 2 in every case, so the mutation still went undetected.
	// Both fields get their own zero/non-zero pair here so neither can hide
	// behind the other again.
	t.Run("reasoning_summary_text.delta summary_index at zero and non-zero", func(t *testing.T) {
		got, err := json.Marshal(ReasoningSummaryTextDeltaPayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 0, Delta: "because"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":0,"delta":"because"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}

		got, err = json.Marshal(ReasoningSummaryTextDeltaPayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 2, Delta: "because"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want = `{"item_id":"rs_1","output_index":0,"summary_index":2,"delta":"because"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_summary_text.delta output_index at zero and non-zero", func(t *testing.T) {
		got, err := json.Marshal(ReasoningSummaryTextDeltaPayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 2, Delta: "because"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":2,"delta":"because"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}

		got, err = json.Marshal(ReasoningSummaryTextDeltaPayload{ItemID: "rs_1", OutputIndex: 3, SummaryIndex: 2, Delta: "because"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want = `{"item_id":"rs_1","output_index":3,"summary_index":2,"delta":"because"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})

	t.Run("reasoning_summary_text.done summary_index at zero and non-zero", func(t *testing.T) {
		got, err := json.Marshal(ReasoningSummaryTextDonePayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 0, Text: "first paragraph"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want := `{"item_id":"rs_1","output_index":0,"summary_index":0,"text":"first paragraph"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}

		got, err = json.Marshal(ReasoningSummaryTextDonePayload{ItemID: "rs_1", OutputIndex: 0, SummaryIndex: 1, Text: "full paragraph"})
		if err != nil {
			t.Fatalf("Marshal: unexpected error: %v", err)
		}
		want = `{"item_id":"rs_1","output_index":0,"summary_index":1,"text":"full paragraph"}`
		if string(got) != want {
			t.Fatalf("got  %s\nwant %s", got, want)
		}
	})
}

// TestFunctionCallArgumentsDeltaPinsEmptyString closes the same
// omitempty-escape defect for Delta that the index fields above had: every
// existing fixture marshalled a non-empty delta fragment, so an omitempty
// added to Delta would have gone undetected the same way an omitempty on a
// zero-valued index field did. An empty delta fragment is a legitimate
// streamed value, a chunk that carried no new characters, not a
// hypothetical.
func TestFunctionCallArgumentsDeltaPinsEmptyString(t *testing.T) {
	got, err := json.Marshal(FunctionCallArgumentsDeltaPayload{ItemID: "fc_1", OutputIndex: 0, Delta: ""})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	want := `{"item_id":"fc_1","output_index":0,"delta":""}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// TestErrorPayloadNeverOmitsFields mirrors the contract Response already
// applies to error, incomplete_details and usage: code and param are
// legitimately null, but a client needs the key present, with the correct
// null-ness, to test that safely rather than treating a missing key as
// "not an error." Checking only that the keys are present would pass even
// if a null Code were marshalled as the string "null" or an empty string;
// this decodes into typed pointers so the JSON null-vs-value distinction
// actually gets checked.
func TestErrorPayloadNeverOmitsFields(t *testing.T) {
	got, err := json.Marshal(ErrorPayload{Message: "boom"})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	want := `{"code":null,"message":"boom","param":null}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}

	code := "invalid_request_error"
	param := "temperature"
	got, err = json.Marshal(ErrorPayload{Code: &code, Message: "bad value", Param: &param})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	want = `{"code":"invalid_request_error","message":"bad value","param":"temperature"}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// TestTerminatorConstantsMatchLiteralStrings pins every event constant to
// its exact wire string, as a slice of pairs rather than a map: a map
// literal keyed by these constants would fail to compile outright the
// moment two of them collided, which would hide a swap mutation behind a
// build error on this file instead of a clean, attributable test failure.
// This package cannot import internal/api (api already imports translate,
// so that would be a cycle), so pinning against literal strings rather than
// a shared symbol is the only option available on this side. internal/api's
// own sse.go carries no independent declaration of these to drift against:
// it imports this package for EventResponseCompleted, EventResponseFailed
// and EventResponseIncomplete directly, the same as every other file in
// that package that touches the wire vocabulary.
func TestTerminatorConstantsMatchLiteralStrings(t *testing.T) {
	tests := []struct{ got, want string }{
		{EventResponseCreated, "response.created"},
		{EventResponseInProgress, "response.in_progress"},
		{EventOutputItemAdded, "response.output_item.added"},
		{EventOutputItemDone, "response.output_item.done"},
		{EventContentPartAdded, "response.content_part.added"},
		{EventContentPartDone, "response.content_part.done"},
		{EventOutputTextDelta, "response.output_text.delta"},
		{EventOutputTextDone, "response.output_text.done"},
		{EventFunctionCallArgumentsDelta, "response.function_call_arguments.delta"},
		{EventFunctionCallArgumentsDone, "response.function_call_arguments.done"},
		{EventReasoningSummaryPartAdded, "response.reasoning_summary_part.added"},
		{EventReasoningSummaryPartDone, "response.reasoning_summary_part.done"},
		{EventReasoningSummaryTextDelta, "response.reasoning_summary_text.delta"},
		{EventReasoningSummaryTextDone, "response.reasoning_summary_text.done"},
		{EventReasoningTextDelta, "response.reasoning_text.delta"},
		{EventReasoningTextDone, "response.reasoning_text.done"},
		{EventResponseCompleted, "response.completed"},
		{EventResponseFailed, "response.failed"},
		{EventResponseIncomplete, "response.incomplete"},
		{EventError, "error"},
	}
	for _, tc := range tests {
		if tc.got != tc.want {
			t.Errorf("event constant = %q, want %q", tc.got, tc.want)
		}
	}

	// The reasoning_summary and reasoning_text families must never collapse
	// onto the same wire string: a bridge that emitted only one of them is
	// exactly the measured bug this vocabulary exists to avoid, and two
	// identical delta/done pairs would silently reproduce it even though
	// both constants technically "exist."
	if EventReasoningSummaryTextDelta == EventReasoningTextDelta {
		t.Fatal("reasoning_summary_text.delta and reasoning_text.delta collapsed onto the same event type")
	}
	if EventReasoningSummaryTextDone == EventReasoningTextDone {
		t.Fatal("reasoning_summary_text.done and reasoning_text.done collapsed onto the same event type")
	}
}

// TestEventStructCarriesTypeAndPayloadOnly guards the envelope itself:
// Event is never marshalled directly (the emitter takes its Type and
// Payload apart and re-nests Payload itself), so it must stay a plain
// two-field carrier rather than grow json tags or extra fields that would
// suggest otherwise to a future caller.
func TestEventStructCarriesTypeAndPayloadOnly(t *testing.T) {
	typ := reflect.TypeOf(Event{})
	if typ.NumField() != 2 {
		t.Fatalf("Event has %d fields, want exactly 2 (Type, Payload)", typ.NumField())
	}
	if typ.Field(0).Name != "Type" || typ.Field(0).Type.Kind() != reflect.String {
		t.Fatalf("Event field 0 = %s %s, want Type string", typ.Field(0).Name, typ.Field(0).Type)
	}
	if typ.Field(1).Name != "Payload" || typ.Field(1).Type.Kind() != reflect.Interface {
		t.Fatalf("Event field 1 = %s %s, want Payload any", typ.Field(1).Name, typ.Field(1).Type)
	}
	for _, field := range []reflect.StructField{typ.Field(0), typ.Field(1)} {
		if _, ok := field.Tag.Lookup("json"); ok {
			t.Fatalf("Event.%s carries a json tag; Event is never marshalled directly", field.Name)
		}
	}
}

// receiverTypeName extracts the base type name off a method's receiver,
// stripping a pointer if present ((T) and (*T) both name T).
func receiverTypeName(recv *ast.FieldList) string {
	if recv == nil || len(recv.List) == 0 {
		return ""
	}
	expr := recv.List[0].Type
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

// embeddedFieldNames returns the base type name of every anonymous
// (embedded) field on a struct, stripping a pointer if present. A qualified
// embed of a type from another package (e.g. json.RawMessage) is skipped:
// isEventPayload is unexported, so a type from outside this package could
// never carry it, and there is nothing local for the closure below to walk
// into.
func embeddedFieldNames(st *ast.StructType) []string {
	var names []string
	for _, field := range st.Fields.List {
		if len(field.Names) != 0 {
			continue
		}
		expr := field.Type
		if star, ok := expr.(*ast.StarExpr); ok {
			expr = star.X
		}
		if ident, ok := expr.(*ast.Ident); ok {
			names = append(names, ident.Name)
		}
	}
	return names
}

// eventPayloadInterfaceType is the reflect.Type handle used to check that
// every registered payload genuinely satisfies eventPayload. Unlike the
// AST scan below, reflect.Type.Implements resolves the exact method set the
// compiler resolves, promoted methods included, so it credits a marker
// obtained through embedding correctly rather than by asking where
// isEventPayload happens to be written.
var eventPayloadInterfaceType = reflect.TypeOf((*eventPayload)(nil)).Elem()

// TestPayloadStructListIsSelfExtending guards payloadStructTypes itself.
// Without this test, a payload struct added in a future task without a
// matching entry in that list would compile cleanly, run cleanly, and
// simply never be walked by TestNoPayloadFieldShadowsFrameKeys or the
// function_call/content_index/summary_index checks above: an omission that
// looks identical to full coverage from the outside, the same failure mode
// as a too-tidy fixture, stretched over time instead of packed into one
// commit.
//
// GUARANTEES:
//
//  1. Every entry in payloadStructTypes is checked by reflection
//     (eventPayloadInterfaceType.Implements) to genuinely satisfy
//     eventPayload, embedding included. A registration that does not
//     actually implement the marker fails here regardless of how, or
//     whether, it declares the method itself.
//  2. Every *.go file in this package's directory is parsed, not just
//     types_events.go, so a payload declared in a new file is found the
//     same as one declared here.
//  3. A type is a discovery candidate if it matches EITHER of two signals:
//     its name is exported and ends in "Payload", or it implements
//     isEventPayload - directly, or by embedding (possibly transitively) a
//     type that does. The embedding case is resolved by a syntactic
//     closure over anonymous-field chains, not by asking where the method
//     is textually declared, so it credits a type for a method it
//     genuinely has by promotion. This is what makes a shared base struct,
//     factored out and embedded by several payload types, still visible
//     here: each composed type is caught even if none of them declares
//     isEventPayload itself and none of their names end in "Payload".
//
// LIMITS ACCEPTED HERE, DELIBERATELY, NOT ACCIDENTALLY:
//
//  1. An unexported payload type is never added to the candidate set, even
//     if it fully implements the marker, directly or via embedding. Only
//     exported names are treated as actionable candidates. (Reflection
//     guarantee 1 above would still catch such a type if it were
//     registered and did not actually implement the marker; this limit is
//     only about the discovery side asking for registration
//     unprompted.)
//  2. A type ALIAS (type X = Y) is invisible to this scan: only genuine
//     struct type declarations are inspected, so an alias's own name never
//     becomes a candidate independent of its target.
//  3. A struct whose name does not end in "Payload" AND does not implement
//     isEventPayload, directly or transitively through embedding, is
//     invisible here. This is not really a gap: such a type does not
//     actually satisfy eventPayload, so there is nothing for this test to
//     have caught.
//
// Each of these requires an unusual shape unlikely to appear in the near
// term, and each was verified empirically (not assumed) to behave exactly
// as described above rather than as an accident of the implementation. A
// check that people trust further than it actually reaches is worse than
// no check, which is exactly how the first version of this test silently
// skipped every file but one.
func TestPayloadStructListIsSelfExtending(t *testing.T) {
	registered := map[string]bool{}
	for _, typ := range payloadStructTypes {
		registered[typ.Name()] = true
		if !typ.Implements(eventPayloadInterfaceType) && !reflect.PointerTo(typ).Implements(eventPayloadInterfaceType) {
			t.Errorf("%s is registered in payloadStructTypes but does not implement eventPayload by reflection (embedding would still count if present); it cannot actually be used as an Event.Payload", typ.Name())
		}
	}

	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller(0) could not resolve this test file's own path")
	}
	dir := filepath.Dir(testFile)

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading package directory %s: %v", dir, err)
	}

	fset := token.NewFileSet()
	namedCandidates := map[string]bool{}     // exported struct name ends in "Payload"
	markedDirectly := map[string]bool{}      // has its own isEventPayload FuncDecl
	embeds := map[string][]string{}          // struct name -> embedded field type names
	allStructNames := map[string]bool{}      // every struct type name seen, any exported-ness
	exportedStructNames := map[string]bool{} // the exported subset of the above

	filesScanned := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		astFile, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		filesScanned++

		for _, decl := range astFile.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				if d.Tok != token.TYPE {
					continue
				}
				for _, spec := range d.Specs {
					typeSpec, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					structType, isStruct := typeSpec.Type.(*ast.StructType)
					if !isStruct {
						// A type alias's Type is an *ast.Ident naming its
						// target, not an *ast.StructType: skipped here by
						// construction, which is documented limit 2 above.
						continue
					}
					name := typeSpec.Name.Name
					allStructNames[name] = true
					if ast.IsExported(name) {
						exportedStructNames[name] = true
						if strings.HasSuffix(name, "Payload") {
							namedCandidates[name] = true
						}
					}
					embeds[name] = embeddedFieldNames(structType)
				}
			case *ast.FuncDecl:
				if d.Recv == nil || d.Name.Name != "isEventPayload" {
					continue
				}
				if name := receiverTypeName(d.Recv); name != "" {
					markedDirectly[name] = true
				}
			}
		}
	}
	if filesScanned < 2 {
		t.Fatalf("scanned only %d .go file(s) in %s; expected the whole package directory, not a single file", filesScanned, dir)
	}
	if len(namedCandidates) == 0 && len(markedDirectly) == 0 {
		t.Fatal("scanned the whole package but found zero payload candidates by name or by a directly declared isEventPayload method; the scan itself is broken")
	}

	// Close markedDirectly over embedding: a struct that embeds a marked
	// type inherits isEventPayload by promotion exactly as the compiler
	// would resolve it, so it is marked too, transitively through however
	// many levels of embedding exist.
	marked := map[string]bool{}
	for name := range markedDirectly {
		marked[name] = true
	}
	for changed := true; changed; {
		changed = false
		for name := range allStructNames {
			if marked[name] {
				continue
			}
			for _, base := range embeds[name] {
				if marked[base] {
					marked[name] = true
					changed = true
					break
				}
			}
		}
	}

	candidates := map[string]bool{}
	for name := range namedCandidates {
		candidates[name] = true
	}
	for name := range marked {
		if exportedStructNames[name] {
			candidates[name] = true
		}
	}

	for name := range candidates {
		if !registered[name] {
			t.Errorf("%s was found in package translate (by its Payload-suffixed name, or because it implements isEventPayload directly or by embedding a type that does) but is missing from payloadStructTypes in types_events_test.go; register it", name)
		}
	}
	for name := range registered {
		if !candidates[name] {
			t.Errorf("%s is registered in payloadStructTypes but was not found in package translate by name or by the isEventPayload marker (direct or embedded); remove the stale entry, or restore whichever signal it lost", name)
		}
	}
}
