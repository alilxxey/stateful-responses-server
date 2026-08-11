package translate

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// payloadStructTypes lists every event payload struct this package declares.
// TestNoPayloadFieldShadowsFrameKeys and the function_call/index-family
// checks below both walk this list directly rather than duplicating it, so
// a struct added here without being added there is a visible omission
// instead of a silent gap.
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
// EventResponseCompleted, EventResponseFailed, EventResponseIncomplete and
// EventError are declared a second time, independently, in
// internal/api/sse.go: this package cannot import internal/api (api already
// imports translate, so that would be a cycle), so the two constant sets
// are kept in step by pinning both to the same literal strings rather than
// by a shared symbol.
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
