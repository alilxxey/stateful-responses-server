package translate

import (
	"encoding/json"
	"strings"
	"testing"
)

func ptr[T any](v T) *T {
	return &v
}

// mustMarshalChatRequest is marshalOne (render_test.go) for a ChatRequest:
// a full-byte comparison of the whole wire payload, not a substring or
// key-presence check, so a swapped field, a dropped key or a reformatted
// value all show up as a diff instead of passing by accident.
func mustMarshalChatRequest(t *testing.T, req *ChatRequest) string {
	t.Helper()
	got, err := MarshalChatRequest(req)
	if err != nil {
		t.Fatalf("MarshalChatRequest: unexpected error: %v", err)
	}
	return string(got)
}

// A request whose stream field is absent or null is rejected outright by
// the upstream. Both branches are checked against the full marshalled
// body, not just "does it contain a stream key", because a mutation that
// hardcodes stream:false (or drops the field on the true branch only)
// would still pass a mere substring-presence check.
func TestBuildChatRequestStreamFieldAlwaysBooleanNonStreaming(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m", Stream: false})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// Stream: true must additionally set stream_options.include_usage so the
// upstream reports token counts on the streaming path: a completed
// response with no numeric usage crashes a widely deployed client
// mid-stream.
func TestBuildChatRequestStreamTrueSetsStreamOptionsIncludeUsage(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m", Stream: true})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":true,"stream_options":{"include_usage":true}}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// Messages defaults to an empty slice, never null: a nil Messages must
// still serialise as [], the same contract every other collection field in
// this package holds callers to.
func TestBuildChatRequestNilMessagesDefaultToEmptySlice(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m", Messages: nil})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}
	if req.Messages == nil {
		t.Fatal("Messages is nil, want a non-nil empty slice")
	}
	if !strings.Contains(mustMarshalChatRequest(t, req), `"messages":[]`) {
		t.Fatalf("marshalled request does not carry messages:[]: %s", mustMarshalChatRequest(t, req))
	}
}

// Messages actually given are carried through unchanged: role, content and
// tool call shape all survive, checked against the exact rendered bytes
// (this is the same shape RenderMessages itself produces, so any drift
// here is a real regression a caller would hit).
func TestBuildChatRequestGivenMessagesPassThroughUnchanged(t *testing.T) {
	messages := []ChatMessage{
		{Role: ChatRoleUser, Content: mustMarshalString("hi there")},
		{
			Role:             ChatRoleAssistant,
			ReasoningContent: "thinking",
			ToolCalls: []ChatToolCall{
				{ID: "call_1", Type: "function", Function: ChatToolFunction{Name: "lookup", Arguments: `{"q":"x"}`}},
			},
		},
		{Role: ChatRoleTool, ToolCallID: "call_1", Content: mustMarshalString("42")},
	}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Messages: messages})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[` +
		`{"role":"user","content":"hi there"},` +
		`{"role":"assistant","reasoning_content":"thinking","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"x\"}"}}]},` +
		`{"role":"tool","content":"42","tool_call_id":"call_1"}` +
		`],"stream":false}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// ToolsRaw reaches tools byte for byte, including array order and the key
// order inside each tool. The fixture keys are deliberately out of
// alphabetical order (type before function before strict; type before
// properties before required) and the numbers are written so a float64
// round trip would reformat them (1.50 -> 1.5, 0.00 -> 0): if
// BuildChatRequest ever decoded ToolsRaw into a Go value and re-encoded it,
// this test would catch both the reordering and the reformatting, where a
// looser "tools key is present" check would catch neither.
func TestBuildChatRequestToolsRawByteIdenticalIncludingKeyOrderAndNumberFormatting(t *testing.T) {
	toolsRaw := json.RawMessage(`[{"type":"function","function":{"name":"lookup_zip","parameters":{"type":"object","properties":{"zip":{"type":"string"},"country":{"type":"string","default":"US"}},"required":["zip"]}},"strict":false},{"type":"function","function":{"name":"convert_temp","parameters":{"scale":1.50,"offset":0.00}}}]`)

	req, err := BuildChatRequest(BuildOptions{Model: "m", ToolsRaw: toolsRaw})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,"tools":` + string(toolsRaw) + `}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// No tools sent means no tools key at all, not an empty array or null: the
// omitempty contract on ChatRequest.Tools.
func TestBuildChatRequestNoToolsRawOmitsToolsKey(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m"})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}
	if got := mustMarshalChatRequest(t, req); strings.Contains(got, `"tools"`) {
		t.Fatalf("marshalled request carries a tools key with no tools given: %s", got)
	}
}

// MaxOutputTokens, Reasoning.Effort, ChatTemplateKwargs and ToolChoice all
// copy through onto their /v1/chat/completions names, each checked against its
// exact expected bytes: ChatTemplateKwargs and ToolChoice fixtures use
// unsorted keys and a formatting-sensitive number for the same reason the
// tools fixture does, since both are documented as forwarded verbatim.
func TestBuildChatRequestCopiesScalarsThroughToChatNames(t *testing.T) {
	request := &ResponseRequest{
		Model:              "ignored-here",
		MaxOutputTokens:    ptr(256),
		Reasoning:          &ReasoningConfig{Effort: ptr("high")},
		ChatTemplateKwargs: json.RawMessage(`{"enable_thinking":false,"top_k":0.50}`),
		ToolChoice:         json.RawMessage(`{"type":"function","function":{"name":"z"}}`),
	}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,` +
		`"max_completion_tokens":256,"reasoning_effort":"high",` +
		`"tool_choice":{"type":"function","function":{"name":"z"}},` +
		`"chat_template_kwargs":{"enable_thinking":false,"top_k":0.50}}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// A ResponseRequest with no Reasoning set must not synthesise a
// reasoning_effort of its own: the field is left off entirely, checked as
// an absence rather than merely not asserting on it.
func TestBuildChatRequestNoReasoningOmitsReasoningEffort(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: &ResponseRequest{Model: "m"}})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}
	if got := mustMarshalChatRequest(t, req); strings.Contains(got, "reasoning_effort") {
		t.Fatalf("marshalled request carries reasoning_effort with no Reasoning set: %s", got)
	}
}

// text.format is lifted onto response_format unchanged: the fixture's
// format object has unsorted keys (type before json_schema, and inside the
// schema, type before properties) so a rebuild-through-a-map bug reorders
// them and this test catches it, rather than merely checking that a
// response_format key exists.
func TestBuildChatRequestTextFormatLiftedOntoResponseFormatUnchanged(t *testing.T) {
	format := `{"type":"json_schema","json_schema":{"name":"z","strict":true,"schema":{"type":"object","properties":{"b":1,"a":2}}}}`
	request := &ResponseRequest{
		Model: "ignored-here",
		Text:  json.RawMessage(`{"format":` + format + `,"verbosity":"low"}`),
	}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,"response_format":` + format + `}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// text with no format key at all (only sibling fields like verbosity)
// must not produce a response_format key of any shape, including an empty
// object: absence is the only correct rendering.
func TestBuildChatRequestTextWithoutFormatOmitsResponseFormat(t *testing.T) {
	request := &ResponseRequest{Text: json.RawMessage(`{"verbosity":"low"}`)}
	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}
	if got := mustMarshalChatRequest(t, req); strings.Contains(got, "response_format") {
		t.Fatalf("marshalled request carries response_format with no format key sent: %s", got)
	}
}

// No Text field at all, and a nil Request, must both omit response_format
// too, not merely the tested with-Text-but-no-format case.
func TestBuildChatRequestNoTextAndNilRequestOmitResponseFormat(t *testing.T) {
	for name, opts := range map[string]BuildOptions{
		"nil request":          {Model: "m"},
		"request with no text": {Model: "m", Request: &ResponseRequest{Model: "m"}},
	} {
		t.Run(name, func(t *testing.T) {
			req, err := BuildChatRequest(opts)
			if err != nil {
				t.Fatalf("BuildChatRequest: unexpected error: %v", err)
			}
			if got := mustMarshalChatRequest(t, req); strings.Contains(got, "response_format") {
				t.Fatalf("marshalled request carries response_format: %s", got)
			}
		})
	}
}

// Temperature, TopP, ParallelToolCalls and User are real /v1/chat/completions
// parameters, not Responses-only bookkeeping: dropping them here would let
// the response object this service later builds assert a value that was
// never actually applied to generation. Asserted against the full
// marshalled body, not a per-key presence check, and with non-default,
// distinguishable values so a swapped assignment (e.g. TopP written into
// Temperature) would also be caught.
func TestBuildChatRequestCopiesTemperatureTopPParallelToolCallsAndUserThrough(t *testing.T) {
	request := &ResponseRequest{
		Temperature:       ptr(0.7),
		TopP:              ptr(0.9),
		ParallelToolCalls: ptr(true),
		User:              ptr("user-123"),
	}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,"temperature":0.7,"top_p":0.9,"parallel_tool_calls":true,"user":"user-123"}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// A zero temperature, a false parallel_tool_calls and an empty user are
// all legitimate, explicit choices a client can make, distinct from never
// setting the field at all. Each must still appear on the wire as its
// literal zero value: an omitempty tag on a plain (non-pointer) field
// would conflate "explicitly zero" with "never sent" and silently drop
// exactly these three keys, which is the same class of bug as the stream
// field vanishing when false. TopP is left unset here on purpose, so the
// same assertion also proves an actually-absent field is still correctly
// omitted alongside three present zero values, not just in isolation.
// TopP's own explicit-zero case is pinned separately below, by
// TestBuildChatRequestZeroTopPSurvives: a single fixture cannot prove both
// "this field survives when explicitly zero" and "this field is absent
// when unset" for the same field at once, so covering all four parameters
// in both directions takes two fixtures for TopP, not one.
func TestBuildChatRequestZeroTemperatureFalseParallelToolCallsAndEmptyUserSurvive(t *testing.T) {
	request := &ResponseRequest{
		Temperature:       ptr(0.0),
		ParallelToolCalls: ptr(false),
		User:              ptr(""),
	}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,"temperature":0,"parallel_tool_calls":false,"user":""}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// TopP's explicit zero must survive exactly like the other three
// parameters: a pointer to 0.0 is a real, explicit client choice, not the
// same wire shape as never setting top_p at all. This is deliberately its
// own fixture rather than folded into the temperature/parallel_tool_calls/
// user test above, which leaves TopP nil on purpose to prove the absence
// direction for that field; a value-typed field with omitempty (the same
// eaten-zero bug guarded against for the other three) would have made
// this test fail by dropping the top_p key entirely.
func TestBuildChatRequestZeroTopPSurvives(t *testing.T) {
	request := &ResponseRequest{TopP: ptr(0.0)}

	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: request})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false,"top_p":0}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// None of the four fields were set by the client (all nil pointers on
// ResponseRequest): all four keys must be absent from the wire body, not
// merely absent from a substring check on one of them.
func TestBuildChatRequestUnsetTemperatureTopPParallelToolCallsUserOmitAllFour(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Model: "m", Request: &ResponseRequest{Model: "m"}})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}

	want := `{"model":"m","messages":[],"stream":false}`
	if got := mustMarshalChatRequest(t, req); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// A missing model is an error, and the message a caller passes on
// BuildOptions.Model is the one and only source: this fixture sets
// Request.Model to a real value while leaving opts.Model empty, so a
// mutation that fell back to Request.Model when opts.Model is empty would
// make this test pass a request through instead of rejecting it.
func TestBuildChatRequestMissingModelIsError(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{Request: &ResponseRequest{Model: "has-a-model"}})
	if err == nil {
		t.Fatalf("BuildChatRequest: got nil error and %+v, want an error for a missing model", req)
	}
	if req != nil {
		t.Fatalf("BuildChatRequest: got non-nil request %+v alongside an error", req)
	}
}

// The model comes from BuildOptions.Model verbatim, never substituted or
// reconciled with Request.Model: this fixture deliberately makes the two
// differ, so a mutation that reads the model from opts.Request instead of
// opts (or merges/prefers one over the other silently) changes the
// asserted value.
func TestBuildChatRequestModelComesFromOptsNotRequest(t *testing.T) {
	req, err := BuildChatRequest(BuildOptions{
		Model:   "opts-model",
		Request: &ResponseRequest{Model: "request-model"},
	})
	if err != nil {
		t.Fatalf("BuildChatRequest: unexpected error: %v", err)
	}
	if req.Model != "opts-model" {
		t.Fatalf("Model = %q, want %q (opts.Model, unrewritten)", req.Model, "opts-model")
	}
}

// --- StripInput ---

// StripInput removes only the input key: every other key survives, in its
// original order, and the removed key must actually be gone from the
// output rather than merely present-with-a-different-value.
func TestStripInputRemovesOnlyInputKeyPreservingOrder(t *testing.T) {
	raw := []byte(`{"model":"m","input":[{"type":"message","role":"user","content":"hi"}],"stream":true,"metadata":{"z":1,"a":2}}`)

	got, err := StripInput(raw)
	if err != nil {
		t.Fatalf("StripInput: unexpected error: %v", err)
	}

	want := `{"model":"m","stream":true,"metadata":{"z":1,"a":2}}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", string(got), want)
	}
}

// The remaining values must keep their original formatting exactly:
// number literals are not renormalised (1.50 stays 1.50, not 1.5) and
// nested key order is untouched (z before a, not sorted). This is what
// distinguishes StripInput's "same byte layout minus input" contract from
// a decode-into-map-and-re-encode implementation, which would fail both
// assertions silently instead of erroring.
func TestStripInputPreservesNumberFormattingAndNestedKeyOrder(t *testing.T) {
	raw := []byte(`{"input":"x","temperature":1.50,"top_p":0.00,"metadata":{"z_field":1,"a_field":2},"tool_choice":{"type":"function","function":{"name":"f"}}}`)

	got, err := StripInput(raw)
	if err != nil {
		t.Fatalf("StripInput: unexpected error: %v", err)
	}

	want := `{"temperature":1.50,"top_p":0.00,"metadata":{"z_field":1,"a_field":2},"tool_choice":{"type":"function","function":{"name":"f"}}}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", string(got), want)
	}
}

// input as the very first key, the very last key, and the only key are
// each their own edge case for a hand-rolled comma-joining loop.
func TestStripInputHandlesInputAtEveryPosition(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "first key", raw: `{"input":"x","model":"m","stream":true}`, want: `{"model":"m","stream":true}`},
		{name: "last key", raw: `{"model":"m","stream":true,"input":"x"}`, want: `{"model":"m","stream":true}`},
		{name: "only key", raw: `{"input":"x"}`, want: `{}`},
		{name: "no input key at all", raw: `{"model":"m","stream":true}`, want: `{"model":"m","stream":true}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := StripInput([]byte(tt.raw))
			if err != nil {
				t.Fatalf("StripInput: unexpected error: %v", err)
			}
			if string(got) != tt.want {
				t.Fatalf("got  %s\nwant %s", string(got), tt.want)
			}
		})
	}
}

// A non-object body (array, string, number, null) is rejected outright:
// request_raw only ever makes sense as an object with an input key to
// strip, and silently accepting one of these would produce nonsense output
// (StripInput's own '{'...'}' wrapping around a body that was never an
// object to begin with) rather than a caller-visible error.
func TestStripInputRejectsNonObjectBody(t *testing.T) {
	for name, raw := range map[string]string{
		"array":  `[{"input":"x"}]`,
		"string": `"input"`,
		"number": `42`,
		"null":   `null`,
		"bool":   `true`,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := StripInput([]byte(raw))
			if err == nil {
				t.Fatalf("StripInput(%s): got nil error and %q, want an error", raw, got)
			}
			if got != nil {
				t.Fatalf("StripInput(%s): got non-nil result %q alongside an error", raw, got)
			}
		})
	}
}

// Malformed JSON is also rejected, not silently truncated into whatever
// partial object the decoder managed to walk before failing.
func TestStripInputRejectsMalformedJSON(t *testing.T) {
	_, err := StripInput([]byte(`{"model":"m",`))
	if err == nil {
		t.Fatal("StripInput: got nil error for truncated JSON, want an error")
	}
}
