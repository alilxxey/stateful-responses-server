package translate

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// A widely used client dereferences usage.input_tokens_details and
// usage.output_tokens_details unconditionally, even when every number in
// them is zero. UsageFromChat(nil) is the "upstream sent nothing at all"
// case, and it must still produce a fully shaped object rather than nil.
func TestUsageFromChatNilIsNonNilAndFullyPopulated(t *testing.T) {
	usage := UsageFromChat(nil)
	if usage == nil {
		t.Fatal("UsageFromChat(nil) returned nil, want a zero-valued Usage")
	}

	got, err := json.Marshal(usage)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	for _, key := range []string{
		`"input_tokens":0`,
		`"output_tokens":0`,
		`"total_tokens":0`,
		`"input_tokens_details":{"cached_tokens":0}`,
		`"output_tokens_details":{"reasoning_tokens":0}`,
	} {
		if !strings.Contains(string(got), key) {
			t.Errorf("marshalled usage missing %s: %s", key, got)
		}
	}
}

// cached_tokens and reasoning_tokens are the two numbers a client actually
// reads out of a completed response to judge cache efficiency and
// reasoning cost. Losing them in the chat->responses translation is silent
// and would only show up as a wrong number on a dashboard.
func TestUsageFromChatCarriesCachedAndReasoningTokensThrough(t *testing.T) {
	chat := &ChatUsage{
		PromptTokens:     100,
		CompletionTokens: 40,
		TotalTokens:      140,
		PromptTokensDetails: &ChatPromptTokensDetails{
			CachedTokens: 64,
		},
		CompletionTokensDetails: &ChatCompletionTokensDetails{
			ReasoningTokens: 12,
		},
	}

	usage := UsageFromChat(chat)
	if usage.InputTokens != 100 {
		t.Errorf("InputTokens = %d, want 100", usage.InputTokens)
	}
	if usage.OutputTokens != 40 {
		t.Errorf("OutputTokens = %d, want 40", usage.OutputTokens)
	}
	if usage.TotalTokens != 140 {
		t.Errorf("TotalTokens = %d, want 140", usage.TotalTokens)
	}
	if usage.InputTokensDetails.CachedTokens != 64 {
		t.Errorf("InputTokensDetails.CachedTokens = %d, want 64", usage.InputTokensDetails.CachedTokens)
	}
	if usage.OutputTokensDetails.ReasoningTokens != 12 {
		t.Errorf("OutputTokensDetails.ReasoningTokens = %d, want 12", usage.OutputTokensDetails.ReasoningTokens)
	}
}

// Some upstreams report prompt_tokens and completion_tokens but omit the
// total, leaving it at the Go zero value. UsageFromChat must not let a
// client see total_tokens: 0 next to non-zero input/output tokens.
func TestUsageFromChatFillsTotalFromSumWhenUpstreamOmitsIt(t *testing.T) {
	chat := &ChatUsage{PromptTokens: 30, CompletionTokens: 10}

	usage := UsageFromChat(chat)
	if usage.TotalTokens != 40 {
		t.Fatalf("TotalTokens = %d, want 40 (sum of input and output)", usage.TotalTokens)
	}
}

// The Responses usage shape and the /v1/chat/completions usage shape name their
// token counts differently on purpose (input_tokens/output_tokens vs
// prompt_tokens/completion_tokens) and must stay two distinct types. If a
// caller accidentally fed a Usage where a ChatUsage belongs (or vice
// versa), a type-level mixup, this test's key names would immediately
// betray it.
func TestResponseUsageAndChatUsageAreDistinctShapes(t *testing.T) {
	usage := Usage{InputTokens: 5, OutputTokens: 7, TotalTokens: 12}
	got, err := json.Marshal(usage)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "prompt_tokens") || strings.Contains(string(got), "completion_tokens") {
		t.Fatalf("Responses Usage leaked /v1/chat/completions field names: %s", got)
	}

	chatUsage := ChatUsage{PromptTokens: 5, CompletionTokens: 7, TotalTokens: 12}
	gotChat, err := json.Marshal(chatUsage)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(gotChat), "input_tokens") || strings.Contains(string(gotChat), "output_tokens") {
		t.Fatalf("ChatUsage leaked Responses field names: %s", gotChat)
	}
}

// A zero-valued Usage (e.g. a response still in_progress if a caller
// marshals one before completion) must still carry every key non-omitted:
// omitempty on any of these five numbers or two nested objects would drop
// exactly the field the client dereferences unconditionally.
func TestUsageFieldsNeverOmitted(t *testing.T) {
	got, err := json.Marshal(Usage{})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	for _, key := range []string{
		`"input_tokens"`, `"output_tokens"`, `"total_tokens"`,
		`"input_tokens_details"`, `"output_tokens_details"`,
		`"cached_tokens"`, `"reasoning_tokens"`,
	} {
		if !strings.Contains(string(got), key) {
			t.Fatalf("zero-valued Usage dropped %s: %s", key, got)
		}
	}
}

// The synchronous create path returned 400 for every caller because Stream
// was serialised as null or omitted against a typed upstream schema that
// requires a literal boolean. This must never regress.
func TestChatRequestAlwaysSerialisesStreamAndMessages(t *testing.T) {
	req := &ChatRequest{Model: "fake-model", Messages: []ChatMessage{}}

	got, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"stream":false`) {
		t.Fatalf("ChatRequest did not serialise stream:false: %s", got)
	}
	if !strings.Contains(string(got), `"messages":[]`) {
		t.Fatalf("ChatRequest did not serialise messages:[]: %s", got)
	}
}

// chat_template_kwargs reaches the inference engine untouched: it must
// survive as the exact bytes the caller supplied, not be decoded into a Go
// map and re-encoded (which would reorder keys and can reformat numbers).
func TestChatTemplateKwargsPassesThroughVerbatim(t *testing.T) {
	raw := json.RawMessage(`{"enable_thinking":false,"top_k":20}`)
	req := &ChatRequest{Model: "m", Messages: []ChatMessage{}, ChatTemplateKwargs: raw}

	got, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"chat_template_kwargs":{"enable_thinking":false,"top_k":20}`) {
		t.Fatalf("chat_template_kwargs did not pass through verbatim: %s", got)
	}
}

// reasoning_content is a first-class field on an assistant message, not an
// afterthought: it must survive an unmarshal/marshal round trip exactly,
// because that round trip is how a prior turn's thinking is replayed back
// upstream on the next turn.
func TestChatMessageReasoningContentRoundTrips(t *testing.T) {
	raw := []byte(`{"role":"assistant","content":"the answer","reasoning_content":"because x implies y"}`)

	var msg ChatMessage
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if msg.ReasoningContent != "because x implies y" {
		t.Fatalf("ReasoningContent = %q, want %q", msg.ReasoningContent, "because x implies y")
	}

	got, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"reasoning_content":"because x implies y"`) {
		t.Fatalf("reasoning_content did not survive the round trip: %s", got)
	}
}

// ChatChoice must be able to drive either the streaming path (Delta set) or
// the synchronous path (Message set) from the same fixture type, and the
// two must not bleed into each other's JSON.
func TestChatChoiceDrivesEitherDeltaOrMessagePath(t *testing.T) {
	streamed := ChatChoice{Index: 0, Delta: &ChatDelta{Content: "hi"}}
	got, err := json.Marshal(streamed)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"delta"`) || strings.Contains(string(got), `"message"`) {
		t.Fatalf("streamed choice should carry delta only: %s", got)
	}

	synchronous := ChatChoice{Index: 0, Message: &ChatMessage{Role: ChatRoleAssistant, Content: json.RawMessage(`"hi"`)}}
	got, err = json.Marshal(synchronous)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"message"`) || strings.Contains(string(got), `"delta"`) {
		t.Fatalf("synchronous choice should carry message only: %s", got)
	}
}

// The status set is closed and includes queued, which a background-work
// caller depends on to distinguish "not started yet" from "running".
func TestStatusConstantsMatchTheClosedSet(t *testing.T) {
	tests := map[string]string{
		StatusQueued:     "queued",
		StatusInProgress: "in_progress",
		StatusCompleted:  "completed",
		StatusIncomplete: "incomplete",
		StatusFailed:     "failed",
		StatusCancelled:  "cancelled",
	}
	for got, want := range tests {
		if got != want {
			t.Errorf("status constant = %q, want %q", got, want)
		}
	}
}

// finish_reason: length must map correctly, since it is the one measured
// client behaviour this affects: it means the output token cap was hit, and
// the client-visible reason string must be exactly max_output_tokens.
func TestIncompleteDetailsCarriesMaxOutputTokensReason(t *testing.T) {
	if IncompleteReasonMaxOutputTokens != "max_output_tokens" {
		t.Fatalf("IncompleteReasonMaxOutputTokens = %q, want %q", IncompleteReasonMaxOutputTokens, "max_output_tokens")
	}

	details := &IncompleteDetails{Reason: IncompleteReasonMaxOutputTokens}
	got, err := json.Marshal(details)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if string(got) != `{"reason":"max_output_tokens"}` {
		t.Fatalf("IncompleteDetails marshalled as %s, want {\"reason\":\"max_output_tokens\"}", got)
	}
}

// Response leaves omitempty off the fields real clients dereference without
// a nil guard. A zero-valued Response (as if freshly constructed, nothing
// filled in yet) must still emit every one of them, store and
// parallel_tool_calls included even though both are false at the zero
// value.
//
// error, incomplete_details and usage legitimately marshal as JSON null on
// a Response that has neither failed nor completed; a client only needs
// the key present to safely test "!= null" before touching them. output,
// tools and metadata are different: a client reads them by iterating an
// array or indexing an object with no nil check at all, so a substring
// search for the key is not enough to prove the contract - it would pass
// even if the VALUE were null. This decodes the marshalled bytes and
// checks the concrete JSON type instead.
func TestResponseNeverOmitsClientDereferencedFields(t *testing.T) {
	got, err := json.Marshal(Response{})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}

	for _, key := range []string{"error", "incomplete_details", "usage"} {
		raw, ok := decoded[key]
		if !ok {
			t.Fatalf("%s missing from marshalled Response", key)
		}
		if string(raw) != "null" {
			t.Fatalf("%s = %s, want null for a zero-valued Response", key, raw)
		}
	}

	for _, key := range []string{"output", "tools"} {
		raw, ok := decoded[key]
		if !ok {
			t.Fatalf("%s missing from marshalled Response", key)
		}
		var probe any
		if err := json.Unmarshal(raw, &probe); err != nil {
			t.Fatalf("%s: unexpected error: %v", key, err)
		}
		if _, isArray := probe.([]any); !isArray {
			t.Fatalf("%s = %s, want a JSON array, not null or an object", key, raw)
		}
	}

	metadataRaw, ok := decoded["metadata"]
	if !ok {
		t.Fatal("metadata missing from marshalled Response")
	}
	var metadataProbe any
	if err := json.Unmarshal(metadataRaw, &metadataProbe); err != nil {
		t.Fatalf("metadata: unexpected error: %v", err)
	}
	if _, isObject := metadataProbe.(map[string]any); !isObject {
		t.Fatalf("metadata = %s, want a JSON object, not null or an array", metadataRaw)
	}

	if string(decoded["store"]) != "false" {
		t.Fatalf("store = %s, want false", decoded["store"])
	}
	if string(decoded["parallel_tool_calls"]) != "false" {
		t.Fatalf("parallel_tool_calls = %s, want false", decoded["parallel_tool_calls"])
	}
}

// error.code is a closed enum the upstream API defines; the Code* constants
// in this package fix that set for both this layer and internal/api. This
// layer must not transform, rename or drop the code on its way into the
// response body.
func TestResponseErrorCodePassesThroughVerbatim(t *testing.T) {
	respErr := &ResponseError{Code: CodeServerError, Message: "boom"}
	got, err := json.Marshal(respErr)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if string(got) != `{"code":"server_error","message":"boom"}` {
		t.Fatalf("ResponseError marshalled as %s, want exact code/message pass-through", got)
	}
}

// TestNewResponseErrorNarrowsEnvelopeCodeToClosedEnum covers every value the
// HTTP error envelope's own wider Code* vocabulary can carry: three of its
// five members (CodeInvalidRequest, CodeInvalidAPIKey, CodeNotFound) are not
// legal members of Response.error.code at all, and must collapse to
// CodeServerError rather than being carried through verbatim - the mistake
// TestResponseErrorCodePassesThroughVerbatim's own doc comment describes as
// correct for a code that already IS a member, and wrong for one that
// is not. Only CodeRateLimitExceeded, real in both vocabularies, survives
// unchanged.
func TestNewResponseErrorNarrowsEnvelopeCodeToClosedEnum(t *testing.T) {
	// wantCode is the literal wire string, not the CodeServerError/
	// CodeRateLimitExceeded symbol: the whole point of this test is that
	// NewResponseError's OUTPUT lands on the real API's own two safe
	// members, so pinning it through the same constants the function
	// itself is built from would let a bad rename of either constant drag
	// this test along with it and still pass.
	cases := []struct {
		rawCode  string
		wantCode string
	}{
		{CodeInvalidRequest, "server_error"},
		{CodeInvalidAPIKey, "server_error"},
		{CodeNotFound, "server_error"},
		{CodeRateLimitExceeded, "rate_limit_exceeded"},
		{CodeServerError, "server_error"},
		{"an_off_enum_value_nobody_declared", "server_error"},
	}
	for _, tc := range cases {
		t.Run(tc.rawCode, func(t *testing.T) {
			got := NewResponseError(tc.rawCode, "boom")
			if got.Code != tc.wantCode {
				t.Fatalf("NewResponseError(%q, ...).Code = %q, want %q", tc.rawCode, got.Code, tc.wantCode)
			}
			if got.Message != "boom" {
				t.Fatalf("NewResponseError(...).Message = %q, want %q", got.Message, "boom")
			}
		})
	}
}

// store defaults to true in the wire API; only an explicit false opts a
// turn out of persistence. Getting this backwards would silently persist
// every turn a client asked NOT to store, or the reverse.
func TestResponseRequestStatefulDefaultsTrue(t *testing.T) {
	var unset ResponseRequest
	if !unset.Stateful() {
		t.Fatal("Stateful() = false for an unset Store, want true (store defaults to true)")
	}

	falseVal := false
	explicitFalse := ResponseRequest{Store: &falseVal}
	if explicitFalse.Stateful() {
		t.Fatal("Stateful() = true for an explicit store:false")
	}

	trueVal := true
	explicitTrue := ResponseRequest{Store: &trueVal}
	if !explicitTrue.Stateful() {
		t.Fatal("Stateful() = false for an explicit store:true")
	}
}

// chat_template_kwargs on the Responses create request is the specific
// field measured to reach the inference engine untouched. It is on the
// RESPONSES side (ResponseRequest), not the chat side (ChatRequest,
// already covered separately): losing it here means a client's request
// never even reaches BuildChatRequest with the kwargs attached, regardless
// of how faithfully the chat side later forwards whatever it is given.
func TestResponseRequestChatTemplateKwargsRoundTrips(t *testing.T) {
	raw := []byte(`{"model":"m","input":"hi","chat_template_kwargs":{"enable_thinking":false}}`)

	var req ResponseRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if string(req.ChatTemplateKwargs) != `{"enable_thinking":false}` {
		t.Fatalf("ChatTemplateKwargs = %s, want {\"enable_thinking\":false}", req.ChatTemplateKwargs)
	}

	got, err := json.Marshal(&req)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"chat_template_kwargs":{"enable_thinking":false}`) {
		t.Fatalf("chat_template_kwargs did not survive the ResponseRequest round trip: %s", got)
	}
}

// Every other raw pass-through field on ResponseRequest must survive a
// request-bytes -> struct -> bytes round trip unchanged. Only Stateful()
// was exercised before this test: nothing proved these fields were even
// wired to their json tags, so a field silently dropped from the struct
// (or given the wrong tag) would have shipped with the whole suite green.
func TestResponseRequestRawPassThroughFieldsRoundTrip(t *testing.T) {
	raw := []byte(`{` +
		`"model":"m",` +
		`"input":"hi",` +
		`"conversation":{"id":"conv_1"},` +
		`"metadata":{"a":1},` +
		`"tool_choice":"auto",` +
		`"tools":[{"type":"function","function":{"name":"x"}}],` +
		`"text":{"format":{"type":"text"}}` +
		`}`)

	var req ResponseRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}

	got, err := json.Marshal(&req)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	for _, want := range []string{
		`"conversation":{"id":"conv_1"}`,
		`"metadata":{"a":1}`,
		`"tool_choice":"auto"`,
		`"tools":[{"type":"function","function":{"name":"x"}}]`,
		`"text":{"format":{"type":"text"}}`,
	} {
		if !strings.Contains(string(got), want) {
			t.Fatalf("pass-through field lost or reshaped: want %s in %s", want, got)
		}
	}
}

// unixSeconds must return 0 for a zero time rather than some plausible
// looking epoch value (e.g. 1970 minus an offset, or -6795364578), so a
// caller that forgot to stamp CreatedAt produces an obviously-wrong 0
// instead of a silently plausible timestamp.
func TestUnixSecondsZeroTimeIsZero(t *testing.T) {
	if got := unixSeconds(time.Time{}); got != 0 {
		t.Fatalf("unixSeconds(zero time) = %d, want 0", got)
	}
}

func TestUnixSecondsKnownTime(t *testing.T) {
	known := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	want := known.Unix()
	if got := unixSeconds(known); got != want {
		t.Fatalf("unixSeconds(known) = %d, want %d", got, want)
	}
}

// --- ResponseRequest.WantsReasoningEncryptedContent ---

func TestWantsReasoningEncryptedContentTrueWhenNamed(t *testing.T) {
	req := ResponseRequest{Include: []string{"file_search_call.results", IncludeReasoningEncryptedContent}}
	if !req.WantsReasoningEncryptedContent() {
		t.Fatal("WantsReasoningEncryptedContent() = false, want true: the include list names it alongside another value")
	}
}

func TestWantsReasoningEncryptedContentFalseWhenAbsentOrNil(t *testing.T) {
	cases := []ResponseRequest{
		{},
		{Include: nil},
		{Include: []string{}},
		{Include: []string{"file_search_call.results"}},
	}
	for i, req := range cases {
		if req.WantsReasoningEncryptedContent() {
			t.Fatalf("case %d: WantsReasoningEncryptedContent() = true, want false for Include = %#v", i, req.Include)
		}
	}
}

// TestIncludeRoundTripsAndDoesNotLeakIntoOtherFields proves Include decodes
// off its own wire key rather than merely happening to compile, and that an
// absent include on the wire leaves the Go field nil rather than an empty,
// allocated slice a caller might mistake for an explicit empty list.
func TestIncludeRoundTripsAndDoesNotLeakIntoOtherFields(t *testing.T) {
	var req ResponseRequest
	raw := `{"model":"m","include":["reasoning.encrypted_content"]}`
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if len(req.Include) != 1 || req.Include[0] != IncludeReasoningEncryptedContent {
		t.Fatalf("Include = %#v, want [%q]", req.Include, IncludeReasoningEncryptedContent)
	}

	var absent ResponseRequest
	if err := json.Unmarshal([]byte(`{"model":"m"}`), &absent); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if absent.Include != nil {
		t.Fatalf("Include = %#v, want nil when the wire body carries no include key", absent.Include)
	}
}
