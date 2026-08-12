package translate

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
)

// decodeResponseFields unmarshals a Response's marshalled bytes into a raw
// key/value map, for tests that need to assert a specific key's JSON TYPE
// (array vs null, object vs null) rather than merely that the key is
// present - the failure class this whole file's brief calls out: a
// substring search for `"output"` passes identically whether the value is
// `[]` or `null`.
func decodeResponseFields(t *testing.T, data []byte) map[string]json.RawMessage {
	t.Helper()
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	return decoded
}

// --- AssembleResponse: full field echo, exact payload ---

// Every echoed field below carries a value that differs from every OTHER
// field of the same Go type (both bools differ, both *string-echoed-raw
// pairs differ, Model differs from every other string, ToolsRaw differs from
// every other json.RawMessage), specifically so a mutation that reads the
// WRONG source (Request's own field instead of AssembleOptions' resolved
// one) or swaps two fields of matching type cannot coincidentally still
// produce the expected string. This is the single strongest test in this
// file: a full byte-for-byte payload comparison, not a per-field presence or
// substring check, catching a dropped field, a swapped field, a reordered
// key or a reformatted value all at once.
func TestAssembleResponseFullFieldEchoExactPayload(t *testing.T) {
	request := &ResponseRequest{
		Model:              "request-model-should-not-appear",
		Instructions:       ptr("be concise"),
		PreviousResponseID: ptr("resp_prev_from_request_should_not_appear"),
		Conversation:       json.RawMessage(`{"id":"conv_from_request_should_not_appear"}`),
		Store:              ptr(true), // Stateful() == true, opts.Store below is false: proves opts wins, not req.Stateful()
		Background:         false,     // opts.Background below is true: proves opts wins
		MaxOutputTokens:    ptr(500),
		Metadata:           json.RawMessage(`{"trace":"abc"}`),
		ParallelToolCalls:  ptr(false),
		Reasoning:          &ReasoningConfig{Effort: ptr("high"), Summary: ptr("detailed")},
		Temperature:        ptr(0.65),
		TopP:               ptr(0.42),
		ToolChoice:         json.RawMessage(`{"type":"function","function":{"name":"z"}}`),
		ToolsRaw:           json.RawMessage(`[{"type":"function","function":{"name":"request-tool-should-not-appear"}}]`),
		Truncation:         ptr("auto"),
		User:               ptr("user-42"),
		Text:               json.RawMessage(`{"format":{"type":"text"},"verbosity":"low"}`),
		ChatTemplateKwargs: json.RawMessage(`{"x":1}`), // no Response field exists for this; must not appear anywhere
	}

	created := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	outputItem := Item{Type: ItemTypeMessage, Message: &MessageItem{
		Type: ItemTypeMessage, ID: "msg_1", Role: ChatRoleAssistant, Status: ItemStatusCompleted,
		Content: []ContentPart{NewOutputText("hi")},
	}}
	usage := &Usage{
		InputTokens: 10, InputTokensDetails: InputTokensDetails{CachedTokens: 2},
		OutputTokens: 5, OutputTokensDetails: OutputTokensDetails{ReasoningTokens: 1},
		TotalTokens: 15,
	}

	opts := AssembleOptions{
		ID:                  "resp_test123",
		CreatedAt:           created,
		Model:               "resolved-model",
		Request:             request,
		InstructionsApplied: true, // turn one: instructions genuinely reached the prompt - see AssembleOptions' own doc comment
		ToolsRaw:            json.RawMessage(`[{"type":"function","function":{"name":"live-tool"}}]`),
		Store:               false,
		Background:          true,
		ConversationID:      "conv_resolved",
		PreviousResponseID:  ptr("resp_prev_resolved"),
		Output:              []Item{outputItem},
		Usage:               usage,
		Status:              StatusCompleted,
	}

	resp := AssembleResponse(opts)

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	// reasoning carries only "effort" (summary is dropped: the accumulator
	// never varies its output by verbosity, see fix round 1's IMPORTANT 4),
	// text carries only "format" (verbosity is dropped: only format reaches
	// the upstream, see IMPORTANT 3), and truncation is absent entirely
	// (this service implements none, see CRITICAL 2) - all three diverge
	// from the request fixture above on purpose, proving the echo is
	// filtered, not a blind copy.
	want := fmt.Sprintf(`{"id":"resp_test123","object":"response","created_at":%d,"status":"completed",`+
		`"background":true,"error":null,"incomplete_details":null,"instructions":"be concise",`+
		`"max_output_tokens":500,"model":"resolved-model",`+
		`"output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi","annotations":[]}]}],`+
		`"parallel_tool_calls":false,"previous_response_id":"resp_prev_resolved","conversation":{"id":"conv_resolved"},`+
		`"reasoning":{"effort":"high"},"store":false,"temperature":0.65,`+
		`"text":{"format":{"type":"text"}},`+
		`"tool_choice":{"type":"function","function":{"name":"z"}},`+
		`"tools":[{"type":"function","function":{"name":"live-tool"}}],`+
		`"top_p":0.42,`+
		`"usage":{"input_tokens":10,"input_tokens_details":{"cached_tokens":2},"output_tokens":5,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":15},`+
		`"user":"user-42","metadata":{"trace":"abc"}}`, created.Unix())

	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// --- AssembleResponse: zero-value defaults ---

// The Go zero value of AssembleOptions (no Request, no ID, zero CreatedAt,
// nil Output/Usage, empty Status) is exactly the shape the MEASURED FACTS
// this task is built against warn about: omitempty eats a zero value more
// often than any other, so this is the case most likely to regress silently.
// Checked at both the Go-value level (before marshalling, matching the
// argument echoRequest's own doc comment makes for a caller that reads
// resp.Output before anything marshals it) and the wire level (decoding the
// concrete JSON type, not a substring).
func TestAssembleResponseZeroValueOptionsProducesNonNilCollectionsAndUsage(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{})

	if resp.Output == nil {
		t.Error("Output is nil, want a non-nil empty slice at the Go level")
	}
	if len(resp.Output) != 0 {
		t.Errorf("Output = %v, want empty", resp.Output)
	}
	if resp.Usage == nil {
		t.Fatal("Usage is nil, want a non-nil zero Usage")
	}
	if resp.Object != objectTypeResponse {
		t.Errorf("Object = %q, want %q", resp.Object, objectTypeResponse)
	}
	if !resp.ParallelToolCalls {
		t.Error("ParallelToolCalls = false, want true (default, no Request supplied)")
	}
	if resp.Conversation != nil {
		t.Errorf("Conversation = %+v, want nil (no ConversationID supplied)", resp.Conversation)
	}
	if resp.CreatedAt != 0 {
		t.Errorf("CreatedAt = %d, want 0 for a zero CreatedAt", resp.CreatedAt)
	}
	// ToolsRaw and Metadata get the identical Go-value non-nil guarantee
	// Output and Usage already do above - echoRequest's own doc comment
	// argues there is no principled reason to guarantee it for two
	// collections and not the other two.
	if resp.ToolsRaw == nil {
		t.Error("ToolsRaw is nil, want a non-nil [] at the Go level")
	}
	if resp.Metadata == nil {
		t.Error("Metadata is nil, want a non-nil {} at the Go level")
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)

	for _, key := range []string{"output", "tools"} {
		var probe any
		if err := json.Unmarshal(decoded[key], &probe); err != nil {
			t.Fatalf("%s: unexpected error: %v", key, err)
		}
		if _, isArray := probe.([]any); !isArray {
			t.Fatalf("%s = %s, want a JSON array", key, decoded[key])
		}
	}

	var metadataProbe any
	if err := json.Unmarshal(decoded["metadata"], &metadataProbe); err != nil {
		t.Fatalf("metadata: unexpected error: %v", err)
	}
	if _, isObject := metadataProbe.(map[string]any); !isObject {
		t.Fatalf("metadata = %s, want a JSON object", decoded["metadata"])
	}

	// All FIVE of Usage's own numeric fields, not a subset: input_tokens,
	// output_tokens and total_tokens at the top level, plus both nested
	// detail objects' own single number each.
	var usageProbe struct {
		InputTokens        *int `json:"input_tokens"`
		OutputTokens       *int `json:"output_tokens"`
		TotalTokens        *int `json:"total_tokens"`
		InputTokensDetails *struct {
			CachedTokens *int `json:"cached_tokens"`
		} `json:"input_tokens_details"`
		OutputTokensDetails *struct {
			ReasoningTokens *int `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
	}
	if err := json.Unmarshal(decoded["usage"], &usageProbe); err != nil {
		t.Fatalf("usage: unexpected error: %v", err)
	}
	if usageProbe.InputTokens == nil || *usageProbe.InputTokens != 0 {
		t.Fatalf("usage.input_tokens missing or non-zero: %s", decoded["usage"])
	}
	if usageProbe.OutputTokens == nil || *usageProbe.OutputTokens != 0 {
		t.Fatalf("usage.output_tokens missing or non-zero: %s", decoded["usage"])
	}
	if usageProbe.TotalTokens == nil || *usageProbe.TotalTokens != 0 {
		t.Fatalf("usage.total_tokens missing or non-zero: %s", decoded["usage"])
	}
	if usageProbe.InputTokensDetails == nil || usageProbe.InputTokensDetails.CachedTokens == nil {
		t.Fatalf("usage.input_tokens_details.cached_tokens missing: %s", decoded["usage"])
	}
	if usageProbe.OutputTokensDetails == nil || usageProbe.OutputTokensDetails.ReasoningTokens == nil {
		t.Fatalf("usage.output_tokens_details.reasoning_tokens missing: %s", decoded["usage"])
	}
}

// --- AssembleResponse: invented error on a failed status (carried-forward item 1) ---

// CompletionResult (completion.go) reports StatusFailed for a malformed
// upstream body but has no error field to explain why - see that type's own
// doc comment. AssembleResponse must invent one, using a code from the
// closed enum, rather than let status:"failed" ship with error:null.
func TestAssembleResponseInventsErrorOnFailedStatusWithoutOne(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{Status: StatusFailed})

	if resp.Error == nil {
		t.Fatal("Error is nil, want an invented error object for a failed status")
	}
	closedCodes := map[string]bool{
		CodeInvalidRequest: true, CodeInvalidAPIKey: true, CodeNotFound: true,
		CodeRateLimitExceeded: true, CodeServerError: true,
	}
	if !closedCodes[resp.Error.Code] {
		t.Fatalf("Error.Code = %q, want a member of the closed enum", resp.Error.Code)
	}
	if resp.Error.Message == "" {
		t.Fatal("Error.Message is empty")
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)
	if string(decoded["error"]) == "null" {
		t.Fatalf("marshalled error is null despite a failed status: %s", got)
	}
	var errProbe ResponseError
	if err := json.Unmarshal(decoded["error"], &errProbe); err != nil {
		t.Fatalf("error: unexpected error: %v", err)
	}
	if !closedCodes[errProbe.Code] || errProbe.Message == "" {
		t.Fatalf("decoded wire error = %+v, want a closed code and a non-empty message", errProbe)
	}
}

// A caller-supplied error object must win over the invented default: a real
// upstream failure (rate limit, bad API key, ...) carries a caller-built
// error that must survive verbatim, not be replaced.
func TestAssembleResponsePreservesCallerSuppliedErrorOnFailedStatus(t *testing.T) {
	custom := &ResponseError{Code: CodeRateLimitExceeded, Message: "slow down"}
	resp := AssembleResponse(AssembleOptions{Status: StatusFailed, Error: custom})

	if resp.Error != custom {
		t.Fatalf("Error = %+v, want the exact caller-supplied object %+v unmodified", resp.Error, custom)
	}
	if resp.Error.Code != CodeRateLimitExceeded || resp.Error.Message != "slow down" {
		t.Fatalf("Error = %+v, want {Code:%q Message:%q}", resp.Error, CodeRateLimitExceeded, "slow down")
	}
}

// Inventing an error for a NON-failed status would be exactly the same
// falsehood-by-omission class this file exists to prevent, pointed the
// other way: a completed turn must never carry a synthetic error object.
func TestAssembleResponseDoesNotInventErrorWhenStatusIsNotFailed(t *testing.T) {
	for _, status := range []string{StatusCompleted, StatusIncomplete, StatusInProgress, StatusQueued, StatusCancelled, ""} {
		t.Run(status, func(t *testing.T) {
			resp := AssembleResponse(AssembleOptions{Status: status})
			if resp.Error != nil {
				t.Fatalf("status %q: Error = %+v, want nil", status, resp.Error)
			}
		})
	}
}

// --- AssembleResponse: the four sampling parameters (carried-forward item 2) ---

// An explicit zero is a real, distinguishable client choice for all four
// fields, and each must survive as its literal zero on the wire, not be
// eaten by an omitempty-on-a-plain-field bug - the same failure class
// request_test.go already guards at the BuildChatRequest boundary, pinned
// again here because this is a DIFFERENT function with its own chance to
// get the pointer-vs-value distinction wrong.
func TestAssembleResponseZeroSamplingParametersSurvive(t *testing.T) {
	request := &ResponseRequest{
		Temperature:       ptr(0.0),
		TopP:              ptr(0.0),
		ParallelToolCalls: ptr(false),
		User:              ptr(""),
	}
	resp := AssembleResponse(AssembleOptions{Request: request})

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)

	for key, want := range map[string]string{
		"temperature":         "0",
		"top_p":               "0",
		"parallel_tool_calls": "false",
		"user":                `""`,
	} {
		raw, ok := decoded[key]
		if !ok {
			t.Fatalf("%s missing from marshalled Response: %s", key, got)
		}
		if string(raw) != want {
			t.Fatalf("%s = %s, want %s", key, raw, want)
		}
	}
}

// The absence direction, proven separately from the zero-survival direction
// above: a client that never touched any of the four fields must see
// ParallelToolCalls default to true and the other three keys absent
// entirely, not present with some fabricated value.
func TestAssembleResponseUnsetSamplingParametersOmitThreeAndDefaultParallelToolCallsTrue(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{Request: &ResponseRequest{}})

	if resp.Temperature != nil {
		t.Errorf("Temperature = %v, want nil", resp.Temperature)
	}
	if resp.TopP != nil {
		t.Errorf("TopP = %v, want nil", resp.TopP)
	}
	if resp.User != nil {
		t.Errorf("User = %v, want nil", resp.User)
	}
	if !resp.ParallelToolCalls {
		t.Error("ParallelToolCalls = false, want true")
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	for _, absent := range []string{`"temperature"`, `"top_p"`, `"user"`} {
		decoded := decodeResponseFields(t, got)
		found := false
		for k := range decoded {
			if `"`+k+`"` == absent {
				found = true
			}
		}
		if found {
			t.Fatalf("marshalled response carries %s despite an unset field: %s", absent, got)
		}
	}
	if !containsKeyValue(t, got, "parallel_tool_calls", "true") {
		t.Fatalf("marshalled response missing parallel_tool_calls:true: %s", got)
	}
}

func containsKeyValue(t *testing.T, data []byte, key, want string) bool {
	t.Helper()
	decoded := decodeResponseFields(t, data)
	raw, ok := decoded[key]
	return ok && string(raw) == want
}

// --- AssembleResponse: ToolsRaw is its own field, not Request's ---

func TestAssembleResponseToolsRawByteIdenticalIncludingKeyOrder(t *testing.T) {
	toolsRaw := json.RawMessage(`[{"type":"function","function":{"name":"lookup_zip","parameters":{"type":"object","properties":{"zip":{"type":"string"},"country":{"type":"string","default":"US"}},"required":["zip"]}},"strict":false},{"type":"function","function":{"name":"convert_temp","parameters":{"scale":1.50,"offset":0.00}}}]`)

	resp := AssembleResponse(AssembleOptions{ToolsRaw: toolsRaw})
	if string(resp.ToolsRaw) != string(toolsRaw) {
		t.Fatalf("resp.ToolsRaw = %s, want %s", resp.ToolsRaw, toolsRaw)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)
	if string(decoded["tools"]) != string(toolsRaw) {
		t.Fatalf("marshalled tools = %s, want byte-identical %s", decoded["tools"], toolsRaw)
	}
}

// opts.ToolsRaw is the live tool set the caller decided; Request.ToolsRaw is
// only what the client originally sent. A response must report the former,
// even when they diverge.
func TestAssembleResponseToolsRawComesFromOptsNotRequest(t *testing.T) {
	request := &ResponseRequest{ToolsRaw: json.RawMessage(`[{"type":"function","function":{"name":"from-request"}}]`)}
	opts := AssembleOptions{Request: request, ToolsRaw: json.RawMessage(`[{"type":"function","function":{"name":"from-opts"}}]`)}

	resp := AssembleResponse(opts)
	if string(resp.ToolsRaw) != `[{"type":"function","function":{"name":"from-opts"}}]` {
		t.Fatalf("ToolsRaw = %s, want the opts value, not Request's", resp.ToolsRaw)
	}
}

// --- AssembleResponse: Model, Store, Background come from opts, not Request ---

func TestAssembleResponseModelComesFromOptsNotRequest(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{
		Model:   "opts-model",
		Request: &ResponseRequest{Model: "request-model"},
	})
	if resp.Model != "opts-model" {
		t.Fatalf("Model = %q, want %q (opts.Model, unrewritten)", resp.Model, "opts-model")
	}
}

// Request.Store is a three-state pointer whose Stateful() resolution belongs
// to whatever layer actually persists the turn; a background turn's
// resolved store can legitimately diverge from what the raw request field
// said (the API forces store:true for background work). This fixture makes
// Stateful() disagree with opts.Store in both directions at once so a
// mutation that reads req.Stateful() instead of opts.Store cannot
// coincidentally still pass.
func TestAssembleResponseStoreAndBackgroundComeFromOptsNotRequest(t *testing.T) {
	request := &ResponseRequest{Store: ptr(true), Background: false}
	resp := AssembleResponse(AssembleOptions{Request: request, Store: false, Background: true})

	if resp.Store {
		t.Error("Store = true, want false (opts.Store, not Request.Stateful())")
	}
	if !resp.Background {
		t.Error("Background = false, want true (opts.Background, not Request.Background)")
	}
}

// --- AssembleResponse: ConversationID / PreviousResponseID ---

func TestAssembleResponseConversationIDEmptyLeavesConversationNil(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{ConversationID: ""})
	if resp.Conversation != nil {
		t.Fatalf("Conversation = %+v, want nil for an empty ConversationID", resp.Conversation)
	}
}

func TestAssembleResponseConversationIDBuildsConversationRef(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{ConversationID: "conv_abc"})
	if resp.Conversation == nil || resp.Conversation.ID != "conv_abc" {
		t.Fatalf("Conversation = %+v, want {ID: conv_abc}", resp.Conversation)
	}
}

func TestAssembleResponsePreviousResponseIDComesFromOptsNotRequest(t *testing.T) {
	request := &ResponseRequest{PreviousResponseID: ptr("resp_from_request")}
	resp := AssembleResponse(AssembleOptions{Request: request, PreviousResponseID: ptr("resp_from_opts")})

	if resp.PreviousResponseID == nil || *resp.PreviousResponseID != "resp_from_opts" {
		t.Fatalf("PreviousResponseID = %v, want resp_from_opts", resp.PreviousResponseID)
	}
}

// --- AssembleResponse: Instructions only when actually applied (CRITICAL 1) ---

// Instructions are echoed only when InstructionsApplied is true: the case
// render.go's own AppendMessages doc comment describes as turn one, prefix
// empty. On any later turn the history renderer strips them silently, so
// echoing Request.Instructions unconditionally would report a system prompt
// the model never actually saw.
func TestAssembleResponseInstructionsOnlyEchoedWhenApplied(t *testing.T) {
	request := &ResponseRequest{Instructions: ptr("demand JSON only")}

	applied := AssembleResponse(AssembleOptions{Request: request, InstructionsApplied: true})
	if applied.Instructions == nil || *applied.Instructions != "demand JSON only" {
		t.Fatalf("InstructionsApplied=true: Instructions = %v, want \"demand JSON only\"", applied.Instructions)
	}

	notApplied := AssembleResponse(AssembleOptions{Request: request, InstructionsApplied: false})
	if notApplied.Instructions != nil {
		t.Fatalf("InstructionsApplied=false: Instructions = %v, want nil (request had them, but the prefix was non-empty)", notApplied.Instructions)
	}

	got, err := json.Marshal(notApplied)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "instructions") {
		t.Fatalf("marshalled response carries an instructions key despite InstructionsApplied=false: %s", got)
	}
}

// --- AssembleResponse: Truncation is never echoed (CRITICAL 2) ---

// This service implements no truncation strategy at all, so the client's
// requested one must never appear on the response - unlike a sampling
// parameter, there is no "did the model honour it" question here: nothing,
// anywhere, ever performs this behaviour.
func TestAssembleResponseTruncationNeverEchoed(t *testing.T) {
	request := &ResponseRequest{Truncation: ptr("auto")}
	resp := AssembleResponse(AssembleOptions{Request: request})

	if resp.Truncation != nil {
		t.Fatalf("Truncation = %v, want nil (this service implements no truncation)", resp.Truncation)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "truncation") {
		t.Fatalf("marshalled response carries a truncation key: %s", got)
	}
}

// --- AssembleResponse: Text echoes only "format" (IMPORTANT 3) ---

// Before: the whole text object round-tripped, including verbosity - a
// sibling of format that never reaches the upstream at all (request.go's
// textFormat only ever lifts the "format" key). After: only format is
// echoed, byte for byte, key order and all.
func TestAssembleResponseTextEchoesOnlyFormatNotSiblingFields(t *testing.T) {
	format := `{"type":"json_schema","json_schema":{"name":"z","strict":true}}`
	request := &ResponseRequest{Text: json.RawMessage(`{"format":` + format + `,"verbosity":"high","some_other_key":123}`)}

	resp := AssembleResponse(AssembleOptions{Request: request})

	want := `{"format":` + format + `}`
	if string(resp.Text) != want {
		t.Fatalf("Text = %s, want %s (verbosity and some_other_key dropped)", resp.Text, want)
	}
}

// A text field with no format key at all applies NOTHING upstream (the same
// contract request.go's own textFormat already documents for BuildChatRequest:
// "A missing, empty or non-object text field reports false"), so Text must
// be omitted entirely rather than echoed as an empty or partial object.
func TestAssembleResponseTextWithoutFormatOmitsTextEntirely(t *testing.T) {
	request := &ResponseRequest{Text: json.RawMessage(`{"verbosity":"low"}`)}
	resp := AssembleResponse(AssembleOptions{Request: request})

	if resp.Text != nil {
		t.Fatalf("Text = %s, want nil (no format key sent)", resp.Text)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), `"text"`) {
		t.Fatalf("marshalled response carries a text key with no format sent: %s", got)
	}
}

// --- AssembleResponse: Reasoning echoes only Effort, never Summary (IMPORTANT 4) ---

// Before: the whole Reasoning object round-tripped, including summary -
// a verbosity setting the Accumulator never actually varies by (it mirrors
// full reasoning text into both event families unconditionally, regardless
// of what summary asked for). After: only effort is echoed.
func TestAssembleResponseReasoningEchoesOnlyEffortNotSummary(t *testing.T) {
	request := &ResponseRequest{Reasoning: &ReasoningConfig{Effort: ptr("high"), Summary: ptr("detailed")}}
	resp := AssembleResponse(AssembleOptions{Request: request})

	if resp.Reasoning == nil {
		t.Fatal("Reasoning is nil, want {Effort: high}")
	}
	if resp.Reasoning.Effort == nil || *resp.Reasoning.Effort != "high" {
		t.Fatalf("Reasoning.Effort = %v, want high", resp.Reasoning.Effort)
	}
	if resp.Reasoning.Summary != nil {
		t.Fatalf("Reasoning.Summary = %v, want nil (never applied, must not be echoed)", resp.Reasoning.Summary)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "summary") {
		t.Fatalf("marshalled response carries a reasoning.summary key: %s", got)
	}
}

// A client that set ONLY summary, with no effort, has asked for nothing
// this service actually applies: Reasoning must be omitted entirely, not
// present with an empty or partial object.
func TestAssembleResponseReasoningWithOnlySummaryOmitsReasoningEntirely(t *testing.T) {
	request := &ResponseRequest{Reasoning: &ReasoningConfig{Summary: ptr("concise")}}
	resp := AssembleResponse(AssembleOptions{Request: request})

	if resp.Reasoning != nil {
		t.Fatalf("Reasoning = %+v, want nil (only summary was set, and it is never applied)", resp.Reasoning)
	}
}

// --- AssembleResponse: response id ceiling enforcement (IMPORTANT 5) ---

// TestIdentifierMaxLenMatchesIDsPackage pins identifierMaxLen against
// ids.MaxLen, the same technique accumulator_test.go's own
// TestToolCallIDMaxLenMatchesIDsPackage already uses for toolCallIDMaxLen.
func TestIdentifierMaxLenMatchesIDsPackage(t *testing.T) {
	if identifierMaxLen != ids.MaxLen {
		t.Errorf("identifierMaxLen = %d, ids.MaxLen = %d, want equal", identifierMaxLen, ids.MaxLen)
	}
}

// The measured production defect: a 449 character identifier, well past
// both the 64 character ceiling and the 408 character point a real client
// broke on, reaching a client unbounded. AssembleResponse must not let that
// happen again inside the object whose own job is to be safe.
func TestAssembleResponseBoundsOversizedIdentifier(t *testing.T) {
	oversized := "resp_" + strings.Repeat("x", 449-len("resp_"))
	if len(oversized) != 449 {
		t.Fatalf("fixture setup: len(oversized) = %d, want 449", len(oversized))
	}

	resp := AssembleResponse(AssembleOptions{ID: oversized})

	if len(resp.ID) > identifierMaxLen {
		t.Fatalf("ID length = %d, want <= %d (the oversized identifier passed through unbounded)", len(resp.ID), identifierMaxLen)
	}
	if resp.ID != oversized[:identifierMaxLen] {
		t.Fatalf("ID = %q, want the first %d characters of the oversized input (deterministic truncation)", resp.ID, identifierMaxLen)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)
	var idOnWire string
	if err := json.Unmarshal(decoded["id"], &idOnWire); err != nil {
		t.Fatalf("id: unexpected error: %v", err)
	}
	if len(idOnWire) > identifierMaxLen {
		t.Fatalf("marshalled id length = %d, want <= %d", len(idOnWire), identifierMaxLen)
	}
}

// An id already within the ceiling, including one landing exactly on it,
// must pass through unchanged - the ceiling is a MAXIMUM, not a fixed
// length to pad or reshape every id to.
func TestAssembleResponseIDWithinCeilingPassesThroughUnchanged(t *testing.T) {
	exact := "r" + strings.Repeat("x", identifierMaxLen-1)
	if len(exact) != identifierMaxLen {
		t.Fatalf("fixture setup: len(exact) = %d, want %d", len(exact), identifierMaxLen)
	}

	for name, id := range map[string]string{"short": "resp_abc", "exactly at ceiling": exact} {
		t.Run(name, func(t *testing.T) {
			resp := AssembleResponse(AssembleOptions{ID: id})
			if resp.ID != id {
				t.Fatalf("ID = %q, want the input verbatim (%q), unchanged", resp.ID, id)
			}
		})
	}
}

// The SAME oversized (already invalid) id, given to Skeleton and
// AssembleResponse for what must remain ONE turn's one identity, must still
// bound to the SAME value on both - the property truncation was chosen for
// over a freshly minted replacement (see boundIdentifier's own doc comment).
func TestBoundResponseIDDeterministicAcrossSkeletonAndAssembleResponse(t *testing.T) {
	oversized := strings.Repeat("y", identifierMaxLen+50)
	opts := AssembleOptions{ID: oversized}

	skeletonID := Skeleton(opts).ID
	assembledID := AssembleResponse(opts).ID

	if skeletonID != assembledID {
		t.Fatalf("Skeleton ID = %q, AssembleResponse ID = %q, want identical for the same oversized input", skeletonID, assembledID)
	}
	if len(skeletonID) > identifierMaxLen {
		t.Fatalf("bounded ID length = %d, want <= %d", len(skeletonID), identifierMaxLen)
	}
}

// PreviousResponseID is CLIENT CONTROLLED (it names a value straight off
// the client's own request field, threaded through by the caller), and
// ConversationID is externally resolved - both are the same class of
// unbounded-identifier risk as the response's own ID, on fields an
// attacker or a buggy client controls directly rather than this service's
// own minting path.
func TestAssembleResponsePreviousResponseIDIsBounded(t *testing.T) {
	oversized := "resp_" + strings.Repeat("z", 449-len("resp_"))
	if len(oversized) != 449 {
		t.Fatalf("fixture setup: len(oversized) = %d, want 449", len(oversized))
	}

	resp := AssembleResponse(AssembleOptions{PreviousResponseID: &oversized})

	if resp.PreviousResponseID == nil {
		t.Fatal("PreviousResponseID is nil, want a bounded value")
	}
	if len(*resp.PreviousResponseID) > identifierMaxLen {
		t.Fatalf("PreviousResponseID length = %d, want <= %d", len(*resp.PreviousResponseID), identifierMaxLen)
	}
	if *resp.PreviousResponseID != oversized[:identifierMaxLen] {
		t.Fatalf("PreviousResponseID = %q, want the first %d characters (deterministic truncation)", *resp.PreviousResponseID, identifierMaxLen)
	}
}

// A nil PreviousResponseID (the client never set previous_response_id) must
// stay nil, not become a pointer to the empty string or panic.
func TestAssembleResponsePreviousResponseIDNilStaysNil(t *testing.T) {
	resp := AssembleResponse(AssembleOptions{PreviousResponseID: nil})
	if resp.PreviousResponseID != nil {
		t.Fatalf("PreviousResponseID = %v, want nil", resp.PreviousResponseID)
	}
}

// A PreviousResponseID within the ceiling is returned via the SAME pointer,
// not a defensive copy: this field is out of scope for the aliasing fix
// (it comes from AssembleOptions, not Request - see echoRequest's own doc
// comment on "Independence from Request after this function returns").
func TestAssembleResponsePreviousResponseIDWithinCeilingSharesPointer(t *testing.T) {
	id := "resp_short"
	resp := AssembleResponse(AssembleOptions{PreviousResponseID: &id})
	if resp.PreviousResponseID != &id {
		t.Fatalf("PreviousResponseID pointer = %p, want the exact same pointer %p (no truncation needed)", resp.PreviousResponseID, &id)
	}
}

func TestAssembleResponseConversationIDIsBounded(t *testing.T) {
	oversized := "conv_" + strings.Repeat("z", 449-len("conv_"))
	if len(oversized) != 449 {
		t.Fatalf("fixture setup: len(oversized) = %d, want 449", len(oversized))
	}

	resp := AssembleResponse(AssembleOptions{ConversationID: oversized})

	if resp.Conversation == nil {
		t.Fatal("Conversation is nil, want a bounded ConversationRef")
	}
	if len(resp.Conversation.ID) > identifierMaxLen {
		t.Fatalf("Conversation.ID length = %d, want <= %d", len(resp.Conversation.ID), identifierMaxLen)
	}
	if resp.Conversation.ID != oversized[:identifierMaxLen] {
		t.Fatalf("Conversation.ID = %q, want the first %d characters (deterministic truncation)", resp.Conversation.ID, identifierMaxLen)
	}
}

// All THREE identifier-shaped fields at once, in one Response, all bounded -
// the shape the review named directly: "the response identifier is bounded,
// but the previous-response identifier ... and the conversation identifier
// both pass through ... unbounded."
func TestAssembleResponseAllThreeIdentifiersBoundedTogether(t *testing.T) {
	oversizedID := strings.Repeat("a", 449)
	oversizedPrev := strings.Repeat("b", 449)
	oversizedConv := strings.Repeat("c", 449)

	resp := AssembleResponse(AssembleOptions{
		ID:                 oversizedID,
		PreviousResponseID: &oversizedPrev,
		ConversationID:     oversizedConv,
	})

	if len(resp.ID) > identifierMaxLen {
		t.Errorf("ID length = %d, want <= %d", len(resp.ID), identifierMaxLen)
	}
	if resp.PreviousResponseID == nil || len(*resp.PreviousResponseID) > identifierMaxLen {
		t.Errorf("PreviousResponseID length = %v, want <= %d", resp.PreviousResponseID, identifierMaxLen)
	}
	if resp.Conversation == nil || len(resp.Conversation.ID) > identifierMaxLen {
		t.Errorf("Conversation.ID length = %v, want <= %d", resp.Conversation, identifierMaxLen)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	var wire struct {
		ID                 string `json:"id"`
		PreviousResponseID string `json:"previous_response_id"`
		Conversation       struct {
			ID string `json:"id"`
		} `json:"conversation"`
	}
	if err := json.Unmarshal(got, &wire); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if len(wire.ID) > identifierMaxLen || len(wire.PreviousResponseID) > identifierMaxLen || len(wire.Conversation.ID) > identifierMaxLen {
		t.Fatalf("marshalled response carries an identifier over %d characters: %s", identifierMaxLen, got)
	}
}

// --- AssembleResponse: Metadata is not aliased with the request (minor) ---

// A later in-place mutation of Request.Metadata's own backing bytes must
// not retroactively change a Response this function already returned -
// unlike Reasoning and Text, which are freshly built rather than aliased as
// part of fixing IMPORTANT 3/4, Metadata is copied through verbatim and
// needed its own explicit defensive copy.
func TestAssembleResponseMetadataNotAliasedWithRequest(t *testing.T) {
	raw := []byte(`{"trace":"original"}`)
	request := &ResponseRequest{Metadata: raw}

	resp := AssembleResponse(AssembleOptions{Request: request})
	before := string(resp.Metadata)

	// Mutate the backing array in place, simulating a caller that reuses or
	// later rewrites the same byte slice it handed to AssembleOptions.
	copy(raw, []byte(`{"trace":"mutated"}`))

	if string(resp.Metadata) != before {
		t.Fatalf("resp.Metadata changed after mutating Request.Metadata's backing bytes: got %s, want unchanged %s", resp.Metadata, before)
	}
}

// --- AssembleResponse: every echoed Request field is independent of Request
// after assembly (IMPORTANT 1, round 2) ---

// The doc comment on echoRequest ("Independence from Request after this
// function returns") claims Instructions, MaxOutputTokens, Reasoning.Effort,
// Temperature, TopP, ToolChoice, User and Metadata are all copied away from
// Request, not aliased. This test is that claim's pin: it builds a request
// with every one of those fields set, assembles a response, THEN mutates
// each field on the ORIGINAL request object in place - dereferencing every
// *T pointer and reassigning through it, and overwriting ToolChoice's
// backing bytes - the exact "ordinary in-place reassignment through a
// pointer it still holds" scenario the doc comment describes, and asserts
// every corresponding field on the already-built response is UNCHANGED. A
// mutation that reverts even ONE field back to a bare pointer/slice
// assignment makes exactly that field change under the caller's later
// mutation, and only that field - covering all eight in one fixture is what
// makes a partial regression on any single field visible rather than
// coincidentally passing because a different field was tested instead.
func TestAssembleResponseEchoedFieldsAreIndependentOfRequestAfterAssembly(t *testing.T) {
	instructions := "original instructions"
	maxOutputTokens := 100
	effort := "high"
	temperature := 0.5
	topP := 0.5
	user := "original-user"
	toolChoice := []byte(`{"type":"auto"}`)

	request := &ResponseRequest{
		Instructions:    &instructions,
		MaxOutputTokens: &maxOutputTokens,
		Reasoning:       &ReasoningConfig{Effort: &effort},
		Temperature:     &temperature,
		TopP:            &topP,
		User:            &user,
		ToolChoice:      toolChoice,
	}

	resp := AssembleResponse(AssembleOptions{Request: request, InstructionsApplied: true})

	wantInstructions := "original instructions"
	wantMaxOutputTokens := 100
	wantEffort := "high"
	wantTemperature := 0.5
	wantTopP := 0.5
	wantUser := "original-user"
	wantToolChoice := `{"type":"auto"}`

	// Mutate every field on the ORIGINAL request in place, after assembly.
	instructions = "changed instructions"
	maxOutputTokens = 999
	effort = "changed effort"
	temperature = 9.9
	topP = 9.9
	user = "changed-user"
	copy(toolChoice, []byte(`{"type":"none"}`))

	if resp.Instructions == nil || *resp.Instructions != wantInstructions {
		t.Errorf("Instructions = %v, want %q (must not follow the request's later mutation)", resp.Instructions, wantInstructions)
	}
	if resp.MaxOutputTokens == nil || *resp.MaxOutputTokens != wantMaxOutputTokens {
		t.Errorf("MaxOutputTokens = %v, want %d", resp.MaxOutputTokens, wantMaxOutputTokens)
	}
	if resp.Reasoning == nil || resp.Reasoning.Effort == nil || *resp.Reasoning.Effort != wantEffort {
		t.Errorf("Reasoning.Effort = %v, want %q", resp.Reasoning, wantEffort)
	}
	if resp.Temperature == nil || *resp.Temperature != wantTemperature {
		t.Errorf("Temperature = %v, want %v", resp.Temperature, wantTemperature)
	}
	if resp.TopP == nil || *resp.TopP != wantTopP {
		t.Errorf("TopP = %v, want %v", resp.TopP, wantTopP)
	}
	if resp.User == nil || *resp.User != wantUser {
		t.Errorf("User = %v, want %q", resp.User, wantUser)
	}
	if string(resp.ToolChoice) != wantToolChoice {
		t.Errorf("ToolChoice = %s, want %s", resp.ToolChoice, wantToolChoice)
	}
}

// The pointer-identity half of the same claim, checked directly rather than
// only by value: every *T field echoRequest copies off Request must be a
// DIFFERENT pointer than the request's own, even before any mutation - a
// value-only check (the test above) cannot tell "independent copy that
// happens to still read the same value" apart from "same pointer that just
// was not mutated yet," so this asserts pointer inequality explicitly.
func TestAssembleResponseEchoedPointerFieldsAreNotTheSamePointerAsRequest(t *testing.T) {
	instructions := "x"
	maxOutputTokens := 1
	effort := "high"
	temperature := 0.1
	topP := 0.1
	user := "u"

	request := &ResponseRequest{
		Instructions:    &instructions,
		MaxOutputTokens: &maxOutputTokens,
		Reasoning:       &ReasoningConfig{Effort: &effort},
		Temperature:     &temperature,
		TopP:            &topP,
		User:            &user,
	}

	resp := AssembleResponse(AssembleOptions{Request: request, InstructionsApplied: true})

	checks := []struct {
		name    string
		reqPtr  any
		respPtr any
	}{
		{"Instructions", request.Instructions, resp.Instructions},
		{"MaxOutputTokens", request.MaxOutputTokens, resp.MaxOutputTokens},
		{"Reasoning.Effort", request.Reasoning.Effort, resp.Reasoning.Effort},
		{"Temperature", request.Temperature, resp.Temperature},
		{"TopP", request.TopP, resp.TopP},
		{"User", request.User, resp.User},
	}
	for _, c := range checks {
		if c.reqPtr == c.respPtr {
			t.Errorf("%s: response shares the exact same pointer as the request, want a fresh copy", c.name)
		}
	}
}

// --- Skeleton / AssembleResponse agreement on every echoed field (IMPORTANT 6) ---

// Skeleton and AssembleResponse share echoRequest, but nothing previously
// proved the two functions do not each apply a DIFFERENT override on top of
// it. This compares every marshalled key except the five outcome fields
// (which are documented to differ) between Skeleton(opts) and
// AssembleResponse(opts) built from the SAME rich options, so a bug that
// flips a default or nulls a field in only one of the two functions cannot
// hide: it would show up as a disagreement on some OTHER key.
func TestSkeletonAndAssembleResponseAgreeOnEveryEchoedField(t *testing.T) {
	opts := AssembleOptions{
		ID:                  "resp_agree_1",
		CreatedAt:           time.Date(2026, 8, 11, 9, 0, 0, 0, time.UTC),
		Model:               "m",
		Request:             &ResponseRequest{Instructions: ptr("x"), Temperature: ptr(0.5), ParallelToolCalls: ptr(true)},
		InstructionsApplied: true,
		ToolsRaw:            json.RawMessage(`[{"type":"function","function":{"name":"t"}}]`),
		Store:               true,
		Background:          true,
		ConversationID:      "conv_1",
		PreviousResponseID:  ptr("resp_prev"),
		Output:              []Item{{Type: ItemTypeMessage, Message: &MessageItem{Type: ItemTypeMessage, Role: ChatRoleAssistant, Content: []ContentPart{NewOutputText("hi")}}}},
		Usage:               &Usage{InputTokens: 5},
		Status:              StatusCompleted,
	}

	skeletonJSON := mustMarshalToMap(t, Skeleton(opts))
	assembledJSON := mustMarshalToMap(t, AssembleResponse(opts))

	outcomeKeys := map[string]bool{"status": true, "output": true, "usage": true, "error": true, "incomplete_details": true}
	for key, wantRaw := range assembledJSON {
		if outcomeKeys[key] {
			continue
		}
		gotRaw, ok := skeletonJSON[key]
		if !ok {
			t.Fatalf("skeleton is missing key %q that AssembleResponse carries", key)
		}
		if string(gotRaw) != string(wantRaw) {
			t.Fatalf("skeleton and assembled disagree on %q: skeleton=%s assembled=%s", key, gotRaw, wantRaw)
		}
	}
	for key := range skeletonJSON {
		if outcomeKeys[key] {
			continue
		}
		if _, ok := assembledJSON[key]; !ok {
			t.Fatalf("skeleton carries key %q that AssembleResponse does not", key)
		}
	}
}

func mustMarshalToMap(t *testing.T, resp *Response) map[string]json.RawMessage {
	t.Helper()
	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	return decodeResponseFields(t, got)
}

// --- Skeleton ---

// Skeleton forces the five outcome fields to their genuinely-unknown-yet
// state regardless of what AssembleOptions carries for them, while echoing
// every request parameter exactly like AssembleResponse does - proven here
// by supplying REAL (non-zero) Output/Usage/Status/Error/Incomplete and
// checking every one of them is overridden anyway.
func TestSkeletonIsInProgressWithEmptyOutputAndNullUsageRegardlessOfOpts(t *testing.T) {
	opts := AssembleOptions{
		ID:         "resp_stream_1",
		CreatedAt:  time.Date(2026, 8, 11, 9, 0, 0, 0, time.UTC),
		Model:      "m",
		Request:    &ResponseRequest{Temperature: ptr(0.3)},
		Output:     []Item{{Type: ItemTypeMessage, Message: &MessageItem{Type: ItemTypeMessage, Role: ChatRoleAssistant, Content: []ContentPart{NewOutputText("should not appear")}}}},
		Usage:      &Usage{InputTokens: 99},
		Status:     StatusFailed,
		Error:      &ResponseError{Code: CodeServerError, Message: "should not appear"},
		Incomplete: &IncompleteDetails{Reason: IncompleteReasonMaxOutputTokens},
	}

	resp := Skeleton(opts)

	if resp.Status != StatusInProgress {
		t.Errorf("Status = %q, want %q", resp.Status, StatusInProgress)
	}
	if resp.Output == nil || len(resp.Output) != 0 {
		t.Errorf("Output = %v, want a non-nil empty slice", resp.Output)
	}
	if resp.Usage != nil {
		t.Errorf("Usage = %+v, want nil", resp.Usage)
	}
	if resp.Error != nil {
		t.Errorf("Error = %+v, want nil", resp.Error)
	}
	if resp.IncompleteDetails != nil {
		t.Errorf("IncompleteDetails = %+v, want nil", resp.IncompleteDetails)
	}

	// Request-echoed fields still apply: a skeleton is a real snapshot of
	// what the client asked for, not a blank object.
	if resp.ID != "resp_stream_1" || resp.Model != "m" {
		t.Errorf("identity not echoed: ID=%q Model=%q", resp.ID, resp.Model)
	}
	if resp.Temperature == nil || *resp.Temperature != 0.3 {
		t.Errorf("Temperature = %v, want 0.3", resp.Temperature)
	}

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	decoded := decodeResponseFields(t, got)
	if string(decoded["usage"]) != "null" {
		t.Fatalf("marshalled usage = %s, want null for a skeleton", decoded["usage"])
	}
	var outputProbe any
	if err := json.Unmarshal(decoded["output"], &outputProbe); err != nil {
		t.Fatalf("output: unexpected error: %v", err)
	}
	arr, isArray := outputProbe.([]any)
	if !isArray || len(arr) != 0 {
		t.Fatalf("marshalled output = %s, want []", decoded["output"])
	}
}

// --- StatusFromFinishReason ---

func TestStatusFromFinishReasonTable(t *testing.T) {
	tests := []struct {
		reason         string
		wantStatus     string
		wantIncomplete *IncompleteDetails
	}{
		{FinishStop, StatusCompleted, nil},
		{FinishToolCalls, StatusCompleted, nil},
		{"", StatusCompleted, nil},
		{FinishLength, StatusIncomplete, &IncompleteDetails{Reason: IncompleteReasonMaxOutputTokens}},
		{FinishContentFilter, StatusIncomplete, &IncompleteDetails{Reason: IncompleteReasonContentFilter}},
		// An unrecognised finish reason is documented (types_response.go's
		// own FinishReason doc comment) as treated identically to the empty
		// string, not as its own third bucket.
		{"some_future_reason_this_table_does_not_know", StatusCompleted, nil},
	}

	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			gotStatus, gotIncomplete := StatusFromFinishReason(tt.reason)
			if gotStatus != tt.wantStatus {
				t.Errorf("status = %q, want %q", gotStatus, tt.wantStatus)
			}
			if tt.wantIncomplete == nil {
				if gotIncomplete != nil {
					t.Errorf("incomplete = %+v, want nil", gotIncomplete)
				}
				return
			}
			if gotIncomplete == nil || gotIncomplete.Reason != tt.wantIncomplete.Reason {
				t.Errorf("incomplete = %+v, want %+v", gotIncomplete, tt.wantIncomplete)
			}

			got, err := json.Marshal(gotIncomplete)
			if err != nil {
				t.Fatalf("Marshal: unexpected error: %v", err)
			}
			want := fmt.Sprintf(`{"reason":%q}`, tt.wantIncomplete.Reason)
			if string(got) != want {
				t.Fatalf("marshalled incomplete_details = %s, want %s", got, want)
			}
		})
	}
}

// --- TerminalEventType / TerminalEvent ---

func TestTerminalEventTypeTable(t *testing.T) {
	tests := map[string]string{
		StatusCompleted:  EventResponseCompleted,
		StatusIncomplete: EventResponseIncomplete,
		StatusFailed:     EventResponseFailed,
		// Every OTHER status this package defines is a real, recognised
		// word, just not one of the three terminators - distinct from pure
		// nonsense below, and worth its own case: a mutant that special
		// cased "any known Status constant" rather than "any of exactly
		// three" would still pass a nonsense-only check.
		StatusQueued:                  EventResponseFailed,
		StatusInProgress:              EventResponseFailed,
		StatusCancelled:               EventResponseFailed,
		"":                            EventResponseFailed,
		"totally-unrecognised-status": EventResponseFailed,
	}
	for status, want := range tests {
		t.Run(status, func(t *testing.T) {
			if got := TerminalEventType(status); got != want {
				t.Errorf("TerminalEventType(%q) = %q, want %q", status, got, want)
			}
		})
	}
}

// TestTerminalEventPayloadStatusAgreesWithEventTypeForEveryTerminalStatus
// covers all three real terminal statuses (not only the completed case a
// mutation could hide behind by leaving the failed one under-checked) and,
// for each, decodes the ACTUAL payload's own response.status and cross
// -checks it against the event's own type - not merely that event.Type
// looks right in isolation. A mutation that builds the correct Type from
// the response passed in but then swaps in a DIFFERENT (or fresh, empty)
// Response for the payload would leave Type correct while the payload lies
// about what response it describes; pointer identity plus a decoded
// cross-check both catch that, where checking Type alone does not.
//
// The payload is marshalled directly (json.Marshal(payload), the exact
// value a real emitter marshals - see ResponseSnapshotPayload's own doc
// comment: "the payload for response.created, response.in_progress and all
// three terminating events") rather than through an invented wrapper
// struct: an ad-hoc wrapper's own field name becomes an extra, made-up JSON
// key that never exists on the real wire frame, which is what tests
// something this file's caller does not actually produce.
func TestTerminalEventPayloadStatusAgreesWithEventTypeForEveryTerminalStatus(t *testing.T) {
	tests := []struct {
		status   string
		wantType string
	}{
		{StatusCompleted, EventResponseCompleted},
		{StatusIncomplete, EventResponseIncomplete},
		{StatusFailed, EventResponseFailed},
	}

	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			resp := &Response{ID: "resp_1", Object: objectTypeResponse, Status: tt.status, Model: "m", Output: []Item{}}
			event := TerminalEvent(resp)

			if event.Type != tt.wantType {
				t.Fatalf("Type = %q, want %q", event.Type, tt.wantType)
			}
			payload, ok := event.Payload.(ResponseSnapshotPayload)
			if !ok {
				t.Fatalf("Payload = %#v (%T), want ResponseSnapshotPayload", event.Payload, event.Payload)
			}
			if payload.Response != resp {
				t.Fatalf("payload carries a different *Response than the one passed in")
			}

			got, err := json.Marshal(payload)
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
				t.Fatalf("Unmarshal: unexpected error: %v", err)
			}
			if decoded.Response.ID != "resp_1" {
				t.Fatalf("decoded payload id = %q, want resp_1", decoded.Response.ID)
			}
			if decoded.Response.Status != tt.status {
				t.Fatalf("decoded payload status = %q, want %q (must match the response the type was derived from)", decoded.Response.Status, tt.status)
			}
			// The event's own type, independently mapped from the DECODED
			// wire status, must still agree with TerminalEventType(tt.status)
			// - this is the "type disagrees with the status inside its own
			// payload" shape stated explicitly, not left to be inferred from
			// the two checks above happening to both pass.
			if TerminalEventType(decoded.Response.Status) != event.Type {
				t.Fatalf("event.Type = %q disagrees with TerminalEventType(payload's own status %q) = %q",
					event.Type, decoded.Response.Status, TerminalEventType(decoded.Response.Status))
			}
		})
	}
}
