package translate

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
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
		ID:                 "resp_test123",
		CreatedAt:          created,
		Model:              "resolved-model",
		Request:            request,
		ToolsRaw:           json.RawMessage(`[{"type":"function","function":{"name":"live-tool"}}]`),
		Store:              false,
		Background:         true,
		ConversationID:     "conv_resolved",
		PreviousResponseID: ptr("resp_prev_resolved"),
		Output:             []Item{outputItem},
		Usage:              usage,
		Status:             StatusCompleted,
	}

	resp := AssembleResponse(opts)

	got, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	want := fmt.Sprintf(`{"id":"resp_test123","object":"response","created_at":%d,"status":"completed",`+
		`"background":true,"error":null,"incomplete_details":null,"instructions":"be concise",`+
		`"max_output_tokens":500,"model":"resolved-model",`+
		`"output":[{"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hi","annotations":[]}]}],`+
		`"parallel_tool_calls":false,"previous_response_id":"resp_prev_resolved","conversation":{"id":"conv_resolved"},`+
		`"reasoning":{"effort":"high","summary":"detailed"},"store":false,"temperature":0.65,`+
		`"text":{"format":{"type":"text"},"verbosity":"low"},`+
		`"tool_choice":{"type":"function","function":{"name":"z"}},`+
		`"tools":[{"type":"function","function":{"name":"live-tool"}}],`+
		`"top_p":0.42,"truncation":"auto",`+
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

	var usageProbe struct {
		InputTokens        *int `json:"input_tokens"`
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

func TestTerminalEventCarriesResponseSnapshotPayload(t *testing.T) {
	resp := &Response{ID: "resp_1", Object: objectTypeResponse, Status: StatusCompleted, Model: "m", Output: []Item{}}
	event := TerminalEvent(resp)

	if event.Type != EventResponseCompleted {
		t.Errorf("Type = %q, want %q", event.Type, EventResponseCompleted)
	}
	payload, ok := event.Payload.(ResponseSnapshotPayload)
	if !ok {
		t.Fatalf("Payload = %#v (%T), want ResponseSnapshotPayload", event.Payload, event.Payload)
	}
	if payload.Response != resp {
		t.Fatalf("payload carries a different *Response than the one passed in")
	}

	got, err := json.Marshal(struct {
		Type    string `json:"type"`
		Payload ResponseSnapshotPayload
	}{event.Type, payload})
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	var probe struct {
		Type    string `json:"type"`
		Payload struct {
			Response struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"response"`
		} `json:"Payload"`
	}
	if err := json.Unmarshal(got, &probe); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if probe.Payload.Response.ID != "resp_1" || probe.Payload.Response.Status != "completed" {
		t.Fatalf("decoded event = %+v, want id resp_1 / status completed", probe)
	}
}

// TerminalEvent for a failed response, following the same status ->
// terminator table.
func TestTerminalEventFailedStatusUsesResponseFailed(t *testing.T) {
	resp := &Response{ID: "resp_2", Object: objectTypeResponse, Status: StatusFailed, Model: "m", Output: []Item{}}
	if got := TerminalEvent(resp).Type; got != EventResponseFailed {
		t.Fatalf("Type = %q, want %q", got, EventResponseFailed)
	}
}
