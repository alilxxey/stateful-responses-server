package translate

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	reasoningsplit "github.com/stateful-responses/stateful-responses-server/internal/reasoning"
)

// --- fixtures specific to the non-streaming path ---

// syncMessage builds a ChatChunk shaped like a synchronous chat.completions
// response: Choices[0].Message set, Delta left nil. This is deliberately
// NOT deltaChunk/contentChunk (accumulator_test.go's own fixtures, which
// always populate Delta): TranslateCompletion's whole contract is that it
// reads Message, never Delta, so a fixture that could accidentally populate
// both would not exercise that.
func syncMessage(msg ChatMessage, finish string) *ChatChunk {
	return &ChatChunk{Choices: []ChatChoice{{Index: 0, Message: &msg, FinishReason: strptr(finish)}}}
}

// syncToolCall is one settled entry of a synchronous message's ToolCalls
// array: complete id, name and arguments, no Index (see completion.go's own
// doc comment on why a synchronous entry never carries one).
func syncToolCall(id, name, args string) ChatToolCall {
	return ChatToolCall{ID: id, Type: chatToolCallTypeFunction, Function: ChatToolFunction{Name: name, Arguments: args}}
}

func rawText(s string) json.RawMessage {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return b
}

func rawTextParts(parts ...string) json.RawMessage {
	type part struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	arr := make([]part, len(parts))
	for i, p := range parts {
		arr[i] = part{Type: "text", Text: p}
	}
	b, err := json.Marshal(arr)
	if err != nil {
		panic(err)
	}
	return b
}

// streamResult drives a fresh streaming Accumulator through chunks, closes
// it with the given finish reason and usage, and reports the same four
// facts TranslateCompletion reports for a synchronous call — Items(),
// Usage(), and (status, incomplete) derived through the identical
// StatusFromFinishReason(FinishReason()) call TranslateCompletion itself
// makes — so a cross-path test can compare like for like.
func streamResult(t *testing.T, mode string, mint func(string) string, chunks []*ChatChunk, finish string, usage *ChatUsage) ([]Item, *Usage, string, *IncompleteDetails) {
	t.Helper()
	acc := NewAccumulator(AccumulatorOptions{ReasoningMode: mode, MintID: mint})
	for i, c := range chunks {
		if _, err := acc.Ingest(c); err != nil {
			t.Fatalf("stream Ingest %d: unexpected error: %v", i, err)
		}
	}

	fin := &ChatChunk{}
	if finish != "" {
		fin.Choices = []ChatChoice{{Index: 0, Delta: &ChatDelta{}, FinishReason: strptr(finish)}}
	}
	if usage != nil {
		fin.Usage = usage
	}
	if _, err := acc.Ingest(fin); err != nil {
		t.Fatalf("stream finish Ingest: unexpected error: %v", err)
	}
	if _, err := acc.Close(); err != nil {
		t.Fatalf("stream Close: unexpected error: %v", err)
	}

	streamUsage := acc.Usage()
	if streamUsage == nil {
		streamUsage = UsageFromChat(nil)
	}
	status, incomplete := StatusFromFinishReason(acc.FinishReason())
	return acc.Items(), streamUsage, status, incomplete
}

// assertResultsIdentical compares two CompletionResult-shaped answers on
// every field a client can observe: the whole Output payload (not just item
// count or a few fields — see the task's own test-quality bar), the whole
// Usage value, and the response-level completeness. This is the assertion
// the cross-path tests below all funnel through, so "streaming and
// non-streaming agree" is checked the same, strict way every time.
func assertResultsIdentical(t *testing.T, got, want CompletionResult) {
	t.Helper()
	gotOut, err := json.Marshal(got.Output)
	if err != nil {
		t.Fatalf("marshal got.Output: %v", err)
	}
	wantOut, err := json.Marshal(want.Output)
	if err != nil {
		t.Fatalf("marshal want.Output: %v", err)
	}
	if string(gotOut) != string(wantOut) {
		t.Errorf("Output =\n%s\nwant\n%s", gotOut, wantOut)
	}

	if got.Usage == nil || want.Usage == nil {
		t.Fatalf("Usage: got %v, want %v (neither may be nil)", got.Usage, want.Usage)
	}
	if *got.Usage != *want.Usage {
		t.Errorf("Usage = %+v, want %+v", *got.Usage, *want.Usage)
	}

	if got.Status != want.Status {
		t.Errorf("Status = %q, want %q", got.Status, want.Status)
	}
	gotInc, _ := json.Marshal(got.Incomplete)
	wantInc, _ := json.Marshal(want.Incomplete)
	if string(gotInc) != string(wantInc) {
		t.Errorf("Incomplete = %s, want %s", gotInc, wantInc)
	}
}

// --- required scenario 1: order and tool-call status ---

func TestTranslateCompletionOrdersReasoningMessageCallsWithCompletedToolStatus(t *testing.T) {
	msg := ChatMessage{
		Content:          rawText("The weather is sunny."),
		ReasoningContent: "Because the forecast says so.",
		ToolCalls: []ChatToolCall{
			syncToolCall("call_a", "get_weather", `{"city":"Paris"}`),
			syncToolCall("call_b", "get_time", `{"city":"Paris"}`),
		},
	}

	mint := testMint()
	result, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mint})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	// wantMint is a SEPARATE, freshly zeroed counter, called in the exact
	// order production code mints ids in (reasoning, message, call_a's
	// item, call_b's item): see completion.go's own "item order is fixed"
	// section. Building the expectation this way, then comparing full JSON,
	// checks the WHOLE payload rather than a handful of fields.
	wantMint := testMint()
	want := []Item{
		{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{
			Type:    ItemTypeReasoning,
			ID:      wantMint(reasoningItemPrefix),
			Status:  ItemStatusCompleted,
			Summary: []SummaryPart{{Type: PartTypeSummaryText, Text: "Because the forecast says so."}},
			Content: []ReasoningText{{Type: PartTypeReasoningText, Text: "Because the forecast says so."}},
		}},
		{Type: ItemTypeMessage, Message: &MessageItem{
			Type:    ItemTypeMessage,
			ID:      wantMint(messageItemPrefix),
			Role:    ChatRoleAssistant,
			Status:  ItemStatusCompleted,
			Content: []ContentPart{NewOutputText("The weather is sunny.")},
		}},
		{Type: ItemTypeFunctionCall, FunctionCall: &FunctionCallItem{
			Type: ItemTypeFunctionCall, ID: wantMint(functionCallItemPrefix), CallID: "call_a",
			Name: "get_weather", Arguments: `{"city":"Paris"}`, Status: ItemStatusCompleted,
		}},
		{Type: ItemTypeFunctionCall, FunctionCall: &FunctionCallItem{
			Type: ItemTypeFunctionCall, ID: wantMint(functionCallItemPrefix), CallID: "call_b",
			Name: "get_time", Arguments: `{"city":"Paris"}`, Status: ItemStatusCompleted,
		}},
	}

	gotJSON, err := json.Marshal(result.Output)
	if err != nil {
		t.Fatalf("marshal result.Output: %v", err)
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal want: %v", err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("Output =\n%s\nwant\n%s", gotJSON, wantJSON)
	}
}

// --- required scenario 2: length finish, reasoning only ---

func TestTranslateCompletionLengthFinishWithOnlyReasoningYieldsOneIncompleteItemAndNonNilUsage(t *testing.T) {
	msg := ChatMessage{ReasoningContent: "Thinking about it without ever finishing"}

	result, err := TranslateCompletion(syncMessage(msg, FinishLength), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	if len(result.Output) != 1 {
		t.Fatalf("len(Output) = %d, want 1 (no synthesised empty message)", len(result.Output))
	}
	if result.Output[0].Reasoning == nil {
		t.Fatalf("Output[0] = %+v, want a reasoning item", result.Output[0])
	}
	if result.Output[0].Reasoning.Status != ItemStatusIncomplete {
		t.Errorf("reasoning item status = %q, want %q", result.Output[0].Reasoning.Status, ItemStatusIncomplete)
	}
	if got := result.Output[0].Reasoning.Content[0].Text; got != "Thinking about it without ever finishing" {
		t.Errorf("reasoning text = %q", got)
	}

	if result.Usage == nil {
		t.Fatalf("Usage is nil, want a non-nil zero-valued Usage (upstream sent none)")
	}
	if *result.Usage != (Usage{}) {
		t.Errorf("Usage = %+v, want the zero value", *result.Usage)
	}

	if result.Status != StatusIncomplete {
		t.Errorf("Status = %q, want %q", result.Status, StatusIncomplete)
	}
	if result.Incomplete == nil || result.Incomplete.Reason != IncompleteReasonMaxOutputTokens {
		t.Errorf("Incomplete = %+v, want reason %q", result.Incomplete, IncompleteReasonMaxOutputTokens)
	}
}

// --- required scenario 3: inline-think extraction ---

func TestTranslateCompletionInlineThinkExtractsThinkingLeavesAnswerVisible(t *testing.T) {
	msg := ChatMessage{Content: rawText("<think>Because X.</think>The answer is 4.")}

	result, err := TranslateCompletion(syncMessage(msg, FinishStop), AccumulatorOptions{ReasoningMode: "inline_think", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	if len(result.Output) != 2 {
		t.Fatalf("len(Output) = %d, want 2 (reasoning, message)", len(result.Output))
	}
	if result.Output[0].Reasoning == nil || result.Output[0].Reasoning.Content[0].Text != "Because X." {
		t.Errorf("Output[0] = %+v, want reasoning %q", result.Output[0], "Because X.")
	}
	if result.Output[0].Reasoning.Status != ItemStatusCompleted {
		t.Errorf("reasoning status = %q, want %q", result.Output[0].Reasoning.Status, ItemStatusCompleted)
	}
	if result.Output[1].Message == nil || result.Output[1].Message.Content[0].Text != "The answer is 4." {
		t.Errorf("Output[1] = %+v, want message %q", result.Output[1], "The answer is 4.")
	}
	if result.Output[1].Message.Status != ItemStatusCompleted {
		t.Errorf("message status = %q, want %q", result.Output[1].Message.Status, ItemStatusCompleted)
	}

	if result.Status != StatusCompleted || result.Incomplete != nil {
		t.Errorf("Status/Incomplete = %q/%v, want %q/nil", result.Status, result.Incomplete, StatusCompleted)
	}
}

// --- completionText: string and array-of-parts shapes ---

func TestCompletionTextFlattensStringAndArrayShapes(t *testing.T) {
	cases := []struct {
		name string
		raw  json.RawMessage
		want string
	}{
		{"bare string", rawText("hello"), "hello"},
		{"array of parts", rawTextParts("hel", "lo"), "hello"},
		{"nil", nil, ""},
		{"empty string literal", json.RawMessage(`""`), ""},
		// json.RawMessage("null") is the ACTUAL wire shape, not the Go nil
		// case above: encoding/json calls RawMessage.UnmarshalJSON with the
		// literal 4 bytes "null" whenever the JSON key is present with a
		// null value, which real tool-call-only completions send for
		// content. See completionText's own doc comment.
		{"json null literal", json.RawMessage(`null`), ""},
		{"json null literal with whitespace", json.RawMessage(" null \n"), ""},
		{"malformed object", json.RawMessage(`{not json`), ""},
		{"malformed array", json.RawMessage(`[{"text": "a"`), ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := completionText(c.raw); got != c.want {
				t.Errorf("completionText(%s) = %q, want %q", c.raw, got, c.want)
			}
		})
	}
}

// --- missing call id ---

func TestTranslateCompletionMintsCallIDWhenMissing(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{
		{Type: chatToolCallTypeFunction, Function: ChatToolFunction{Name: "noop", Arguments: "{}"}},
	}}

	result, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 1 || result.Output[0].FunctionCall == nil {
		t.Fatalf("Output = %+v, want exactly one function_call item", result.Output)
	}
	fc := result.Output[0].FunctionCall
	if !strings.HasPrefix(fc.CallID, toolCallIDPrefix) {
		t.Errorf("CallID = %q, want a minted %q-prefixed id", fc.CallID, toolCallIDPrefix)
	}
	if fc.CallID == fc.ID {
		t.Errorf("CallID and ID both = %q, want two independently minted ids", fc.CallID)
	}
}

// --- usage: seeded default vs upstream-provided ---

func TestTranslateCompletionUsagePresentOverridesSeededDefault(t *testing.T) {
	chunk := syncMessage(ChatMessage{Content: rawText("Hi.")}, FinishStop)
	chunk.Usage = &ChatUsage{
		PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15,
		PromptTokensDetails:     &ChatPromptTokensDetails{CachedTokens: 2},
		CompletionTokensDetails: &ChatCompletionTokensDetails{ReasoningTokens: 1},
	}

	result, err := TranslateCompletion(chunk, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	want := Usage{
		InputTokens: 10, InputTokensDetails: InputTokensDetails{CachedTokens: 2},
		OutputTokens: 5, OutputTokensDetails: OutputTokensDetails{ReasoningTokens: 1},
		TotalTokens: 15,
	}
	if *result.Usage != want {
		t.Errorf("Usage = %+v, want %+v", *result.Usage, want)
	}
}

// --- degenerate inputs never panic ---

// TestTranslateCompletionNilChunkProducesFailedStatus was originally written
// to assert StatusCompleted for a nil chunk. That pinned WRONG behaviour: a
// nil chunk is upstream failing to reply at all, not a turn that legitimately
// said nothing, and a client acting on "completed" would render silence as a
// successful, empty answer instead of retrying. See completion.go's own
// "Malformed input" section.
func TestTranslateCompletionNilChunkProducesFailedStatus(t *testing.T) {
	result, err := TranslateCompletion(nil, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 0 {
		t.Errorf("Output = %+v, want empty", result.Output)
	}
	if result.Usage == nil || *result.Usage != (Usage{}) {
		t.Errorf("Usage = %v, want a non-nil zero value", result.Usage)
	}
	if result.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", result.Status, StatusFailed)
	}
	if result.Incomplete != nil {
		t.Errorf("Incomplete = %+v, want nil", result.Incomplete)
	}
}

func TestTranslateCompletionNoChoicesProducesFailedStatus(t *testing.T) {
	result, err := TranslateCompletion(&ChatChunk{}, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 0 {
		t.Errorf("Output = %+v, want empty", result.Output)
	}
	if result.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", result.Status, StatusFailed)
	}
}

// TestTranslateCompletionAbortedGenerationCapturesUsageBeforeChoicesGuard
// covers the real wire shape an aborted generation returns upstream: an
// empty choices array alongside a populated usage object the caller is
// still billed for (see completion.go's own "Malformed input" section).
// Usage must reflect the real numbers even though there is nothing to
// translate into output items.
func TestTranslateCompletionAbortedGenerationCapturesUsageBeforeChoicesGuard(t *testing.T) {
	chunk := &ChatChunk{
		Choices: nil,
		Usage: &ChatUsage{
			PromptTokens: 128, CompletionTokens: 0, TotalTokens: 128,
			PromptTokensDetails: &ChatPromptTokensDetails{CachedTokens: 64},
		},
	}

	result, err := TranslateCompletion(chunk, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	if len(result.Output) != 0 {
		t.Fatalf("Output = %+v, want empty (upstream returned no choices)", result.Output)
	}
	want := Usage{
		InputTokens: 128, InputTokensDetails: InputTokensDetails{CachedTokens: 64},
		OutputTokens: 0, TotalTokens: 128,
	}
	if result.Usage == nil || *result.Usage != want {
		t.Errorf("Usage = %v, want %+v (the accounting must see the real token count even though nothing was generated)", result.Usage, want)
	}
	if result.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", result.Status, StatusFailed)
	}
}

// --- cross-path: the central requirement ---

// TestCrossPathPlainTextIdenticalToStreaming feeds the identical plain text
// through TranslateCompletion whole and through the streaming Accumulator in
// arbitrary, uneven pieces, and requires byte-identical results: a client
// that only flips the stream flag must see the same item.
func TestCrossPathPlainTextIdenticalToStreaming(t *testing.T) {
	full := "The weather in Paris is sunny today, with a light breeze."

	mintSync := testMint()
	syncRes, err := TranslateCompletion(
		syncMessage(ChatMessage{Content: rawText(full)}, FinishStop),
		AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync},
	)
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	var chunks []*ChatChunk
	for i := 0; i < len(full); i += 7 {
		end := i + 7
		if end > len(full) {
			end = len(full)
		}
		chunks = append(chunks, contentChunk(full[i:end]))
	}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishStop, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})
}

// TestCrossPathReasoningFieldPlusTextIdenticalToStreaming delivers the
// reasoning field and the visible content as TWO SEPARATE streaming chunks
// (field first, matching the ordinary "the model thinks, then answers"
// shape reasoning_content field mode is actually deployed under — see
// project history), and requires the same result TranslateCompletion's one
// combined call produces.
func TestCrossPathReasoningFieldPlusTextIdenticalToStreaming(t *testing.T) {
	reasoningText := "Step one, then step two, then the conclusion."
	answer := "The result is 42."

	mintSync := testMint()
	syncRes, err := TranslateCompletion(
		syncMessage(ChatMessage{Content: rawText(answer), ReasoningContent: reasoningText}, FinishStop),
		AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync},
	)
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	chunks := []*ChatChunk{reasoningFieldChunk(reasoningText), contentChunk(answer)}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishStop, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})
}

// TestCrossPathParallelToolCallsIdenticalToStreaming covers a turn whose
// only output is tool calls (no reasoning, no message — a legitimate shape,
// see completion.go and the accumulator doc comment), with two calls that
// must keep their own identity rather than merge (see completion.go's own
// "tool call indices" section).
func TestCrossPathParallelToolCallsIdenticalToStreaming(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{
		syncToolCall("call_a", "get_weather", `{"city":"Paris"}`),
		syncToolCall("call_b", "get_time", `{"tz":"CET"}`),
	}}

	mintSync := testMint()
	syncRes, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	chunks := []*ChatChunk{
		toolCallChunk(0, "call_a", "get_weather", `{"city":"Paris"}`),
		toolCallChunk(1, "call_b", "get_time", `{"tz":"CET"}`),
	}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishToolCalls, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})

	if len(syncRes.Output) != 2 {
		t.Fatalf("len(Output) = %d, want 2 (call_a, call_b — no phantom message)", len(syncRes.Output))
	}
}

// TestCrossPathLengthTruncatedReasoningOnlyIdenticalToStreaming covers a
// thinking model that hits its output cap before ever answering: a normal
// outcome (see the task's own measured facts), not an error.
func TestCrossPathLengthTruncatedReasoningOnlyIdenticalToStreaming(t *testing.T) {
	reasoningText := "Working through the problem step by step without ever reaching an answer"

	mintSync := testMint()
	syncRes, err := TranslateCompletion(
		syncMessage(ChatMessage{ReasoningContent: reasoningText}, FinishLength),
		AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync},
	)
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	chunks := []*ChatChunk{reasoningFieldChunk(reasoningText)}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishLength, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})

	if len(syncRes.Output) != 1 || syncRes.Output[0].Reasoning.Status != ItemStatusIncomplete {
		t.Fatalf("Output = %+v, want exactly one incomplete reasoning item", syncRes.Output)
	}
}

// TestSyncPathCollapsesTextBeforeAMarkerWhereStreamingWouldNot pins the one
// documented, unavoidable divergence between the two paths (see
// completion.go's own "Where the two paths cannot agree" section): a
// synchronous completion has no record of when any byte arrived, so prose
// preceding an inline marker cannot be told apart from marker-leading
// content the way genuinely chunked streaming can. This is not a bug to
// fix — fixing it would require inventing timing information a synchronous
// response never had — so this test PINS the divergence rather than
// asserting the two paths agree.
func TestSyncPathCollapsesTextBeforeAMarkerWhereStreamingWouldNot(t *testing.T) {
	full := "before<think>THINKING</think>after"

	syncRes, err := TranslateCompletion(
		syncMessage(ChatMessage{Content: rawText(full)}, FinishStop),
		AccumulatorOptions{ReasoningMode: "inline_think", MintID: testMint()},
	)
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	// Genuine streaming of the identical text, delivered so each piece
	// stays within one span: TestCoarseVsMiddleVsByteByByteInterleaveProducesIdenticalItems
	// already proves this reproduces the same 3-item result at any chunk
	// granularity, coarse or byte-by-byte.
	chunks := []*ChatChunk{contentChunk("before"), contentChunk("<think>THINKING</think>"), contentChunk("after")}
	streamItems, _, _, _ := streamResult(t, "inline_think", testMint(), chunks, FinishStop, nil)

	if len(streamItems) != 3 {
		t.Fatalf("streamed len(Items) = %d, want 3 (message/before, reasoning/THINKING, message/after)", len(streamItems))
	}
	if streamItems[0].Message == nil || streamItems[0].Message.Content[0].Text != "before" {
		t.Fatalf("streamed Items[0] = %+v, want message %q", streamItems[0], "before")
	}
	if streamItems[2].Message == nil || streamItems[2].Message.Content[0].Text != "after" {
		t.Fatalf("streamed Items[2] = %+v, want message %q", streamItems[2], "after")
	}

	if len(syncRes.Output) != 2 {
		t.Fatalf("sync len(Output) = %d, want 2 (reasoning/THINKING, message/beforeafter) -- the documented divergence", len(syncRes.Output))
	}
	if syncRes.Output[0].Reasoning == nil || syncRes.Output[0].Reasoning.Content[0].Text != "THINKING" {
		t.Errorf("sync Output[0] = %+v, want reasoning %q routed first", syncRes.Output[0], "THINKING")
	}
	if syncRes.Output[1].Message == nil || syncRes.Output[1].Message.Content[0].Text != "beforeafter" {
		t.Errorf("sync Output[1] = %+v, want message %q (before+after merged: no timing info to keep them apart)", syncRes.Output[1], "beforeafter")
	}
}

// --- fix round 1: reasoning dialect ---

// TestTranslateCompletionCarriesAlternateReasoningSpellingThrough is the
// direct, single-path pin for the CRITICAL fix: ChatMessage.Reasoning (the
// alternate dialect spelling, mirroring ChatDelta.Reasoning) must reach the
// output even when ReasoningContent is empty. An earlier version of this
// function read only ReasoningContent, silently dropping thinking sent
// under the other spelling with no error anywhere to notice by.
func TestTranslateCompletionCarriesAlternateReasoningSpellingThrough(t *testing.T) {
	msg := ChatMessage{Content: rawText("The result is 7."), Reasoning: "3 plus 4 equals 7."}

	result, err := TranslateCompletion(syncMessage(msg, FinishStop), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 2 {
		t.Fatalf("len(Output) = %d, want 2 (reasoning, message)", len(result.Output))
	}
	if result.Output[0].Reasoning == nil || result.Output[0].Reasoning.Content[0].Text != "3 plus 4 equals 7." {
		t.Errorf("Output[0] = %+v, want reasoning %q", result.Output[0], "3 plus 4 equals 7.")
	}
	if result.Output[1].Message == nil || result.Output[1].Message.Content[0].Text != "The result is 7." {
		t.Errorf("Output[1] = %+v, want message %q", result.Output[1], "The result is 7.")
	}
}

// TestCrossPathAlternateReasoningSpellingIdenticalToStreaming is the
// required cross-path proof for the CRITICAL fix: the same completion,
// expressed under the OTHER reasoning dialect, must still translate
// identically to how genuine streaming under that same dialect would.
func TestCrossPathAlternateReasoningSpellingIdenticalToStreaming(t *testing.T) {
	reasoningText := "Checking the calendar for next Tuesday."
	answer := "Next Tuesday is the 18th."

	mintSync := testMint()
	syncRes, err := TranslateCompletion(
		syncMessage(ChatMessage{Content: rawText(answer), Reasoning: reasoningText}, FinishStop),
		AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync},
	)
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	// The streaming fixture uses ChatDelta.Reasoning (deltaChunk with
	// Reasoning set), NOT reasoningFieldChunk (which sets ReasoningContent)
	// — the other half of the same dialect pair.
	chunks := []*ChatChunk{deltaChunk(ChatDelta{Reasoning: strptr(reasoningText)}), contentChunk(answer)}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishStop, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})

	if len(syncRes.Output) != 2 || syncRes.Output[0].Reasoning == nil {
		t.Fatalf("Output = %+v, want [reasoning, message]", syncRes.Output)
	}
}

// TestChatMessageReasoningFieldPositionedLastPreservesExistingPrefixBytes
// pins that adding ChatMessage.Reasoning did not move any EXISTING field's
// position in the JSON this struct renders for the stored prefix (see that
// struct's own byte-order warning): a message shaped exactly like
// RenderMessages has always produced one, with the new field simply never
// set, must still marshal to the identical bytes it did before this field
// existed.
func TestChatMessageReasoningFieldPositionedLastPreservesExistingPrefixBytes(t *testing.T) {
	m := ChatMessage{Role: ChatRoleAssistant, ReasoningContent: "because", Content: rawText("answer")}
	got, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"role":"assistant","content":"answer","reasoning_content":"because"}`
	if string(got) != want {
		t.Errorf("marshal = %s, want %s (adding Reasoning must not reorder or newly-emit existing fields)", got, want)
	}
}

// --- fix round 1: the divergence claim, corrected and pinned ---

// TestReasoningAutoModeStillScansContentForMarkersEvenWithFieldPresent pins
// the fact completion.go's "Where the two paths cannot agree" section now
// rests its corrected claim on: ModeAuto does not skip scanning content for
// inline markers just because the dedicated reasoning field is ALSO
// non-empty. Only ModeContentField ever skips the scan entirely. Per
// CROSS-FILE JUSTIFICATIONS, a limitation resting on another file's
// behaviour must pin that behaviour rather than merely assert it — this is
// that pin, checked directly against the reasoning package.
func TestReasoningAutoModeStillScansContentForMarkersEvenWithFieldPresent(t *testing.T) {
	s := reasoningsplit.NewSplitter(reasoningsplit.ModeAuto)
	got := s.Split("before<think>X</think>after", "field-reasoning")
	want := reasoningsplit.Delta{Content: "beforeafter", Reasoning: "field-reasoningX"}
	if got != want {
		t.Errorf("Split(mode=auto, field set) = %+v, want %+v (Auto must still scan content for markers even when a dedicated field is also present)", got, want)
	}
}

// --- fix round 1: single-delivery invariant ---

// TestTranslateCompletionCallsIngestExactlyOnce pins the claim the whole
// design rests on: the accumulator's rules apply "for free" only because
// TranslateCompletion hands the WHOLE message to Ingest in a single call. A
// mutation that split this into two or more Ingest calls could silently
// change item order (see completion.go's ROUTING ORDER dependency) without
// changing item COUNT, so counting via OnChunkCPU — which the accumulator
// fires exactly once per Ingest call — is what actually pins "exactly one",
// not merely "produces the same items in this one fixture".
func TestTranslateCompletionCallsIngestExactlyOnce(t *testing.T) {
	calls := 0
	msg := ChatMessage{Content: rawText("answer"), ReasoningContent: "thinking", ToolCalls: []ChatToolCall{
		syncToolCall("call_a", "noop", "{}"),
	}}
	_, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
		OnChunkCPU:    func(time.Duration) { calls++ },
	})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if calls != 1 {
		t.Errorf("Ingest was invoked %d times, want exactly 1", calls)
	}
}

// --- fix round 1: three or more parallel calls ---

// TestTranslateCompletionThreeParallelToolCallsEachKeepOwnIdentity closes a
// fixture-too-tidy gap: every prior test used exactly two calls, which a
// synthetic index stamped modulo two would still pass (0, 1 are unique for
// n=2). A third call exposes that class of bug: index 2 must not collide
// with either of the first two.
func TestTranslateCompletionThreeParallelToolCallsEachKeepOwnIdentity(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{
		syncToolCall("call_a", "get_weather", `{"city":"Paris"}`),
		syncToolCall("call_b", "get_time", `{"tz":"CET"}`),
		syncToolCall("call_c", "get_news", `{"topic":"tech"}`),
	}}

	result, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 3 {
		t.Fatalf("len(Output) = %d, want 3 (call_a, call_b, call_c, no merging)", len(result.Output))
	}
	wantCallIDs := []string{"call_a", "call_b", "call_c"}
	wantArgs := []string{`{"city":"Paris"}`, `{"tz":"CET"}`, `{"topic":"tech"}`}
	for i, item := range result.Output {
		if item.FunctionCall == nil {
			t.Fatalf("Output[%d] = %+v, want a function_call item", i, item)
		}
		if item.FunctionCall.CallID != wantCallIDs[i] {
			t.Errorf("Output[%d].CallID = %q, want %q", i, item.FunctionCall.CallID, wantCallIDs[i])
		}
		if item.FunctionCall.Arguments != wantArgs[i] {
			t.Errorf("Output[%d].Arguments = %q, want %q (a collision would concatenate a neighbour's arguments in)", i, item.FunctionCall.Arguments, wantArgs[i])
		}
	}
}

// TestCrossPathThreeParallelToolCallsIdenticalToStreaming is the cross-path
// counterpart at the same call count.
func TestCrossPathThreeParallelToolCallsIdenticalToStreaming(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{
		syncToolCall("call_a", "get_weather", `{"city":"Paris"}`),
		syncToolCall("call_b", "get_time", `{"tz":"CET"}`),
		syncToolCall("call_c", "get_news", `{"topic":"tech"}`),
	}}

	mintSync := testMint()
	syncRes, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	chunks := []*ChatChunk{
		toolCallChunk(0, "call_a", "get_weather", `{"city":"Paris"}`),
		toolCallChunk(1, "call_b", "get_time", `{"tz":"CET"}`),
		toolCallChunk(2, "call_c", "get_news", `{"topic":"tech"}`),
	}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishToolCalls, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})
}

// --- fix round 1: null content wire shape ---

// TestTranslateCompletionNullContentWireShapeProducesNoPhantomMessage
// decodes the ACTUAL wire bytes a real tool-call completion sends —
// "content": null, not an absent key and not Go's nil — through
// json.Unmarshal into ChatChoice, end to end through TranslateCompletion.
// completionText's own table test only ever constructed a RawMessage value
// directly; this proves the real decode path produces the same 4-byte
// "null" literal and that it still yields no phantom message item.
func TestTranslateCompletionNullContentWireShapeProducesNoPhantomMessage(t *testing.T) {
	raw := []byte(`{
		"index": 0,
		"message": {
			"role": "assistant",
			"content": null,
			"tool_calls": [{"id": "call_a", "type": "function", "function": {"name": "get_weather", "arguments": "{}"}}]
		},
		"finish_reason": "tool_calls"
	}`)
	var choice ChatChoice
	if err := json.Unmarshal(raw, &choice); err != nil {
		t.Fatalf("unmarshal choice: %v", err)
	}
	if string(choice.Message.Content) != "null" {
		t.Fatalf("decoded Content = %q, want the literal wire bytes %q", choice.Message.Content, "null")
	}

	result, err := TranslateCompletion(&ChatChunk{Choices: []ChatChoice{choice}}, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 1 || result.Output[0].FunctionCall == nil {
		t.Fatalf("Output = %+v, want exactly one function_call item, no phantom empty message from a JSON null content", result.Output)
	}
}

// --- fix round 1: tool calls must not override a length finish ---

// TestTranslateCompletionLengthFinishMarksToolCallsIncompleteNotReasoningOrMessage
// covers the full turn shape: reasoning, message AND tool calls together,
// truncated (finish=length) while emitting the tool call's arguments. Only
// the calls — the LAST kind opened, per completion.go's fixed order — may
// end up incomplete; reasoning and the message closed via a mid-turn kind
// transition and must stay completed, exactly mirroring what Close() does
// for genuine streaming (see accumulator.go's CLOSING THE STREAM section).
func TestTranslateCompletionLengthFinishMarksToolCallsIncompleteNotReasoningOrMessage(t *testing.T) {
	msg := ChatMessage{
		Content:          rawText("Let me check that for you."),
		ReasoningContent: "The user wants the weather.",
		ToolCalls: []ChatToolCall{
			syncToolCall("call_a", "get_weather", `{"city":"Par`), // truncated mid-argument
			syncToolCall("call_b", "get_time", `{"tz":"CE`),       // truncated mid-argument
		},
	}

	result, err := TranslateCompletion(syncMessage(msg, FinishLength), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 4 {
		t.Fatalf("len(Output) = %d, want 4 (reasoning, message, call_a, call_b)", len(result.Output))
	}
	if result.Output[0].Reasoning == nil || result.Output[0].Reasoning.Status != ItemStatusCompleted {
		t.Errorf("Output[0] = %+v, want a COMPLETED reasoning item (closed by a mid-turn transition, not by Close)", result.Output[0])
	}
	if result.Output[1].Message == nil || result.Output[1].Message.Status != ItemStatusCompleted {
		t.Errorf("Output[1] = %+v, want a COMPLETED message item", result.Output[1])
	}
	for i := 2; i < 4; i++ {
		fc := result.Output[i].FunctionCall
		if fc == nil || fc.Status != ItemStatusIncomplete {
			t.Errorf("Output[%d] = %+v, want an INCOMPLETE function_call item: truncated arguments reported completed would never trigger a client retry", i, result.Output[i])
		}
	}

	if result.Status != StatusIncomplete || result.Incomplete == nil || result.Incomplete.Reason != IncompleteReasonMaxOutputTokens {
		t.Errorf("Status/Incomplete = %q/%v, want %q/%q", result.Status, result.Incomplete, StatusIncomplete, IncompleteReasonMaxOutputTokens)
	}
}

// TestCrossPathLengthTruncatedToolCallIdenticalToStreaming is the cross-path
// counterpart: a single call truncated mid-argument under finish=length.
func TestCrossPathLengthTruncatedToolCallIdenticalToStreaming(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{syncToolCall("call_a", "get_weather", `{"city":"Par`)}}

	mintSync := testMint()
	syncRes, err := TranslateCompletion(syncMessage(msg, FinishLength), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: mintSync})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}

	chunks := []*ChatChunk{toolCallChunk(0, "call_a", "get_weather", `{"city":"Par`)}
	mintStream := testMint()
	items, usage, status, incomplete := streamResult(t, "reasoning_content", mintStream, chunks, FinishLength, nil)

	assertResultsIdentical(t, syncRes, CompletionResult{Output: items, Usage: usage, Status: status, Incomplete: incomplete})

	if len(syncRes.Output) != 1 || syncRes.Output[0].FunctionCall.Status != ItemStatusIncomplete {
		t.Fatalf("Output = %+v, want exactly one incomplete function_call item", syncRes.Output)
	}
}

// --- fix round 1: refusal, the declared (not fixed) limitation ---

// TestChatMessageHasNoRefusalField mirrors accumulator_test.go's
// TestChatDeltaHasNoRefusalField exactly, for the THIRD instance of the
// same premise: this project has now hit the invisible-thinking/invisible-
// content failure class enough times that every place a limitation rests on
// a field's absence must pin that absence, per CROSS-FILE JUSTIFICATIONS.
func TestChatMessageHasNoRefusalField(t *testing.T) {
	typ := reflect.TypeOf(ChatMessage{})
	for i := 0; i < typ.NumField(); i++ {
		name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
		if name == "refusal" {
			t.Fatalf("ChatMessage gained a %q field: completion.go's own REFUSAL section argues from its absence and must be revisited now that the premise no longer holds", name)
		}
	}
}

// TestTranslateCompletionRefusalOnlyMessageProducesNoItemsDeclaredLimitation
// pins the CURRENT, limited behaviour completion.go's own REFUSAL section
// declares: a real wire body whose whole answer is a refusal (content
// empty, a "refusal" field this layer has nowhere to decode into) produces
// zero output items today. This is a declared gap, not a silently accepted
// one — see the doc comment for what a real fix needs to touch.
func TestTranslateCompletionRefusalOnlyMessageProducesNoItemsDeclaredLimitation(t *testing.T) {
	raw := []byte(`{
		"index": 0,
		"message": {"role": "assistant", "content": null, "refusal": "I can't help with that request."},
		"finish_reason": "stop"
	}`)
	var choice ChatChoice
	if err := json.Unmarshal(raw, &choice); err != nil {
		t.Fatalf("unmarshal choice: %v", err)
	}

	result, err := TranslateCompletion(&ChatChunk{Choices: []ChatChoice{choice}}, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 0 {
		t.Errorf("Output = %+v, want empty (declared limitation: ChatMessage has no refusal field to decode into, see completion.go's REFUSAL section) -- if this now carries the refusal text, update this test AND the doc comment together", result.Output)
	}
	if result.Status != StatusCompleted {
		t.Errorf("Status = %q, want %q", result.Status, StatusCompleted)
	}
}

// --- fix round 1: tool call type is not read downstream ---

// TestTranslateCompletionNonFunctionToolTypeStillBecomesFunctionCallDeclaredLimitation
// pins the other declared limitation completion.go's "Tool call indices"
// section now states explicitly: a tool call's wire Type is never read by
// anything this package does with it (streamed or synchronous), so a
// non-"function" type still becomes a function_call item, silently, the
// same stance render.go's own chatToolCallTypeFunction comment already
// takes for the replay direction.
func TestTranslateCompletionNonFunctionToolTypeStillBecomesFunctionCallDeclaredLimitation(t *testing.T) {
	msg := ChatMessage{ToolCalls: []ChatToolCall{
		{ID: "call_a", Type: "custom", Function: ChatToolFunction{Name: "run_shell", Arguments: "{}"}},
	}}

	result, err := TranslateCompletion(syncMessage(msg, FinishToolCalls), AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 1 || result.Output[0].FunctionCall == nil {
		t.Fatalf("Output = %+v, want exactly one function_call item even for a non-function wire type", result.Output)
	}
	if result.Output[0].Type != ItemTypeFunctionCall {
		t.Errorf("Output[0].Type = %q, want %q (declared limitation: Type is never read)", result.Output[0].Type, ItemTypeFunctionCall)
	}
}
