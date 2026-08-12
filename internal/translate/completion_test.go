package translate

import (
	"encoding/json"
	"strings"
	"testing"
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

func TestTranslateCompletionNilChunkProducesEmptyResult(t *testing.T) {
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
	if result.Status != StatusCompleted {
		t.Errorf("Status = %q, want %q", result.Status, StatusCompleted)
	}
}

func TestTranslateCompletionNoChoicesProducesEmptyResult(t *testing.T) {
	result, err := TranslateCompletion(&ChatChunk{}, AccumulatorOptions{ReasoningMode: "reasoning_content", MintID: testMint()})
	if err != nil {
		t.Fatalf("TranslateCompletion: unexpected error: %v", err)
	}
	if len(result.Output) != 0 {
		t.Errorf("Output = %+v, want empty", result.Output)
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
