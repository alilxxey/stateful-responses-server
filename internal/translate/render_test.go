package translate

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"testing"
)

// Test constructors. hist, msg, reasoning, call and callOut are reused
// verbatim by later tasks that build the same kind of history fixture
// against a real stored conversation.

func hist(responseID string, origin int16, seq int32, item Item) HistoryItem {
	return HistoryItem{ResponseID: responseID, Origin: origin, Seq: seq, Item: item}
}

func msg(role, text string) Item {
	var part ContentPart
	if role == ChatRoleAssistant {
		part = NewOutputText(text)
	} else {
		part = NewInputText(text)
	}
	return Item{Type: ItemTypeMessage, Message: &MessageItem{Role: role, Content: []ContentPart{part}}}
}

func reasoning(text string) Item {
	return Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{
		Content: []ReasoningText{{Type: PartTypeReasoningText, Text: text}},
	}}
}

func call(callID, name, arguments string) Item {
	return Item{Type: ItemTypeFunctionCall, FunctionCall: &FunctionCallItem{
		CallID: callID, Name: name, Arguments: arguments,
	}}
}

func callOut(callID, output string) Item {
	return Item{Type: ItemTypeFunctionCallOutput, FunctionCallOutput: &FunctionCallOutputItem{
		CallID: callID, Output: output,
	}}
}

// mustItem decodes raw JSON into an Item, for building fixtures whose shape
// this layer does not model (an mcp_call, say) the same way a real client's
// request would arrive: through Item.UnmarshalJSON, not a hand-built struct
// literal that could accidentally set Type without going through the
// routing logic at all.
func mustItem(t *testing.T, raw string) Item {
	t.Helper()
	var item Item
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		t.Fatalf("mustItem(%s): unexpected error: %v", raw, err)
	}
	return item
}

func marshalOne(t *testing.T, m ChatMessage) string {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	return string(b)
}

func TestParallelToolResultsRenderConsecutivelyInCallOrder(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "checking weather")),
		hist("resp_1", 1, 0, reasoning("thinking about two cities")),
		hist("resp_1", 1, 1, call("call_a", "get_weather", `{"city":"nyc"}`)),
		hist("resp_1", 1, 2, call("call_b", "get_weather", `{"city":"sf"}`)),
		hist("resp_1", 1, 3, callOut("call_a", "72F")),
		hist("resp_1", 1, 4, callOut("call_b", "61F")),
	}

	got := RenderMessages(items, RenderOptions{})
	if len(got) != 4 {
		t.Fatalf("len(got) = %d, want 4: %+v", len(got), got)
	}

	wantRoles := []string{ChatRoleUser, ChatRoleAssistant, ChatRoleTool, ChatRoleTool}
	for i, want := range wantRoles {
		if got[i].Role != want {
			t.Errorf("got[%d].Role = %q, want %q", i, got[i].Role, want)
		}
	}

	// The assistant turn: reasoning and both tool calls collapsed into one
	// message, calls kept in call order, arguments carried through
	// unreformatted, and no content key at all since no assistant text
	// arrived. A byte comparison catches a swapped call order or a
	// reformatted/reordered arguments string that a per-field presence
	// check would miss entirely.
	wantAssistant := `{"role":"assistant","reasoning_content":"thinking about two cities","tool_calls":[{"id":"call_a","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"nyc\"}"}},{"id":"call_b","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"sf\"}"}}]}`
	if got := marshalOne(t, got[1]); got != wantAssistant {
		t.Fatalf("assistant message mismatch:\n got  %s\n want %s", got, wantAssistant)
	}

	// Nothing may sit between the two tool results: they must be the next
	// two messages, in call order, each carrying its own call's id.
	wantToolA := `{"role":"tool","content":"72F","tool_call_id":"call_a"}`
	if got := marshalOne(t, got[2]); got != wantToolA {
		t.Fatalf("first tool result mismatch:\n got  %s\n want %s", got, wantToolA)
	}
	wantToolB := `{"role":"tool","content":"61F","tool_call_id":"call_b"}`
	if got := marshalOne(t, got[3]); got != wantToolB {
		t.Fatalf("second tool result mismatch:\n got  %s\n want %s", got, wantToolB)
	}
}

func TestInstructionsBecomeALeadingSystemMessageAndDeveloperIsSystem(t *testing.T) {
	instructions := "be terse"
	opts := RenderOptions{Instructions: &instructions}
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleDeveloper, "internal dev note")),
		hist("resp_1", 0, 1, msg(ChatRoleUser, "hello")),
	}

	got := RenderMessages(items, opts)
	if len(got) != 3 {
		t.Fatalf("len(got) = %d, want 3: %+v", len(got), got)
	}

	gotJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	// Instructions lead, ahead of the developer item, which itself lands as
	// role "system" on the wire rather than "developer": checking the raw
	// role string, not just that a message occupies that slot.
	want := `[{"role":"system","content":"be terse"},{"role":"system","content":"internal dev note"},{"role":"user","content":"hello"}]`
	if string(gotJSON) != want {
		t.Fatalf("render mismatch:\n got  %s\n want %s", gotJSON, want)
	}
}

func TestUnknownRolesAndItemsAreDroppedAndCounted(t *testing.T) {
	var unknownRoles, unknownItems []string
	opts := RenderOptions{
		OnUnknownRole: func(role string) { unknownRoles = append(unknownRoles, role) },
		OnUnknownItem: func(kind string) { unknownItems = append(unknownItems, kind) },
	}

	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "hello")),
		hist("resp_1", 0, 1, msg("critic", "nitpick")),
		hist("resp_1", 0, 2, mustItem(t, `{"type":"mcp_call","id":"mcp_1"}`)),
	}

	got := RenderMessages(items, opts)
	if len(got) != 1 {
		t.Fatalf("len(got) = %d, want 1: %+v", len(got), got)
	}
	wantSurvivor := `{"role":"user","content":"hello"}`
	if got := marshalOne(t, got[0]); got != wantSurvivor {
		t.Fatalf("surviving message mismatch:\n got  %s\n want %s", got, wantSurvivor)
	}

	if len(unknownRoles) != 1 || unknownRoles[0] != "critic" {
		t.Fatalf("OnUnknownRole = %v, want [critic]", unknownRoles)
	}
	if len(unknownItems) != 1 || unknownItems[0] != "mcp_call" {
		t.Fatalf("OnUnknownItem = %v, want [mcp_call]", unknownItems)
	}
}

func TestPromptHashIgnoresAssistantWhitespaceButRenderingKeepsIt(t *testing.T) {
	padded := RenderMessages([]HistoryItem{hist("resp_1", 1, 0, msg(ChatRoleAssistant, "  answer  "))}, RenderOptions{})
	clean := RenderMessages([]HistoryItem{hist("resp_1", 1, 0, msg(ChatRoleAssistant, "answer"))}, RenderOptions{})

	paddedJSON, err := MarshalMessages(padded)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	cleanJSON, err := MarshalMessages(clean)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}

	wantPadded := `[{"role":"assistant","content":"  answer  "}]`
	if string(paddedJSON) != wantPadded {
		t.Fatalf("rendered content lost its padding:\n got  %s\n want %s", paddedJSON, wantPadded)
	}
	if bytes.Equal(paddedJSON, cleanJSON) {
		t.Fatalf("padded and clean renders must differ, both were %s", paddedJSON)
	}

	hashPadded := PromptHash(padded)
	hashClean := PromptHash(clean)
	if len(hashPadded) != sha256.Size {
		t.Fatalf("len(PromptHash) = %d, want %d", len(hashPadded), sha256.Size)
	}
	if !bytes.Equal(hashPadded, hashClean) {
		t.Fatalf("hash must ignore assistant whitespace: padded=%x clean=%x", hashPadded, hashClean)
	}

	// Guard against a PromptHash that ignores its input outright: a
	// genuinely different message array must not collide.
	other := PromptHash([]ChatMessage{{Role: ChatRoleUser, Content: json.RawMessage(`"totally different"`)}})
	if bytes.Equal(hashPadded, other) {
		t.Fatalf("hash of an unrelated message array collided with padded/clean: %x", hashPadded)
	}
}

// TestRenderMessagesIsByteDeterministicAcrossRuns guards the property the
// whole prompt-hash mechanism exists for: rendering the same conversation
// twice must produce identical bytes, not just structurally equal messages,
// since a byte that moves sends the request to a cold upstream worker.
func TestRenderMessagesIsByteDeterministicAcrossRuns(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "hi")),
		hist("resp_1", 1, 0, reasoning("thinking")),
		hist("resp_1", 1, 1, call("call_a", "lookup", `{"q":"x"}`)),
		hist("resp_1", 1, 2, msg(ChatRoleAssistant, "done")),
	}

	first, err := MarshalMessages(RenderMessages(items, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	second, err := MarshalMessages(RenderMessages(items, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("rendering the same items twice produced different bytes:\n1st %s\n2nd %s", first, second)
	}
}

// TestAppendMessagesFromSnapshotMatchesFromScratchByteForByte is the other
// half of the same determinism property: rendering a conversation from a
// snapshot plus a delta must produce bytes identical to rendering it from
// scratch, or a prefix-cache lookup keyed on one would silently miss the
// other.
func TestAppendMessagesFromSnapshotMatchesFromScratchByteForByte(t *testing.T) {
	turn1 := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "first question")),
		hist("resp_1", 1, 0, msg(ChatRoleAssistant, "first answer")),
	}
	turn2 := []HistoryItem{
		hist("resp_2", 0, 0, msg(ChatRoleUser, "second question")),
		hist("resp_2", 1, 0, reasoning("thinking again")),
		hist("resp_2", 1, 1, call("call_x", "lookup", `{"q":"y"}`)),
		hist("resp_2", 1, 2, callOut("call_x", "42")),
		hist("resp_2", 1, 3, msg(ChatRoleAssistant, "second answer")),
	}

	allItems := append(append([]HistoryItem{}, turn1...), turn2...)
	fromScratch, err := MarshalMessages(RenderMessages(allItems, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}

	snapshot := RenderMessages(turn1, RenderOptions{})
	fromSnapshot, err := MarshalMessages(AppendMessages(snapshot, turn2, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}

	if !bytes.Equal(fromScratch, fromSnapshot) {
		t.Fatalf("snapshot+delta rendering diverged from from-scratch rendering:\nscratch  %s\nsnapshot %s", fromScratch, fromSnapshot)
	}
}

// TestAppendMessagesHonoursInstructionsOnlyWhenPrefixIsEmpty pins the
// corrected contract from fix round 1: AppendMessages renders Instructions
// when given an EMPTY prefix, because that is turn one of a conversation
// and there is nowhere else for a leading system message to come from, and
// strips Instructions once prefix is non-empty, because a follow-up turn's
// prefix already carries that leading message from whichever earlier call
// rendered turn one. (An earlier version of this test asserted the
// opposite — that AppendMessages always strips Instructions — which pinned
// a real defect: turn one of every conversation reached the model with no
// system message at all. Fix round 1 corrected both the code and this
// test.)
func TestAppendMessagesHonoursInstructionsOnlyWhenPrefixIsEmpty(t *testing.T) {
	instructions := "leading instructions"
	opts := RenderOptions{Instructions: &instructions}
	items := []HistoryItem{hist("resp_1", 0, 0, msg(ChatRoleUser, "hi"))}

	gotFirstTurn, err := MarshalMessages(AppendMessages(nil, items, opts))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	wantFirstTurn := `[{"role":"system","content":"leading instructions"},{"role":"user","content":"hi"}]`
	if string(gotFirstTurn) != wantFirstTurn {
		t.Fatalf("AppendMessages dropped instructions on an empty (turn one) prefix:\n got  %s\n want %s", gotFirstTurn, wantFirstTurn)
	}

	prefix := []ChatMessage{{Role: ChatRoleSystem, Content: json.RawMessage(`"leading instructions"`)}}
	gotFollowUp, err := MarshalMessages(AppendMessages(prefix, items, opts))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	wantFollowUp := `[{"role":"system","content":"leading instructions"},{"role":"user","content":"hi"}]`
	if string(gotFollowUp) != wantFollowUp {
		t.Fatalf("AppendMessages mismatch on a non-empty (follow-up) prefix:\n got  %s\n want %s", gotFollowUp, wantFollowUp)
	}

	// The point of the second call: instructions must not be rendered a
	// second time into the appended part. A byte-equality check alone
	// cannot tell "rendered once, in prefix" apart from "rendered twice,
	// coincidentally identical text", so count system messages directly.
	var decoded []ChatMessage
	if err := json.Unmarshal(gotFollowUp, &decoded); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	systemCount := 0
	for _, m := range decoded {
		if m.Role == ChatRoleSystem {
			systemCount++
		}
	}
	if systemCount != 1 {
		t.Fatalf("system message count = %d, want 1 (instructions must not be re-rendered onto a non-empty prefix): %s", systemCount, gotFollowUp)
	}
}

// TestFunctionCallArgumentsAndOutputCarryVerbatimBytes targets the "never
// round trip through a map" rule directly: the arguments string is chosen
// to break under any decode-reencode step three different ways at once (key
// order, a trailing zero, a number past float64's exact integer range), so
// a rendering that decoded it into a map before re-emitting it would fail
// this even if every other test in this file still passed.
func TestFunctionCallArgumentsAndOutputCarryVerbatimBytes(t *testing.T) {
	tricky := `{"b":1,"a":2.50,"nested":{"z":1,"a":2},"big":9007199254740993}`
	items := []HistoryItem{
		hist("resp_1", 1, 0, call("call_1", "compute", tricky)),
		hist("resp_1", 1, 1, callOut("call_1", tricky)),
	}

	got := RenderMessages(items, RenderOptions{})
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2: %+v", len(got), got)
	}

	if len(got[0].ToolCalls) != 1 {
		t.Fatalf("assistant message carries %d tool calls, want 1", len(got[0].ToolCalls))
	}
	if gotArgs := got[0].ToolCalls[0].Function.Arguments; gotArgs != tricky {
		t.Fatalf("Arguments = %q, want %q (verbatim, not reformatted)", gotArgs, tricky)
	}

	var gotOutput string
	if err := json.Unmarshal(got[1].Content, &gotOutput); err != nil {
		t.Fatalf("Unmarshal tool content: unexpected error: %v", err)
	}
	if gotOutput != tricky {
		t.Fatalf("tool content = %q, want %q (verbatim, not reformatted)", gotOutput, tricky)
	}
}

// TestReasoningInterleavedInToolRunDoesNotSplitTheRun is fix round 1's
// Critical 1: a reasoning item replayed out of order, landing between two
// function_call_output items of the same run, must not interrupt that run.
// Matching is positional, so splitting the run would count the second tool
// result against the wrong call.
func TestReasoningInterleavedInToolRunDoesNotSplitTheRun(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 1, 0, call("call_a", "lookup", `{"q":"a"}`)),
		hist("resp_1", 1, 1, call("call_b", "lookup", `{"q":"b"}`)),
		hist("resp_1", 1, 2, callOut("call_a", "result-a")),
		hist("resp_1", 1, 3, reasoning("stray thought")),
		hist("resp_1", 1, 4, callOut("call_b", "result-b")),
	}

	got := RenderMessages(items, RenderOptions{})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	t.Logf("rendered: %s", gotJSON)

	if len(got) != 4 {
		t.Fatalf("len(got) = %d, want 4: %s", len(got), gotJSON)
	}
	wantRoles := []string{ChatRoleAssistant, ChatRoleTool, ChatRoleTool, ChatRoleAssistant}
	for i, want := range wantRoles {
		if got[i].Role != want {
			t.Errorf("got[%d].Role = %q, want %q", i, got[i].Role, want)
		}
	}

	// The run is intact (tool(a) immediately followed by tool(b), each
	// carrying its own call's id) and the stray reasoning became its own
	// trailing assistant turn instead of splitting the run or vanishing.
	want := `[{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"a\"}"}},{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{\"q\":\"b\"}"}}]},{"role":"tool","content":"result-a","tool_call_id":"call_a"},{"role":"tool","content":"result-b","tool_call_id":"call_b"},{"role":"assistant","reasoning_content":"stray thought"}]`
	if string(gotJSON) != want {
		t.Fatalf("rendering mismatch:\n got  %s\n want %s", gotJSON, want)
	}
}

// TestSummaryOnlyReasoningEmitsNoPhantomAssistantMessage is fix round 1's
// Critical 2: a reasoning item that carries only a Summary and no Content
// text — the standard shape when the upstream engine does not expose its
// raw thinking — must not, by itself, produce an assistant message. Doing
// so would put a content-free {"role":"assistant"} turn into the prompt,
// shifting every byte after it for no reason the model ever produced.
func TestSummaryOnlyReasoningEmitsNoPhantomAssistantMessage(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "question")),
		hist("resp_1", 1, 0, Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{
			Summary: []SummaryPart{{Type: PartTypeSummaryText, Text: "thought about it"}},
		}}),
		hist("resp_2", 0, 0, msg(ChatRoleUser, "follow up")),
	}

	got := RenderMessages(items, RenderOptions{})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	t.Logf("rendered: %s", gotJSON)

	want := `[{"role":"user","content":"question"},{"role":"user","content":"follow up"}]`
	if string(gotJSON) != want {
		t.Fatalf("summary-only reasoning produced a phantom assistant message:\n got  %s\n want %s", gotJSON, want)
	}
}

// TestIncompleteToolRunAtEndOfInputStillRendersHeldBackItems covers the
// fallback the run-integrity fix needed: out_b never arrives, so the run
// call_a/call_b started can never complete. The reasoning item held back
// waiting for it must still render once input runs out, rather than being
// silently discarded.
func TestIncompleteToolRunAtEndOfInputStillRendersHeldBackItems(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 1, 0, call("call_a", "lookup", `{}`)),
		hist("resp_1", 1, 1, call("call_b", "lookup", `{}`)),
		hist("resp_1", 1, 2, callOut("call_a", "a-out")),
		hist("resp_1", 1, 3, reasoning("dangling thought")),
	}

	got := RenderMessages(items, RenderOptions{})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	want := `[{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}},{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","content":"a-out","tool_call_id":"call_a"},{"role":"assistant","reasoning_content":"dangling thought"}]`
	if string(gotJSON) != want {
		t.Fatalf("incomplete run mismatch:\n got  %s\n want %s", gotJSON, want)
	}
}

// TestPromptHashTrimsAssistantContentEvenAlongsideToolCalls is fix round
// 1's Important 4a: an assistant message carrying both padded text and
// tool_calls must still have its content trimmed for the hash. No fixture
// before this test combined the two on one message, so a mutation that
// skipped the trim whenever tool_calls was also present went uncaught.
func TestPromptHashTrimsAssistantContentEvenAlongsideToolCalls(t *testing.T) {
	build := func(text string) []ChatMessage {
		return RenderMessages([]HistoryItem{
			hist("resp_1", 1, 0, call("call_a", "lookup", `{}`)),
			hist("resp_1", 1, 1, msg(ChatRoleAssistant, text)),
		}, RenderOptions{})
	}
	padded := build("  answer  ")
	clean := build("answer")

	if len(padded) != 1 || len(padded[0].ToolCalls) != 1 {
		t.Fatalf("fixture invalid, expected one merged assistant message carrying one tool call: %+v", padded)
	}

	if bytes.Equal(mustMarshalMessages(t, padded), mustMarshalMessages(t, clean)) {
		t.Fatalf("padded and clean renders must differ in bytes to make this test meaningful")
	}
	hashPadded := PromptHash(padded)
	hashClean := PromptHash(clean)
	if !bytes.Equal(hashPadded, hashClean) {
		t.Fatalf("hash must still trim assistant content when the same message also carries tool_calls: padded=%x clean=%x", hashPadded, hashClean)
	}
}

// TestPromptHashDoesNotTrimNonAssistantRoles is fix round 1's Important 4b,
// the dangerous direction: the chat template never strips a user message's
// whitespace, so trimming it here would make two prompts the model
// genuinely sees differently hash as identical, silently disabling the
// determinism check PromptHash exists to provide.
func TestPromptHashDoesNotTrimNonAssistantRoles(t *testing.T) {
	padded := RenderMessages([]HistoryItem{hist("resp_1", 0, 0, msg(ChatRoleUser, "  hello  "))}, RenderOptions{})
	clean := RenderMessages([]HistoryItem{hist("resp_1", 0, 0, msg(ChatRoleUser, "hello"))}, RenderOptions{})

	hashPadded := PromptHash(padded)
	hashClean := PromptHash(clean)
	if bytes.Equal(hashPadded, hashClean) {
		t.Fatalf("hash must not trim a user message's whitespace, but padded and clean user prompts both hashed to %x", hashPadded)
	}
}

// TestWhitespaceOnlyAssistantMessageRendersAsNothing is fix round 1's
// Important 5: the template strips leading/trailing whitespace off
// assistant content and renders whitespace-only content as nothing at all.
// RenderMessages implements that at render time (not just in the hash): a
// whitespace-only assistant message with nothing else in its turn produces
// no ChatMessage, the same as if it had never arrived.
func TestWhitespaceOnlyAssistantMessageRendersAsNothing(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "question")),
		hist("resp_1", 1, 0, msg(ChatRoleAssistant, "   ")),
		hist("resp_2", 0, 0, msg(ChatRoleUser, "follow up")),
	}

	got := RenderMessages(items, RenderOptions{})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	want := `[{"role":"user","content":"question"},{"role":"user","content":"follow up"}]`
	if string(gotJSON) != want {
		t.Fatalf("whitespace-only assistant content did not render as nothing:\n got  %s\n want %s", gotJSON, want)
	}
}

// TestToolResultsPreserveArrivalOrderNotCallIDOrder is fix round 1's
// Important 6: every prior fixture happened to have call ids already in
// ascending order, so a mutation that sorted tool results by call_call_id
// went uncaught. call_z here is issued and answered before call_a, and
// arrival order must still win.
func TestToolResultsPreserveArrivalOrderNotCallIDOrder(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 1, 0, call("call_z", "lookup", `{}`)),
		hist("resp_1", 1, 1, call("call_a", "lookup", `{}`)),
		hist("resp_1", 1, 2, callOut("call_z", "first")),
		hist("resp_1", 1, 3, callOut("call_a", "second")),
	}

	got := RenderMessages(items, RenderOptions{})
	if len(got) != 3 {
		t.Fatalf("len(got) = %d, want 3: %+v", len(got), got)
	}
	wantToolZ := `{"role":"tool","content":"first","tool_call_id":"call_z"}`
	if got := marshalOne(t, got[1]); got != wantToolZ {
		t.Fatalf("first tool result mismatch:\n got  %s\n want %s", got, wantToolZ)
	}
	wantToolA := `{"role":"tool","content":"second","tool_call_id":"call_a"}`
	if got := marshalOne(t, got[2]); got != wantToolA {
		t.Fatalf("second tool result mismatch:\n got  %s\n want %s", got, wantToolA)
	}
}

// TestAppendMessagesDivergesFromScratchWhenATurnIsSplitAcrossTheBoundary is
// fix round 1's Minor 7. AppendMessages's own contract (documented on the
// function) says callers split only at turn boundaries: one response's
// items are never divided across a prefix/delta boundary. This test
// deliberately violates that contract and pins the documented consequence —
// snapshot+delta splits the turn into two assistant messages where a
// from-scratch render of the same items merges them into one — as an
// asserted fact instead of an untested blind spot in the byte-equality
// property the sibling test (...FromSnapshotMatchesFromScratchByteForByte)
// guarantees only for contract-compliant splits.
//
// Fix round 2 changed WHICH bytes this test pins, not whether it passes:
// call_a's own function_call item lands in part1, so when part2 is
// rendered on its own (as AppendMessages does), call_a's output looks
// exactly like a ghost — a call_id that render call never saw issued — and
// is now correctly dropped and reported rather than rendered. That is a
// second, independent consequence of violating the split-at-turn-boundaries
// contract, not a regression: call_a's output was never going to be
// matched correctly once its call and its output were rendered by two
// different calls with no shared state.
func TestAppendMessagesDivergesFromScratchWhenATurnIsSplitAcrossTheBoundary(t *testing.T) {
	part1 := []HistoryItem{hist("resp_1", 1, 0, call("call_a", "lookup", `{}`))}
	part2 := []HistoryItem{
		hist("resp_1", 1, 1, call("call_b", "lookup", `{}`)),
		hist("resp_1", 1, 2, callOut("call_a", "a-out")),
		hist("resp_1", 1, 3, callOut("call_b", "b-out")),
	}
	whole := append(append([]HistoryItem{}, part1...), part2...)

	fromScratch, err := MarshalMessages(RenderMessages(whole, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}

	var ghosts []string
	snapshot := RenderMessages(part1, RenderOptions{})
	fromSnapshot, err := MarshalMessages(AppendMessages(snapshot, part2, RenderOptions{
		OnUnknownCallID: func(callID string) { ghosts = append(ghosts, callID) },
	}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}

	if bytes.Equal(fromScratch, fromSnapshot) {
		t.Fatalf("expected a documented divergence when a turn is split mid-way, but the two renders matched: %s", fromScratch)
	}

	wantScratch := `[{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}},{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","content":"a-out","tool_call_id":"call_a"},{"role":"tool","content":"b-out","tool_call_id":"call_b"}]`
	if string(fromScratch) != wantScratch {
		t.Fatalf("from-scratch render mismatch:\n got  %s\n want %s", fromScratch, wantScratch)
	}

	// call_a's output is gone (a ghost from part2's own point of view) and
	// reported; only call_b's real output survives.
	wantSnapshot := `[{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"assistant","tool_calls":[{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","content":"b-out","tool_call_id":"call_b"}]`
	if string(fromSnapshot) != wantSnapshot {
		t.Fatalf("snapshot+delta render mismatch:\n got  %s\n want %s", fromSnapshot, wantSnapshot)
	}
	if len(ghosts) != 1 || ghosts[0] != "call_a" {
		t.Fatalf("OnUnknownCallID = %v, want [call_a]", ghosts)
	}
}

// TestContentPartsConcatenateWithNoSeparator is fix round 1's Minor 8:
// pinning the deliberate choice (no separator between parts) rather than
// leaving it as an accident of the loop with no test either way.
func TestContentPartsConcatenateWithNoSeparator(t *testing.T) {
	item := Item{Type: ItemTypeMessage, Message: &MessageItem{
		Role: ChatRoleUser,
		Content: []ContentPart{
			NewInputText("first"),
			NewInputText("second"),
		},
	}}
	got, err := MarshalMessages(RenderMessages([]HistoryItem{hist("resp_1", 0, 0, item)}, RenderOptions{}))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	want := `[{"role":"user","content":"firstsecond"}]`
	if string(got) != want {
		t.Fatalf("content part concatenation mismatch:\n got  %s\n want %s", got, want)
	}
}

func mustMarshalMessages(t *testing.T, messages []ChatMessage) []byte {
	t.Helper()
	b, err := MarshalMessages(messages)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	return b
}

// TestHeldBackItemSurvivesAnIncompleteRunAtEndOfInput is fix round 2's new
// Critical finding: call_c's output never arrives, so the run started by
// call_a/call_b/call_c can only ever be partially answered. Whatever item
// was held back between out_a and out_b — waiting for a run that never
// finishes — must still render once input runs out, in every one of the
// three shapes the reviewer reproduced losing: a reasoning item, an
// unknown item (with its callback still firing), and a plain user message.
// The earlier version of this fix only drained the held-back queue from
// inside the deferral branch's own "queue just emptied" check, which the
// function_call_output branch could also make true without ever running
// that check, silently stranding whatever was held back.
func TestHeldBackItemSurvivesAnIncompleteRunAtEndOfInput(t *testing.T) {
	base := func() []HistoryItem {
		return []HistoryItem{
			hist("resp_1", 1, 0, call("call_a", "lookup", `{}`)),
			hist("resp_1", 1, 1, call("call_b", "lookup", `{}`)),
			hist("resp_1", 1, 2, call("call_c", "lookup", `{}`)),
			hist("resp_1", 1, 3, callOut("call_a", "a-out")),
		}
	}
	tail := hist("resp_1", 1, 5, callOut("call_b", "b-out"))
	prefix := `[{"role":"assistant","tool_calls":[` +
		`{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}},` +
		`{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}},` +
		`{"id":"call_c","type":"function","function":{"name":"lookup","arguments":"{}"}}]},` +
		`{"role":"tool","content":"a-out","tool_call_id":"call_a"},` +
		`{"role":"tool","content":"b-out","tool_call_id":"call_b"}`

	t.Run("reasoning item survives as a trailing assistant turn", func(t *testing.T) {
		items := append(base(), hist("resp_1", 1, 4, reasoning("thought")), tail)
		got, err := MarshalMessages(RenderMessages(items, RenderOptions{}))
		if err != nil {
			t.Fatalf("MarshalMessages: unexpected error: %v", err)
		}
		want := prefix + `,{"role":"assistant","reasoning_content":"thought"}]`
		if string(got) != want {
			t.Fatalf("held reasoning item was lost:\n got  %s\n want %s", got, want)
		}
	})

	t.Run("unknown item is dropped but the callback still fires", func(t *testing.T) {
		items := append(base(), hist("resp_1", 1, 4, mustItem(t, `{"type":"mcp_call","id":"mcp_1"}`)), tail)
		var fired []string
		got, err := MarshalMessages(RenderMessages(items, RenderOptions{
			OnUnknownItem: func(kind string) { fired = append(fired, kind) },
		}))
		if err != nil {
			t.Fatalf("MarshalMessages: unexpected error: %v", err)
		}
		want := prefix + `]`
		if string(got) != want {
			t.Fatalf("rendering mismatch:\n got  %s\n want %s", got, want)
		}
		if len(fired) != 1 || fired[0] != "mcp_call" {
			t.Fatalf("OnUnknownItem = %v, want [mcp_call]: the held-back unknown item must still be reported, not silently dropped", fired)
		}
	})

	t.Run("user message survives as a rendered message", func(t *testing.T) {
		items := append(base(), hist("resp_1", 1, 4, msg(ChatRoleUser, "PLEASE STOP")), tail)
		got, err := MarshalMessages(RenderMessages(items, RenderOptions{}))
		if err != nil {
			t.Fatalf("MarshalMessages: unexpected error: %v", err)
		}
		want := prefix + `,{"role":"user","content":"PLEASE STOP"}]`
		if string(got) != want {
			t.Fatalf("held user message was lost:\n got  %s\n want %s", got, want)
		}
	})
}

// TestGhostOutputIsDroppedAndReportedWithoutSplittingOrShiftingTheRun is fix
// round 2's second Critical finding, the counting hole in round 1's own
// fix. Tracking a plain count of remaining outputs let a ghost output (a
// call_id the preceding assistant turn never issued) drive the count to
// zero one output early: the run got split by the following reasoning item
// again, exactly reproducing round 1's Critical 1. Tracking the set of
// issued call ids instead keeps the run contiguous, but is not sufficient
// on its own — matching is positional, so a ghost rendered inline would
// still occupy a slot and shift every later real result onto the wrong
// call. Both halves are required: the ghost must never be rendered at all,
// and its call id must still be reported.
func TestGhostOutputIsDroppedAndReportedWithoutSplittingOrShiftingTheRun(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 1, 0, call("call_a", "lookup", `{}`)),
		hist("resp_1", 1, 1, call("call_b", "lookup", `{}`)),
		hist("resp_1", 1, 2, callOut("call_a", "result-a")),
		hist("resp_1", 1, 3, callOut("call_ghost", "ghost-out")),
		hist("resp_1", 1, 4, reasoning("stray thought")),
		hist("resp_1", 1, 5, callOut("call_b", "result-b")),
	}

	var ghosts []string
	got := RenderMessages(items, RenderOptions{
		OnUnknownCallID: func(callID string) { ghosts = append(ghosts, callID) },
	})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	t.Logf("rendered: %s", gotJSON)

	// The ghost occupies no slot at all: the run is exactly the two real
	// results, contiguous, each still matched to its own real call (not
	// shifted by the ghost's presence), and the stray reasoning becomes its
	// own trailing turn, the same shape as the plain interleaved-reasoning
	// case.
	want := `[{"role":"assistant","tool_calls":[{"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}},{"id":"call_b","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","content":"result-a","tool_call_id":"call_a"},{"role":"tool","content":"result-b","tool_call_id":"call_b"},{"role":"assistant","reasoning_content":"stray thought"}]`
	if string(gotJSON) != want {
		t.Fatalf("rendering mismatch:\n got  %s\n want %s", gotJSON, want)
	}

	if len(ghosts) != 1 || ghosts[0] != "call_ghost" {
		t.Fatalf("OnUnknownCallID = %v, want [call_ghost]", ghosts)
	}
}

// TestOrphanOutputWithNoPrecedingCallIsDroppedAndReported covers the
// degenerate case of a ghost: a function_call_output with no run in
// progress at all (no preceding, unanswered function_call in this render).
// It must be dropped and reported the same as a ghost that arrives mid-run,
// not rendered as an ordinary tool message with nothing to match it to.
func TestOrphanOutputWithNoPrecedingCallIsDroppedAndReported(t *testing.T) {
	items := []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "hi")),
		hist("resp_1", 1, 0, callOut("call_orphan", "nothing to match")),
	}
	var ghosts []string
	got := RenderMessages(items, RenderOptions{
		OnUnknownCallID: func(callID string) { ghosts = append(ghosts, callID) },
	})
	gotJSON, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	want := `[{"role":"user","content":"hi"}]`
	if string(gotJSON) != want {
		t.Fatalf("orphan output rendering mismatch:\n got  %s\n want %s", gotJSON, want)
	}
	if len(ghosts) != 1 || ghosts[0] != "call_orphan" {
		t.Fatalf("OnUnknownCallID = %v, want [call_orphan]", ghosts)
	}
}
