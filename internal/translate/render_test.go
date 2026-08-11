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

// TestAppendMessagesNeverRendersInstructions pins the documented contract:
// AppendMessages always strips Instructions before rendering, even if the
// caller's opts still carry it, because a follow-up turn's prefix already
// contains the leading instructions message from the RenderMessages call
// that started the conversation.
func TestAppendMessagesNeverRendersInstructions(t *testing.T) {
	instructions := "leading instructions"
	opts := RenderOptions{Instructions: &instructions}
	items := []HistoryItem{hist("resp_1", 0, 0, msg(ChatRoleUser, "hi"))}

	got, err := MarshalMessages(AppendMessages(nil, items, opts))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	want := `[{"role":"user","content":"hi"}]`
	if string(got) != want {
		t.Fatalf("AppendMessages rendered instructions it must always strip:\n got  %s\n want %s", got, want)
	}

	// Sanity check: the same opts, passed to RenderMessages directly, must
	// still honour Instructions. Otherwise the test above would pass for
	// the wrong reason (Instructions doing nothing anywhere), not because
	// AppendMessages specifically strips it.
	direct, err := MarshalMessages(RenderMessages(items, opts))
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	wantDirect := `[{"role":"system","content":"leading instructions"},{"role":"user","content":"hi"}]`
	if string(direct) != wantDirect {
		t.Fatalf("sanity check failed, RenderMessages itself must still honour Instructions:\n got  %s\n want %s", direct, wantDirect)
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
