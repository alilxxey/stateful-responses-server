package translate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// conversation returns a fresh ten-item history covering the shapes
// RenderMessages/AppendMessages branch on: a user turn that triggers
// reasoning plus two PARALLEL tool calls, both results answered in call
// order, the assistant's own final answer, and two more ordinary turns —
// one complete (user, then assistant), one left open (a trailing user
// message with no answer yet, the shape a live conversation sits in between
// turns). Every property below calls this fresh rather than sharing one
// slice, specifically so a bug where rendering mutated an item in place
// could not leak state from one property's own history into another's.
func conversation() []HistoryItem {
	return []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "What's the weather in NYC and SF?")),
		hist("resp_1", 1, 0, reasoning("Two independent lookups, one per city.")),
		hist("resp_1", 1, 1, call("call_nyc", "get_weather", `{"city":"nyc"}`)),
		hist("resp_1", 1, 2, call("call_sf", "get_weather", `{"city":"sf"}`)),
		hist("resp_2", 0, 0, callOut("call_nyc", "58F, overcast")),
		hist("resp_2", 0, 1, callOut("call_sf", "64F, clear")),
		hist("resp_2", 1, 0, msg(ChatRoleAssistant, "NYC is 58F and overcast, SF is 64F and clear.")),
		hist("resp_3", 0, 0, msg(ChatRoleUser, "Thanks. What about tomorrow?")),
		hist("resp_3", 1, 0, msg(ChatRoleAssistant, "I don't have a forecast tool, only current conditions.")),
		hist("resp_4", 0, 0, msg(ChatRoleUser, "Fair enough, that's all for now.")),
	}
}

// strictOpts returns RenderOptions matching conversation()'s own shape: a
// leading instructions message, and every drift callback wired to fail the
// test rather than silently accept a role, item kind or ghost call id
// conversation() was never built to produce. A property comparing two
// renders that both silently dropped the same three items would still agree
// byte for byte — these callbacks are what turns that into a loud failure
// instead of an agreement on a truncated conversation.
func strictOpts(t *testing.T) RenderOptions {
	t.Helper()
	instructions := "You are a helpful assistant with weather tools."
	return RenderOptions{
		Instructions: &instructions,
		OnUnknownRole: func(role string) {
			t.Errorf("unexpected OnUnknownRole(%q): conversation() only uses roles this layer renders", role)
		},
		OnUnknownItem: func(kind string) {
			t.Errorf("unexpected OnUnknownItem(%q): conversation() only uses item kinds this layer renders", kind)
		},
		OnUnknownCallID: func(callID string) {
			t.Errorf("unexpected OnUnknownCallID(%q): conversation() answers every call it opens, in order, with no ghosts", callID)
		},
	}
}

// renderAndHash is RenderMessages plus the two byte-shaped views the
// properties below compare: the exact wire/stored bytes (MarshalMessages)
// and the cache key those bytes hash to (PromptHash). Returning both from
// one render, rather than re-rendering per check, keeps a property from
// accidentally comparing bytes from one render against a hash from another.
func renderAndHash(t *testing.T, items []HistoryItem, opts RenderOptions) ([]byte, []byte) {
	t.Helper()
	messages := RenderMessages(items, opts)
	data, err := MarshalMessages(messages)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	return data, PromptHash(messages)
}

// TestPropertyRenderIsDeterministic pins RenderMessages/PromptHash as pure
// functions of their input: two INDEPENDENTLY built copies of the same
// conversation (separate struct trees, not two renders of one shared slice)
// must render to identical bytes and hash to an identical PromptHash. Using
// two independently constructed copies, rather than rendering one shared
// slice twice, is what would also catch a render that mutated an item's own
// pointer fields in place: rendering the same slice reference twice cannot
// tell "pure function" apart from "mutates its input the same way both
// times", but a fresh copy has nothing to mutate.
func TestPropertyRenderIsDeterministic(t *testing.T) {
	firstBytes, firstHash := renderAndHash(t, conversation(), strictOpts(t))
	secondBytes, secondHash := renderAndHash(t, conversation(), strictOpts(t))

	if !bytes.Equal(firstBytes, secondBytes) {
		t.Fatalf("rendering two independently built copies of the same conversation diverged:\n1st %s\n2nd %s", firstBytes, secondBytes)
	}
	if !bytes.Equal(firstHash, secondHash) {
		t.Fatalf("PromptHash diverged across two independently built copies of the same conversation:\n1st %x\n2nd %x", firstHash, secondHash)
	}

	// Exercise check: a property that happened to compare two EMPTY or
	// single-message renders would still pass, having proven nothing about
	// the state machine this package's own doc comments describe. Assert
	// directly that this render is the multi-turn, multi-field-kind shape
	// conversation() is built to produce, so a future edit that trims
	// conversation() back down to something trivial fails loudly here
	// instead of leaving this property vacuously true.
	var decoded []ChatMessage
	if err := json.Unmarshal(firstBytes, &decoded); err != nil {
		t.Fatalf("Unmarshal rendered conversation: %v", err)
	}
	if len(decoded) < 8 {
		t.Fatalf("rendered conversation has only %d messages, want at least 8 (system, user, assistant+tools, 2 tool results, assistant, user, assistant, user): this property is meant to exercise a real multi-turn history, not a trivial one", len(decoded))
	}
	roles := map[string]bool{}
	toolCalls, toolResults := 0, 0
	for _, m := range decoded {
		roles[m.Role] = true
		if len(m.ToolCalls) > 0 {
			toolCalls += len(m.ToolCalls)
		}
		if m.Role == ChatRoleTool {
			toolResults++
		}
	}
	if !roles[ChatRoleSystem] || !roles[ChatRoleUser] || !roles[ChatRoleAssistant] || !roles[ChatRoleTool] {
		t.Fatalf("rendered conversation is missing a role family, want all of system/user/assistant/tool present: got roles %v", roles)
	}
	if toolCalls != 2 {
		t.Fatalf("rendered conversation carries %d tool_calls, want exactly 2 (the parallel pair)", toolCalls)
	}
	if toolResults != 2 {
		t.Fatalf("rendered conversation carries %d tool results, want exactly 2", toolResults)
	}
}

// TestPropertyMarshalUnmarshalRoundTripIsIdempotent renders conversation()
// once, then marshals and unmarshals it three times over, checking every
// marshalled generation lands on the identical bytes. A field this package's
// wire format models asymmetrically — written on marshal but not restored on
// unmarshal, or the reverse — would agree on the FIRST round trip (nothing
// to lose yet) and only drift starting with the second, which is exactly
// why one round trip alone would not be enough to catch it.
func TestPropertyMarshalUnmarshalRoundTripIsIdempotent(t *testing.T) {
	messages := RenderMessages(conversation(), strictOpts(t))
	if len(messages) < 8 {
		t.Fatalf("setup check: conversation() rendered only %d messages, want at least 8: too few field kinds to make this round trip meaningful", len(messages))
	}

	gen1, err := MarshalMessages(messages)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 1): unexpected error: %v", err)
	}

	decoded1, err := UnmarshalMessages(gen1)
	if err != nil {
		t.Fatalf("UnmarshalMessages (generation 1): unexpected error: %v", err)
	}
	gen2, err := MarshalMessages(decoded1)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 2): unexpected error: %v", err)
	}

	decoded2, err := UnmarshalMessages(gen2)
	if err != nil {
		t.Fatalf("UnmarshalMessages (generation 2): unexpected error: %v", err)
	}
	gen3, err := MarshalMessages(decoded2)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 3): unexpected error: %v", err)
	}

	if !bytes.Equal(gen1, gen2) {
		t.Fatalf("round trip generation 1 -> 2 changed bytes:\ngen1 %s\ngen2 %s", gen1, gen2)
	}
	if !bytes.Equal(gen2, gen3) {
		t.Fatalf("round trip generation 2 -> 3 changed bytes:\ngen2 %s\ngen3 %s", gen2, gen3)
	}
	if !bytes.Equal(gen1, gen3) {
		t.Fatalf("round trip generation 1 -> 3 changed bytes even though 1->2 and 2->3 each individually matched:\ngen1 %s\ngen3 %s", gen1, gen3)
	}
}

// TestPropertySnapshotPlusDeltasMatchesFullRender is the chunking-invariance
// property AppendMessages exists for: a stored prefix built up snapshot,
// then delta by delta, must render to bytes and a PromptHash identical to
// rendering the whole conversation in one RenderMessages call, or a real
// prefix-cache lookup keyed on one would silently miss the other. The split
// points are the brief's own: snapshot [0:1], deltas [1:4] [4:6] [6:8] [8:].
//
// Boundary 4 is the one that matters: items[1:4] is turn1's own OUTPUT
// (reasoning plus both parallel calls) rendered and stored on its own,
// still open — no result has arrived yet — and items[4:6] is turn2's own
// NEW input (both results) rendered by itself too, BEFORE turn2's own
// output (item index 6) exists at all. That is the ordinary shape a real
// caller hits, not a contrived one: the prompt sent to request turn2 has to
// be built before the model can answer it (see AppendMessages's own doc
// comment on the prefix/delta split routinely landing mid-run). A split
// that only ever fell between two DIFFERENT responses' own item sets would
// never force AppendMessages to scan an open run out of a prefix that
// carries a call but not yet its answer — see setup check below, which
// proves this boundary actually does.
func TestPropertySnapshotPlusDeltasMatchesFullRender(t *testing.T) {
	items := conversation()
	opts := strictOpts(t)

	full := RenderMessages(items, opts)
	fullBytes, err := MarshalMessages(full)
	if err != nil {
		t.Fatalf("MarshalMessages (full render): unexpected error: %v", err)
	}
	fullHash := PromptHash(full)

	snapshot := RenderMessages(items[0:1], opts)
	afterTurn1 := AppendMessages(snapshot, items[1:4], opts)

	// Setup check, not the property itself: prove boundary 4 is genuinely
	// mid-run before trusting what happens next. If this ever reports
	// fewer than 2 open tool_calls, the boundary stopped exercising the
	// case this test exists for, and the chunked/full comparison below
	// would still pass for a reason that has nothing to do with
	// AppendMessages's own run-tracking.
	last := afterTurn1[len(afterTurn1)-1]
	if last.Role != ChatRoleAssistant || len(last.ToolCalls) != 2 || len(last.Content) != 0 {
		t.Fatalf("setup check: prefix after items[0:4] should end in one assistant message carrying 2 still-unanswered tool_calls and no content, got role=%q tool_calls=%d content=%q",
			last.Role, len(last.ToolCalls), last.Content)
	}

	afterTurn2Input := AppendMessages(afterTurn1, items[4:6], opts)
	afterTurn2 := AppendMessages(afterTurn2Input, items[6:8], opts)
	chunked := AppendMessages(afterTurn2, items[8:], opts)

	gotBytes, err := MarshalMessages(chunked)
	if err != nil {
		t.Fatalf("MarshalMessages (chunked render): unexpected error: %v", err)
	}
	gotHash := PromptHash(chunked)

	if !bytes.Equal(fullBytes, gotBytes) {
		t.Fatalf("snapshot+delta rendering diverged from a full render (a bug here is in AppendMessages, not RenderMessages):\nfull    %s\nchunked %s", fullBytes, gotBytes)
	}
	if !bytes.Equal(fullHash, gotHash) {
		t.Fatalf("PromptHash diverged between snapshot+delta and full render:\nfull    %x\nchunked %x", fullHash, gotHash)
	}
}

// TestPropertyStorageRoundTripPreservesRenderedPrompt sends every item in
// conversation() through ToStored then FromStored — the seam
// internal/store's read/write path is built on — and checks the rendered
// prompt is unaffected: same bytes, same PromptHash, before and after. This
// is scoped to what the round trip is actually able to break: FromStored
// rebuilds an Item from Payload alone (StoredItem's Type/Role/CallID
// columns are read back only on the fallback path an unparseable payload
// takes — see FromStored's own doc comment), so this property cannot by
// itself catch a bug confined to those columns; storage_test.go's own
// TestStoredItemColumnsMirrorStoreItemTypes and
// TestToStoredEmptyRoleOrCallIDLeavesColumnNil already cover that ground
// directly.
func TestPropertyStorageRoundTripPreservesRenderedPrompt(t *testing.T) {
	items := conversation()
	opts := strictOpts(t)

	want := RenderMessages(items, opts)
	wantBytes, err := MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages (before round trip): unexpected error: %v", err)
	}
	wantHash := PromptHash(want)

	roundTripped := make([]HistoryItem, len(items))
	for i, hi := range items {
		stored, err := ToStored(hi.Item)
		if err != nil {
			t.Fatalf("ToStored(item %d): unexpected error: %v", i, err)
		}
		back, err := FromStored(stored.Type, stored.Payload)
		if err != nil {
			t.Fatalf("FromStored(item %d): unexpected error: %v", i, err)
		}
		roundTripped[i] = HistoryItem{ResponseID: hi.ResponseID, Origin: hi.Origin, Seq: hi.Seq, Item: back}
	}

	got := RenderMessages(roundTripped, strictOpts(t))
	gotBytes, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages (after round trip): unexpected error: %v", err)
	}
	gotHash := PromptHash(got)

	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("ToStored/FromStored round trip changed the rendered prompt:\nbefore %s\nafter  %s", wantBytes, gotBytes)
	}
	if !bytes.Equal(wantHash, gotHash) {
		t.Fatalf("ToStored/FromStored round trip changed PromptHash:\nbefore %x\nafter  %x", wantHash, gotHash)
	}
}

// TestPropertyConcatMessagesIsAssociative checks (a++b)++c == a++(b++c) over
// every way to cut conversation()'s own rendered messages into three
// (possibly empty) parts: exhaustive, not sampled, since there are only
// n+1 choose 2-ish split points for a history this size and exhaustive
// coverage is strictly stronger than any random subset of the same space
// would be. Each split runs as its own subtest so a failure names exactly
// which (i, j) diverged instead of drowning it in 54 passing neighbours.
//
// Two checks follow the associativity loop, both closing gaps associativity
// on its own was measured NOT to close:
//
//   - Associativity pins internal consistency, not which argument comes
//     first: x⊕y := y++x is ALSO associative, self-consistently, as its own
//     operator — (a⊕b)⊕c and a⊕(b⊕c) both reduce to c++b++a. Measured
//     directly: swapping ConcatMessages's own two arguments (out =
//     append(out, messages...); out = append(out, prefix...)) leaves every
//     subtest above green. The order check below closes that gap without
//     inventing a sixth property: prefix must be an exact, byte-identical
//     prefix of the result, at every split point already enumerated above.
//   - ConcatMessages's own doc comment additionally promises it never
//     appends into prefix's own backing array, specifically so two branches
//     built off the same stored prefix cannot corrupt each other.
//     Associativity over adjacent sub-slices of ONE parent array cannot
//     exercise that promise either — appending an already-adjacent,
//     already-in-place tail back into itself produces identical VALUES
//     whether or not the append actually reused memory, so a mutation that
//     deletes the defensive copy would still pass every subtest above too.
//     The capacity check gives prefix real spare capacity and confirms a
//     second, unrelated ConcatMessages call sharing it cannot change what an
//     earlier call already returned.
func TestPropertyConcatMessagesIsAssociative(t *testing.T) {
	messages := RenderMessages(conversation(), strictOpts(t))
	n := len(messages)
	if n < 8 {
		t.Fatalf("setup check: conversation() rendered only %d messages, want at least 8: too few split points to exercise a genuine three-way partition", n)
	}

	totalSplits := 0
	exercisedThreeWay := 0
	for i := 0; i <= n; i++ {
		for j := i; j <= n; j++ {
			i, j := i, j
			totalSplits++
			if i > 0 && j > i && j < n {
				exercisedThreeWay++
			}
			t.Run(fmt.Sprintf("i=%d/j=%d", i, j), func(t *testing.T) {
				a := messages[0:i]
				b := messages[i:j]
				c := messages[j:n]

				left := ConcatMessages(ConcatMessages(a, b), c)
				right := ConcatMessages(a, ConcatMessages(b, c))

				leftBytes, err := MarshalMessages(left)
				if err != nil {
					t.Fatalf("MarshalMessages((a++b)++c): unexpected error: %v", err)
				}
				rightBytes, err := MarshalMessages(right)
				if err != nil {
					t.Fatalf("MarshalMessages(a++(b++c)): unexpected error: %v", err)
				}
				if !bytes.Equal(leftBytes, rightBytes) {
					t.Fatalf("(a++b)++c != a++(b++c) at i=%d, j=%d (n=%d):\nleft  %s\nright %s", i, j, n, leftBytes, rightBytes)
				}
			})
		}
	}
	if exercisedThreeWay == 0 {
		t.Fatalf("no split point exercised a genuine three-way partition (a, b and c all non-empty): every one of the %d splits run was degenerate", totalSplits)
	}
	t.Logf("associativity: %d total splits, %d with a, b and c all non-empty", totalSplits, exercisedThreeWay)

	for i := 0; i <= n; i++ {
		a := messages[0:i]
		b := messages[i:n]
		got := ConcatMessages(a, b)
		if len(got) != len(a)+len(b) {
			t.Fatalf("len(ConcatMessages(a,b)) = %d, want %d (len(a)+len(b)) at i=%d", len(got), len(a)+len(b), i)
		}
		gotPrefix, err := MarshalMessages(got[:len(a)])
		if err != nil {
			t.Fatalf("MarshalMessages(got[:len(a)]) at i=%d: unexpected error: %v", i, err)
		}
		wantPrefix, err := MarshalMessages(a)
		if err != nil {
			t.Fatalf("MarshalMessages(a) at i=%d: unexpected error: %v", i, err)
		}
		if !bytes.Equal(gotPrefix, wantPrefix) {
			t.Fatalf("ConcatMessages(a,b)[:len(a)] != a at i=%d: prefix does not lead the result\n got  %s\n want %s", i, gotPrefix, wantPrefix)
		}
	}

	base := make([]ChatMessage, 2, 8)
	copy(base, messages[:2])
	branchA := ConcatMessages(base, messages[2:4])
	branchABefore, err := MarshalMessages(branchA)
	if err != nil {
		t.Fatalf("MarshalMessages(branchA, before second branch): unexpected error: %v", err)
	}

	_ = ConcatMessages(base, messages[4:6]) // a second, unrelated branch off the same shared-capacity prefix

	branchAAfter, err := MarshalMessages(branchA)
	if err != nil {
		t.Fatalf("MarshalMessages(branchA, after second branch): unexpected error: %v", err)
	}
	if !bytes.Equal(branchABefore, branchAAfter) {
		t.Fatalf("a second ConcatMessages call sharing prefix's backing array changed an earlier call's already-returned result:\nbefore %s\nafter  %s", branchABefore, branchAAfter)
	}
}
