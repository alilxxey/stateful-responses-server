package translate

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// typesEventsSource is types_events.go's own text, embedded at BUILD time
// (not read at runtime) — see TestNoRefusalEventFamilyDeclaredInTypesEvents
// for why that distinction is load-bearing for this specific pin.
//
//go:embed types_events.go
var typesEventsSource string

// --- shared helpers for the scenario tests below ---

// eventTypes projects a slice of Event down to its Type strings, for
// asserting the ordered event-type skeleton independently of payload
// content.
func eventTypes(events []Event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.Type
	}
	return out
}

// equalStrings compares two string slices element-wise. A dedicated helper
// rather than reflect.DeepEqual at every call site: the mismatch cases below
// print both slices, which reflect.DeepEqual's bool return can't do on its
// own.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// testMint returns a fresh, independent MintID func: prefix followed by
// exactly 26 digits (the same width a real ulid.ULID renders as), so a test
// can assert an event's exact id string. It is a per-call FACTORY rather
// than a single shared function so that two different tests never share a
// counter — a shared package-level counter would make every expected id
// literal depend on how many minted before it across the WHOLE test binary,
// which is exactly the kind of execution-order-dependent test this project
// has been burned by before (a process-global gauge assertion elsewhere in
// this codebase has the identical failure shape). Each call within one test
// still advances a shared counter, so two different items opened in the
// same test get different ids, which matters for telling them apart in an
// interleaving test.
func testMint() func(string) string {
	n := 0
	return func(prefix string) string {
		n++
		return prefix + fmt.Sprintf("%026d", n)
	}
}

// strptr is the address of a fresh copy of s, for the *string fields
// ChatDelta and ChatChoice carry to distinguish "field absent" from "field
// sent empty".
func strptr(s string) *string { return &s }

// --- fixture builders ---

func deltaChunk(delta ChatDelta) *ChatChunk {
	return &ChatChunk{Choices: []ChatChoice{{Index: 0, Delta: &delta}}}
}

func contentChunk(text string) *ChatChunk { return deltaChunk(ChatDelta{Content: text}) }

func reasoningFieldChunk(text string) *ChatChunk {
	return deltaChunk(ChatDelta{ReasoningContent: strptr(text)})
}

func finishChunk(reason string) *ChatChunk {
	return &ChatChunk{Choices: []ChatChoice{{Index: 0, Delta: &ChatDelta{}, FinishReason: strptr(reason)}}}
}

func usageOnlyChunk(prompt, completion, total int) *ChatChunk {
	return &ChatChunk{Usage: &ChatUsage{PromptTokens: prompt, CompletionTokens: completion, TotalTokens: total}}
}

// toolCallChunk builds the first fragment of a tool call at stream index
// index: an id, a name and (possibly empty) arguments, exactly the shape a
// real acceptance upstream sends its opening fragment in.
func toolCallChunk(index int, id, name, args string) *ChatChunk {
	return deltaChunk(ChatDelta{ToolCalls: []ChatToolCall{{
		Index:    &index,
		ID:       id,
		Type:     chatToolCallTypeFunction,
		Function: ChatToolFunction{Name: name, Arguments: args},
	}}})
}

// toolArgsChunk builds a CONTINUATION fragment for stream index index: pure
// arguments, no id or name, the shape every fragment after a call's first
// one takes.
func toolArgsChunk(index int, args string) *ChatChunk {
	return deltaChunk(ChatDelta{ToolCalls: []ChatToolCall{{
		Index:    &index,
		Function: ChatToolFunction{Arguments: args},
	}}})
}

// toolCallFragment is toolCallChunk's own single ChatToolCall, for
// combining several calls' fragments into ONE chunk via multiToolCallChunk
// — the shape parallel tool calls can genuinely arrive in.
func toolCallFragment(index int, id, name, args string) ChatToolCall {
	return ChatToolCall{Index: &index, ID: id, Type: chatToolCallTypeFunction, Function: ChatToolFunction{Name: name, Arguments: args}}
}

// toolArgsFragment is toolArgsChunk's own single ChatToolCall.
func toolArgsFragment(index int, args string) ChatToolCall {
	return ChatToolCall{Index: &index, Function: ChatToolFunction{Arguments: args}}
}

// multiToolCallChunk builds one chunk whose delta.tool_calls array carries
// every fragment in tcs, in order — the shape two (or more) parallel calls'
// fragments arrive in when an upstream packs them into a single chunk
// rather than spreading them across several.
func multiToolCallChunk(tcs ...ChatToolCall) *ChatChunk {
	return deltaChunk(ChatDelta{ToolCalls: tcs})
}

// multiChoiceChunk builds one chunk carrying len(contents) choices, each a
// plain content-only delta at its own Index — the shape an upstream request
// with n > 1 would send, which TestMultipleChoicesInOneChunk... pins as a
// declared, out-of-scope limitation (see the doc comment's MULTIPLE CHOICES
// IN ONE CHUNK section).
func multiChoiceChunk(contents ...string) *ChatChunk {
	choices := make([]ChatChoice, len(contents))
	for i, c := range contents {
		choices[i] = ChatChoice{Index: i, Delta: &ChatDelta{Content: c}}
	}
	return &ChatChunk{Choices: choices}
}

// wantEvent pairs an expected event type with the exact expected JSON body
// of its payload, so assertEvents checks both ordering and the WHOLE
// payload, not just that a type occurred or that a few of its fields match.
type wantEvent struct {
	typ     string
	payload string
}

func assertEvents(t *testing.T, got []Event, want []wantEvent) {
	t.Helper()
	gotTypes := eventTypes(got)
	wantTypes := make([]string, len(want))
	for i, w := range want {
		wantTypes[i] = w.typ
	}
	if !equalStrings(gotTypes, wantTypes) {
		t.Fatalf("event type sequence =\n%v\nwant\n%v", gotTypes, wantTypes)
	}
	for i, w := range want {
		gotJSON, err := json.Marshal(got[i].Payload)
		if err != nil {
			t.Fatalf("event %d (%s): marshal payload: %v", i, w.typ, err)
		}
		if string(gotJSON) != w.payload {
			t.Errorf("event %d (%s) payload =\n%s\nwant\n%s", i, w.typ, gotJSON, w.payload)
		}
	}
}

func newTestAccumulator(mode string) (*Accumulator, func(string) string) {
	mint := testMint()
	return NewAccumulator(AccumulatorOptions{ReasoningMode: mode, MintID: mint}), mint
}

// --- required scenario 1: one reasoning_content delta ---

func TestReasoningContentDeltaEmitsBothFamiliesInNestingOrder(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(reasoningFieldChunk("Because X."))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "rs_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"` + id + `","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"` + id + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"` + id + `","output_index":0,"summary_index":0,"delta":"Because X."}`},
		{EventReasoningTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"Because X."}`},
	})
}

// --- required scenario 2: one content delta ---

func TestContentDeltaOpensMessageAtIndexZero(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(contentChunk("Hi there"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "msg_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"message","id":"` + id + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + id + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"Hi there","logprobs":[]}`},
	})

	// output_index/content_index 0 pinned explicitly: zero is the value most
	// likely to be dropped by an omitempty mistake.
	p := events[2].Payload.(OutputTextDeltaPayload)
	if p.OutputIndex != 0 || p.ContentIndex != 0 {
		t.Errorf("OutputIndex/ContentIndex = %d/%d, want 0/0", p.OutputIndex, p.ContentIndex)
	}
}

// --- required scenario 3: content after reasoning closes reasoning and opens message at index 1 ---

func TestContentDeltaAfterReasoningClosesAndOpensAtIndexOne(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("Because X.")); err != nil {
		t.Fatalf("Ingest (reasoning): unexpected error: %v", err)
	}

	events, err := a.Ingest(contentChunk("Hi there"))
	if err != nil {
		t.Fatalf("Ingest (content): unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	mID := "msg_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"Because X."}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"Because X."}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"Because X."}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"Because X."}],"content":[{"type":"reasoning_text","text":"Because X."}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"delta":"Hi there","logprobs":[]}`},
	})
}

// --- required scenario 4: finish_reason and a trailing usage-only chunk ---

func TestFinishReasonAndTrailingUsageChunkRecorded(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events1, err := a.Ingest(finishChunk("stop"))
	if err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}
	if len(events1) != 0 {
		t.Fatalf("finish-only chunk produced %d events, want 0: %v", len(events1), eventTypes(events1))
	}
	if got := a.FinishReason(); got != "stop" {
		t.Errorf("FinishReason() = %q, want %q", got, "stop")
	}

	events2, err := a.Ingest(usageOnlyChunk(10, 5, 15))
	if err != nil {
		t.Fatalf("Ingest (usage): unexpected error: %v", err)
	}
	if len(events2) != 0 {
		t.Fatalf("usage-only chunk produced %d events, want 0: %v", len(events2), eventTypes(events2))
	}
	want := UsageFromChat(&ChatUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15})
	got := a.Usage()
	if got == nil || *got != *want {
		t.Errorf("Usage() = %+v, want %+v", got, want)
	}
}

// TestEmptyStringFinishReasonDoesNotOverwritePriorReal guards the
// non-empty-only recording rule: a malformed follow-up chunk carrying a
// FinishReason pointer to the empty string must not clobber an
// already-recorded real reason.
func TestEmptyStringFinishReasonDoesNotOverwritePriorReal(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	if _, err := a.Ingest(finishChunk("stop")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk("")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if got := a.FinishReason(); got != "stop" {
		t.Errorf("FinishReason() = %q, want %q (must survive an empty-string follow-up)", got, "stop")
	}
}

// --- continuation: an already-open item is never reopened ---

func TestReasoningContinuesWithoutReopening(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("Hello ")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	events, err := a.Ingest(reasoningFieldChunk("world."))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "rs_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDelta, `{"item_id":"` + id + `","output_index":0,"summary_index":0,"delta":"world."}`},
		{EventReasoningTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"world."}`},
	})

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1", len(items))
	}
	if got := items[0].Reasoning.Content[0].Text; got != "Hello world." {
		t.Errorf("accumulated reasoning text = %q, want %q", got, "Hello world.")
	}
	if items[0].Reasoning.Status != ItemStatusInProgress {
		t.Errorf("status = %q, want %q (never closed)", items[0].Reasoning.Status, ItemStatusInProgress)
	}
}

func TestTextContinuesWithoutReopening(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(contentChunk("Hi ")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	events, err := a.Ingest(contentChunk("there."))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "msg_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"there.","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1", len(items))
	}
	if got := items[0].Message.Content[0].Text; got != "Hi there." {
		t.Errorf("accumulated content text = %q, want %q", got, "Hi there.")
	}
}

// --- interleaving assigns ascending, dense output indices ---

// payloadOutputIndex reads the OutputIndex field carried by every payload
// type this file ever emits, for asserting it directly rather than only
// inferring it from Items()'s final slice position. This distinction
// matters: Items() is built from a.items, which openReasoning/openMessage
// always append to with len(a.items) regardless of what output_index value
// their own EVENT payloads happen to carry — a mutation that hardcodes or
// miscomputes only the EVENT's own output_index (leaving the append correct)
// would still leave Items() looking perfectly ordered while every client
// reading the actual wire events slots the item at the wrong position, and
// a client that keys its local item list by output_index (both major SDKs
// do) would have the second item overwrite the first outright.
func payloadOutputIndex(t *testing.T, payload any) int {
	t.Helper()
	switch p := payload.(type) {
	case OutputItemPayload:
		return p.OutputIndex
	case ContentPartPayload:
		return p.OutputIndex
	case OutputTextDeltaPayload:
		return p.OutputIndex
	case OutputTextDonePayload:
		return p.OutputIndex
	case ReasoningSummaryPartPayload:
		return p.OutputIndex
	case ReasoningSummaryTextDeltaPayload:
		return p.OutputIndex
	case ReasoningSummaryTextDonePayload:
		return p.OutputIndex
	case ReasoningTextDeltaPayload:
		return p.OutputIndex
	case ReasoningTextDonePayload:
		return p.OutputIndex
	default:
		t.Fatalf("payloadOutputIndex: unhandled payload type %T", payload)
		return -1
	}
}

// assertAllOutputIndices fails unless every event in got carries exactly
// want as its output_index.
func assertAllOutputIndices(t *testing.T, got []Event, want int) {
	t.Helper()
	for i, e := range got {
		if idx := payloadOutputIndex(t, e.Payload); idx != want {
			t.Errorf("event %d (%s) output_index = %d, want %d", i, e.Type, idx, want)
		}
	}
}

func TestInterleaveAssignsAscendingOutputIndices(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	// Each call's events are captured and checked individually: the CLOSE
	// half of a transition still belongs to the item that is ending (the
	// PREVIOUS index), and only the OPEN half belongs to the new one, so a
	// single "this whole call's events share the new index" assertion would
	// itself be wrong and would mask exactly the mutation this test exists
	// to catch.
	e1, err := a.Ingest(reasoningFieldChunk("R1"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertAllOutputIndices(t, e1, 0) // opens reasoning@0 only

	e2, err := a.Ingest(contentChunk("C1"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertAllOutputIndices(t, e2[:4], 0) // closes reasoning@0
	assertAllOutputIndices(t, e2[4:], 1) // opens message@1
	if got := e2[3].Payload.(OutputItemPayload).Item.Reasoning.Content[0].Text; got != "R1" {
		t.Errorf("reasoning@0's own output_item.done body = %q, want %q (must not have been overwritten by a later item sharing its slot)", got, "R1")
	}

	e3, err := a.Ingest(reasoningFieldChunk("R2"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertAllOutputIndices(t, e3[:3], 1) // closes message@1
	assertAllOutputIndices(t, e3[3:], 2) // opens reasoning@2
	if got := e3[2].Payload.(OutputItemPayload).Item.Message.Content[0].Text; got != "C1" {
		t.Errorf("message@1's own output_item.done body = %q, want %q", got, "C1")
	}

	e4, err := a.Ingest(contentChunk("C2")) // left open: the stream "ends" here
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertAllOutputIndices(t, e4[:4], 2) // closes reasoning@2
	assertAllOutputIndices(t, e4[4:], 3) // opens message@3
	if got := e4[3].Payload.(OutputItemPayload).Item.Reasoning.Content[0].Text; got != "R2" {
		t.Errorf("reasoning@2's own output_item.done body = %q, want %q (must be R2's own text, not R1's, even though both are reasoning items)", got, "R2")
	}

	items := a.Items()
	if len(items) != 4 {
		t.Fatalf("len(Items()) = %d, want 4", len(items))
	}

	type want struct {
		reasoning bool
		text      string
		status    string
	}
	wants := []want{
		{true, "R1", ItemStatusCompleted},
		{false, "C1", ItemStatusCompleted},
		{true, "R2", ItemStatusCompleted},
		{false, "C2", ItemStatusInProgress},
	}

	ids := map[string]bool{}
	for i, it := range items {
		w := wants[i]
		if w.reasoning {
			if it.Reasoning == nil {
				t.Fatalf("item %d: Reasoning is nil, want set", i)
			}
			if it.Reasoning.Content[0].Text != w.text || it.Reasoning.Status != w.status {
				t.Errorf("item %d: text/status = %q/%q, want %q/%q", i, it.Reasoning.Content[0].Text, it.Reasoning.Status, w.text, w.status)
			}
			ids[it.Reasoning.ID] = true
		} else {
			if it.Message == nil {
				t.Fatalf("item %d: Message is nil, want set", i)
			}
			if it.Message.Content[0].Text != w.text || it.Message.Status != w.status {
				t.Errorf("item %d: text/status = %q/%q, want %q/%q", i, it.Message.Content[0].Text, it.Message.Status, w.text, w.status)
			}
			ids[it.Message.ID] = true
		}
	}
	if len(ids) != 4 {
		t.Errorf("saw %d distinct ids across 4 items, want 4 (no id reused across separate items)", len(ids))
	}
}

// --- a reasoning-only turn is a normal, complete result ---

func TestReasoningOnlyTurnLeavesSingleInProgressItemNoPadding(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("Just thinking, cap hit.")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want exactly 1 (no synthetic empty message padding a reasoning-only turn)", len(items))
	}
	if items[0].Message != nil {
		t.Fatalf("Items()[0].Message = %+v, want nil: a reasoning-only turn must not gain a synthetic message item", items[0].Message)
	}
	if items[0].Reasoning == nil || items[0].Reasoning.Status != ItemStatusInProgress {
		t.Fatalf("Items()[0] = %+v, want an in_progress reasoning item", items[0])
	}
}

// --- snapshot isolation: an item's captured snapshot must not reflect later mutation ---

// TestOutputItemAddedSnapshotIsImmuneToLaterMutation proves output_item.added
// keeps showing the EMPTY item it was documented to carry even after later
// fragments, in the SAME or a LATER Ingest call, mutate the live item. Every
// real caller marshals events after Ingest returns the whole batch, not
// mid-call, so a bare-reference implementation would show the item's FINAL
// state on this event, not its empty starting state, and nothing about the
// event's own fields would look wrong in isolation — only comparing it
// against what arrived later reveals it.
func TestOutputItemAddedSnapshotIsImmuneToLaterMutation(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(reasoningFieldChunk("first"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	added := events[0].Payload.(OutputItemPayload)
	if len(added.Item.Reasoning.Summary) != 0 {
		t.Fatalf("output_item.added captured a non-empty summary array at open time: %+v (want zero elements, the part is announced by its own event, not pre-filled)", added.Item.Reasoning.Summary)
	}
	if added.Item.Reasoning.Content[0].Text != "" {
		t.Fatalf("output_item.added captured non-empty text at open time: %+v", added.Item.Reasoning)
	}

	// Mutate the live item well past what it looked like when added.Item was
	// built: more reasoning, then a transition that closes it entirely.
	if _, err := a.Ingest(reasoningFieldChunk(" second")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if _, err := a.Ingest(contentChunk("closes it")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	// The live item's OWN summary array grows from 0 to 1 element the
	// moment reasoning_summary_part.added fires (see openReasoning): this
	// checks that growth on the LIVE slice never retroactively appears on
	// the independent copy this event payload already captured, which is a
	// stricter aliasing check than an element's text changing underneath it.
	if len(added.Item.Reasoning.Summary) != 0 {
		t.Errorf("output_item.added's captured item grew a summary element after later fragments: %+v, want it to stay at zero elements", added.Item.Reasoning.Summary)
	}
	if added.Item.Reasoning.Content[0].Text != "" {
		t.Errorf("output_item.added's captured item mutated after later fragments: Content text = %q, want empty", added.Item.Reasoning.Content[0].Text)
	}
	if added.Item.Reasoning.Status != ItemStatusInProgress {
		t.Errorf("output_item.added's captured item mutated after later close: Status = %q, want %q", added.Item.Reasoning.Status, ItemStatusInProgress)
	}
}

// TestItemsSnapshotIsImmuneToLaterMutation proves the same isolation
// guarantee for Items(): a slice returned by an earlier call must not
// change shape or content because of a later Ingest call.
func TestItemsSnapshotIsImmuneToLaterMutation(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(contentChunk("partial")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	earlier := a.Items()
	if len(earlier) != 1 || earlier[0].Message.Status != ItemStatusInProgress {
		t.Fatalf("earlier snapshot = %+v, want one in_progress message item", earlier)
	}

	if _, err := a.Ingest(reasoningFieldChunk("more")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	if len(earlier) != 1 {
		t.Fatalf("earlier snapshot grew to %d items after a later Ingest call, want still 1", len(earlier))
	}
	if earlier[0].Message.Status != ItemStatusInProgress {
		t.Errorf("earlier snapshot's status changed to %q after a later Ingest call, want it to stay %q", earlier[0].Message.Status, ItemStatusInProgress)
	}
	if earlier[0].Message.Content[0].Text != "partial" {
		t.Errorf("earlier snapshot's text changed to %q, want it to stay %q", earlier[0].Message.Content[0].Text, "partial")
	}

	fresh := a.Items()
	if len(fresh) != 2 {
		t.Fatalf("a fresh Items() call after the second Ingest = %d items, want 2", len(fresh))
	}
	if fresh[0].Message.Status != ItemStatusCompleted {
		t.Errorf("fresh Items()[0].Status = %q, want %q", fresh[0].Message.Status, ItemStatusCompleted)
	}
}

// --- refusal appending: mechanism implemented and white-box tested, see the
// Accumulator doc comment's REFUSAL section for why nothing in Ingest feeds
// it today ---

func TestClosedMessageAppendsRefusalPartWhenPresent(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(contentChunk("I can't help with that")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	// No public path feeds a.message.refusal today (see the doc comment);
	// this reaches directly into the internal state, same package, to prove
	// the append-at-close mechanism itself is correct.
	a.message.refusal.WriteString("policy violation")

	events, err := a.Ingest(reasoningFieldChunk("switching to think"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	mID := "msg_00000000000000000000000001"
	done := events[2] // output_item.done for the message, per closeMessage's fixed order
	if done.Type != EventOutputItemDone {
		t.Fatalf("events[2].Type = %q, want %q", done.Type, EventOutputItemDone)
	}
	wantJSON := `{"output_index":0,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"completed","content":[{"type":"output_text","text":"I can't help with that","annotations":[]},{"type":"refusal","refusal":"policy violation"}]}}`
	gotJSON, err := json.Marshal(done.Payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(gotJSON) != wantJSON {
		t.Errorf("output_item.done payload =\n%s\nwant\n%s", gotJSON, wantJSON)
	}

	// content_part.done (content_index 0) must still report ONLY the
	// output_text part: the refusal part is embedded in the full item
	// snapshot, never in the content-part-level event.
	partDone := events[1]
	if partDone.Type != EventContentPartDone {
		t.Fatalf("events[1].Type = %q, want %q", partDone.Type, EventContentPartDone)
	}
	wantPartJSON := `{"item_id":"` + mID + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"I can't help with that","annotations":[]}}`
	gotPartJSON, _ := json.Marshal(partDone.Payload)
	if string(gotPartJSON) != wantPartJSON {
		t.Errorf("content_part.done payload =\n%s\nwant\n%s", gotPartJSON, wantPartJSON)
	}
}

// --- ROUTING ORDER: a single call yielding both spans, and the two shapes
// TWO MARKERS IN ONE BUFFER separates — marker-leading, where reasoning-first
// is the genuinely correct order, and leading-content, where reasoning-first
// is only the accepted default — each get their own dedicated tests instead
// of being pinned together, so a regression in either shape's ordering
// cannot hide behind the other shape still passing ---

// TestSingleChunkMarkerLeadingOnePairRoutesReasoningFirst is the required
// regression test for ROUTING ORDER's "nothing open" branch on its most
// common real-world shape: ONE upstream chunk, nothing open beforehand,
// containing a complete "<think>reasoning</think>content" sequence with NO
// leading content before the marker — the normal shape of the FIRST chunk
// of an inline-think turn, since a reasoning model thinks before it
// answers. Routing this as message-first, reasoning-second is exactly the
// failure this component exists to prevent: a client that finalises a turn
// on the message's own done event would render the answer complete with
// the thinking demoted to trailing junk it may not even render. This
// single-pair shape needs its own test because the two-pair shape below
// happens to look identical in event-count and structure regardless of
// which span goes first, so that test alone cannot force the ordering
// itself to be checked against the source text's own shape.
func TestSingleChunkMarkerLeadingOnePairRoutesReasoningFirst(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	events, err := a.Ingest(contentChunk("<think>thinking</think>answer"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	mID := "msg_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"delta":"thinking"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"delta":"thinking"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"thinking"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"thinking"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"thinking"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"thinking"}],"content":[{"type":"reasoning_text","text":"thinking"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"delta":"answer","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[0].Reasoning == nil || items[0].Reasoning.Content[0].Text != "thinking" || items[0].Reasoning.Status != ItemStatusCompleted {
		t.Errorf("item 0 = %+v, want a completed reasoning item %q at the LOWER index: the model thought before it answered", items[0].Reasoning, "thinking")
	}
	if items[1].Message == nil || items[1].Message.Content[0].Text != "answer" || items[1].Message.Status != ItemStatusInProgress {
		t.Errorf("item 1 = %+v, want an in_progress message %q", items[1].Message, "answer")
	}
}

// TestSingleChunkMarkerLeadingTwoPairsRoutesReasoningFirst is the same
// marker-leading shape with a SECOND reasoning span later in the same
// buffer: "<think>A</think>x<think>B</think>" has no leading content either,
// so reasoning-first is correct here for the same positive reason as the
// test above, not merely a default — see TWO MARKERS IN ONE BUFFER for why
// the two spans "A" and "B" still concatenate into one reasoning item
// regardless.
func TestSingleChunkMarkerLeadingTwoPairsRoutesReasoningFirst(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	events, err := a.Ingest(contentChunk("<think>A</think>x<think>B</think>"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	mID := "msg_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"delta":"AB"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"delta":"AB"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"AB"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"AB"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"AB"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"AB"}],"content":[{"type":"reasoning_text","text":"AB"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"delta":"x","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[0].Reasoning == nil || items[0].Reasoning.Content[0].Text != "AB" {
		t.Errorf("item 0 = %+v, want reasoning %q (the two spans 'A' and 'B' concatenated, per the splitter's own contract)", items[0].Reasoning, "AB")
	}
	if items[1].Message == nil || items[1].Message.Content[0].Text != "x" {
		t.Errorf("item 1 = %+v, want a message %q", items[1].Message, "x")
	}
}

// TestSingleChunkLeadingContentStillRoutesReasoningFirstWhenNothingOpen pins
// the ACCEPTED cost of ROUTING ORDER's "nothing open" branch: even when the
// buffer genuinely does have leading content before its marker
// ("before<think>THINK</think>after"), this file cannot tell that apart
// from the marker-leading shape above — both produce a non-empty
// Delta.Content — so reasoning STILL goes first here, and "before" ends up
// merged into the message that opens second rather than getting the lower
// index its own chronology would deserve. This is deliberate, documented,
// and pinned explicitly so a future edit cannot "fix" this case back to
// content-first without also breaking the two tests above — the same
// error as treating the "nothing open" branch as an extension of the
// message-already-open case, just approached from the opposite direction
// (see ROUTING ORDER in accumulator.go for why the two branches need
// separate arguments).
func TestSingleChunkLeadingContentStillRoutesReasoningFirstWhenNothingOpen(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	events, err := a.Ingest(contentChunk("before<think>THINK</think>after"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	mID := "msg_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"delta":"THINK"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"delta":"THINK"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"THINK"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"THINK"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"THINK"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"THINK"}],"content":[{"type":"reasoning_text","text":"THINK"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"delta":"beforeafter","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[0].Reasoning == nil || items[0].Reasoning.Content[0].Text != "THINK" || items[0].Reasoning.Status != ItemStatusCompleted {
		t.Errorf("item 0 = %+v, want a completed reasoning item %q", items[0].Reasoning, "THINK")
	}
	if items[1].Message == nil || items[1].Message.Content[0].Text != "beforeafter" || items[1].Message.Status != ItemStatusInProgress {
		t.Errorf("item 1 = %+v, want an in_progress message %q", items[1].Message, "beforeafter")
	}
}

// TestContentSpanBeforeReasoningSpanWhenMessageAlreadyOpen is C-1's other
// half, and the primary reproduction: a message is ALREADY open from an
// earlier chunk (the realistic multi-chunk shape, not the single-chunk edge
// case above) when a later chunk arrives whose one Split call yields BOTH a
// continuation of that message AND the start of a new reasoning span. The
// continuation must append to, and close, the ALREADY-OPEN message before
// the new reasoning item opens — opening reasoning first would close the
// message using only the text it had BEFORE this chunk, dropping "world"
// from it entirely and giving the new reasoning item a lower output_index
// than text the model had already started writing.
func TestContentSpanBeforeReasoningSpanWhenMessageAlreadyOpen(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	if _, err := a.Ingest(contentChunk("Hello ")); err != nil {
		t.Fatalf("Ingest (opens message): unexpected error: %v", err)
	}

	events, err := a.Ingest(contentChunk("world<think>pondering"))
	if err != nil {
		t.Fatalf("Ingest (mixed): unexpected error: %v", err)
	}

	mID := "msg_00000000000000000000000001"
	rID := "rs_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"delta":"world","logprobs":[]}`},
		{EventOutputTextDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"text":"Hello world","logprobs":[]}`},
		{EventContentPartDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"Hello world","annotations":[]}}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello world","annotations":[]}]}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"reasoning","id":"` + rID + `","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"` + rID + `","output_index":1,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":1,"summary_index":0,"delta":"pondering"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":1,"content_index":0,"delta":"pondering"}`},
	})
}

// TestReasoningSpanBeforeContentSpanWhenReasoningAlreadyOpen is the mirror
// regression proof: a reasoning item is already open, and a later chunk's
// one Split call yields both that item's continuation AND the start of new
// content. Here reasoning must go first — it is the already-open item's own
// continuation. This pairs with the content-already-open case elsewhere in
// this file so a change correcting one direction cannot silently break the
// other.
func TestReasoningSpanBeforeContentSpanWhenReasoningAlreadyOpen(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	if _, err := a.Ingest(contentChunk("<think>partial ")); err != nil {
		t.Fatalf("Ingest (opens reasoning): unexpected error: %v", err)
	}

	events, err := a.Ingest(contentChunk("thought</think>answer"))
	if err != nil {
		t.Fatalf("Ingest (mixed): unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	mID := "msg_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"delta":"thought"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"delta":"thought"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"partial thought"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"partial thought"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"partial thought"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"partial thought"}],"content":[{"type":"reasoning_text","text":"partial thought"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":1,"content_index":0,"delta":"answer","logprobs":[]}`},
	})
}

// --- chunking invariance: same logical stream, fed several different ways ---

// TestContentAccumulationIdenticalWholeVsByteByByte feeds the identical
// content text as one whole chunk and as one chunk per byte, then compares
// the fully closed item. Byte-by-byte is the most adversarial chunking for
// a bug where an accumulator reopens a new item on every fragment instead
// of continuing the one already open (the item count and ids would diverge
// immediately); whole-at-once is the least adversarial for that same bug,
// since a single call can never expose it. Comparing the CLOSED item rather
// than the raw event arrays is deliberate: the two runs necessarily emit a
// different NUMBER of output_text.delta events (one dozens-of-characters
// delta versus one per byte), so raw event-array equality is not a
// meaningful invariant here; the reconstructed final item is.
func TestContentAccumulationIdenticalWholeVsByteByByte(t *testing.T) {
	text := "The quick brown fox jumps."
	closer := reasoningFieldChunk("next") // forces closeMessage in both runs

	whole, _ := newTestAccumulator("reasoning_content")
	if _, err := whole.Ingest(contentChunk(text)); err != nil {
		t.Fatalf("Ingest (whole): unexpected error: %v", err)
	}
	if _, err := whole.Ingest(closer); err != nil {
		t.Fatalf("Ingest (whole, closer): unexpected error: %v", err)
	}

	byByte, _ := newTestAccumulator("reasoning_content")
	for i := 0; i < len(text); i++ {
		if _, err := byByte.Ingest(contentChunk(string(text[i]))); err != nil {
			t.Fatalf("Ingest (byte %d): unexpected error: %v", i, err)
		}
	}
	if _, err := byByte.Ingest(closer); err != nil {
		t.Fatalf("Ingest (byte, closer): unexpected error: %v", err)
	}

	wantJSON, err := json.Marshal(whole.Items()[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	gotJSON, err := json.Marshal(byByte.Items()[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("byte-by-byte closed item =\n%s\nwant (whole-chunk)\n%s", gotJSON, wantJSON)
	}
}

// TestReasoningAccumulationIdenticalWholeVsByteByByte mirrors the content
// case for the reasoning_content field, which (unlike inline markers) has
// no buffering of its own to interact with the accumulator's.
func TestReasoningAccumulationIdenticalWholeVsByteByByte(t *testing.T) {
	text := "Because the graph is acyclic, the walk terminates."
	closer := contentChunk("next")

	whole, _ := newTestAccumulator("reasoning_content")
	if _, err := whole.Ingest(reasoningFieldChunk(text)); err != nil {
		t.Fatalf("Ingest (whole): unexpected error: %v", err)
	}
	if _, err := whole.Ingest(closer); err != nil {
		t.Fatalf("Ingest (whole, closer): unexpected error: %v", err)
	}

	byByte, _ := newTestAccumulator("reasoning_content")
	for i := 0; i < len(text); i++ {
		if _, err := byByte.Ingest(reasoningFieldChunk(string(text[i]))); err != nil {
			t.Fatalf("Ingest (byte %d): unexpected error: %v", i, err)
		}
	}
	if _, err := byByte.Ingest(closer); err != nil {
		t.Fatalf("Ingest (byte, closer): unexpected error: %v", err)
	}

	wantJSON, _ := json.Marshal(whole.Items()[0])
	gotJSON, _ := json.Marshal(byByte.Items()[0])
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("byte-by-byte closed item =\n%s\nwant (whole-chunk)\n%s", gotJSON, wantJSON)
	}
}

// TestCoarseVsMiddleVsByteByByteInterleaveProducesIdenticalItems is the
// multi-item-interleave chunking-invariance check, across THREE chunkings,
// not two: coarse (splits exactly on marker boundaries, so no single Split
// call in this arm ever sees both a content span and a reasoning span —
// this arm alone exercises nothing the whole-string case does not),
// middle (deliberately cuts INSIDE both the leading word
// and the marker itself, so at least two of its chunks DO yield both spans
// from one Split call, the exact shape ROUTING ORDER exists for — this is
// the genuinely adversarial granularity, not the two extremes), and
// byte-by-byte (never yields both spans from one call at all, and is the
// most adversarial granularity for a reopen-on-every-fragment bug instead).
// The single-chunk collapse case, where a whole marker pair or more lands in
// ONE buffer with nothing open beforehand, is deliberately NOT part of this
// comparison — see TestSingleChunkMarkerLeadingOnePairRoutesReasoningFirst,
// TestSingleChunkMarkerLeadingTwoPairsRoutesReasoningFirst and
// TestSingleChunkLeadingContentStillRoutesReasoningFirstWhenNothingOpen for
// that, none of which is expected to match this one (see TWO MARKERS IN ONE
// BUFFER).
func TestCoarseVsMiddleVsByteByByteInterleaveProducesIdenticalItems(t *testing.T) {
	full := "before<think>THINKING</think>after"

	coarse, _ := newTestAccumulator("inline_think")
	for _, piece := range []string{"before", "<think>THINKING</think>", "after"} {
		if _, err := coarse.Ingest(contentChunk(piece)); err != nil {
			t.Fatalf("Ingest (coarse %q): unexpected error: %v", piece, err)
		}
	}

	// "befor"+"e<think>THINK"+"ING</think>af"+"ter" reassembles to `full`
	// byte for byte, but the second and third chunks each cut INSIDE a
	// span: "e<think>THINK" carries the tail of "before" AND the head of
	// the reasoning span in one Split call (ROUTING ORDER's
	// message-already-open direction); "ING</think>af" carries the tail of
	// the reasoning span, its close, AND the head of "after" in one call
	// (ROUTING ORDER's reasoning-already-open direction). Both directions
	// of the already-open ordering rule are exercised by construction here,
	// not by accident of where a coarser chunking happened to land.
	middle, _ := newTestAccumulator("inline_think")
	for _, piece := range []string{"befor", "e<think>THINK", "ING</think>af", "ter"} {
		if _, err := middle.Ingest(contentChunk(piece)); err != nil {
			t.Fatalf("Ingest (middle %q): unexpected error: %v", piece, err)
		}
	}

	byByte, _ := newTestAccumulator("inline_think")
	for i := 0; i < len(full); i++ {
		if _, err := byByte.Ingest(contentChunk(string(full[i]))); err != nil {
			t.Fatalf("Ingest (byte %d): unexpected error: %v", i, err)
		}
	}

	wantJSON, err := json.Marshal(coarse.Items())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for name, acc := range map[string]*Accumulator{"middle": middle, "byByte": byByte} {
		gotJSON, err := json.Marshal(acc.Items())
		if err != nil {
			t.Fatalf("marshal (%s): %v", name, err)
		}
		if string(gotJSON) != string(wantJSON) {
			t.Errorf("%s Items() =\n%s\nwant (coarse chunking)\n%s", name, gotJSON, wantJSON)
		}
	}

	items := coarse.Items()
	if len(items) != 3 {
		t.Fatalf("len(Items()) = %d, want 3 (message/before, reasoning/THINKING, message/after)", len(items))
	}
	if items[0].Message.Content[0].Text != "before" || items[0].Message.Status != ItemStatusCompleted {
		t.Errorf("item 0 = %+v, want completed message %q", items[0].Message, "before")
	}
	if items[1].Reasoning.Content[0].Text != "THINKING" || items[1].Reasoning.Status != ItemStatusCompleted {
		t.Errorf("item 1 = %+v, want completed reasoning %q", items[1].Reasoning, "THINKING")
	}
	if items[2].Message.Content[0].Text != "after" || items[2].Message.Status != ItemStatusInProgress {
		t.Errorf("item 2 = %+v, want in_progress message %q", items[2].Message, "after")
	}
}

// --- chunks and choices that fit no rule ---

func TestEmptyDeltaChunkProducesNoEventsAndNoStateChange(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	// A role-only announce chunk: the common shape of the very first
	// streamed chunk from many upstreams.
	events, err := a.Ingest(deltaChunk(ChatDelta{Role: ChatRoleAssistant}))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("role-only chunk produced %d events, want 0: %v", len(events), eventTypes(events))
	}
	if len(a.Items()) != 0 {
		t.Errorf("Items() after a role-only chunk = %d, want 0", len(a.Items()))
	}
}

func TestChoiceWithNilDeltaOnlyRecordsFinishReason(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	chunk := &ChatChunk{Choices: []ChatChoice{{
		Index:        0,
		Message:      &ChatMessage{Role: ChatRoleAssistant, Content: json.RawMessage(`"whole thing"`)},
		FinishReason: strptr("stop"),
	}}}
	events, err := a.Ingest(chunk)
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("nil-delta choice produced %d events, want 0: %v", len(events), eventTypes(events))
	}
	if got := a.FinishReason(); got != "stop" {
		t.Errorf("FinishReason() = %q, want %q", got, "stop")
	}
}

func TestNilChunkIsNoop(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	events, err := a.Ingest(nil)
	if err != nil {
		t.Fatalf("Ingest(nil): unexpected error: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("Ingest(nil) produced %d events, want 0", len(events))
	}
	if len(a.Items()) != 0 || a.Usage() != nil || a.FinishReason() != "" {
		t.Errorf("Ingest(nil) changed accumulator state")
	}
}

// --- field precedence ---

func TestReasoningContentFieldWinsWhenBothReasoningFieldsSet(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(deltaChunk(ChatDelta{
		ReasoningContent: strptr("field-wins"),
		Reasoning:        strptr("ignored"),
	}))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	delta := events[2].Payload.(ReasoningSummaryTextDeltaPayload)
	if delta.Delta != "field-wins" {
		t.Errorf("Delta = %q, want %q (ReasoningContent must win when both are set)", delta.Delta, "field-wins")
	}
}

// TestEmptyReasoningContentDoesNotMaskNonEmptyReasoning guards the
// invisible-thinking failure class this whole component exists to prevent:
// a non-nil pointer to an EMPTY string in ReasoningContent must never win
// over a non-nil pointer to a REAL string in Reasoning just because
// ReasoningContent is checked first. Before this was fixed, this exact
// input produced zero reasoning events and silently dropped the thinking,
// with nothing anywhere reporting an error.
func TestEmptyReasoningContentDoesNotMaskNonEmptyReasoning(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(deltaChunk(ChatDelta{
		ReasoningContent: strptr(""),
		Reasoning:        strptr("real thinking"),
	}))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	if len(events) == 0 {
		t.Fatalf("Ingest produced zero events: the non-empty Reasoning field was masked by the empty ReasoningContent field")
	}
	delta := events[2].Payload.(ReasoningSummaryTextDeltaPayload)
	if delta.Delta != "real thinking" {
		t.Errorf("Delta = %q, want %q", delta.Delta, "real thinking")
	}
}

// --- OnChunkCPU ---

func TestOnChunkCPUReceivesOneDurationPerIngestCall(t *testing.T) {
	var calls int
	mint := testMint()
	a := NewAccumulator(AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        mint,
		OnChunkCPU:    func(time.Duration) { calls++ },
	})

	if _, err := a.Ingest(contentChunk("a")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if _, err := a.Ingest(contentChunk("b")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if calls != 2 {
		t.Errorf("OnChunkCPU called %d times, want 2", calls)
	}
}

// --- OutputIndex / zero-value accumulator ---

func TestOutputIndexReportsNextIndex(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	if got := a.OutputIndex(); got != 0 {
		t.Fatalf("OutputIndex() before anything opened = %d, want 0", got)
	}
	if _, err := a.Ingest(contentChunk("x")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if got := a.OutputIndex(); got != 1 {
		t.Fatalf("OutputIndex() after one item opened = %d, want 1", got)
	}
	if _, err := a.Ingest(reasoningFieldChunk("y")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if got := a.OutputIndex(); got != 2 {
		t.Fatalf("OutputIndex() after two items opened = %d, want 2", got)
	}
}

func TestZeroValueAccumulatorBeforeAnyIngest(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	if a.Usage() != nil {
		t.Errorf("Usage() = %+v, want nil", a.Usage())
	}
	if a.FinishReason() != "" {
		t.Errorf("FinishReason() = %q, want empty", a.FinishReason())
	}
	if len(a.Items()) != 0 {
		t.Errorf("Items() = %v, want empty", a.Items())
	}
	if a.OutputIndex() != 0 {
		t.Errorf("OutputIndex() = %d, want 0", a.OutputIndex())
	}
}

// --- id prefixes stay in step with internal/ids, without importing it from
// production code (see accumulator.go's own comment on reasoningItemPrefix) ---

func TestIDPrefixesMatchIDsPackage(t *testing.T) {
	if reasoningItemPrefix != ids.PrefixReasoning {
		t.Errorf("reasoningItemPrefix = %q, ids.PrefixReasoning = %q, want equal", reasoningItemPrefix, ids.PrefixReasoning)
	}
	if messageItemPrefix != ids.PrefixMessage {
		t.Errorf("messageItemPrefix = %q, ids.PrefixMessage = %q, want equal", messageItemPrefix, ids.PrefixMessage)
	}
	if functionCallItemPrefix != ids.PrefixFunctionCall {
		t.Errorf("functionCallItemPrefix = %q, ids.PrefixFunctionCall = %q, want equal", functionCallItemPrefix, ids.PrefixFunctionCall)
	}
	if toolCallIDPrefix != ids.PrefixToolCall {
		t.Errorf("toolCallIDPrefix = %q, ids.PrefixToolCall = %q, want equal", toolCallIDPrefix, ids.PrefixToolCall)
	}
}

// --- unexported item constructors: pinned directly, exercised nowhere else in this file ---

func TestNewReasoningItemShape(t *testing.T) {
	item := newReasoningItem("rs_x")
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"type":"reasoning","id":"rs_x","summary":[],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}`
	if string(got) != want {
		t.Errorf("newReasoningItem(\"rs_x\") =\n%s\nwant\n%s", got, want)
	}
}

func TestNewMessageItemShape(t *testing.T) {
	item := newMessageItem("msg_x")
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"type":"message","id":"msg_x","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}`
	if string(got) != want {
		t.Errorf("newMessageItem(\"msg_x\") =\n%s\nwant\n%s", got, want)
	}

	// The JSON string above already proves the WIRE shows "annotations":[],
	// but ContentPart.MarshalJSON papers over a nil Annotations with [] on
	// its own, so that alone cannot tell "constructed non-nil" apart from
	// "constructed nil, fixed only at marshal time." A Go consumer that
	// reads item.Message.Content[0].Annotations before anything marshals it
	// sees the nil either way this test's JSON comparison would pass; only
	// this direct nil check catches a future edit that swaps NewOutputText
	// for a raw ContentPart{} literal (see newMessageItem's own doc
	// comment for why that matters).
	if item.Message.Content[0].Annotations == nil {
		t.Error("newMessageItem's content part has a nil Annotations at construction, not just an empty one; must use NewOutputText, never a raw ContentPart{} literal")
	}
}

// TestTextDeltaWithEmptyContentIsFullNoOp guards the no-padding rule at the
// method itself, not just at Ingest's own guard: calling textDelta("")
// directly must not close whatever was open, must not open a message, and
// must return the events slice completely unchanged, regardless of what
// state the accumulator was in when called. Ingest never makes this call
// today, but the method's OWN contract must not invite it — see the doc
// comment's EMPTY DELTAS and REFUSAL sections.
func TestTextDeltaWithEmptyContentIsFullNoOp(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("open reasoning")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if got := len(a.Items()); got != 1 {
		t.Fatalf("len(Items()) before textDelta(\"\") = %d, want 1", got)
	}

	before := len(a.Items())
	events := a.textDelta(nil, "")
	if len(events) != 0 {
		t.Errorf("textDelta(nil, \"\") returned %d events, want 0: %v", len(events), eventTypes(events))
	}
	if got := len(a.Items()); got != before {
		t.Errorf("textDelta(\"\") changed Items() from %d to %d: it must not open a padding item nor close the one already open", before, got)
	}
	if a.open != openReasoning {
		t.Errorf("a.open = %v after textDelta(\"\"), want it to stay openReasoning (untouched)", a.open)
	}
}

// TestUsageSurvivesATrailingChunkWithNoUsage guards the usage guard itself,
// not just the shape of a single usage-bearing chunk: a chunk carrying
// content but no Usage object must never reset a previously recorded real
// Usage() to nil or to zero counts. Nothing in the required-scenario tests
// exercises a SECOND chunk after the usage-bearing one, so an unconditional
// `a.usage = UsageFromChat(chunk.Usage)` (dropping the nil guard) would have
// zeroed the counts here and gone uncaught by every other test in this file.
func TestUsageSurvivesATrailingChunkWithNoUsage(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(usageOnlyChunk(10, 5, 15)); err != nil {
		t.Fatalf("Ingest (usage): unexpected error: %v", err)
	}
	if _, err := a.Ingest(contentChunk("more text, no usage on this chunk")); err != nil {
		t.Fatalf("Ingest (no usage): unexpected error: %v", err)
	}

	want := UsageFromChat(&ChatUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15})
	got := a.Usage()
	if got == nil || *got != *want {
		t.Errorf("Usage() after a trailing no-usage chunk = %+v, want unchanged %+v", got, want)
	}
}

// --- tool calls ---

// TestToolCallOpensEmitsAddedThenArgumentDeltasNoContentPart is required
// scenario 1: a function call emits output_item.added then argument
// deltas with NO content-part layer, and Close concatenates the streamed
// fragments into the complete arguments string.
func TestToolCallOpensEmitsAddedThenArgumentDeltasNoContentPart(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(toolCallChunk(0, "call_abc", "get_weather", `{"x"`))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	id := "fc_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"function_call","id":"` + id + `","call_id":"call_abc","name":"get_weather","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id + `","output_index":0,"delta":"{\"x\""}`},
	})

	events2, err := a.Ingest(toolArgsChunk(0, ":1"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertEvents(t, events2, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id + `","output_index":0,"delta":":1"}`},
	})

	events3, err := a.Ingest(toolArgsChunk(0, "}"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	assertEvents(t, events3, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id + `","output_index":0,"delta":"}"}`},
	})

	closeEvents, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	assertEvents(t, closeEvents, []wantEvent{
		{EventFunctionCallArgumentsDone, `{"item_id":"` + id + `","output_index":0,"arguments":"{\"x\":1}"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"function_call","id":"` + id + `","call_id":"call_abc","name":"get_weather","arguments":"{\"x\":1}","status":"completed"}}`},
	})

	// No content_part event of any kind appears anywhere in this call's
	// whole lifecycle: a function call has no content-part layer at all.
	for _, batch := range [][]Event{events, events2, events3, closeEvents} {
		for _, e := range batch {
			if e.Type == EventContentPartAdded || e.Type == EventContentPartDone {
				t.Fatalf("unexpected %q event on a function_call item", e.Type)
			}
		}
	}

	items := a.Items()
	if len(items) != 1 || items[0].FunctionCall == nil || items[0].FunctionCall.Arguments != `{"x":1}` {
		t.Errorf("Items() = %+v, want one function_call with arguments %q", items, `{"x":1}`)
	}
}

// TestToolCallTwoIndicesBothStayOpenSimultaneously pins that a second tool
// call's own stream index arriving does not close a first, still-open
// call. A real acceptance upstream honouring ChatRequest.ParallelToolCalls
// streams several calls' fragments genuinely interleaved by index, none
// finishing before another starts, so a second index arriving must NOT
// close the first — both stay open, tracked independently.
func TestToolCallTwoIndicesBothStayOpenSimultaneously(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events1, err := a.Ingest(toolCallChunk(0, "call_1", "foo", "{}"))
	if err != nil {
		t.Fatalf("Ingest (first call): unexpected error: %v", err)
	}
	id0 := "fc_00000000000000000000000001"
	assertEvents(t, events1, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"function_call","id":"` + id0 + `","call_id":"call_1","name":"foo","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id0 + `","output_index":0,"delta":"{}"}`},
	})

	// The second call's own index arriving must NOT close the first:
	// closing on a different index's mere arrival is exactly the bug this
	// test guards against.
	events2, err := a.Ingest(toolCallChunk(1, "call_2", "bar", ""))
	if err != nil {
		t.Fatalf("Ingest (second call): unexpected error: %v", err)
	}
	id1 := "fc_00000000000000000000000002"
	assertEvents(t, events2, []wantEvent{
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"function_call","id":"` + id1 + `","call_id":"call_2","name":"bar","arguments":"","status":"in_progress"}}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[0].FunctionCall.Status != ItemStatusInProgress || items[0].FunctionCall.Arguments != "{}" {
		t.Errorf("item 0 = %+v, want STILL in_progress with arguments %q (must not have closed when index 1 arrived)", items[0].FunctionCall, "{}")
	}
	if items[1].FunctionCall.Status != ItemStatusInProgress {
		t.Errorf("item 1 status = %q, want %q", items[1].FunctionCall.Status, ItemStatusInProgress)
	}
}

// TestToolCallsInterleavedMultiFragmentArgumentsForTwoCalls is the
// regression test for treating a different call's own stream index as a
// closing signal: two calls each stream SEVERAL argument fragments,
// genuinely interleaved by index — some sharing one chunk's own tool_calls
// array, some arriving in separate chunks in the opposite order — and
// neither call's own index arriving may close the OTHER. Closing on that
// signal would produce a premature function_call_arguments.done carrying
// truncated, invalid JSON for whichever call was still receiving fragments
// when the other call's index appeared, while the correctly-routed full
// string sat only in the stored item. This is also the coverage a single
// call streaming multiple fragments cannot exercise on its own: no
// single-call test streams a multi-fragment argument to any call except
// the first, so a mutation that appends every continuation onto whichever
// call opened first (merging both calls' fragments into one nonsense
// string while leaving the other's Arguments empty) would survive a suite
// that never puts two calls' own fragments in flight together.
func TestToolCallsInterleavedMultiFragmentArgumentsForTwoCalls(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	// Both calls open together, in ONE chunk's tool_calls array, since a
	// real upstream streaming parallel calls routinely opens more than one
	// per chunk rather than one at a time.
	events1, err := a.Ingest(multiToolCallChunk(
		toolCallFragment(0, "call_a", "fn_a", ""),
		toolCallFragment(1, "call_b", "fn_b", ""),
	))
	if err != nil {
		t.Fatalf("Ingest (both open): unexpected error: %v", err)
	}
	id0 := "fc_00000000000000000000000001"
	id1 := "fc_00000000000000000000000002"
	assertEvents(t, events1, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"function_call","id":"` + id0 + `","call_id":"call_a","name":"fn_a","arguments":"","status":"in_progress"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"function_call","id":"` + id1 + `","call_id":"call_b","name":"fn_b","arguments":"","status":"in_progress"}}`},
	})

	// Both calls' first argument fragments, interleaved, in ONE chunk.
	events2, err := a.Ingest(multiToolCallChunk(
		toolArgsFragment(0, `{"a"`),
		toolArgsFragment(1, `{"b"`),
	))
	if err != nil {
		t.Fatalf("Ingest (interleaved fragment 1): unexpected error: %v", err)
	}
	assertEvents(t, events2, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id0 + `","output_index":0,"delta":"{\"a\""}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id1 + `","output_index":1,"delta":"{\"b\""}`},
	})

	// Remaining fragments, across SEPARATE chunks, call 1 arriving before
	// call 0 this time: arrival order must not matter to either call's own
	// accumulation.
	events3, err := a.Ingest(toolArgsChunk(1, ":2"))
	if err != nil {
		t.Fatalf("Ingest (call 1 frag 2): unexpected error: %v", err)
	}
	assertEvents(t, events3, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id1 + `","output_index":1,"delta":":2"}`},
	})

	events4, err := a.Ingest(toolArgsChunk(0, ":1"))
	if err != nil {
		t.Fatalf("Ingest (call 0 frag 2): unexpected error: %v", err)
	}
	assertEvents(t, events4, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id0 + `","output_index":0,"delta":":1"}`},
	})

	events5, err := a.Ingest(toolArgsChunk(1, "}"))
	if err != nil {
		t.Fatalf("Ingest (call 1 frag 3): unexpected error: %v", err)
	}
	assertEvents(t, events5, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id1 + `","output_index":1,"delta":"}"}`},
	})

	events6, err := a.Ingest(toolArgsChunk(0, "}"))
	if err != nil {
		t.Fatalf("Ingest (call 0 frag 3): unexpected error: %v", err)
	}
	assertEvents(t, events6, []wantEvent{
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id0 + `","output_index":0,"delta":"}"}`},
	})

	// Neither call has closed yet: a call only closes via a kind transition
	// or Close, never via fragment routing for either index.
	for _, batch := range [][]Event{events1, events2, events3, events4, events5, events6} {
		for _, e := range batch {
			if e.Type == EventFunctionCallArgumentsDone || e.Type == EventOutputItemDone {
				t.Fatalf("unexpected %q before Close", e.Type)
			}
		}
	}

	closeEvents, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	// Reverse of open order: call 1 (opened second) closes first.
	assertEvents(t, closeEvents, []wantEvent{
		{EventFunctionCallArgumentsDone, `{"item_id":"` + id1 + `","output_index":1,"arguments":"{\"b\":2}"}`},
		{EventOutputItemDone, `{"output_index":1,"item":{"type":"function_call","id":"` + id1 + `","call_id":"call_b","name":"fn_b","arguments":"{\"b\":2}","status":"completed"}}`},
		{EventFunctionCallArgumentsDone, `{"item_id":"` + id0 + `","output_index":0,"arguments":"{\"a\":1}"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"function_call","id":"` + id0 + `","call_id":"call_a","name":"fn_a","arguments":"{\"a\":1}","status":"completed"}}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[0].FunctionCall.Arguments != `{"a":1}` {
		t.Errorf("call 0 final arguments = %q, want %q", items[0].FunctionCall.Arguments, `{"a":1}`)
	}
	if items[1].FunctionCall.Arguments != `{"b":2}` {
		t.Errorf("call 1 final arguments = %q, want %q", items[1].FunctionCall.Arguments, `{"b":2}`)
	}
}

// TestReusedIndexAfterCloseOpensFreshItemNeverAppendsToClosed pins that a
// fragment for an index whose call has already closed opens a FRESH item
// at a NEW output index, using whatever id/name/arguments THIS fragment
// carries, and never touches the closed item's own stored Arguments again.
// Silently folding a re-issued fragment into an already-closed item's
// Arguments instead would risk corrupting already-final JSON, or
// misattributing a genuinely new call's own id and name onto the wrong
// item.
func TestReusedIndexAfterCloseOpensFreshItemNeverAppendsToClosed(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(toolCallChunk(0, "call_1", "foo", "a")); err != nil {
		t.Fatalf("Ingest (open call 0): unexpected error: %v", err)
	}
	// A kind transition (reasoning opening) is the only way a call closes
	// mid-stream; it closes call 0 as a side effect.
	if _, err := a.Ingest(reasoningFieldChunk("hi")); err != nil {
		t.Fatalf("Ingest (reasoning closes call 0): unexpected error: %v", err)
	}

	events, err := a.Ingest(toolCallChunk(0, "call_3", "baz", "more"))
	if err != nil {
		t.Fatalf("Ingest (index 0 reused): unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000002"
	freshID := "fc_00000000000000000000000003"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":1,"summary_index":0,"text":"hi"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":1,"summary_index":0,"part":{"type":"summary_text","text":"hi"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":1,"content_index":0,"text":"hi"}`},
		{EventOutputItemDone, `{"output_index":1,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"hi"}],"content":[{"type":"reasoning_text","text":"hi"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":2,"item":{"type":"function_call","id":"` + freshID + `","call_id":"call_3","name":"baz","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + freshID + `","output_index":2,"delta":"more"}`},
	})

	items := a.Items()
	if len(items) != 3 {
		t.Fatalf("len(Items()) = %d, want 3", len(items))
	}
	if items[0].FunctionCall.Arguments != "a" || items[0].FunctionCall.CallID != "call_1" || items[0].FunctionCall.Name != "foo" {
		t.Errorf("original call 0 = %+v, want untouched (arguments %q, call_id %q, name %q)", items[0].FunctionCall, "a", "call_1", "foo")
	}
	if items[0].FunctionCall.Status != ItemStatusCompleted {
		t.Errorf("original call 0 status = %q, want %q", items[0].FunctionCall.Status, ItemStatusCompleted)
	}
	if items[2].FunctionCall.Arguments != "more" || items[2].FunctionCall.CallID != "call_3" || items[2].FunctionCall.Name != "baz" {
		t.Errorf("fresh call = %+v, want its own id/name/arguments (arguments %q, call_id %q, name %q)", items[2].FunctionCall, "more", "call_3", "baz")
	}
	if items[2].FunctionCall.Status != ItemStatusInProgress {
		t.Errorf("fresh call status = %q, want %q", items[2].FunctionCall.Status, ItemStatusInProgress)
	}
}

// TestCloseWithFinishLengthMarksAllOpenCallsIncomplete extends
// TestCloseWithFinishLengthMarksOpenCallIncomplete to the multi-call case:
// EVERY call still open when the stream ends closes incomplete together,
// not just whichever one happens to be tracked as "the" open call.
func TestCloseWithFinishLengthMarksAllOpenCallsIncomplete(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(toolCallChunk(0, "call_1", "foo", "{")); err != nil {
		t.Fatalf("Ingest (call 0): unexpected error: %v", err)
	}
	if _, err := a.Ingest(toolCallChunk(1, "call_2", "bar", "{")); err != nil {
		t.Fatalf("Ingest (call 1): unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk(FinishLength)); err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}

	if _, err := a.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	for i, it := range items {
		if it.FunctionCall.Status != ItemStatusIncomplete {
			t.Errorf("item %d status = %q, want %q", i, it.FunctionCall.Status, ItemStatusIncomplete)
		}
	}
}

// TestBoundedCallIDMintsFreshWhenUpstreamIDTooLong pins the minor finding:
// an upstream call id passing through unbounded is the one path a foreign,
// non-minted id could otherwise reach a client as this service's own.
func TestBoundedCallIDMintsFreshWhenUpstreamIDTooLong(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	tooLong := strings.Repeat("x", toolCallIDMaxLen+1)
	if _, err := a.Ingest(toolCallChunk(0, tooLong, "foo", "")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1", len(items))
	}
	call := items[0].FunctionCall
	if call.CallID == tooLong {
		t.Fatalf("CallID = the oversized upstream id verbatim (len %d), want a minted replacement within the %d ceiling", len(tooLong), toolCallIDMaxLen)
	}
	if len(call.CallID) > toolCallIDMaxLen {
		t.Errorf("CallID length = %d, want <= %d", len(call.CallID), toolCallIDMaxLen)
	}
	wantCallID := "call_00000000000000000000000001"
	if call.CallID != wantCallID {
		t.Errorf("CallID = %q, want minted %q", call.CallID, wantCallID)
	}
}

// TestBoundedCallIDAcceptsExactlyMaxLen guards the boundary itself: exactly
// toolCallIDMaxLen characters is still within the ceiling and must pass
// through verbatim, not be replaced.
func TestBoundedCallIDAcceptsExactlyMaxLen(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	exact := strings.Repeat("x", toolCallIDMaxLen)
	if _, err := a.Ingest(toolCallChunk(0, exact, "foo", "")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	items := a.Items()
	if items[0].FunctionCall.CallID != exact {
		t.Errorf("CallID = %q, want the upstream id verbatim at exactly the ceiling (%d chars)", items[0].FunctionCall.CallID, toolCallIDMaxLen)
	}
}

// TestToolCallIDMaxLenMatchesIDsPackage pins toolCallIDMaxLen against
// ids.MaxLen, the same technique reasoningItemPrefix's own comment
// documents for the id prefix constants.
func TestToolCallIDMaxLenMatchesIDsPackage(t *testing.T) {
	if toolCallIDMaxLen != ids.MaxLen {
		t.Errorf("toolCallIDMaxLen = %d, ids.MaxLen = %d, want equal", toolCallIDMaxLen, ids.MaxLen)
	}
}

// TestToolDeltaMintsCallIDWhenMissing pins the "mints call_ for a missing
// call id" contract rule.
func TestToolDeltaMintsCallIDWhenMissing(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(toolCallChunk(0, "", "foo", "")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1", len(items))
	}
	call := items[0].FunctionCall
	wantCallID := "call_00000000000000000000000001"
	wantID := "fc_00000000000000000000000002"
	if call.CallID != wantCallID {
		t.Errorf("CallID = %q, want %q (minted since the upstream sent none)", call.CallID, wantCallID)
	}
	if call.ID != wantID {
		t.Errorf("ID = %q, want %q", call.ID, wantID)
	}
}

// TestToolDeltaClosesOpenReasoningBeforeOpeningCall proves the kind
// transition into a tool call goes through the same closeOpenExcept choke
// point every other transition uses.
func TestToolDeltaClosesOpenReasoningBeforeOpeningCall(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("thinking")); err != nil {
		t.Fatalf("Ingest (reasoning): unexpected error: %v", err)
	}

	events, err := a.Ingest(toolCallChunk(0, "call_1", "foo", "arg"))
	if err != nil {
		t.Fatalf("Ingest (tool call): unexpected error: %v", err)
	}

	rID := "rs_00000000000000000000000001"
	cID := "fc_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"thinking"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"thinking"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"thinking"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"thinking"}],"content":[{"type":"reasoning_text","text":"thinking"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"function_call","id":"` + cID + `","call_id":"call_1","name":"foo","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + cID + `","output_index":1,"delta":"arg"}`},
	})
}

// TestToolDeltaClosesOpenMessageBeforeOpeningCall mirrors the above for a
// message item.
func TestToolDeltaClosesOpenMessageBeforeOpeningCall(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(contentChunk("answer so far")); err != nil {
		t.Fatalf("Ingest (message): unexpected error: %v", err)
	}

	events, err := a.Ingest(toolCallChunk(0, "call_1", "foo", "arg"))
	if err != nil {
		t.Fatalf("Ingest (tool call): unexpected error: %v", err)
	}

	mID := "msg_00000000000000000000000001"
	cID := "fc_00000000000000000000000002"
	assertEvents(t, events, []wantEvent{
		{EventOutputTextDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"text":"answer so far","logprobs":[]}`},
		{EventContentPartDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"answer so far","annotations":[]}}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"completed","content":[{"type":"output_text","text":"answer so far","annotations":[]}]}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"function_call","id":"` + cID + `","call_id":"call_1","name":"foo","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + cID + `","output_index":1,"delta":"arg"}`},
	})
}

// TestFunctionCallItemShape mirrors TestNewReasoningItemShape/
// TestNewMessageItemShape for the third of the three unexported item
// constructors this file pins directly.
func TestFunctionCallItemShape(t *testing.T) {
	item := functionCallItem("fc_x", "call_x", "get_weather")
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"type":"function_call","id":"fc_x","call_id":"call_x","name":"get_weather","arguments":"","status":"in_progress"}`
	if string(got) != want {
		t.Errorf("functionCallItem(...) =\n%s\nwant\n%s", got, want)
	}
}

// TestToolCallArgumentAccumulationIdenticalWholeVsMiddleVsByteByByte is the
// chunking-granularity check for argument concatenation: whole, byte-by-
// byte, and a middle granularity that cuts INSIDE the JSON string value
// rather than at a natural boundary.
func TestToolCallArgumentAccumulationIdenticalWholeVsMiddleVsByteByByte(t *testing.T) {
	full := `{"city":"Paris"}`

	whole, _ := newTestAccumulator("reasoning_content")
	if _, err := whole.Ingest(toolCallChunk(0, "call_1", "get_weather", "")); err != nil {
		t.Fatalf("Ingest (whole, open): unexpected error: %v", err)
	}
	if _, err := whole.Ingest(toolArgsChunk(0, full)); err != nil {
		t.Fatalf("Ingest (whole, args): unexpected error: %v", err)
	}
	if _, err := whole.Close(); err != nil {
		t.Fatalf("Close (whole): unexpected error: %v", err)
	}

	middle, _ := newTestAccumulator("reasoning_content")
	if _, err := middle.Ingest(toolCallChunk(0, "call_1", "get_weather", "")); err != nil {
		t.Fatalf("Ingest (middle, open): unexpected error: %v", err)
	}
	for _, piece := range []string{`{"city":"Par`, `is"}`} {
		if _, err := middle.Ingest(toolArgsChunk(0, piece)); err != nil {
			t.Fatalf("Ingest (middle %q): unexpected error: %v", piece, err)
		}
	}
	if _, err := middle.Close(); err != nil {
		t.Fatalf("Close (middle): unexpected error: %v", err)
	}

	byByte, _ := newTestAccumulator("reasoning_content")
	if _, err := byByte.Ingest(toolCallChunk(0, "call_1", "get_weather", "")); err != nil {
		t.Fatalf("Ingest (byByte, open): unexpected error: %v", err)
	}
	for i := 0; i < len(full); i++ {
		if _, err := byByte.Ingest(toolArgsChunk(0, string(full[i]))); err != nil {
			t.Fatalf("Ingest (byByte byte %d): unexpected error: %v", i, err)
		}
	}
	if _, err := byByte.Close(); err != nil {
		t.Fatalf("Close (byByte): unexpected error: %v", err)
	}

	want := whole.Items()[0].FunctionCall.Arguments
	if want != full {
		t.Fatalf("whole accumulation = %q, want %q", want, full)
	}
	for name, acc := range map[string]*Accumulator{"middle": middle, "byByte": byByte} {
		got := acc.Items()[0].FunctionCall.Arguments
		if got != want {
			t.Errorf("%s accumulation = %q, want %q", name, got, want)
		}
	}
}

// --- Close discharges two obligations: flushing any content or reasoning
// bytes the splitter was still holding back, and closing every still-open
// item with the correct terminal status for how the stream ended ---

// TestCloseFlushesHeldBackContentBytesEndingMidMarker discharges the
// "held-back bytes" obligation for content: a stream ending mid-marker
// must not silently drop the tail the splitter was holding back.
func TestCloseFlushesHeldBackContentBytesEndingMidMarker(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	if _, err := a.Ingest(contentChunk("hello <th")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	items := a.Items()
	if len(items) != 1 || items[0].Message.Content[0].Text != "hello " {
		t.Fatalf("Items() before Close = %+v, want one message %q (the trailing \"<th\" is held back)", items, "hello ")
	}

	events, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	mID := "msg_00000000000000000000000001"
	// encoding/json's default HTML-safe escaping renders "<" as < on
	// the wire even outside a browser context; the exact-payload comparison
	// below must expect that escaped form, not the literal byte.
	assertEvents(t, events, []wantEvent{
		{EventOutputTextDelta, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"delta":"\u003cth","logprobs":[]}`},
		{EventOutputTextDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"text":"hello \u003cth","logprobs":[]}`},
		{EventContentPartDone, `{"item_id":"` + mID + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"hello \u003cth","annotations":[]}}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"message","id":"` + mID + `","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello \u003cth","annotations":[]}]}}`},
	})

	items = a.Items()
	if items[0].Message.Content[0].Text != "hello <th" {
		t.Errorf("final text = %q, want %q (the held-back tail must survive Close via Flush)", items[0].Message.Content[0].Text, "hello <th")
	}
	if items[0].Message.Status != ItemStatusCompleted {
		t.Errorf("status = %q, want %q", items[0].Message.Status, ItemStatusCompleted)
	}
}

// TestCloseFlushesHeldBackReasoningBytesInsideUnclosedBlock discharges the
// same obligation for the inside-a-block case: truncated thinking that
// never received its closing marker.
func TestCloseFlushesHeldBackReasoningBytesInsideUnclosedBlock(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	if _, err := a.Ingest(contentChunk("<think>foo</th")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	items := a.Items()
	if len(items) != 1 || items[0].Reasoning.Content[0].Text != "foo" {
		t.Fatalf("Items() before Close = %+v, want one reasoning item %q (the trailing \"</th\" is held back)", items, "foo")
	}

	events, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	rID := "rs_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventReasoningSummaryTextDelta, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"delta":"\u003c/th"}`},
		{EventReasoningTextDelta, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"delta":"\u003c/th"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"text":"foo\u003c/th"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"` + rID + `","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"foo\u003c/th"}}`},
		{EventReasoningTextDone, `{"item_id":"` + rID + `","output_index":0,"content_index":0,"text":"foo\u003c/th"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"` + rID + `","summary":[{"type":"summary_text","text":"foo\u003c/th"}],"content":[{"type":"reasoning_text","text":"foo\u003c/th"}],"status":"completed"}}`},
	})
}

// TestCloseWithFinishLengthMarksOpenReasoningIncomplete discharges the
// second obligation for reasoning: a stream ending because the output cap
// was hit closes the still-open item ItemStatusIncomplete, never
// ItemStatusCompleted.
func TestCloseWithFinishLengthMarksOpenReasoningIncomplete(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("Just thinking, cap hit.")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk(FinishLength)); err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}

	events, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	if len(events) == 0 {
		t.Fatalf("Close produced no events, want the still-open reasoning item to close")
	}
	done := events[len(events)-1]
	if done.Type != EventOutputItemDone {
		t.Fatalf("last event = %q, want %q", done.Type, EventOutputItemDone)
	}
	item := done.Payload.(OutputItemPayload).Item
	if item.Reasoning == nil || item.Reasoning.Status != ItemStatusIncomplete {
		t.Errorf("closed reasoning item = %+v, want status %q", item.Reasoning, ItemStatusIncomplete)
	}

	items := a.Items()
	if items[0].Reasoning.Status != ItemStatusIncomplete {
		t.Errorf("Items()[0].Reasoning.Status = %q, want %q", items[0].Reasoning.Status, ItemStatusIncomplete)
	}
}

// TestCloseWithFinishLengthMarksOpenMessageIncomplete mirrors the above for
// a message item.
func TestCloseWithFinishLengthMarksOpenMessageIncomplete(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(contentChunk("truncated mid")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk(FinishLength)); err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}

	if _, err := a.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}

	items := a.Items()
	if items[0].Message.Status != ItemStatusIncomplete {
		t.Errorf("status = %q, want %q", items[0].Message.Status, ItemStatusIncomplete)
	}
}

// TestCloseWithFinishLengthMarksOpenCallIncomplete mirrors the above for a
// tool call item, including that the (truncated, possibly invalid-JSON)
// arguments string accumulated so far is preserved exactly as-is.
func TestCloseWithFinishLengthMarksOpenCallIncomplete(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(toolCallChunk(0, "call_1", "foo", `{"x":`)); err != nil {
		t.Fatalf("Ingest (tool call): unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk(FinishLength)); err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}

	if _, err := a.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}

	items := a.Items()
	if len(items) != 1 || items[0].FunctionCall == nil {
		t.Fatalf("Items() = %+v, want one function_call item", items)
	}
	if items[0].FunctionCall.Status != ItemStatusIncomplete {
		t.Errorf("status = %q, want %q (output cap hit mid-arguments)", items[0].FunctionCall.Status, ItemStatusIncomplete)
	}
	if items[0].FunctionCall.Arguments != `{"x":` {
		t.Errorf("arguments = %q, want the truncated string preserved as-is", items[0].FunctionCall.Arguments)
	}
}

// TestCloseWithNormalFinishReasonsCloseCompleted proves every finish reason
// OTHER than length closes a still-open item ItemStatusCompleted, including
// the "no finish reason ever arrived" case (a stream that simply
// disconnects).
func TestCloseWithNormalFinishReasonsCloseCompleted(t *testing.T) {
	cases := []struct {
		name   string
		reason string // "" means: never send a finish_reason chunk at all
	}{
		{"stop", FinishStop},
		{"tool_calls", FinishToolCalls},
		{"content_filter", FinishContentFilter},
		{"none_sent", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := newTestAccumulator("reasoning_content")
			if _, err := a.Ingest(reasoningFieldChunk("thinking")); err != nil {
				t.Fatalf("Ingest: unexpected error: %v", err)
			}
			if tc.reason != "" {
				if _, err := a.Ingest(finishChunk(tc.reason)); err != nil {
					t.Fatalf("Ingest (finish): unexpected error: %v", err)
				}
			}
			if _, err := a.Close(); err != nil {
				t.Fatalf("Close: unexpected error: %v", err)
			}
			items := a.Items()
			if items[0].Reasoning.Status != ItemStatusCompleted {
				t.Errorf("status = %q, want %q (finish reason %q)", items[0].Reasoning.Status, ItemStatusCompleted, tc.reason)
			}
		})
	}
}

// TestCloseOnIdleAccumulatorProducesNothing guards the base case: Close on
// an Accumulator that never ingested anything must not panic and must
// produce nothing.
func TestCloseOnIdleAccumulatorProducesNothing(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	events, err := a.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("Close on an idle accumulator produced %d events, want 0: %v", len(events), eventTypes(events))
	}
	if len(a.Items()) != 0 {
		t.Errorf("Items() after Close on an idle accumulator = %d, want 0", len(a.Items()))
	}
}

// TestCloseIsIdempotent is required scenario 3.
func TestCloseIsIdempotent(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	if _, err := a.Ingest(contentChunk("hello")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	first, err := a.Close()
	if err != nil {
		t.Fatalf("Close (first): unexpected error: %v", err)
	}
	if len(first) == 0 {
		t.Fatalf("Close (first) produced no events, want the open message to close")
	}
	itemsAfterFirst := a.Items()

	second, err := a.Close()
	if err != nil {
		t.Fatalf("Close (second): unexpected error: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("Close (second) produced %d events, want 0 (idempotent): %v", len(second), eventTypes(second))
	}

	itemsAfterSecond := a.Items()
	itemsJSON1, _ := json.Marshal(itemsAfterFirst)
	itemsJSON2, _ := json.Marshal(itemsAfterSecond)
	if string(itemsJSON1) != string(itemsJSON2) {
		t.Errorf("Items() changed across the idempotent second Close:\n%s\nvs\n%s", itemsJSON1, itemsJSON2)
	}
}

// --- AssistantMessages ---

// TestAssistantMessagesRendersReasoningAndToolCall is required scenario 4.
func TestAssistantMessagesRendersReasoningAndToolCall(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	if _, err := a.Ingest(reasoningFieldChunk("Because X.")); err != nil {
		t.Fatalf("Ingest (reasoning): unexpected error: %v", err)
	}
	if _, err := a.Ingest(toolCallChunk(0, "call_1", "get_weather", `{"city":"Paris"}`)); err != nil {
		t.Fatalf("Ingest (tool call): unexpected error: %v", err)
	}
	if _, err := a.Ingest(finishChunk(FinishToolCalls)); err != nil {
		t.Fatalf("Ingest (finish): unexpected error: %v", err)
	}
	if _, err := a.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}

	msgs, err := a.AssistantMessages(RenderOptions{})
	if err != nil {
		t.Fatalf("AssistantMessages: unexpected error: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("len(msgs) = %d, want 1", len(msgs))
	}

	got, err := json.Marshal(msgs[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"role":"assistant","reasoning_content":"Because X.","tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]}`
	if string(got) != want {
		t.Errorf("assistant message =\n%s\nwant\n%s", got, want)
	}
}

// TestAssistantMessagesErrorsBeforeClose pins the precondition: rendering
// this turn's own output before the turn has actually finished would
// silently include a partway-accumulated item.
func TestAssistantMessagesErrorsBeforeClose(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")
	if _, err := a.Ingest(contentChunk("still streaming")); err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	msgs, err := a.AssistantMessages(RenderOptions{})
	if err == nil {
		t.Fatalf("AssistantMessages before Close = %+v, nil error; want an error", msgs)
	}
	if msgs != nil {
		t.Errorf("AssistantMessages before Close returned %d messages, want nil", len(msgs))
	}
}

// --- multiple choices — declared, not fixed (see the doc comment's
// MULTIPLE CHOICES IN ONE CHUNK section) ---

// TestMultipleChoicesInOneChunkShareOneItemDeclaredLimitation pins the
// current, deliberately-declared-as-a-default merge behaviour so a future
// change cannot silently alter it without the doc comment's own
// declaration being revisited alongside it.
func TestMultipleChoicesInOneChunkShareOneItemDeclaredLimitation(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(multiChoiceChunk("Hello ", "World"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "msg_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"message","id":"` + id + `","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"` + id + `","output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"Hello ","logprobs":[]}`},
		{EventOutputTextDelta, `{"item_id":"` + id + `","output_index":0,"content_index":0,"delta":"World","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1 (both choices merged into the one shared item)", len(items))
	}
	if items[0].Message.Content[0].Text != "Hello World" {
		t.Errorf("merged text = %q, want %q", items[0].Message.Content[0].Text, "Hello World")
	}
}

// --- cross-file justifications: a doc comment that argues from a fact in
// another file must have that fact pinned by a test, not just asserted in
// prose ---

// TestChatRequestHasNoChoiceCountField pins the MULTIPLE CHOICES IN ONE
// CHUNK section's own premise, per the doc comment's CROSS-FILE
// JUSTIFICATIONS rule: it argues from ChatRequest naming no field for the
// upstream's "n" (choice count) parameter. If ChatRequest ever gains one,
// this test fails immediately rather than the doc comment quietly
// outliving its own premise the way the TOOL CALLS section's parallel-call
// claim already did once before this exact rule was written down.
func TestChatRequestHasNoChoiceCountField(t *testing.T) {
	typ := reflect.TypeOf(ChatRequest{})
	for i := 0; i < typ.NumField(); i++ {
		name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
		if name == "n" {
			t.Fatalf("ChatRequest gained a %q field: the doc comment's MULTIPLE CHOICES IN ONE CHUNK section argues from its absence and must be revisited (and likely fixed) now that the premise no longer holds", name)
		}
	}
}

// TestOriginOutputMatchesStorePackage pins originOutput against
// store.OriginOutput, the same no-import mirroring technique the id prefix
// constants and toolCallIDMaxLen already use, per CROSS-FILE
// JUSTIFICATIONS.
func TestOriginOutputMatchesStorePackage(t *testing.T) {
	if originOutput != int16(store.OriginOutput) {
		t.Errorf("originOutput = %d, store.OriginOutput = %d, want equal", originOutput, store.OriginOutput)
	}
}

// TestToolDeltaTwoIndexlessFragmentsMergeAcceptedRisk pins the TOOL CALLS
// section's own accepted-risk paragraph: two fragments in the SAME turn
// that both omit Index default to the same index (0) and merge into ONE
// item, with the second fragment's own id and name silently discarded and
// its Arguments concatenated onto the first's. This is the measured shape
// of the accepted default, not a claim that it is correct — see the doc
// comment for why the risk is accepted rather than fixed.
func TestToolDeltaTwoIndexlessFragmentsMergeAcceptedRisk(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	events, err := a.Ingest(multiToolCallChunk(
		ChatToolCall{ID: "call_x", Type: chatToolCallTypeFunction, Function: ChatToolFunction{Name: "foo", Arguments: "a"}},
		ChatToolCall{ID: "call_y", Type: chatToolCallTypeFunction, Function: ChatToolFunction{Name: "bar", Arguments: "b"}},
	))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	id := "fc_00000000000000000000000001"
	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"function_call","id":"` + id + `","call_id":"call_x","name":"foo","arguments":"","status":"in_progress"}}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id + `","output_index":0,"delta":"a"}`},
		{EventFunctionCallArgumentsDelta, `{"item_id":"` + id + `","output_index":0,"delta":"b"}`},
	})

	items := a.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want 1 (both index-less fragments merged)", len(items))
	}
	call := items[0].FunctionCall
	if call.CallID != "call_x" || call.Name != "foo" {
		t.Errorf("merged item = %+v, want the FIRST fragment's own call_id %q and name %q, the second's silently discarded", call, "call_x", "foo")
	}
	if call.Arguments != "ab" {
		t.Errorf("merged arguments = %q, want %q (both fragments concatenated)", call.Arguments, "ab")
	}
}

// --- the REFUSAL section's own cross-file premise, pinned ---

// TestChatDeltaHasNoRefusalField is the twin of
// TestChatRequestHasNoChoiceCountField, for the REFUSAL section's own
// premise, per CROSS-FILE JUSTIFICATIONS: it argues from ChatDelta naming
// no field for a streamed refusal fragment. If ChatDelta ever gains one,
// this test fails immediately rather than the doc comment quietly
// outliving its own premise — and outliving it here would be worse than
// silent: textDelta's empty-content no-op would start silently dropping a
// refusal-only fragment the moment someone wired the new field straight
// into textDelta's content parameter, exactly the footgun the doc comment
// already warns against.
func TestChatDeltaHasNoRefusalField(t *testing.T) {
	typ := reflect.TypeOf(ChatDelta{})
	for i := 0; i < typ.NumField(); i++ {
		name := strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]
		if name == "refusal" {
			t.Fatalf("ChatDelta gained a %q field: the doc comment's REFUSAL section argues from its absence and must be revisited — wire it through its own explicit call into whatever ensures a message is open, never through textDelta's content parameter as-is (see the doc comment's own warning) — now that the premise no longer holds", name)
		}
	}
}

// TestNoRefusalEventFamilyDeclaredInTypesEvents pins the SECOND half of the
// REFUSAL section's premise, which TestChatDeltaHasNoRefusalField alone
// does not cover: "no refusal event family declared in types_events.go at
// all." A refusal event family is a set of new EventXxx constants and/or
// payload structs, not one named field, so this checks that file's own
// source text directly via typesEventsSource (a //go:embed of the file
// itself, deliberately NOT an os.ReadFile-at-runtime lookup: embedding
// resolves at BUILD time through the same file view the compiler uses,
// which is what makes this pin actually observe a source change made
// through a build-time overlay — a runtime filesystem read of the file's
// real on-disk path would silently miss exactly that case, reading past
// the overlay back to the tracked file underneath it, which is worse than
// not having the pin: a check that looks like it verified something and
// did not is the failure mode CROSS-FILE JUSTIFICATIONS exists to prevent).
// Any mention of "refusal" anywhere in types_events.go — a constant, a
// type name, even a comment planning one — is exactly the signal this
// premise needs revisiting, regardless of what a future author calls it.
func TestNoRefusalEventFamilyDeclaredInTypesEvents(t *testing.T) {
	if strings.Contains(strings.ToLower(typesEventsSource), "refusal") {
		t.Fatalf("types_events.go now mentions %q: the doc comment's REFUSAL section argues from there being no refusal event family declared there at all, and must be revisited now that the premise no longer holds", "refusal")
	}
}
