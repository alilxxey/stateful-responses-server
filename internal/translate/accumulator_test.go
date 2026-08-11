package translate

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
)

// --- helpers required by the brief ---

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
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"` + id + `","summary":[{"type":"summary_text","text":""}],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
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

	// output_index/content_index 0 pinned explicitly, per the brief: zero is
	// the value most likely to be dropped by an omitempty mistake.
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

func TestInterleaveAssignsAscendingOutputIndices(t *testing.T) {
	a, _ := newTestAccumulator("reasoning_content")

	mustIngest := func(chunk *ChatChunk) {
		t.Helper()
		if _, err := a.Ingest(chunk); err != nil {
			t.Fatalf("Ingest: unexpected error: %v", err)
		}
	}

	mustIngest(reasoningFieldChunk("R1"))
	mustIngest(contentChunk("C1"))
	mustIngest(reasoningFieldChunk("R2"))
	mustIngest(contentChunk("C2")) // left open: the stream "ends" here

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

// --- snapshot isolation: this is the aliasing bug class the brief warns about ---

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
	if added.Item.Reasoning.Summary[0].Text != "" || added.Item.Reasoning.Content[0].Text != "" {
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

	if added.Item.Reasoning.Summary[0].Text != "" {
		t.Errorf("output_item.added's captured item mutated after later fragments: Summary text = %q, want empty", added.Item.Reasoning.Summary[0].Text)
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

// --- two markers in one buffer: a documented, inherited splitter behaviour ---

// TestSingleChunkCarryingBothReasoningAndContentEmitsReasoningFirst pins the
// shape reasoning.Splitter hands back when ONE upstream chunk contains a
// complete "content<think>reasoning</think>content" sequence: the splitter
// concatenates same-family fragments within one Split call into one string
// each (see internal/reasoning), so "before" and "after" collapse into one
// Delta.Content with no record of the reasoning span that separated them.
// This file must not, and does not, try to recover that split point; this
// test documents the resulting shape rather than treating it as a defect.
func TestSingleChunkCarryingBothReasoningAndContentEmitsReasoningFirst(t *testing.T) {
	a, _ := newTestAccumulator("inline_think")

	events, err := a.Ingest(contentChunk("before<think>THINK</think>after"))
	if err != nil {
		t.Fatalf("Ingest: unexpected error: %v", err)
	}

	assertEvents(t, events, []wantEvent{
		{EventOutputItemAdded, `{"output_index":0,"item":{"type":"reasoning","id":"rs_00000000000000000000000001","summary":[{"type":"summary_text","text":""}],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}}`},
		{EventReasoningSummaryPartAdded, `{"item_id":"rs_00000000000000000000000001","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":""}}`},
		{EventReasoningSummaryTextDelta, `{"item_id":"rs_00000000000000000000000001","output_index":0,"summary_index":0,"delta":"THINK"}`},
		{EventReasoningTextDelta, `{"item_id":"rs_00000000000000000000000001","output_index":0,"content_index":0,"delta":"THINK"}`},
		{EventReasoningSummaryTextDone, `{"item_id":"rs_00000000000000000000000001","output_index":0,"summary_index":0,"text":"THINK"}`},
		{EventReasoningSummaryPartDone, `{"item_id":"rs_00000000000000000000000001","output_index":0,"summary_index":0,"part":{"type":"summary_text","text":"THINK"}}`},
		{EventReasoningTextDone, `{"item_id":"rs_00000000000000000000000001","output_index":0,"content_index":0,"text":"THINK"}`},
		{EventOutputItemDone, `{"output_index":0,"item":{"type":"reasoning","id":"rs_00000000000000000000000001","summary":[{"type":"summary_text","text":"THINK"}],"content":[{"type":"reasoning_text","text":"THINK"}],"status":"completed"}}`},
		{EventOutputItemAdded, `{"output_index":1,"item":{"type":"message","id":"msg_00000000000000000000000002","role":"assistant","status":"in_progress","content":[{"type":"output_text","text":"","annotations":[]}]}}`},
		{EventContentPartAdded, `{"item_id":"msg_00000000000000000000000002","output_index":1,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}`},
		{EventOutputTextDelta, `{"item_id":"msg_00000000000000000000000002","output_index":1,"content_index":0,"delta":"beforeafter","logprobs":[]}`},
	})

	items := a.Items()
	if len(items) != 2 {
		t.Fatalf("len(Items()) = %d, want 2", len(items))
	}
	if items[1].Message.Content[0].Text != "beforeafter" {
		t.Errorf("message text = %q, want %q (before/after collapsed with no separator, per the splitter's own contract)", items[1].Message.Content[0].Text, "beforeafter")
	}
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

// TestCoarseVsByteByByteInterleaveProducesIdenticalItems is the
// multi-item-interleave version of the chunking-invariance check, using a
// coarse (natural-upstream-sized) chunking that keeps each transition in
// its own Ingest call rather than colliding two markers into one buffer
// (see TestSingleChunkCarryingBothReasoningAndContentEmitsReasoningFirst
// for the case where they do collide), compared against the fully
// byte-by-byte extreme.
func TestCoarseVsByteByByteInterleaveProducesIdenticalItems(t *testing.T) {
	full := "before<think>THINKING</think>after"

	coarse, _ := newTestAccumulator("inline_think")
	for _, piece := range []string{"before", "<think>THINKING</think>", "after"} {
		if _, err := coarse.Ingest(contentChunk(piece)); err != nil {
			t.Fatalf("Ingest (coarse %q): unexpected error: %v", piece, err)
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
	gotJSON, err := json.Marshal(byByte.Items())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("byte-by-byte Items() =\n%s\nwant (coarse chunking)\n%s", gotJSON, wantJSON)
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
}

// --- unexported constructors named explicitly in the brief's interface list ---

func TestNewReasoningItemShape(t *testing.T) {
	item := newReasoningItem("rs_x")
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"type":"reasoning","id":"rs_x","summary":[{"type":"summary_text","text":""}],"content":[{"type":"reasoning_text","text":""}],"status":"in_progress"}`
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
}
