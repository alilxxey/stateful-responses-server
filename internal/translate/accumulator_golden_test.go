package translate

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/sseframe"
)

// update regenerates every golden fixture this file reads instead of
// comparing against it. Regeneration is opt-in and explicit for exactly one
// reason: a golden fixture records what the code DOES, and a harness that
// rewrites its own expectations on an ordinary failing run would silently
// convert a real regression into a passing test the next time anyone ran it
// with a stale binary or a habit of "just re-run it". Every -update run must
// be a deliberate, single command a person typed on purpose, then inspected
// by eye (see the fixture's own generation note) before it is committed.
var update = flag.Bool("update", false, "regenerate golden fixtures instead of comparing against them")

// runFixture drives one testdata/streams/<name>/chunks.jsonl fixture through
// a fresh Accumulator to completion (every chunk Ingested, then Close), and
// returns both the accumulator (so a caller can additionally assert on
// Items()/Usage()/FinishReason() — state no single event payload carries in
// full) and the flat, ordered sequence of every event produced along the way,
// Ingest calls first in file order, Close's own events last. Always driving
// to Close rather than leaving that to each caller keeps every fixture
// exercising the one thing this package cannot verify piecemeal: that a
// stream which stops arriving still lands in a definite, fully-closed state
// (see accumulator.go's CLOSING THE STREAM section).
func runFixture(t *testing.T, name string, opts AccumulatorOptions) (*Accumulator, []Event) {
	t.Helper()

	path := filepath.Join("testdata", "streams", name, "chunks.jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}

	acc := NewAccumulator(opts)
	var events []Event
	lines := bytes.Split(bytes.TrimRight(raw, "\n"), []byte("\n"))
	for i, line := range lines {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var chunk ChatChunk
		if err := json.Unmarshal(line, &chunk); err != nil {
			t.Fatalf("fixture %s: chunk %d: unmarshal: %v", name, i, err)
		}
		got, err := acc.Ingest(&chunk)
		if err != nil {
			t.Fatalf("fixture %s: chunk %d: Ingest: %v", name, i, err)
		}
		events = append(events, got...)
	}

	closeEvents, err := acc.Close()
	if err != nil {
		t.Fatalf("fixture %s: Close: %v", name, err)
	}
	events = append(events, closeEvents...)

	return acc, events
}

// renderFrame renders one event through internal/sseframe.Build — the exact
// same function internal/api's Emitter calls to write a real client's wire
// bytes (internal/api/sse.go's EmitRaw). This package cannot import
// internal/api (internal/api already imports this package for Event and
// every payload type; importing back would cycle, and this package stays a
// leaf — see accumulator.go's own CROSS-FILE JUSTIFICATIONS section), so a
// hand-maintained copy of the frame-building logic once lived here instead.
// That copy was a defect, not a workaround: a reviewer proved it by
// swapping the key order inside sse.go's own builder and watching this
// whole suite, including this golden fixture, stay green — two
// independently-typed implementations that merely started out agreeing are
// exactly as blind to one of them drifting as no test at all. Routing both
// call sites through the shared, dependency-free internal/sseframe leaf
// instead makes that drift impossible rather than merely detectable: there
// is now exactly one implementation, and mutating it is mutating what both
// the harness and the production emitter run.
func renderFrame(t *testing.T, eventType string, seq int64, payload any) []byte {
	t.Helper()

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload for %s: %v", eventType, err)
	}
	frame, err := sseframe.Build(eventType, seq, body)
	if err != nil {
		t.Fatalf("render frame for %s: %v", eventType, err)
	}
	return frame
}

// renderSSE assigns every event the sequence number a real caller would —
// 1, 2, 3, ... in emission order — and renders the whole ordered stream as
// the exact bytes a client would receive. The Accumulator itself assigns no
// sequence number (see accumulator.go's "Ordering and indices this file
// guarantees": a sequence number is a durable resume cursor a higher layer
// owns, not a per-chunk counter this pure translator could own correctly);
// this loop is the harness standing in for that layer, only far enough to
// pin the translator's own event ordering and payload shape, never as a
// claim that this IS the resume-cursor policy a real caller must use.
func renderSSE(t *testing.T, events []Event) []byte {
	t.Helper()
	var out bytes.Buffer
	for i, e := range events {
		out.Write(renderFrame(t, e.Type, int64(i+1), e.Payload))
	}
	return out.Bytes()
}

// assertGolden renders events and compares them against
// testdata/streams/<name>/expected.sse, or, with -update, overwrites that
// file with the freshly rendered bytes and returns without comparing: the
// file just became the record of what this run produced, so comparing it
// against itself would only ever pass. A mismatch reports which frame
// diverged and, where the frame's data is valid JSON on both sides, which
// field within it and how — a two-thousand-line raw byte diff is not a
// tool anyone reads twice, and a golden test whose failure output nobody
// reads gets "fixed" by blind regeneration, which is precisely the failure
// mode a golden fixture exists to catch, not commit.
func assertGolden(t *testing.T, name string, events []Event) {
	t.Helper()
	got := renderSSE(t, events)
	path := filepath.Join("testdata", "streams", name, "expected.sse")

	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create golden fixture dir for %s: %v", name, err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden fixture %s: %v", name, err)
		}
		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden fixture %s: %v", path, err)
	}

	if !bytes.Equal(want, got) {
		t.Fatalf("golden fixture %s mismatch (run with -update after confirming the new bytes are CORRECT, not merely different):\n%s",
			name, diffSSE(want, got))
	}
}

// sseFrame is one parsed "event: TYPE\ndata: {...}" frame. It exists only
// to make a mismatch report readable; assertGolden's own pass/fail decision
// is the plain bytes.Equal above, never this parsed form, so a divergence
// this parser cannot represent (say, inside the blank-line separator
// itself) still fails the test even on the rare occasion it wouldn't show
// up in the diff text.
type sseFrame struct {
	event string
	data  string
}

func parseSSEFrames(raw []byte) []sseFrame {
	var frames []sseFrame
	for _, block := range bytes.Split(bytes.TrimRight(raw, "\n"), []byte("\n\n")) {
		if len(block) == 0 {
			continue
		}
		lines := bytes.SplitN(block, []byte("\n"), 2)
		f := sseFrame{event: string(lines[0])}
		if len(lines) > 1 {
			f.data = string(lines[1])
		}
		frames = append(frames, f)
	}
	return frames
}

// diffSSE reports, frame by frame, where want and got diverge: a missing or
// extra event, a changed "event:" line, or, for a changed "data:" line, the
// specific JSON field that differs (see diffJSONFields). Frame index in this
// report is the same 0-based position TestGoldenTextPlain's own event-type
// assertion uses, so a failure here and a failure there point at the same
// event without translation.
func diffSSE(want, got []byte) string {
	wf := parseSSEFrames(want)
	gf := parseSSEFrames(got)

	n := len(wf)
	if len(gf) > n {
		n = len(gf)
	}

	var b strings.Builder
	for i := 0; i < n; i++ {
		switch {
		case i >= len(wf):
			fmt.Fprintf(&b, "frame %d: unexpected extra event %s\n  %s\n", i, gf[i].event, gf[i].data)
		case i >= len(gf):
			fmt.Fprintf(&b, "frame %d: missing expected event %s\n  %s\n", i, wf[i].event, wf[i].data)
		case wf[i] != gf[i]:
			fmt.Fprintf(&b, "frame %d differs:\n", i)
			if wf[i].event != gf[i].event {
				fmt.Fprintf(&b, "  event: got %q, want %q\n", gf[i].event, wf[i].event)
			}
			if wf[i].data != gf[i].data {
				for _, line := range diffJSONFields(wf[i].data, gf[i].data) {
					fmt.Fprintf(&b, "  %s\n", line)
				}
			}
		}
	}

	if b.Len() == 0 {
		// bytes.Equal in assertGolden already found a difference, but
		// frame-splitting found none: the divergence lives in something
		// this parser discards, such as a trailing newline. Reported by
		// length so the failure is still actionable rather than a report
		// that says nothing.
		fmt.Fprintf(&b, "frames are identical but raw bytes differ: want %d bytes, got %d bytes\n", len(want), len(got))
	}
	return b.String()
}

// diffJSONFields decodes the JSON object on each "data: " line and reports
// which fields differ, by dotted/bracketed path, rather than the raw
// strings: a one-field regression (say, annotations quietly going missing on
// one content part three levels deep) is unreadable as a full-line string
// diff once the surrounding object is large, and unreadable is what gets a
// golden fixture regenerated without anyone actually looking.
func diffJSONFields(want, got string) []string {
	wantBody := strings.TrimPrefix(want, "data: ")
	gotBody := strings.TrimPrefix(got, "data: ")

	var wv, gv any
	if err := json.Unmarshal([]byte(wantBody), &wv); err != nil {
		return []string{fmt.Sprintf("want line is not valid json (%v):", err), "  want: " + want, "  got:  " + got}
	}
	if err := json.Unmarshal([]byte(gotBody), &gv); err != nil {
		return []string{fmt.Sprintf("got line is not valid json (%v):", err), "  want: " + want, "  got:  " + got}
	}

	var out []string
	diffJSONValue("$", wv, gv, &out)
	if len(out) == 0 {
		// Same values, different bytes: key order or spacing moved without
		// any field actually changing value. There is no field-level path
		// to point at, so fall back to the two raw lines.
		out = append(out, "same fields, different byte layout (key order/spacing):", "  want: "+want, "  got:  "+got)
	}
	return out
}

func diffJSONValue(path string, want, got any, out *[]string) {
	if wm, ok := want.(map[string]any); ok {
		gm, ok := got.(map[string]any)
		if !ok {
			*out = append(*out, fmt.Sprintf("%s: got %v (%T), want object", path, got, got))
			return
		}
		keys := make(map[string]struct{}, len(wm)+len(gm))
		for k := range wm {
			keys[k] = struct{}{}
		}
		for k := range gm {
			keys[k] = struct{}{}
		}
		sorted := make([]string, 0, len(keys))
		for k := range keys {
			sorted = append(sorted, k)
		}
		sort.Strings(sorted)
		for _, k := range sorted {
			wv, wok := wm[k]
			gv, gok := gm[k]
			switch {
			case !gok:
				*out = append(*out, fmt.Sprintf("%s.%s: missing in got (want %v)", path, k, wv))
			case !wok:
				*out = append(*out, fmt.Sprintf("%s.%s: unexpected in got (%v)", path, k, gv))
			default:
				diffJSONValue(path+"."+k, wv, gv, out)
			}
		}
		return
	}

	if wa, ok := want.([]any); ok {
		ga, ok := got.([]any)
		if !ok {
			*out = append(*out, fmt.Sprintf("%s: got %v (%T), want array", path, got, got))
			return
		}
		n := len(wa)
		if len(ga) > n {
			n = len(ga)
		}
		for i := 0; i < n; i++ {
			switch {
			case i >= len(wa):
				*out = append(*out, fmt.Sprintf("%s[%d]: unexpected in got (%v)", path, i, ga[i]))
			case i >= len(ga):
				*out = append(*out, fmt.Sprintf("%s[%d]: missing in got (want %v)", path, i, wa[i]))
			default:
				diffJSONValue(fmt.Sprintf("%s[%d]", path, i), wa[i], ga[i], out)
			}
		}
		return
	}

	if !reflect.DeepEqual(want, got) {
		*out = append(*out, fmt.Sprintf("%s: got %v, want %v", path, got, want))
	}
}

// --- invariant assertions the golden file cannot launder ---
//
// Everything below reads directly from events/items produced by THIS run,
// never from testdata/streams/<name>/expected.sse. That distinction is
// load-bearing: assertGolden's own comparison is skipped entirely under
// -update (see its doc comment — the freshly rendered bytes simply become
// the new golden), so a regression that only the golden-byte comparison
// guards against can be blessed by one keystroke, silently, the next time
// someone regenerates fixtures without reading the diff carefully first —
// exactly how six tests in this project came to pin a falsehood outright.
// These four checks assert properties, not bytes: they run unconditionally,
// -update or not, so regenerating the golden after a regression changes
// what assertGolden reports but never what these report.
//
// A NARROWER RULE, worth stating on its own because it is easy to "clean up"
// by someone who has not seen it broken: every expected value below MUST be
// either (a) an independent literal, typed here the way a person reading
// the real API's own documented shape would type it, never referencing the
// production constant that is supposed to hold the same value, or (b) a
// value that passes through from the wire itself rather than being built
// from any production symbol at all (see assertSequenceStrictlyIncreasing).
// In ordinary application code, referencing a shared constant instead of
// repeating its literal is simply correct — one definition, no drift risk.
// In a test whose entire job is to GUARD that constant, it is backwards: if
// this file reads accumulator.go's own messageItemPrefix, or
// types_events.go's own EventOutputItemAdded, then a mutation that
// redefines either constant's string value changes what the production code
// emits AND what this assertion expects, together, in the same compile —
// the assertion agrees with the mutated code by construction and proves
// nothing. This was not theoretical: the first version of
// assertIdentifierPrefixes referenced messageItemPrefix directly and missed
// exactly that mutation (see task-20-report.md, fix round 1), and the first
// version of the check below, which read its expected sequence from
// EventOutputItemAdded/EventContentPartAdded/etc., missed a mutation to one
// of those same constants for the identical reason (fix round 2). Every
// constant reference in this section has since been replaced with an
// independent literal or shown to need none; do not put one back.

// wantEventOutputItemAdded/wantEventContentPartAdded/wantEventOutputTextDelta/
// wantEventOutputTextDone/wantEventContentPartDone/wantEventOutputItemDone
// are typed here as independent literals, NOT as references to
// types_events.go's own EventOutputItemAdded/EventContentPartAdded/
// EventOutputTextDelta/EventOutputTextDone/EventContentPartDone/
// EventOutputItemDone constants — see the section doc comment above for why
// a symbol reference here would guard nothing. Confirmed directly: with the
// symbol-referencing version of this list, mutating EventOutputItemAdded's
// own string value left assertStrictNesting silent, a clean-golden run
// still passed, and the mismatch only ever showed up in assertGolden's own
// byte comparison — which regeneration then blessed away, reproducing
// exactly the identifier-prefix laundering path this file already closed
// once (see task-20-report.md, fix round 2).
const (
	wantEventOutputItemAdded  = "response.output_item.added"
	wantEventContentPartAdded = "response.content_part.added"
	wantEventOutputTextDelta  = "response.output_text.delta"
	wantEventOutputTextDone   = "response.output_text.done"
	wantEventContentPartDone  = "response.content_part.done"
	wantEventOutputItemDone   = "response.output_item.done"
)

// wantEventReasoningSummaryPartAdded/.../wantEventFunctionCallArgumentsDone
// extend the LITERAL-VS-SYMBOL AUDIT above to the reasoning and tool-call
// event families the text-only fixture never exercises: independent
// literals, not references to types_events.go's own
// EventReasoningSummaryPartAdded/EventReasoningSummaryPartDone/
// EventReasoningSummaryTextDelta/EventReasoningSummaryTextDone/
// EventReasoningTextDelta/EventReasoningTextDone/
// EventFunctionCallArgumentsDelta/EventFunctionCallArgumentsDone constants,
// for the identical reason the family above is: a mutation to one of those
// constants must change what production code emits without also changing
// what this file expects.
const (
	wantEventReasoningSummaryPartAdded  = "response.reasoning_summary_part.added"
	wantEventReasoningSummaryPartDone   = "response.reasoning_summary_part.done"
	wantEventReasoningSummaryTextDelta  = "response.reasoning_summary_text.delta"
	wantEventReasoningSummaryTextDone   = "response.reasoning_summary_text.done"
	wantEventReasoningTextDelta         = "response.reasoning_text.delta"
	wantEventReasoningTextDone          = "response.reasoning_text.done"
	wantEventFunctionCallArgumentsDelta = "response.function_call_arguments.delta"
	wantEventFunctionCallArgumentsDone  = "response.function_call_arguments.done"
)

// LITERAL-VS-SYMBOL AUDIT: independent literals, NOT references to
// types_items.go's own ItemStatusCompleted/ItemStatusIncomplete constants.
// This is the one pair fix round 1 found missing from this section: a
// symbol-referencing version of TestGoldenLengthTruncated's status check
// was measured directly — setting ItemStatusIncomplete = "truncated" fails
// only assertGolden, and a single -update run then turns the whole module
// green while the wire reports "status":"truncated" on a cap-truncated
// turn. ItemStatusCompleted, ItemStatusInProgress and reasoning's own
// "summary":[] shape are already pinned elsewhere by accumulator_test.go's
// own independent JSON literals; "incomplete" had no such guard anywhere in
// the module until this fixture started depending on it.
const (
	wantItemStatusCompleted  = "completed"
	wantItemStatusIncomplete = "incomplete"
)

// LITERAL-VS-SYMBOL AUDIT: independent literals, NOT references to
// types_response.go's own FinishStop/FinishToolCalls/FinishLength
// constants. FinishReason() itself never reads any of these three: Ingest
// copies the upstream chunk's own finish_reason string verbatim, so a
// symbol-referencing comparison here would in fact still catch a mutation
// to any one of them (the fixture's own JSON literal, unaffected by the
// mutation, would disagree with the newly-mutated constant). It is typed as
// a literal anyway rather than relying on that safety argument surviving
// unchanged forever — the same discipline this section applies uniformly
// rather than case by case.
const (
	wantFinishStop      = "stop"
	wantFinishToolCalls = "tool_calls"
	wantFinishLength    = "length"
)

// LITERAL-VS-SYMBOL AUDIT: independent literals, NOT references to
// types_response.go's own StatusIncomplete/IncompleteReasonMaxOutputTokens
// constants, which are exactly the two values StatusFromFinishReason
// returns. Measured directly: with the symbol-referencing version,
// mutating IncompleteReasonMaxOutputTokens to "max_tokens" left this
// file's own golden suite green with no -update needed at all —
// StatusFromFinishReason produces no wire event of its own, so there is no
// byte-level backstop the way wantItemStatusIncomplete above at least has
// one; only a pre-existing, unrelated sibling test
// (TestIncompleteDetailsCarriesMaxOutputTokensReason) happened to catch it.
const (
	wantStatusIncomplete                = "incomplete"
	wantIncompleteReasonMaxOutputTokens = "max_output_tokens"
)

// assertStrictNesting checks events' own TYPE sequence against want exactly:
// item opens, its part opens, zero or more deltas (and, for a text/summary
// stream, its own close event) attach, the part closes, the item closes —
// see accumulator.go's Transitions section (openMessage/closeMessage,
// openReasoning/closeReasoning) for why this exact shape, and no other, is
// what every one of those state transitions is documented to produce. want
// itself carries no opinion on literal-vs-symbol; it is the CALLER's job to
// pass independent literals (see TestGoldenTextPlain and the
// wantEventOutputItemAdded family above) rather than the very constants
// this check exists to guard.
//
// t.Errorf, not t.Fatalf: every other invariant assertion in this section
// also accumulates rather than aborting, specifically so a run under
// -update still reaches assertGolden and actually performs the write —
// otherwise this check succeeding-or-aborting would decide, as a side
// effect, whether a mutation ever gets the chance to demonstrate surviving
// regeneration at all, rather than that being assertGolden's own question
// to answer.
func assertStrictNesting(t *testing.T, events []Event, want []string) {
	t.Helper()
	if got := eventTypes(events); !equalStrings(got, want) {
		t.Errorf("event type sequence (strict nesting) =\n%v\nwant\n%v", got, want)
	}
}

// LITERAL-VS-SYMBOL AUDIT (see the section doc comment above): independent
// literal. wantMessageIDPrefix/wantReasoningIDPrefix/wantFunctionCallIDPrefix/
// wantIDMaxLen are typed here as independent literals, on purpose, NOT as
// references to accumulator.go's own messageItemPrefix/reasoningItemPrefix/
// functionCallItemPrefix/toolCallIDMaxLen constants. Referencing those
// symbols was the first version of this assertion, and it was wrong: a
// mutation that redefines messageItemPrefix's own value changes what BOTH
// the production minting code AND a symbol-referencing assertion expect, in
// lockstep, so the assertion keeps "passing" against a target that mutated
// along with it — proven directly by running that version of this check
// against exactly this mutation (see task-20-report.md). Typing the values
// here, the same way a person reading the real API's own id format would,
// is what makes this assertion independent of accumulator.go's source
// rather than merely independent of the golden file.
const (
	wantMessageIDPrefix      = "msg_"
	wantReasoningIDPrefix    = "rs_"
	wantFunctionCallIDPrefix = "fc_"
	wantIDMaxLen             = 64
)

// assertIdentifierPrefixes walks every item this Accumulator has opened and
// checks its own id — and, for a function_call item, its call id where the
// upstream supplied none of its own (see boundedCallID) — against the
// literals above: the fixed prefix per item kind, and the shared length
// ceiling every id this file hands out must respect. A verbatim upstream
// call id that arrived within the ceiling is intentionally NOT checked for
// the call_ prefix: boundedCallID passes such an id through unchanged on
// purpose, so requiring the prefix here would fail correct behaviour, not
// catch wrong behaviour.
func assertIdentifierPrefixes(t *testing.T, items []Item) {
	t.Helper()
	for i, it := range items {
		switch {
		case it.Message != nil:
			assertIDShape(t, i, "message", it.Message.ID, wantMessageIDPrefix)
		case it.Reasoning != nil:
			assertIDShape(t, i, "reasoning", it.Reasoning.ID, wantReasoningIDPrefix)
		case it.FunctionCall != nil:
			assertIDShape(t, i, "function_call", it.FunctionCall.ID, wantFunctionCallIDPrefix)
			if got := len(it.FunctionCall.CallID); got > wantIDMaxLen {
				t.Errorf("item %d (function_call): call id %q is %d bytes, want at most %d (see boundedCallID)",
					i, it.FunctionCall.CallID, got, wantIDMaxLen)
			}
		}
	}
}

func assertIDShape(t *testing.T, index int, kind, id, prefix string) {
	t.Helper()
	if !strings.HasPrefix(id, prefix) {
		t.Errorf("item %d (%s): id %q does not start with prefix %q", index, kind, id, prefix)
	}
	if got := len(id); got > wantIDMaxLen {
		t.Errorf("item %d (%s): id %q is %d bytes, want at most %d", index, kind, id, got, wantIDMaxLen)
	}
}

// assertAnnotationsPresentOnWire re-marshals every event's payload — the
// same bytes a client actually receives, computed fresh every run — and
// walks the decoded JSON for every object shaped like an output_text part,
// checking "annotations" is present and is a JSON array: never an absent
// key, never null. NewOutputText and ContentPart.MarshalJSON each
// independently promise this (belt and suspenders — see their own doc
// comments in types_items.go); this is what actually holds that promise to
// account on the wire, every run, rather than trusting either layer by
// inspection.
func assertAnnotationsPresentOnWire(t *testing.T, events []Event) {
	t.Helper()
	for i, e := range events {
		body, err := json.Marshal(e.Payload)
		if err != nil {
			t.Fatalf("event %d (%s): marshal payload: %v", i, e.Type, err)
		}
		var v any
		if err := json.Unmarshal(body, &v); err != nil {
			t.Fatalf("event %d (%s): re-decode payload: %v", i, e.Type, err)
		}
		walkForAnnotations(t, i, e.Type, "$", v)
	}
}

// LITERAL-VS-SYMBOL AUDIT: independent literal. wantOutputTextPartType is
// "output_text" typed as an independent literal for the same reason
// wantMessageIDPrefix and friends are above: PartTypeOutputText is the
// symbol both ContentPart.MarshalJSON's own switch and NewOutputText build
// their output_text shape from, so classifying by that symbol here would go
// blind exactly the same way the prefix check did if that constant's own
// value ever moved.
const wantOutputTextPartType = "output_text"

func walkForAnnotations(t *testing.T, eventIndex int, eventType, path string, v any) {
	t.Helper()
	switch val := v.(type) {
	case map[string]any:
		if typ, _ := val["type"].(string); typ == wantOutputTextPartType {
			ann, present := val["annotations"]
			switch {
			case !present:
				t.Errorf("event %d (%s) %s: output_text part has no \"annotations\" key", eventIndex, eventType, path)
			case ann == nil:
				t.Errorf("event %d (%s) %s.annotations: got null, want a json array", eventIndex, eventType, path)
			default:
				if _, isArray := ann.([]any); !isArray {
					t.Errorf("event %d (%s) %s.annotations: got %v (%T), want a json array", eventIndex, eventType, path, ann, ann)
				}
			}
		}
		for k, sub := range val {
			walkForAnnotations(t, eventIndex, eventType, path+"."+k, sub)
		}
	case []any:
		for i, elem := range val {
			walkForAnnotations(t, eventIndex, eventType, fmt.Sprintf("%s[%d]", path, i), elem)
		}
	}
}

// LITERAL-VS-SYMBOL AUDIT: safe, but for a different reason than the two
// above — there is no production constant to accidentally reference in the
// first place. A sequence number is not a fixed value this package's own
// source declares anywhere; accumulator.go's own doc comment is explicit
// that it is "a durable resume cursor a higher layer owns," and here that
// higher layer is this harness's own renderSSE loop (seq = i+1), not any
// symbol under mutation's reach. What this check compares is each frame's
// sequence_number against the ONE PRECEDING IT, both read back off the same
// freshly rendered wire bytes — a relational property of the observed
// sequence itself, not an expectation built from a constant that could
// mutate out from under it. The only literal typed here, 1, is the
// harness's own chosen starting point (renderSSE's i+1 with i starting at
// 0), not a value mirrored from anywhere production code could redefine.
//
// assertSequenceStrictlyIncreasing renders events through the same
// sseframe.Build production code renderSSE/renderFrame use, then reads
// each frame's own "sequence_number" field back off the freshly rendered
// bytes and checks it strictly increases with no gap or repeat, starting
// at 1. This renders and re-parses live every run rather than reading the
// golden file, so a mutation that corrupts sequencing (drops the field,
// freezes it, duplicates or reorders frames) fails here whether or not the
// golden happens to agree with it.
func assertSequenceStrictlyIncreasing(t *testing.T, events []Event) {
	t.Helper()
	frames := parseSSEFrames(renderSSE(t, events))

	var last int64
	for i, f := range frames {
		var v struct {
			SequenceNumber int64 `json:"sequence_number"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(f.data, "data: ")), &v); err != nil {
			t.Fatalf("frame %d (%s): decode sequence_number: %v", i, f.event, err)
		}
		if i == 0 && v.SequenceNumber != 1 {
			t.Errorf("frame 0 (%s): sequence_number = %d, want 1 (the stream's first assigned number)", f.event, v.SequenceNumber)
		}
		if v.SequenceNumber <= last {
			t.Errorf("frame %d (%s): sequence_number %d does not strictly increase over the previous %d", i, f.event, v.SequenceNumber, last)
		}
		last = v.SequenceNumber
	}
}

// TestGoldenTextPlain pins the plain-text streaming contract: a role-only
// opening delta that produces nothing, two content fragments that open and
// grow one message item, a finish_reason chunk, and a trailing usage-only
// chunk, closed out by Close(). The event-TYPE sequence and the headline
// numbers are asserted by hand first, independently of the golden file, so
// a golden fixture recorded from buggy code (see the update flag's own
// doc comment for that hazard) has a second, hand-written check to
// contradict it instead of being the only source of truth about what
// "correct" looks like.
func TestGoldenTextPlain(t *testing.T) {
	acc, events := runFixture(t, "text_plain", AccumulatorOptions{
		// "reasoning_content" is reasoningsplit.ModeContentField's own wire
		// value; this package stays a leaf and never imports internal/reasoning
		// for its Mode constants (see accumulator.go's own doc comment for
		// why), so the literal is used here exactly as accumulator_test.go's
		// other fixtures already do. It is the right mode for a plain-text
		// fixture specifically because it never scans content for inline
		// markers (see that package's own Split doc comment): "Hello" and
		// ", world" reach textDelta exactly as sent, with nothing held back
		// waiting to see whether it is the start of a tag.
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventContentPartAdded,
		wantEventOutputTextDelta,
		wantEventOutputTextDelta,
		wantEventOutputTextDone,
		wantEventContentPartDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != wantFinishStop {
		t.Errorf("FinishReason() = %q, want %q", got, wantFinishStop)
	}

	wantUsage := Usage{
		InputTokens:         17,
		InputTokensDetails:  InputTokensDetails{CachedTokens: 4},
		OutputTokens:        22,
		OutputTokensDetails: OutputTokensDetails{ReasoningTokens: 2},
		TotalTokens:         39,
	}
	if got := acc.Usage(); got == nil || *got != wantUsage {
		t.Errorf("Usage() = %+v, want %+v", got, wantUsage)
	}

	items := acc.Items()
	if len(items) != 1 || items[0].Message == nil {
		t.Fatalf("Items() = %+v, want exactly one message item", items)
	}
	if got := items[0].Message.Content[0].Text; got != "Hello, world" {
		t.Errorf("assembled text = %q, want %q", got, "Hello, world")
	}
	if items[0].Message.Content[0].Annotations == nil {
		t.Errorf("assembled message content annotations = nil, want a non-nil (possibly empty) slice")
	}

	// Contract invariants the golden file cannot launder (see that section's
	// own doc comment above): asserted from events/items directly, so
	// -update rewriting expected.sse changes nothing about whether these
	// pass.
	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "text_plain", events)
}

// TestGoldenTextReasoning pins the THE TWO REASONING FAMILIES contract: two
// reasoning_content fragments accumulate into one reasoning item, both the
// reasoning_summary_text and reasoning_text delta pair firing for EACH
// fragment (never batched as "all summary deltas, then all text deltas"),
// closing in nesting order (summary text, summary part, text, item) before a
// content fragment opens a second, message item. This is the shape the
// deployment being replaced gets wrong in exactly one direction: emitting
// only reasoning_text would leave a client that renders thinking from the
// summary family with no thinking at all, and no error anywhere to notice
// by (see accumulator.go's THE TWO REASONING FAMILIES section).
func TestGoldenTextReasoning(t *testing.T) {
	acc, events := runFixture(t, "text_reasoning", AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventReasoningSummaryPartAdded,
		wantEventReasoningSummaryTextDelta,
		wantEventReasoningTextDelta,
		wantEventReasoningSummaryTextDelta,
		wantEventReasoningTextDelta,
		wantEventReasoningSummaryTextDone,
		wantEventReasoningSummaryPartDone,
		wantEventReasoningTextDone,
		wantEventOutputItemDone,
		wantEventOutputItemAdded,
		wantEventContentPartAdded,
		wantEventOutputTextDelta,
		wantEventOutputTextDone,
		wantEventContentPartDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != wantFinishStop {
		t.Errorf("FinishReason() = %q, want %q", got, wantFinishStop)
	}

	// 117 is a real recorded upstream value, not a convenient round number
	// (see this fixture's own usage chunk, testdata/streams/text_reasoning/
	// chunks.jsonl), typed here as an independent literal rather than
	// re-derived from it, so a mutation to the fixture's usage line and a
	// mutation to whatever reads it cannot silently agree with each other.
	// TotalTokens is deliberately NOT prompt+completion (58+149=207, not 205):
	// every other usage-bearing fixture in this module happened to satisfy
	// total==sum, which made UsageFromChat's pass-through of the upstream's own
	// total indistinguishable from a computed fallback — measured directly,
	// replacing the pass-through with the computed sum left the whole module
	// green. An upstream that reports a total which is not the sum is the real
	// case this field's pass-through contract exists for: this Accumulator must
	// report exactly what the upstream said, not recompute it.
	wantUsage := Usage{
		InputTokens:         58,
		InputTokensDetails:  InputTokensDetails{CachedTokens: 12},
		OutputTokens:        149,
		OutputTokensDetails: OutputTokensDetails{ReasoningTokens: 117},
		TotalTokens:         205,
	}
	if got := acc.Usage(); got == nil || *got != wantUsage {
		t.Errorf("Usage() = %+v, want %+v", got, wantUsage)
	}

	items := acc.Items()
	if len(items) != 2 || items[0].Reasoning == nil || items[1].Message == nil {
		t.Fatalf("Items() = %+v, want [reasoning, message]", items)
	}
	wantReasoning := "Let me verify the invariant before answering. The proof holds by induction."
	if got := items[0].Reasoning.Content[0].Text; got != wantReasoning {
		t.Errorf("reasoning item text = %q, want %q", got, wantReasoning)
	}
	if got := items[0].Reasoning.Summary[0].Text; got != wantReasoning {
		t.Errorf("reasoning item summary text = %q, want %q (must mirror Content, per THE TWO REASONING FAMILIES)", got, wantReasoning)
	}
	if items[0].Reasoning.Status != wantItemStatusCompleted {
		t.Errorf("reasoning item status = %q, want %q", items[0].Reasoning.Status, wantItemStatusCompleted)
	}
	if got := items[1].Message.Content[0].Text; got != "The invariant holds." {
		t.Errorf("message item text = %q, want %q", got, "The invariant holds.")
	}

	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "text_reasoning", events)
}

// TestGoldenToolSingle pins the TOOL CALLS contract for the simplest shape:
// one call's arguments arrive in three fragments and reassemble into valid
// JSON, with NO content-part event anywhere in its lifecycle (a function
// call has no content-part layer at all — see accumulator.go's TOOL CALLS
// section), and the closing function_call_arguments.done event carries the
// COMPLETE, reassembled argument string rather than only its last fragment:
// CONTRACT is explicit that a client parses arguments from that event
// instead of reassembling deltas itself, so a done event that under-reports
// what accumulated would silently hand a client broken JSON while this
// file's own stored item held the right string.
func TestGoldenToolSingle(t *testing.T) {
	acc, events := runFixture(t, "tool_single", AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != wantFinishToolCalls {
		t.Errorf("FinishReason() = %q, want %q", got, wantFinishToolCalls)
	}
	if got := acc.Usage(); got != nil {
		t.Errorf("Usage() = %+v, want nil: this fixture sends no usage chunk", got)
	}

	// LITERAL-VS-SYMBOL AUDIT: safe, but for a different reason than the
	// want* blocks above — this is an ABSENCE check, not an equality check.
	// Referencing EventContentPartAdded/EventContentPartDone directly here
	// is strictly STRONGER than a literal would be: whatever string either
	// constant is mutated to, this loop still flags a function_call item
	// gaining a content-part event under that new name, whereas a literal
	// frozen at today's spelling would go blind to a renamed constant still
	// emitting the same (renamed) event kind.
	for i, e := range events {
		if e.Type == EventContentPartAdded || e.Type == EventContentPartDone {
			t.Errorf("event %d: unexpected %q on a function_call item (no content-part layer)", i, e.Type)
		}
	}

	wantArgs := `{"path":"main.go"}`
	done, ok := events[4].Payload.(FunctionCallArgumentsDonePayload)
	if !ok {
		t.Fatalf("events[4].Payload = %T, want FunctionCallArgumentsDonePayload", events[4].Payload)
	}
	if done.Arguments != wantArgs {
		t.Errorf("function_call_arguments.done Arguments = %q, want %q (the COMPLETE string, not the last fragment alone)", done.Arguments, wantArgs)
	}

	items := acc.Items()
	if len(items) != 1 || items[0].FunctionCall == nil {
		t.Fatalf("Items() = %+v, want exactly one function_call item", items)
	}
	fc := items[0].FunctionCall
	if fc.CallID != "call_9f3e1c" || fc.Name != "read_file" || fc.Arguments != wantArgs || fc.Status != wantItemStatusCompleted {
		t.Errorf("function_call item = %+v, want call_id %q, name %q, arguments %q, status %q",
			fc, "call_9f3e1c", "read_file", wantArgs, wantItemStatusCompleted)
	}

	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "tool_single", events)
}

// TestGoldenToolParallel pins the TOOL CALLS contract's parallel-call shape:
// two calls open together, each own its own output index, and each is
// tracked independently once open — call_b's own fragments arriving while
// call_a is still mid-argument must NOT close call_a, and neither call
// closes until the true end of the stream (Close), where both close
// together in the REVERSE of the order they opened. This is the one place
// accumulator.go's own doc comment names a real, measured defect: an
// earlier version closed whichever call was open the instant a different
// index arrived, emitting a premature function_call_arguments.done carrying
// truncated, syntactically invalid JSON marked completed while the correct
// string sat only in the stored item. assertStrictNesting's own exact event
// TYPE sequence below is what actually guards against that regression: a
// premature close would inject an extra done/item.done pair between call_a's
// two argument deltas, which changes the type sequence itself, not merely
// a payload field.
func TestGoldenToolParallel(t *testing.T) {
	acc, events := runFixture(t, "tool_parallel", AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventOutputItemAdded,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDelta,
		wantEventFunctionCallArgumentsDone,
		wantEventOutputItemDone,
		wantEventFunctionCallArgumentsDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != wantFinishToolCalls {
		t.Errorf("FinishReason() = %q, want %q", got, wantFinishToolCalls)
	}
	if got := acc.Usage(); got != nil {
		t.Errorf("Usage() = %+v, want nil: this fixture sends no usage chunk", got)
	}

	// The two output_item.added events (indices 0 and 1) must name call_a
	// and call_b in OPEN order: call_a's own index (0) was seen first in the
	// fixture's own single opening chunk.
	added0, ok := events[0].Payload.(OutputItemPayload)
	if !ok || added0.Item.FunctionCall == nil || added0.Item.FunctionCall.CallID != "call_list_dir" {
		t.Fatalf("events[0] = %+v, want output_item.added for call_list_dir at output_index 0", events[0])
	}
	added1, ok := events[1].Payload.(OutputItemPayload)
	if !ok || added1.Item.FunctionCall == nil || added1.Item.FunctionCall.CallID != "call_read_readme" {
		t.Fatalf("events[1] = %+v, want output_item.added for call_read_readme at output_index 1", events[1])
	}

	// Reverse-of-open-order close: call_read_readme (opened second) closes
	// first.
	doneB, ok := events[6].Payload.(FunctionCallArgumentsDonePayload)
	if !ok {
		t.Fatalf("events[6].Payload = %T, want FunctionCallArgumentsDonePayload", events[6].Payload)
	}
	wantArgsB := `{"path":"README.md"}`
	if doneB.Arguments != wantArgsB || doneB.OutputIndex != 1 {
		t.Errorf("first function_call_arguments.done = %+v, want arguments %q at output_index 1", doneB, wantArgsB)
	}
	doneA, ok := events[8].Payload.(FunctionCallArgumentsDonePayload)
	if !ok {
		t.Fatalf("events[8].Payload = %T, want FunctionCallArgumentsDonePayload", events[8].Payload)
	}
	wantArgsA := `{"dir":"src"}`
	if doneA.Arguments != wantArgsA || doneA.OutputIndex != 0 {
		t.Errorf("second function_call_arguments.done = %+v, want arguments %q at output_index 0", doneA, wantArgsA)
	}

	items := acc.Items()
	if len(items) != 2 || items[0].FunctionCall == nil || items[1].FunctionCall == nil {
		t.Fatalf("Items() = %+v, want two function_call items", items)
	}
	if got := items[0].FunctionCall; got.CallID != "call_list_dir" || got.Name != "list_dir" || got.Arguments != wantArgsA || got.Status != wantItemStatusCompleted {
		t.Errorf("item 0 = %+v, want call_id %q, name %q, arguments %q, status %q", got, "call_list_dir", "list_dir", wantArgsA, wantItemStatusCompleted)
	}
	if got := items[1].FunctionCall; got.CallID != "call_read_readme" || got.Name != "read_file" || got.Arguments != wantArgsB || got.Status != wantItemStatusCompleted {
		t.Errorf("item 1 = %+v, want call_id %q, name %q, arguments %q, status %q", got, "call_read_readme", "read_file", wantArgsB, wantItemStatusCompleted)
	}

	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "tool_parallel", events)
}

// TestGoldenLengthTruncated pins the "Ordering and indices this file
// guarantees" section's no-padding rule for a reasoning-only turn that hits
// its output cap mid-thought: exactly one reasoning item, left INCOMPLETE
// (never completed, since the model never got to finish that item), and NO
// synthesised empty message item standing in for an answer the model never
// reached. StatusFromFinishReason is exercised directly against this
// Accumulator's own FinishReason(), the actual production entry point a
// caller assembling the terminal response object would use, to pin the
// integration point between this file's item-level ItemStatusIncomplete and
// response_object.go's response-level mapping, not just the item's own
// status string in isolation.
func TestGoldenLengthTruncated(t *testing.T) {
	acc, events := runFixture(t, "length_truncated", AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventReasoningSummaryPartAdded,
		wantEventReasoningSummaryTextDelta,
		wantEventReasoningTextDelta,
		wantEventReasoningSummaryTextDelta,
		wantEventReasoningTextDelta,
		wantEventReasoningSummaryTextDone,
		wantEventReasoningSummaryPartDone,
		wantEventReasoningTextDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != wantFinishLength {
		t.Errorf("FinishReason() = %q, want %q", got, wantFinishLength)
	}

	status, incomplete := StatusFromFinishReason(acc.FinishReason())
	if status != wantStatusIncomplete {
		t.Errorf("StatusFromFinishReason(%q) status = %q, want %q", acc.FinishReason(), status, wantStatusIncomplete)
	}
	if incomplete == nil || incomplete.Reason != wantIncompleteReasonMaxOutputTokens {
		t.Errorf("StatusFromFinishReason(%q) incomplete = %+v, want Reason %q", acc.FinishReason(), incomplete, wantIncompleteReasonMaxOutputTokens)
	}

	wantUsage := Usage{
		InputTokens:         44,
		InputTokensDetails:  InputTokensDetails{CachedTokens: 0},
		OutputTokens:        96,
		OutputTokensDetails: OutputTokensDetails{ReasoningTokens: 96},
		TotalTokens:         140,
	}
	if got := acc.Usage(); got == nil || *got != wantUsage {
		t.Errorf("Usage() = %+v, want %+v", got, wantUsage)
	}

	items := acc.Items()
	if len(items) != 1 {
		t.Fatalf("len(Items()) = %d, want exactly 1 (no synthesised empty message padding a reasoning-only turn)", len(items))
	}
	if items[0].Message != nil {
		t.Fatalf("Items()[0].Message = %+v, want nil", items[0].Message)
	}
	if items[0].Reasoning == nil {
		t.Fatalf("Items()[0].Reasoning = nil, want set")
	}
	wantText := "Weighing whether the cache invalidation races with the writer. The lock ordering prevents it, so the fix is safe"
	if got := items[0].Reasoning.Content[0].Text; got != wantText {
		t.Errorf("reasoning text = %q, want %q", got, wantText)
	}
	if items[0].Reasoning.Status != wantItemStatusIncomplete {
		t.Errorf("reasoning status = %q, want %q (the model hit its output cap mid-item)", items[0].Reasoning.Status, wantItemStatusIncomplete)
	}

	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "length_truncated", events)
}

// TestGoldenCutMidstream pins the CLOSING THE STREAM contract for a stream
// that simply stops arriving: no finish_reason chunk, no usage chunk, ever.
// Close() must still discharge the still-open message with a definite
// status — ItemStatusCompleted, per accumulator.go's own documented rule
// that a bare disconnect with no finish reason at all is treated the same
// as FinishStop/FinishToolCalls/FinishContentFilter, NOT as truncation:
// only an explicit finish_reason of "length" ever produces
// ItemStatusIncomplete. FinishReason() and Usage() must both report their
// zero value: this Accumulator was never told either one.
func TestGoldenCutMidstream(t *testing.T) {
	acc, events := runFixture(t, "cut_midstream", AccumulatorOptions{
		ReasoningMode: "reasoning_content",
		MintID:        testMint(),
	})

	assertStrictNesting(t, events, []string{
		wantEventOutputItemAdded,
		wantEventContentPartAdded,
		wantEventOutputTextDelta,
		wantEventOutputTextDone,
		wantEventContentPartDone,
		wantEventOutputItemDone,
	})

	if got := acc.FinishReason(); got != "" {
		t.Errorf("FinishReason() = %q, want empty: no chunk in this fixture ever carries one", got)
	}
	if got := acc.Usage(); got != nil {
		t.Errorf("Usage() = %+v, want nil: no chunk in this fixture ever carries usage", got)
	}

	items := acc.Items()
	if len(items) != 1 || items[0].Message == nil {
		t.Fatalf("Items() = %+v, want exactly one message item", items)
	}
	wantText := "Scanning the manifest for stale entries"
	if got := items[0].Message.Content[0].Text; got != wantText {
		t.Errorf("message text = %q, want %q (the partial text must survive, not be dropped)", got, wantText)
	}
	if items[0].Message.Status != wantItemStatusCompleted {
		t.Errorf("message status = %q, want %q (a bare disconnect with no finish reason is not treated as truncation)", items[0].Message.Status, wantItemStatusCompleted)
	}

	assertIdentifierPrefixes(t, items)
	assertAnnotationsPresentOnWire(t, events)
	assertSequenceStrictlyIncreasing(t, events)

	assertGolden(t, "cut_midstream", events)
}
