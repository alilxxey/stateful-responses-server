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
	"strconv"
	"strings"
	"testing"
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

// renderFrame mirrors buildFrame in internal/api/sse.go byte for byte: the
// same "event: TYPE\ndata: " preamble, the same splice of "type" and
// "sequence_number" as the first two keys ahead of the payload's own
// fields, the same trailing blank line. It is a deliberate copy, not an
// import: internal/api already imports this package for Event and every
// payload type, so importing buildFrame back would be a cycle, and this
// package stays a leaf (see accumulator.go's own CROSS-FILE JUSTIFICATIONS
// section for why a leaf package never reaches for a sibling). The emitter
// in internal/api remains the one production authority on what actually
// reaches a client — internal/api has no test of its own pinning buildFrame
// as this is written, so that authority currently rests on the source
// reading identically, not on an independent check; this copy exists solely
// so a golden fixture in this package can pin the translator's own
// contribution to that wire shape without crossing the boundary that would
// create.
func renderFrame(t *testing.T, eventType string, seq int64, payload any) []byte {
	t.Helper()

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload for %s: %v", eventType, err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, body); err != nil {
		t.Fatalf("compact payload for %s: %v", eventType, err)
	}
	compacted := compact.Bytes()
	if len(compacted) < 2 || compacted[0] != '{' || compacted[len(compacted)-1] != '}' {
		t.Fatalf("payload for %s is not a json object: %s", eventType, compacted)
	}

	typeJSON, err := json.Marshal(eventType)
	if err != nil {
		t.Fatalf("marshal event type %q: %v", eventType, err)
	}

	var frame bytes.Buffer
	frame.WriteString("event: ")
	frame.WriteString(eventType)
	frame.WriteString("\ndata: ")
	frame.WriteString(`{"type":`)
	frame.Write(typeJSON)
	frame.WriteString(`,"sequence_number":`)
	frame.WriteString(strconv.FormatInt(seq, 10))
	if len(compacted) > 2 {
		frame.WriteByte(',')
		frame.Write(compacted[1 : len(compacted)-1])
	}
	frame.WriteString("}\n\n")
	return frame.Bytes()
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

	wantTypes := []string{
		EventOutputItemAdded,
		EventContentPartAdded,
		EventOutputTextDelta,
		EventOutputTextDelta,
		EventOutputTextDone,
		EventContentPartDone,
		EventOutputItemDone,
	}
	if got := eventTypes(events); !equalStrings(got, wantTypes) {
		t.Fatalf("event type sequence =\n%v\nwant\n%v", got, wantTypes)
	}

	if got := acc.FinishReason(); got != FinishStop {
		t.Errorf("FinishReason() = %q, want %q", got, FinishStop)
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

	assertGolden(t, "text_plain", events)
}
