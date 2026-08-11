package reasoning

import (
	"strings"
	"testing"
)

func TestSplit_FieldMode_LeavesInlineTagsInContentUntouched(t *testing.T) {
	s := NewSplitter(ModeContentField)

	d := s.Split("hello <think>oops</think> world", "actual reasoning")

	if d.Content != "hello <think>oops</think> world" {
		t.Fatalf("Content = %q, want tags left untouched", d.Content)
	}
	if d.Reasoning != "actual reasoning" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "actual reasoning")
	}
}

func TestSplit_PartialTagAcrossChunks(t *testing.T) {
	chunks := []string{"<thi", "nk>hmm", "m</thi", "nk>done"}

	for _, mode := range []string{ModeInlineThink, ModeAuto} {
		t.Run(mode, func(t *testing.T) {
			s := NewSplitter(mode)
			var content, reasoning string
			for _, c := range chunks {
				d := s.Split(c, "")
				content += d.Content
				reasoning += d.Reasoning
			}
			f := s.Flush()
			content += f.Content
			reasoning += f.Reasoning

			if reasoning != "hmmm" {
				t.Fatalf("reasoning = %q, want %q", reasoning, "hmmm")
			}
			if content != "done" {
				t.Fatalf("content = %q, want %q", content, "done")
			}
		})
	}
}

func TestSplit_UnclosedBlock_FlushesAsReasoning(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("<think>abc</th", "")
	if d.Content != "" {
		t.Fatalf("Content = %q, want empty (still inside a block)", d.Content)
	}
	if d.Reasoning != "abc" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "abc")
	}

	f := s.Flush()
	if f.Content != "" {
		t.Fatalf("Flush().Content = %q, want empty", f.Content)
	}
	if f.Reasoning != "</th" {
		t.Fatalf("Flush().Reasoning = %q, want %q (the held-back closing-tag fragment)", f.Reasoning, "</th")
	}
}

// TestSplit_UnresolvedStart_HoldsEverythingUntilFlushed covers a stream
// whose content channel never sees a single marker of either kind: since
// the very first marker is what tells an implicit pre-seeded block (see
// TestSplit_ImplicitlyPreseededBlock) apart from plain content, nothing on
// this channel is released as content until that question is settled, and
// for a message with no markers at all it is only settled at Flush.
func TestSplit_UnresolvedStart_HoldsEverythingUntilFlushed(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("here is some text <th", "")
	if d.Content != "" || d.Reasoning != "" {
		t.Fatalf("Split() before resolution = %+v, want a zero Delta", d)
	}

	f := s.Flush()
	if f.Reasoning != "" {
		t.Fatalf("Flush().Reasoning = %q, want empty (no marker ever resolved this stream)", f.Reasoning)
	}
	if f.Content != "here is some text <th" {
		t.Fatalf("Flush().Content = %q, want %q", f.Content, "here is some text <th")
	}
}

// TestSplit_PartialTagAfterResolution_HoldsOnlySuffix covers the fast path
// that applies once a stream's content channel has already resolved via an
// earlier, complete block: a later partial tag must only hold back the
// ambiguous suffix, the same as before resolution ever mattered, not the
// whole remaining answer the way an unresolved stream's first segment does.
func TestSplit_PartialTagAfterResolution_HoldsOnlySuffix(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	first := s.Split("<think>x</think>", "")
	if first.Content != "" || first.Reasoning != "x" {
		t.Fatalf("first Split = %+v, want Content=%q Reasoning=%q", first, "", "x")
	}

	second := s.Split("here is some text <th", "")
	if second.Content != "here is some text " {
		t.Fatalf("second Split Content = %q, want %q", second.Content, "here is some text ")
	}
	if second.Reasoning != "" {
		t.Fatalf("second Split Reasoning = %q, want empty", second.Reasoning)
	}

	f := s.Flush()
	if f.Content != "<th" || f.Reasoning != "" {
		t.Fatalf("Flush() = %+v, want Content=%q Reasoning empty", f, "<th")
	}
}

// TestSplit_NestedOpeningMarker_TracksDepth is CRITICAL 1: the inside
// branch used to close on the first closing marker it saw, so a nested
// opening marker was never counted and its own closing marker prematurely
// ended the outer block, leaking the rest of the thinking (and a literal
// closing marker) into the visible answer. Run at one byte per chunk,
// since that is the chunking the bug hides behind.
func TestSplit_NestedOpeningMarker_TracksDepth(t *testing.T) {
	full := "<think>outer1 <think>inner1 </think>outer2 </think>answer text"
	wantContent := "answer text"
	wantReasoning := "outer1 inner1 outer2 "

	for _, mode := range []string{ModeInlineThink, ModeAuto} {
		t.Run(mode, func(t *testing.T) {
			s := NewSplitter(mode)
			var content, reasoning string
			for _, c := range splitEveryN(full, 1) {
				d := s.Split(c, "")
				content += d.Content
				reasoning += d.Reasoning
			}
			f := s.Flush()
			content += f.Content
			reasoning += f.Reasoning

			if strings.Contains(content, closeTag) || strings.Contains(content, openTag) {
				t.Fatalf("content leaked a raw marker: %q", content)
			}
			if content != wantContent {
				t.Fatalf("content = %q, want %q", content, wantContent)
			}
			if reasoning != wantReasoning {
				t.Fatalf("reasoning = %q, want %q", reasoning, wantReasoning)
			}
		})
	}
}

// TestSplit_ImplicitlyPreseededBlock is CRITICAL 2: a chat template can
// pre-seed the opening marker into the assistant turn before the model's
// own tokens start, so the streamed content never contains an opening
// marker at all, only the closing one. This is the standard shape once the
// engine's reasoning parser is off, the exact configuration the brief
// names as the cause of a past leak incident. Run at one byte per chunk.
func TestSplit_ImplicitlyPreseededBlock(t *testing.T) {
	full := "some hidden reasoning " + closeTag + "the real visible answer"
	wantContent := "the real visible answer"
	wantReasoning := "some hidden reasoning "

	for _, mode := range []string{ModeInlineThink, ModeAuto} {
		t.Run(mode, func(t *testing.T) {
			s := NewSplitter(mode)
			var content, reasoning string
			for _, c := range splitEveryN(full, 1) {
				d := s.Split(c, "")
				content += d.Content
				reasoning += d.Reasoning
			}
			f := s.Flush()
			content += f.Content
			reasoning += f.Reasoning

			if content != wantContent {
				t.Fatalf("content = %q, want %q", content, wantContent)
			}
			if reasoning != wantReasoning {
				t.Fatalf("reasoning = %q, want %q", reasoning, wantReasoning)
			}
			if mode == ModeAuto && s.Mode() != ModeInlineThink {
				t.Fatalf("Mode() = %q, want %q: a lone closing marker is still evidence of the inline dialect", s.Mode(), ModeInlineThink)
			}
		})
	}
}

// TestSplit_PanicsAfterFlush is IMPORTANT 3: Flush ends a Splitter's
// lifecycle, and Split must refuse to run afterward rather than silently
// misclassifying the next call using this stream's leftover depth and
// buffer.
func TestSplit_PanicsAfterFlush(t *testing.T) {
	s := NewSplitter(ModeInlineThink)
	s.Split("<think>unclosed", "")
	s.Flush()

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("Split after Flush did not panic")
		}
	}()
	s.Split("new answer that must never surface", "")
}

// TestSplit_Auto_FieldWinsTieBreak is MINOR 5: when a field delta and a
// tag both arrive in the very same call while auto is still unresolved,
// the field wins the reported Mode, because a dedicated field is an
// engine-emitted, unforgeable signal while an inline marker is just a
// string the model itself produced. Both channels still contribute to the
// Delta regardless of which one wins Mode, per the auto-stays-permissive
// ruling.
func TestSplit_Auto_FieldWinsTieBreak(t *testing.T) {
	s := NewSplitter(ModeAuto)

	d := s.Split("<think>t</think>vis", "field-wins")

	if s.Mode() != ModeContentField {
		t.Fatalf("Mode() = %q, want %q (field must win the tie)", s.Mode(), ModeContentField)
	}
	if d.Content != "vis" {
		t.Fatalf("Content = %q, want %q", d.Content, "vis")
	}
	if d.Reasoning != "field-winst" {
		t.Fatalf("Reasoning = %q, want %q (both channels still contribute)", d.Reasoning, "field-winst")
	}
}

func TestSplit_Auto_ResolvesToContentFieldOnFirstFieldDelta(t *testing.T) {
	s := NewSplitter(ModeAuto)

	if s.Mode() != ModeAuto {
		t.Fatalf("Mode() before any delta = %q, want %q", s.Mode(), ModeAuto)
	}

	d := s.Split("visible", "thinking-field")

	if s.Mode() != ModeContentField {
		t.Fatalf("Mode() after a field delta = %q, want %q", s.Mode(), ModeContentField)
	}
	if d.Content != "visible" {
		t.Fatalf("Content = %q, want %q", d.Content, "visible")
	}
	if d.Reasoning != "thinking-field" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "thinking-field")
	}
}

func TestSplit_Auto_ResolvesToInlineThinkOnFirstTag(t *testing.T) {
	s := NewSplitter(ModeAuto)

	d := s.Split("before <think>secret</think> after", "")

	if s.Mode() != ModeInlineThink {
		t.Fatalf("Mode() after a tag delta = %q, want %q", s.Mode(), ModeInlineThink)
	}
	if d.Content != "before  after" {
		t.Fatalf("Content = %q, want %q", d.Content, "before  after")
	}
	if d.Reasoning != "secret" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "secret")
	}
}

func TestSplit_Auto_AcceptsBothShapesInOneStream_FieldThenTag(t *testing.T) {
	s := NewSplitter(ModeAuto)

	d1 := s.Split("intro", "field-thinking")
	if s.Mode() != ModeContentField {
		t.Fatalf("Mode() after field delta = %q, want %q", s.Mode(), ModeContentField)
	}
	if d1.Content != "intro" || d1.Reasoning != "field-thinking" {
		t.Fatalf("d1 = %+v, want Content=%q Reasoning=%q", d1, "intro", "field-thinking")
	}

	// A later tag in the SAME stream must still be recognised and stripped
	// from content, even though the first signal already resolved the
	// reported mode to ModeContentField: auto keeps parsing both channels,
	// it does not lock the field-only behaviour of an explicit mode.
	d2 := s.Split("mid <think>more</think> tail", "")
	if s.Mode() != ModeContentField {
		t.Fatalf("Mode() must stay sticky to the first signal, got %q", s.Mode())
	}
	if d2.Content != "mid  tail" {
		t.Fatalf("d2.Content = %q, want %q", d2.Content, "mid  tail")
	}
	if d2.Reasoning != "more" {
		t.Fatalf("d2.Reasoning = %q, want %q", d2.Reasoning, "more")
	}
}

func TestSplit_Auto_AcceptsBothShapesInOneStream_TagThenField(t *testing.T) {
	s := NewSplitter(ModeAuto)

	d1 := s.Split("<think>t</think>vis", "")
	if s.Mode() != ModeInlineThink {
		t.Fatalf("Mode() after tag delta = %q, want %q", s.Mode(), ModeInlineThink)
	}
	if d1.Content != "vis" || d1.Reasoning != "t" {
		t.Fatalf("d1 = %+v, want Content=%q Reasoning=%q", d1, "vis", "t")
	}

	// A later field delta must still be captured as reasoning, even though
	// the reported mode already resolved to ModeInlineThink.
	d2 := s.Split("more", "field2")
	if s.Mode() != ModeInlineThink {
		t.Fatalf("Mode() must stay sticky to the first signal, got %q", s.Mode())
	}
	if d2.Content != "more" {
		t.Fatalf("d2.Content = %q, want %q", d2.Content, "more")
	}
	if d2.Reasoning != "field2" {
		t.Fatalf("d2.Reasoning = %q, want %q", d2.Reasoning, "field2")
	}
}

func TestSplit_ExplicitInlineIgnoresField(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("visible <think>hidden</think> more", "should-be-dropped")

	if s.Mode() != ModeInlineThink {
		t.Fatalf("Mode() = %q, want %q", s.Mode(), ModeInlineThink)
	}
	if d.Reasoning != "hidden" {
		t.Fatalf("Reasoning = %q, want %q (field text must be dropped)", d.Reasoning, "hidden")
	}
	if d.Content != "visible  more" {
		t.Fatalf("Content = %q, want %q", d.Content, "visible  more")
	}
}

func TestNewSplitter_UnrecognisedModeFallsBackToAuto(t *testing.T) {
	for _, mode := range []string{"bogus-typo", "", "Auto", "INLINE_THINK"} {
		t.Run(mode, func(t *testing.T) {
			s := NewSplitter(mode)
			if s.Mode() != ModeAuto {
				t.Fatalf("Mode() for unrecognised %q = %q, want %q", mode, s.Mode(), ModeAuto)
			}

			d := s.Split("x", "y")
			if d.Content != "x" || d.Reasoning != "y" {
				t.Fatalf("Split under fallback auto = %+v, want Content=%q Reasoning=%q", d, "x", "y")
			}
			if s.Mode() != ModeContentField {
				t.Fatalf("Mode() after a field delta under fallback auto = %q, want %q", s.Mode(), ModeContentField)
			}
		})
	}
}

func TestSplit_InterleavesMultipleThinkBlocksInOneMessage(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("a<think>t1</think>b<think>t2</think>c", "")

	if d.Content != "abc" {
		t.Fatalf("Content = %q, want %q", d.Content, "abc")
	}
	if d.Reasoning != "t1t2" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "t1t2")
	}
}

func TestSplit_EmptyAnswerWhenCapHitMidThought(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("<think>still thinking when the cap hit", "")
	if d.Content != "" {
		t.Fatalf("Content = %q, want empty: thinking-only is a legitimate outcome", d.Content)
	}
	if d.Reasoning != "still thinking when the cap hit" {
		t.Fatalf("Reasoning = %q, want %q", d.Reasoning, "still thinking when the cap hit")
	}

	f := s.Flush()
	if f.Content != "" || f.Reasoning != "" {
		t.Fatalf("Flush() = %+v, want a zero Delta: nothing was held back", f)
	}
}

// TestSplit_ChunkingInvariance is the real contract: a splitter that gets
// its answer right for one chunking and wrong for another is unsafe to run
// against a live stream, since the network decides the chunk boundaries,
// not the code under test.
func TestSplit_ChunkingInvariance(t *testing.T) {
	full := "here is my answer: <think>first I consider x</think>then <think>and also y</think> the rest of the answer."
	wantContent := "here is my answer: then  the rest of the answer."
	wantReasoning := "first I consider xand also y"

	chunkings := map[string][]string{
		"whole":       {full},
		"one_byte":    splitEveryN(full, 1),
		"two_bytes":   splitEveryN(full, 2),
		"three_bytes": splitEveryN(full, 3),
		"seven_bytes": splitEveryN(full, 7),
	}

	for name, chunks := range chunkings {
		t.Run(name, func(t *testing.T) {
			s := NewSplitter(ModeInlineThink)
			var content, reasoning string
			for _, c := range chunks {
				d := s.Split(c, "")
				content += d.Content
				reasoning += d.Reasoning
			}
			f := s.Flush()
			content += f.Content
			reasoning += f.Reasoning

			if content != wantContent {
				t.Fatalf("[%s] content = %q, want %q", name, content, wantContent)
			}
			if reasoning != wantReasoning {
				t.Fatalf("[%s] reasoning = %q, want %q", name, reasoning, wantReasoning)
			}
		})
	}
}

// There is no chunking-invariance test for the field channel alone: the
// field is never buffered on any code path (ModeContentField and ModeAuto
// both apply it straight to Reasoning, per call, with nothing held back),
// so no re-chunking bug is possible there for such a test to catch. A
// version of it existed and passed against a broken re-chunking
// implementation exactly because it exercised no buffer; removed rather
// than kept as decoration.

func splitEveryN(s string, n int) []string {
	var out []string
	b := []byte(s)
	for len(b) > 0 {
		if len(b) < n {
			n = len(b)
		}
		out = append(out, string(b[:n]))
		b = b[n:]
	}
	return out
}
