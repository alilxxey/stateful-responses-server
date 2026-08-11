package reasoning

import "testing"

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

func TestSplit_UnopenedPartialTag_FlushesAsContent(t *testing.T) {
	s := NewSplitter(ModeInlineThink)

	d := s.Split("here is some text <th", "")
	if d.Content != "here is some text " {
		t.Fatalf("Content = %q, want %q", d.Content, "here is some text ")
	}
	if d.Reasoning != "" {
		t.Fatalf("Reasoning = %q, want empty", d.Reasoning)
	}

	f := s.Flush()
	if f.Reasoning != "" {
		t.Fatalf("Flush().Reasoning = %q, want empty (the tag was never confirmed open)", f.Reasoning)
	}
	if f.Content != "<th" {
		t.Fatalf("Flush().Content = %q, want %q", f.Content, "<th")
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

// TestSplit_ChunkingInvariance_FieldChannel checks the same property for
// the field channel: a dedicated field is never tag-parsed, so its only
// possible failure mode under re-chunking is losing or duplicating bytes at
// a call boundary, which a plain concatenation check catches directly.
func TestSplit_ChunkingInvariance_FieldChannel(t *testing.T) {
	full := "the model's dedicated reasoning field, streamed in pieces"

	for name, chunks := range map[string][]string{
		"whole":    {full},
		"one_byte": splitEveryN(full, 1),
		"five":     splitEveryN(full, 5),
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSplitter(ModeContentField)
			var reasoning string
			for _, c := range chunks {
				reasoning += s.Split("", c).Reasoning
			}
			if reasoning != full {
				t.Fatalf("[%s] reasoning = %q, want %q", name, reasoning, full)
			}
		})
	}
}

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
