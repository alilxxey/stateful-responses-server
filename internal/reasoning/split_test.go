package reasoning

import (
	"strings"
	"testing"
	"unicode/utf8"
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
// TestSplit_UnopenedPartialTag_FlushesAsContent covers the fast path that
// applies to every stream outside a block: a trailing fragment that could
// still grow into an opening marker is held back, but everything before it
// is released in the same call rather than waiting for Flush, and if the
// stream ends without ever completing the marker, Flush hands back the
// fragment as ordinary content, since it was never confirmed to be one.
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

// TestSplit_NoMarkerAnswer_HoldBackBoundedThroughoutStream is the
// regression guard for NEW CRITICAL A: an earlier fix held back an entire
// marker-free answer until Flush, waiting to see whether it might turn out
// to be an implicitly pre-seeded block. That guessing was replaced by
// ModeInlineThinkPreseeded, an explicit configuration choice, specifically
// so this case goes back to bounded, incremental streaming. This asserts
// that bound after every single byte fed in, not just on the final
// concatenation, because only a per-call check can tell a genuine bounded
// hold-back apart from a buffering regression that happens to still
// produce the right total at the end.
func TestSplit_NoMarkerAnswer_HoldBackBoundedThroughoutStream(t *testing.T) {
	full := "a plain answer with absolutely no markers in it at all, streamed a byte at a time"

	for _, mode := range []string{ModeInlineThink, ModeAuto} {
		t.Run(mode, func(t *testing.T) {
			s := NewSplitter(mode)
			var content string
			fed := 0
			for _, c := range splitEveryN(full, 1) {
				d := s.Split(c, "")
				fed++
				content += d.Content
				if d.Reasoning != "" {
					t.Fatalf("byte %d: unexpected reasoning %q for a marker-free answer", fed, d.Reasoning)
				}
				held := fed - len(content)
				if held >= len(openTag) {
					t.Fatalf("byte %d: %d bytes held back, want < %d (bounded by the marker length): streaming regressed to buffering", fed, held, len(openTag))
				}
			}
			f := s.Flush()
			content += f.Content
			if content != full {
				t.Fatalf("content = %q, want %q", content, full)
			}
		})
	}
}

// TestSplit_StrayClosingMarker is the regression guard for NEW CRITICAL B:
// an answer whose text happens to contain a closing marker with no
// matching open must come back completely intact as content when the
// backend is not configured as pre-seeded, since that string is ordinary
// text, not evidence of a block that began before the stream did. The same
// input under ModeInlineThinkPreseeded is the deployment this package
// actually built the distinction for, and must split at that marker.
func TestSplit_StrayClosingMarker(t *testing.T) {
	full := "the model writes a closing marker " + closeTag + " and then answers the question"

	t.Run("not_preseeded_is_ordinary_text", func(t *testing.T) {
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

				if content != full {
					t.Fatalf("content = %q, want the input untouched: %q", content, full)
				}
				if reasoning != "" {
					t.Fatalf("reasoning = %q, want empty", reasoning)
				}
			})
		}
	})

	t.Run("preseeded_closes_the_implicit_block", func(t *testing.T) {
		wantReasoning := "the model writes a closing marker "
		wantContent := " and then answers the question"

		s := NewSplitter(ModeInlineThinkPreseeded)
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
	})
}

// TestSplit_ModeInlineThinkPreseeded_MarkerFreeAnswerIsFiledEntirelyAsReasoning
// PINS INTENDED BEHAVIOUR, IT IS NOT A BUG. Round 2 fixed this package's own
// guessing at whether a stream is pre-seeded; it did not, and cannot, fix a
// mismatch between what an operator configures and what a backend actually
// does per request. On the backend this service targets, thinking is
// toggled per request (the same model answering with or without a think
// block depending on a request-time argument), while ModeInlineThinkPreseeded
// is a deployment-level choice, fixed for every request regardless of that
// argument. If the operator selects this mode for a backend whose thinking
// is not unconditional, a plain, non-thinking response - which never emits
// a marker at all - is filed wholesale as reasoning here, exactly as it is
// below, and the caller sees an empty answer. There is no way to tell that
// case apart from a genuinely truncated thought (round 2's CRITICAL A/B)
// from content alone, so this package does not try; see
// ModeInlineThinkPreseeded's doc comment for the operator-facing warning.
// This test exists so a future change "fixing" this filing, without first
// confirming the backend it targets pre-seeds unconditionally, has to
// delete or rewrite a test that says explicitly why the behaviour is
// correct as configured.
func TestSplit_ModeInlineThinkPreseeded_MarkerFreeAnswerIsFiledEntirelyAsReasoning(t *testing.T) {
	full := "a complete, ordinary answer that the model produced with no thinking at all, and so contains no marker whatsoever"

	s := NewSplitter(ModeInlineThinkPreseeded)
	var content, reasoning string
	for _, c := range splitEveryN(full, 1) {
		d := s.Split(c, "")
		content += d.Content
		reasoning += d.Reasoning
	}
	f := s.Flush()
	content += f.Content
	reasoning += f.Reasoning

	if content != "" {
		t.Fatalf("content = %q, want empty: a marker-free stream under this mode never exits its initial block", content)
	}
	if reasoning != full {
		t.Fatalf("reasoning = %q, want the entire answer %q", reasoning, full)
	}
}

// TestSplit_NestedOpeningMarker_TracksDepth is CRITICAL 1: the inside
// branch used to close on the first closing marker it saw, so a nested
// opening marker was never counted and its own closing marker prematurely
// ended the outer block, leaking the rest of the thinking (and a literal
// closing marker) into the visible answer.
//
// Both a one-byte-per-chunk run (the chunking the original bug hides
// behind) and a whole-string, single-call run are exercised: one byte at a
// time, the nested opening marker and the outer block's own closing marker
// are never both present in the pending buffer at once, since each is
// consumed the moment it completes, so that chunking alone cannot exercise
// earliestMarker's tie-break between a same-buffer open and close. The
// whole-string run puts both in the buffer simultaneously and is what
// actually proves the tie-break picks the earlier one (the nested open)
// rather than always preferring whichever marker it is.
func TestSplit_NestedOpeningMarker_TracksDepth(t *testing.T) {
	full := "<think>outer1 <think>inner1 </think>outer2 </think>answer text"
	wantContent := "answer text"
	wantReasoning := "outer1 inner1 outer2 "

	for _, mode := range []string{ModeInlineThink, ModeAuto} {
		t.Run(mode, func(t *testing.T) {
			for chunkName, chunks := range map[string][]string{
				"one_byte": splitEveryN(full, 1),
				"whole":    {full},
			} {
				t.Run(chunkName, func(t *testing.T) {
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
		})
	}
}

// TestSplit_ImplicitlyPreseededBlock is CRITICAL 2: a chat template can
// pre-seed the opening marker into the assistant turn before the model's
// own tokens start, so the streamed content never contains an opening
// marker at all, only the closing one. This is the standard shape once the
// engine's reasoning parser is off, the exact configuration the brief
// names as the cause of a past leak incident. Run at one byte per chunk.
// TestSplit_ErrIsStickyAfterFlushWithRealContent covers what used to be a
// panic (IMPORTANT 3): Flush ends a Splitter's lifecycle, and a Split call
// afterward that carries real content or field text is refused rather than
// silently misclassifying it using this stream's leftover depth and
// buffer. It is refused via a sticky Err, not a panic, because a Splitter
// commonly runs on a stream-pump goroutine outside the request-scoped
// recovery middleware, where an unrecovered panic takes the whole process
// down with every other in-flight stream, not just the misused one.
func TestSplit_ErrIsStickyAfterFlushWithRealContent(t *testing.T) {
	s := NewSplitter(ModeInlineThink)
	s.Split("<think>unclosed", "")
	s.Flush()

	if s.Err() != nil {
		t.Fatalf("Err() = %v, want nil before any post-Flush call", s.Err())
	}

	d := s.Split("new answer that must never surface", "")
	if d != (Delta{}) {
		t.Fatalf("Split after Flush with real content = %+v, want a zero Delta", d)
	}

	// Two reads back to back, nothing run in between: this is what
	// actually proves Err stays set. Reading it, calling Split again,
	// then reading it a second time would only prove the setter fires
	// again on the next call, not that the value persists on its own -
	// a getter that clears its state on read would still pass that
	// version of the check.
	first := s.Err()
	second := s.Err()
	if first == nil {
		t.Fatal("Err() = nil, want a sticky error after Split was called with real content post-Flush")
	}
	if second == nil {
		t.Fatal("Err() returned nil on a second read with no intervening call: it must stay set, not clear on read")
	}

	// A further Split call is refused too, a separate claim from
	// stickiness above, checked with its own call rather than folded into
	// the two reads.
	d2 := s.Split("more", "")
	if d2 != (Delta{}) {
		t.Fatalf("second post-Flush Split = %+v, want a zero Delta", d2)
	}
}

// TestSplit_EmptyCallAfterFlush_IsNoOpAndDoesNotError guards the failure
// mode the reviewer measured on a healthy request: a trailing chunk that
// carries only usage information, with empty content and an empty field,
// commonly arrives after the finish reason a caller already flushed on.
// That must not be treated as misuse.
func TestSplit_EmptyCallAfterFlush_IsNoOpAndDoesNotError(t *testing.T) {
	s := NewSplitter(ModeInlineThink)
	s.Split("plain answer", "")
	s.Flush()

	d := s.Split("", "")
	if d != (Delta{}) {
		t.Fatalf(`Split("", "") after Flush = %+v, want a zero Delta`, d)
	}
	if s.Err() != nil {
		t.Fatalf("Err() = %v, want nil: an empty call is a no-op, not misuse", s.Err())
	}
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

// TestSplit_ExplicitInlineIgnoresField covers both explicit inline modes,
// not just ModeInlineThink: ModeInlineThinkPreseeded shares Split's
// case-label with ModeInlineThink (case ModeInlineThink,
// ModeInlineThinkPreseeded:), so a mutation that drops
// ModeInlineThinkPreseeded from that label falls through to the auto
// branch, which folds the field into Reasoning instead of dropping it -
// and a test that only ever constructs ModeInlineThink can never observe
// that, since it never reaches the mutated line.
func TestSplit_ExplicitInlineIgnoresField(t *testing.T) {
	cases := []struct {
		name          string
		mode          string
		content       string
		field         string
		wantContent   string
		wantReasoning string
	}{
		{
			name:          "plain_inline",
			mode:          ModeInlineThink,
			content:       "visible <think>hidden</think> more",
			field:         "should-be-dropped",
			wantContent:   "visible  more",
			wantReasoning: "hidden",
		},
		{
			// Preseeded starts already inside a block (see NewSplitter),
			// so this content has no opening marker of its own - the
			// shape a preseeded backend actually streams.
			name:          "preseeded",
			mode:          ModeInlineThinkPreseeded,
			content:       "hidden</think> more",
			field:         "should-be-dropped",
			wantContent:   " more",
			wantReasoning: "hidden",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSplitter(tc.mode)

			d := s.Split(tc.content, tc.field)

			if s.Mode() != tc.mode {
				t.Fatalf("Mode() = %q, want %q", s.Mode(), tc.mode)
			}
			if d.Reasoning != tc.wantReasoning {
				t.Fatalf("Reasoning = %q, want %q (field text must be dropped)", d.Reasoning, tc.wantReasoning)
			}
			if d.Content != tc.wantContent {
				t.Fatalf("Content = %q, want %q", d.Content, tc.wantContent)
			}
		})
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

// TestSplit_ChunkingInvariance_MultiByteRunes runs the same property
// against content with multi-byte UTF-8 runes surrounding and inside a
// block: one-byte chunking here necessarily splits some runes across
// calls, since Cyrillic and emoji characters are 2-4 bytes wide, which is
// the harder version of the same hazard a split marker poses.
func TestSplit_ChunkingInvariance_MultiByteRunes(t *testing.T) {
	full := "привет " + openTag + "эмодзи 🎉 текст" + closeTag + " конец 😀 answer"
	wantContent := "привет " + " конец 😀 answer"
	wantReasoning := "эмодзи 🎉 текст"

	chunkings := map[string][]string{
		"whole":       {full},
		"one_byte":    splitEveryN(full, 1),
		"two_bytes":   splitEveryN(full, 2),
		"three_bytes": splitEveryN(full, 3),
		"four_bytes":  splitEveryN(full, 4),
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
			if !utf8.ValidString(content) || !utf8.ValidString(reasoning) {
				t.Fatalf("[%s] a rune was split and never reassembled: content=%q reasoning=%q", name, content, reasoning)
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
