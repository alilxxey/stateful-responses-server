// Package reasoning splits a chat.completions delta into visible content
// and hidden thinking, whichever of the two shapes the upstream chose for
// this deployment. It imports nothing from this project and performs no
// IO: both the streaming and non-streaming paths depend on it, and
// neither is allowed to depend on the other, so keeping this a leaf is
// what keeps there being exactly one place a raw think tag can leak into a
// user-visible answer.
package reasoning

import "strings"

// Mode values a Splitter can be configured with, and that it reports back
// once auto-detection has resolved. The three values here must stay equal,
// byte for byte, to the corresponding upstream.ReasoningMode constants: a
// dedicated test in internal/upstream pins that equality so the two
// constant sets cannot drift apart.
const (
	// ModeAuto accepts whichever shape the upstream sends, deciding from
	// the first signal it sees without assuming the other shape can't
	// also turn up later in the same stream.
	ModeAuto = "auto"
	// ModeContentField trusts a dedicated field for thinking and leaves
	// content exactly as the upstream sent it, tags and all: an operator
	// who selected this mode has already told the system this backend's
	// content never carries a tag that needs interpreting.
	ModeContentField = "reasoning_content"
	// ModeInlineThink extracts thinking wrapped in <think>...</think>
	// inside content and ignores any dedicated field entirely.
	ModeInlineThink = "inline_think"
)

const (
	openTag  = "<think>"
	closeTag = "</think>"
)

// Delta is one increment of visible content and hidden thinking, produced
// by either a Split call or the final Flush.
type Delta struct {
	Content   string
	Reasoning string
}

// Splitter recovers thinking from a stream of chat.completions deltas. It
// holds just enough state across calls to recognise a tag split across two
// chunks and to know, once the stream ends, whether it ended inside a
// think block.
type Splitter struct {
	mode     string
	resolved string
	inside   bool
	pending  string
}

// NewSplitter builds a Splitter for the given mode. An unrecognised mode
// falls back to ModeAuto rather than disabling the split: a typo in an
// operator-supplied mode string must not silently turn off thinking
// detection.
func NewSplitter(mode string) *Splitter {
	switch mode {
	case ModeContentField, ModeInlineThink:
		return &Splitter{mode: mode, resolved: mode}
	default:
		return &Splitter{mode: ModeAuto, resolved: ModeAuto}
	}
}

// Mode reports the mode this Splitter is actually operating under: the
// configured mode verbatim for an explicit one, or, for ModeAuto, the
// shape resolved from the first signal seen so far (still ModeAuto if
// nothing has arrived yet).
func (s *Splitter) Mode() string { return s.resolved }

// Split feeds one chunk's content and dedicated reasoning field through
// the splitter and returns the visible content and hidden thinking it
// yields immediately. Some bytes may be held back internally rather than
// returned, when they could still turn out to be part of a tag split
// across this call and the next.
func (s *Splitter) Split(content, field string) Delta {
	switch s.mode {
	case ModeContentField:
		// An operator who chose this mode has asserted that content
		// never needs interpreting, so a literal "<think>" in it is
		// left exactly where it is rather than mined for tags.
		return Delta{Content: content, Reasoning: field}
	case ModeInlineThink:
		// An operator who chose this mode has asserted that the field
		// is not where this backend puts thinking, so it is dropped
		// rather than folded into the answer.
		out, reasoning := s.scan(content)
		return Delta{Content: out, Reasoning: reasoning}
	default:
		// Auto never assumes the shape it resolved from the first
		// signal is the only one it will see: a dedicated field is a
		// structured, unambiguous signal, so it resolves auto ahead of
		// a tag match arriving in the same call, but both channels stay
		// live for the rest of the stream regardless of which one
		// resolved Mode().
		if field != "" && s.resolved == ModeAuto {
			s.resolved = ModeContentField
		}
		out, reasoning := s.scan(content)
		return Delta{Content: out, Reasoning: field + reasoning}
	}
}

// Flush drains whatever Split held back waiting for a tag that never
// completed. Inside a think block this is truncated thinking, the normal
// shape of a turn that hits its output cap or moves straight to a tool
// call without ever emitting the closing tag, so it is reported as
// reasoning rather than silently dropped or misfiled as an answer. Outside
// a block, held-back bytes were never confirmed to be the start of a tag
// at all, so they are ordinary content that happened to end mid-way
// through what could have become one.
func (s *Splitter) Flush() Delta {
	pending := s.pending
	s.pending = ""
	if s.inside {
		return Delta{Reasoning: pending}
	}
	return Delta{Content: pending}
}

// scan advances the tag state machine over newly arrived content,
// appending it to whatever was held back from the previous call. Inside a
// block it hunts for the closing tag, outside for the opening one; either
// way it loops until nothing further can be resolved, since content and
// thinking can interleave more than once within a single call. Whatever
// cannot yet be told apart from a split tag is held back rather than
// emitted, and the amount held back is exactly the longest suffix that
// could still grow into the tag being sought: no less, or a split tag
// leaks a fragment into the wrong output; no more, or otherwise-final text
// sits in the buffer for a call that may never come.
func (s *Splitter) scan(content string) (out, reasoning string) {
	s.pending += content
	for {
		if s.inside {
			idx := strings.Index(s.pending, closeTag)
			if idx < 0 {
				hold := partialTailLen(s.pending, closeTag)
				emit := len(s.pending) - hold
				reasoning += s.pending[:emit]
				s.pending = s.pending[emit:]
				return out, reasoning
			}
			reasoning += s.pending[:idx]
			s.pending = s.pending[idx+len(closeTag):]
			s.inside = false
			continue
		}

		idx := strings.Index(s.pending, openTag)
		if idx < 0 {
			hold := partialTailLen(s.pending, openTag)
			emit := len(s.pending) - hold
			out += s.pending[:emit]
			s.pending = s.pending[emit:]
			return out, reasoning
		}
		out += s.pending[:idx]
		s.pending = s.pending[idx+len(openTag):]
		s.inside = true
		if s.resolved == ModeAuto {
			s.resolved = ModeInlineThink
		}
	}
}

// partialTailLen returns the length of the longest suffix of buf that is
// also a proper prefix of tag: the number of trailing bytes that must be
// held back because the next chunk could still complete them into a full
// match. The caller has already ruled out a full match of tag itself
// appearing anywhere in buf, so only proper prefixes need checking here.
func partialTailLen(buf, tag string) int {
	max := len(tag) - 1
	if max > len(buf) {
		max = len(buf)
	}
	for l := max; l > 0; l-- {
		if strings.HasSuffix(buf, tag[:l]) {
			return l
		}
	}
	return 0
}
