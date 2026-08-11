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
// is single-use: one Splitter per stream, Flush once at the end. Reusing
// one across two streams silently misclassifies the second stream using
// depth and buffer state left over from the first, so Split panics once
// Flush has been called rather than degrading quietly.
type Splitter struct {
	mode     string
	resolved string

	// depth counts open think blocks. Zero is outside all of them; a
	// nested opening marker increments it rather than being mistaken for
	// the outer block's own close, which a simple bool cannot represent.
	depth int

	// startResolved becomes true the moment this Splitter's content
	// channel has seen its first marker of either kind, ever. Until
	// then, at depth zero, content is held rather than released: a chat
	// template can pre-seed the opening marker so the model's own tokens
	// begin already inside a block and only ever emit the close, and
	// that first marker is the only way to tell that shape apart from a
	// normal stream that opens explicitly.
	startResolved bool

	pending string
	flushed bool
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
//
// This is observational only, for logging and metrics. Auto mode keeps
// both the field and the tag channel live for the entire stream no matter
// what Mode reports, because the first signal only says which shape
// arrived first, not that the other one can't also appear later in the
// same stream. Nothing downstream may use this value to decide how to
// route or interpret a Delta.
func (s *Splitter) Mode() string { return s.resolved }

// Split feeds one chunk's content and dedicated reasoning field through
// the splitter and returns the visible content and hidden thinking it
// yields immediately. Some bytes may be held back internally rather than
// returned, when they could still turn out to be part of a tag split
// across this call and the next, or still turn out to be thinking that
// began before the stream did.
//
// Split panics if called after Flush: a Splitter's lifecycle ends there,
// and continuing to feed it would silently classify the next stream's
// answer using this one's leftover depth and buffer.
func (s *Splitter) Split(content, field string) Delta {
	if s.flushed {
		panic("reasoning: Split called after Flush; construct a new Splitter per stream")
	}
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
		// resolved Mode(). A field arriving here also proves this
		// stream is not the pre-seeded-block shape scan guards against,
		// so it is applied before scan runs and lets scan skip that
		// guard immediately (see scan's startResolved check).
		if field != "" && s.resolved == ModeAuto {
			s.resolved = ModeContentField
		}
		out, reasoning := s.scan(content)
		return Delta{Content: out, Reasoning: field + reasoning}
	}
}

// Flush drains whatever Split held back waiting for a tag that never
// completed, and ends this Splitter's lifecycle (see Split's doc comment).
// Inside a think block this is truncated thinking, the normal shape of a
// turn that hits its output cap or moves straight to a tool call without
// ever emitting the closing tag, so it is reported as reasoning rather
// than silently dropped or misfiled as an answer. Outside a block, held-
// back bytes were never confirmed to be the start of a tag at all, so
// they are ordinary content that happened to end mid-way through what
// could have become one.
func (s *Splitter) Flush() Delta {
	s.flushed = true
	pending := s.pending
	s.pending = ""
	if s.depth > 0 {
		return Delta{Reasoning: pending}
	}
	return Delta{Content: pending}
}

// scan advances the tag state machine over newly arrived content,
// appending it to whatever was held back from the previous call. It loops
// until nothing further can be resolved, since content and thinking can
// interleave more than once within a single call. Whatever cannot yet be
// told apart from a split tag is held back rather than emitted, and the
// amount held back is exactly the longest suffix that could still grow
// into the tag being sought: no less, or a split tag leaks a fragment
// into the wrong output; no more, or otherwise-final text sits in the
// buffer for a call that may never come.
func (s *Splitter) scan(content string) (out, reasoning string) {
	s.pending += content
	for {
		if s.depth > 0 {
			// Inside at least one block: a nested opening marker must
			// increment depth rather than being ignored, and only a
			// closing marker that brings depth back to zero actually
			// ends the block, so both markers are searched for here.
			idx, isOpen := earliestMarker(s.pending)
			if idx < 0 {
				hold := max(partialTailLen(s.pending, openTag), partialTailLen(s.pending, closeTag))
				emit := len(s.pending) - hold
				reasoning += s.pending[:emit]
				s.pending = s.pending[emit:]
				return out, reasoning
			}
			tag := closeTag
			if isOpen {
				tag = openTag
			}
			reasoning += s.pending[:idx]
			s.pending = s.pending[idx+len(tag):]
			if isOpen {
				s.depth++
			} else {
				s.depth--
			}
			continue
		}

		if !s.startResolved && s.resolved != ModeContentField {
			// This stream's content channel has not yet proven which of
			// the two shapes it is, and a field delta has not already
			// proven it for us: hold everything until the first marker
			// of either kind arrives. A close with no matching open
			// means the block began before the stream did (the shape a
			// pre-seeded chat template produces), so everything held
			// back is thinking, not content. An open behaves exactly
			// like the normal case below. This is a one-time decision:
			// once made, later depth-zero stretches in the same stream
			// use the fast path beneath it.
			idx, isOpen := earliestMarker(s.pending)
			if idx < 0 {
				return out, reasoning
			}
			s.startResolved = true
			if s.resolved == ModeAuto {
				s.resolved = ModeInlineThink
			}
			if isOpen {
				out += s.pending[:idx]
				s.pending = s.pending[idx+len(openTag):]
				s.depth++
			} else {
				reasoning += s.pending[:idx]
				s.pending = s.pending[idx+len(closeTag):]
			}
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
		s.depth++
		continue
	}
}

// earliestMarker finds whichever of openTag or closeTag appears first in
// buf. Both scan's inside-a-block search and its start-of-stream search
// need this: neither can assume in advance which of the two tags is about
// to turn up.
func earliestMarker(buf string) (idx int, isOpen bool) {
	idxOpen := strings.Index(buf, openTag)
	idxClose := strings.Index(buf, closeTag)
	switch {
	case idxOpen < 0 && idxClose < 0:
		return -1, false
	case idxOpen < 0:
		return idxClose, false
	case idxClose < 0:
		return idxOpen, true
	case idxOpen < idxClose:
		return idxOpen, true
	default:
		return idxClose, false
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
