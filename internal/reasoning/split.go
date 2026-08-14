// Package reasoning splits a /v1/chat/completions delta into visible content
// and hidden thinking, whichever of the two shapes the upstream chose for
// this deployment. It imports nothing from this project and performs no
// IO: both the streaming and non-streaming paths depend on it, and
// neither is allowed to depend on the other, so keeping this a leaf is
// what keeps there being exactly one place a raw think tag can leak into a
// user-visible answer.
package reasoning

import (
	"errors"
	"strings"
)

// Mode values a Splitter can be configured with, and that it reports back
// once auto-detection has resolved. ModeAuto, ModeContentField and
// ModeInlineThink must stay equal, byte for byte, to the corresponding
// upstream.ReasoningMode constants: a dedicated test in internal/upstream
// pins that equality so the two constant sets cannot drift apart.
const (
	// ModeAuto decides between the two shapes it can actually observe in
	// a delta: a dedicated field, or an inline marker appearing in
	// content. It never assumes the shape it resolved from the first
	// signal is the only one it will see, so both channels stay live for
	// the rest of the stream. It cannot and does not infer
	// ModeInlineThinkPreseeded: whether a chat template pre-seeds the
	// opening marker is a fixed property of the backend the operator
	// pointed this service at, not something present in the delta
	// stream itself, so guessing it per request is not on the table.
	ModeAuto = "auto"
	// ModeContentField trusts a dedicated field for thinking and leaves
	// content exactly as the upstream sent it, tags and all: an operator
	// who selected this mode has already told the system this backend's
	// content never carries a tag that needs interpreting.
	ModeContentField = "reasoning_content"
	// ModeInlineThink extracts thinking wrapped in <think>...</think>
	// inside content and ignores any dedicated field entirely. A closing
	// marker with no matching open is ordinary text: nothing before it is
	// reclassified.
	ModeInlineThink = "inline_think"
	// ModeInlineThinkPreseeded is ModeInlineThink for a backend whose
	// chat template pre-seeds the opening marker into the assistant turn
	// before the model's own tokens start, so the streamed delta never
	// contains an opening marker at all, only the eventual close. This is
	// a property of the deployment, fixed for as long as that template
	// is, so it is an explicit operator choice rather than something a
	// Splitter infers per request: inferring it per request would mean
	// holding back an unbounded amount of content on every single stream
	// (a plain answer with no marker at all could never be released
	// until end of stream) just to rule it out, and would also misfile
	// any ordinary answer whose text happens to contain a literal
	// closing marker as thinking. With this mode selected, the first
	// closing marker closes the implicit block that began before the
	// stream did; everything before it is thinking.
	//
	// Select this only when the template pre-seeds the opening marker
	// UNCONDITIONALLY, on every request: a backend that toggles thinking
	// per request (the same model answering with or without a think block
	// depending on a request-time argument) has no marker at all in a
	// non-thinking response, so this mode would then read the entire
	// answer as reasoning and hand the caller an empty visible response;
	// there is no per-request signal in a delta to detect that case from,
	// so this is a deployment-level choice the operator must get right,
	// not something this package can guard against.
	ModeInlineThinkPreseeded = "inline_think_preseeded"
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

// errUsedAfterFlush is Err's value once Split receives real content or a
// real field after Flush already ended a Splitter's lifecycle.
var errUsedAfterFlush = errors.New("reasoning: Split called with content after Flush")

// Splitter recovers thinking from a stream of /v1/chat/completions deltas. It
// is single-use: one Splitter per stream, Flush once at the end. A Split
// call afterward that carries real content or field text is refused (see
// Err) rather than silently misclassifying the next stream using this
// one's leftover depth and buffer; an empty call is always a no-op and
// never triggers that, since a stream's terminal chunk commonly carries
// nothing but usage information once the finish reason has already
// arrived, and a caller that flushes on the finish reason should not have
// to special-case that trailing chunk.
type Splitter struct {
	mode     string
	resolved string

	// depth counts open think blocks. Zero is outside all of them; a
	// nested opening marker increments it rather than being mistaken for
	// the outer block's own close, which a simple bool cannot represent.
	// ModeInlineThinkPreseeded starts a Splitter at depth 1 instead of 0,
	// which is the entire implementation of "this stream begins already
	// inside a block": the existing inside-a-block search, unchanged,
	// then finds the first closing marker and treats it as the close.
	depth int

	pending string
	flushed bool
	err     error
}

// NewSplitter builds a Splitter for the given mode. An unrecognised mode
// falls back to ModeAuto rather than disabling the split: a typo in an
// operator-supplied mode string must not silently turn off thinking
// detection.
func NewSplitter(mode string) *Splitter {
	switch mode {
	case ModeContentField, ModeInlineThink:
		return &Splitter{mode: mode, resolved: mode}
	case ModeInlineThinkPreseeded:
		return &Splitter{mode: mode, resolved: mode, depth: 1}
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

// Err reports the sticky error a Splitter accumulates if Split is called
// with real content after Flush already ended its lifecycle. Once set, it
// stays set. This exists instead of a panic because a Splitter commonly
// runs on a stream-pump goroutine that the request-scoped recovery
// middleware does not cover: an unrecovered panic there would take down
// the whole process and every other in-flight stream along with the one
// that misused it, not just the offending request.
func (s *Splitter) Err() error { return s.err }

// Split feeds one chunk's content and dedicated reasoning field through
// the splitter and returns the visible content and hidden thinking it
// yields immediately. Some bytes may be held back internally rather than
// returned, when they could still turn out to be part of a tag split
// across this call and the next; the amount held back is always bounded
// by the length of the marker being awaited, never by the length of the
// answer, so a marker-free stream keeps flowing at the same pace it
// arrived.
//
// A call carrying neither content nor a field is always a no-op and
// returns the zero Delta, whether or not Flush has already run: this is
// the shape of a trailing chunk that carries only usage information after
// the finish reason, ordinary upstream behaviour rather than a real
// attempt to keep streaming after the turn ended. A call that does carry
// real content or field text after Flush is refused and recorded in Err
// instead (see Err's doc comment for why this is an error, not a panic).
func (s *Splitter) Split(content, field string) Delta {
	if content == "" && field == "" {
		return Delta{}
	}
	if s.flushed {
		s.err = errUsedAfterFlush
		return Delta{}
	}
	switch s.mode {
	case ModeContentField:
		// An operator who chose this mode has asserted that content
		// never needs interpreting, so a literal "<think>" in it is
		// left exactly where it is rather than mined for tags.
		return Delta{Content: content, Reasoning: field}
	case ModeInlineThink, ModeInlineThinkPreseeded:
		// An operator who chose either of these modes has asserted that
		// the field is not where this backend puts thinking, so it is
		// dropped rather than folded into the answer. The two modes
		// differ only in the depth a fresh Splitter starts at (see
		// NewSplitter and the depth field's doc comment); scan itself
		// does not need to know which one it is running under.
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
// buffer for a call that may never come. Outside a block this bound is
// always shorter than openTag, so a marker-free answer streams out at the
// same pace it arrives rather than waiting for Flush.
func (s *Splitter) scan(content string) (out, reasoning string) {
	s.pending += content
	for {
		if s.depth > 0 {
			// Inside at least one block: a nested opening marker must
			// increment depth rather than being ignored, and only a
			// closing marker that brings depth back to zero actually
			// ends the block, so both markers are searched for here.
			// This is also how ModeInlineThinkPreseeded's first-ever
			// call behaves, since it starts at depth 1: the first
			// closing marker found brings depth back to zero and closes
			// the block that began before the stream did.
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

		// Outside every block: a closing marker with no matching open is
		// not searched for at all here, and so is never reclassified as
		// thinking. That is deliberate, not an oversight: whether a
		// stray close like that means "this stream began pre-seeded" or
		// "the answer happens to contain that string" is not decidable
		// from content alone without either holding back an unbounded
		// amount of the answer or misfiling ordinary text, and this
		// package pushes that decision out to configuration
		// (ModeInlineThinkPreseeded) instead of guessing it here.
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
		if s.resolved == ModeAuto {
			s.resolved = ModeInlineThink
		}
		continue
	}
}

// earliestMarker finds whichever of openTag or closeTag appears first in
// buf. The inside-a-block search needs this since a nested opening marker
// must be told apart from the block's own close without knowing in
// advance which one is coming.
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
