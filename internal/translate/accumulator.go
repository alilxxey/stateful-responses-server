package translate

import (
	"encoding/json"
	"strings"
	"time"

	reasoningsplit "github.com/stateful-responses/stateful-responses-server/internal/reasoning"
)

// The reasoning package is imported under an alias: this file's own
// package-level test helpers (render_test.go's "reasoning(text string)
// Item" fixture constructor, reused verbatim here, see accumulator_test.go)
// already occupy the bare name "reasoning" in this package's block, and Go
// forbids an import's name from colliding with a package-block identifier
// even across files.

// reasoningItemPrefix and messageItemPrefix name the id prefixes this file
// mints under. They are copied literals, not an import of internal/ids: this
// package stays a leaf with no sibling internal-package dependency beyond
// internal/reasoning (see AccumulatorOptions.MintID), and the copy is pinned
// against internal/ids's own constants by a test in accumulator_test.go
// rather than by sharing a symbol, the same technique
// internal/upstream/reasoning_test.go already uses to keep two constant sets
// in step across a package boundary this one must not cross.
const (
	reasoningItemPrefix = "rs_"
	messageItemPrefix   = "msg_"
)

// AccumulatorOptions configures one stream's Accumulator.
type AccumulatorOptions struct {
	// ReasoningMode selects how each choice's reasoning is recovered from
	// its delta, passed straight through to reasoningsplit.NewSplitter. See that
	// package's Mode constants.
	ReasoningMode string

	// MintID mints an id for a newly opened output item, given the prefix
	// this file passes it (reasoningItemPrefix or messageItemPrefix). It is
	// injected rather than this package calling ids.Mint itself so a pure,
	// IO-free translator never carries a dependency on a crypto/rand-backed
	// global minting authority, and so a test can supply a deterministic
	// one instead. The production wiring is expected to be exactly
	// AccumulatorOptions{MintID: ids.Mint, ...}, since ids.Mint's own
	// signature already matches this field's shape.
	MintID func(prefix string) string

	// OnChunkCPU, when set, receives the wall-clock time one Ingest call
	// spent computing its events, timed around the whole call regardless of
	// how many or few events it produced. This is CPU/wall time for one
	// chunk's translation, not a stream-wide total; a caller building a
	// stream-wide metric sums the values it receives across every Ingest
	// call itself.
	OnChunkCPU func(time.Duration)
}

// openKind is which output item, if any, is currently accepting deltas.
type openKind int

const (
	openNone openKind = iota
	openReasoning
	openMessage
	// openCall marks an open tool call item. Nothing in this file ever sets
	// a.open to openCall: opening one is Task 16's job. The value exists
	// now, and closeOpenExcept already switches on it, so that closing one
	// is wired through the SAME single choke point every other transition
	// uses rather than a second, independently-invented call site once tool
	// calls exist. See closeOpenExcept.
	openCall
)

// reasoningState is the live accumulation for the currently open reasoning
// item. summary and text hold identical fragments, mirrored into both the
// reasoning_summary and reasoning_text event families and both halves of
// the stored item (see the Accumulator doc comment's THE TWO REASONING
// FAMILIES rule for why they are never allowed to diverge).
type reasoningState struct {
	outputIndex int
	item        *ReasoningItem
	summary     strings.Builder
	text        strings.Builder
}

// messageState is the live accumulation for the currently open message
// item. refusal exists so closeMessage's documented contract (append a
// refusal part when refusal text arrived) has somewhere to read from, but
// nothing in this task's Ingest ever writes to it: ChatDelta carries no
// refusal field today. See the Accumulator doc comment's REFUSAL rule.
type messageState struct {
	outputIndex int
	item        *MessageItem
	content     strings.Builder
	refusal     strings.Builder
}

// Accumulator turns a stream of upstream chat.completions chunks into the
// ordered Responses output-item events for one response: this half handles
// reasoning and visible text; a paired, later addition handles tool calls
// and the final close-out when the stream ends (see closeOpenExcept's
// openCall case and closeCall).
//
// # States
//
// At any moment exactly one of four things is true: no output item is open,
// a reasoning item is open, a message item is open, or (once the paired
// addition lands) a tool call item is open. This is a.open, one field, not
// three independent booleans, specifically so "reasoning and message both
// open at once" is not a representable state to accidentally reach.
//
// items holds every item this Accumulator has ever opened, appended exactly
// once each, at open time, in the order opened. Output index equals
// position in this slice by construction: nothing ever removes, reorders or
// inserts into it, so "assigned once, ascending, dense, starting at zero" is
// true of every index this file hands out without needing a separate
// counter to keep in sync. OutputIndex() reports len(items): the index the
// NEXT item to open will receive.
//
// # Transitions
//
// Ingest reads one chunk. For each choice, in order: a non-empty (and only
// non-empty; see EMPTY DELTAS below) FinishReason is recorded, replacing
// whatever was recorded before. Then, if the choice carries a delta,
// delta.Content plus whichever of ReasoningContent/Reasoning is non-empty
// (ReasoningContent wins only when BOTH are non-empty; either one alone is
// used regardless of which field it came from — see EMPTY DELTAS for why a
// merely-non-nil-but-empty field must never mask a real one) are fed
// through the one reasoningsplit.Splitter this Accumulator owns for its
// entire life. The resulting Delta.Reasoning and Delta.Content, whichever
// are non-empty, are routed to reasoningDelta/textDelta in the order ROUTING
// ORDER below specifies — NOT always reasoning first — when the splitter's
// own scan produced both from one call. Usage is recorded from any chunk
// carrying a non-nil Usage, replacing whatever was recorded before; a
// chunk's own choices are independent of whether it also carries usage, so
// a trailing usage-only chunk with no choices at all is exactly as well
// formed as one with both, and a trailing chunk that carries NEITHER usage
// nor choices must leave a prior real Usage() untouched, never reset it to
// nothing.
//
// reasoningDelta(text), text always non-empty, closes whatever is open that
// is not already a reasoning item (closeOpenExcept), then, only if nothing
// is now open, opens a fresh rs_ item at the next output index (open
// reasoning, per OPENING A REASONING ITEM below), then appends text to both
// the summary and text builders and emits exactly two delta events for it:
// reasoning_summary_text.delta then reasoning_text.delta, both carrying
// summary_index/content_index 0 (see INDICES below). A second, third, ...
// reasoningDelta call while a reasoning item is ALREADY open (no
// intervening message or call) skips the open step entirely and emits only
// those same two delta events for its own fragment: an item opens exactly
// once per open/close cycle, never once per fragment.
//
// OPENING A REASONING ITEM emits exactly two events, in order:
// output_item.added carrying the freshly minted item with a genuinely EMPTY
// summary array (zero elements, not one empty element — the real API sends
// the same, adding the paragraph only via the next event, and this file's
// own item must not claim to already have one before that event fires) and
// one EMPTY content fragment (status in_progress), then
// reasoning_summary_part.added carrying an empty summary_text part; only
// after building that added event does the item's own summary array grow to
// hold the part it just announced (see newReasoningItem and openReasoning).
// There is no analogous "part added" event for the reasoning_text family: it
// has no part layer of its own (see types_events.go), so its one content
// fragment is pre-filled from the start, and it starts producing delta
// events directly once the item and the summary part are open.
//
// textDelta(content) mirrors reasoningDelta, with one difference: an empty
// content is a complete no-op (see EMPTY DELTAS), never reached by Ingest
// today since Ingest only calls it when content is non-empty. Otherwise it
// closes whatever is open that is not already a message, opens a fresh
// msg_ item if nothing is now open (two events: output_item.added carrying
// an item with one EMPTY output_text content part, then content_part.added
// carrying that same empty part), and, only if content is non-empty, emits
// one output_text.delta for it carrying content_index 0 and Logprobs
// explicitly set to []json.RawMessage{} (OutputTextDeltaPayload's own
// MarshalJSON would coerce a nil slice to [] on the wire regardless; this
// file still sets it explicitly rather than resting on that, since a
// reader of the Go value before marshalling deserves the same non-nil
// guarantee the wire gets).
//
// closeReasoning emits exactly four events, in this order:
// reasoning_summary_text.done and reasoning_summary_part.done (the summary
// family closing, text before part, mirroring open order reversed),
// reasoning_text.done (the text family, which — again — has no part event
// to close), then output_item.done carrying the fully assembled item with
// Status set to completed. It then files the closed item (which was already
// present in items at its output index from the moment it opened; closing
// only finalises its Status and text in place) and clears a.open back to
// openNone.
//
// closeMessage mirrors it: output_text.done, content_part.done,
// output_item.done, in that order. Before building the done events it
// appends a refusal ContentPart to the item — WHEN refusal text arrived,
// see REFUSAL — after the item's own output_text content part, so
// content_part.done (content_index 0) still reports the output_text part
// alone; the refusal part, if any, only ever shows up embedded in the full
// item snapshot output_item.done carries.
//
// # THE TWO REASONING FAMILIES
//
// Every reasoning fragment is written into BOTH the summary builder and the
// text builder, and both events (reasoning_summary_text.delta and
// reasoning_text.delta) fire for every fragment, never just one. This is
// deliberate, not redundant: the bridge this service replaces emitted only
// the reasoning_text family, and the client that renders thinking in this
// deployment reads only the summary family, so a client relying on the
// family this service happened to skip saw no thinking at all, with no
// error anywhere to notice by. Emitting both from one write is what makes
// dropping one of them impossible to do by accident later.
//
// # REFUSAL
//
// messageState carries a refusal builder and closeMessage's documented
// contract is to append a refusal ContentPart when it is non-empty. Nothing
// in this file's own Ingest ever writes to it: ChatDelta, as modelled by an
// earlier task, carries no field for a streamed refusal fragment (real
// chat.completions upstreams can send one, delta.refusal). The mechanism is
// implemented and exercised directly in accumulator_test.go by writing to
// the field itself rather than through Ingest, because there is currently
// no public path that reaches it — this is a real gap between what this
// file's brief describes and what ChatDelta models today, called out here
// and in the task report rather than silently worked around by inventing an
// unrequested field on a previous task's type. The refusal part itself is
// appended with no content_part.added/done events of its own — it only ever
// shows up embedded in the item snapshot output_item.done carries (see
// closeMessage) — which is consistent with there being no refusal event
// family declared in types_events.go at all, but is still owed work: a
// client that streams a refusal token by token, rather than receiving it
// only once the item closes, needs a delta event family this half does not
// have and does not invent.
//
// Whoever wires a real refusal field into ChatDelta must NOT simply pass it
// to textDelta's content parameter: textDelta's empty-content check (see
// EMPTY DELTAS) makes a refusal-only fragment (content empty, refusal
// non-empty) a complete no-op through that path, silently dropping the
// refusal instead of opening a message item to hold it. That case needs its
// own explicit call into whatever ensures a message is open, not a reuse of
// textDelta's existing contract as-is.
//
// # EMPTY DELTAS AND CHUNKS THAT FIT NO RULE
//
// A chunk with no choices contributes nothing but its own Usage, if any: no
// events, no error. A chunk whose Usage is nil leaves a.usage exactly as it
// was — the guard is `if chunk.Usage != nil`, never an unconditional
// assignment — specifically so a trailing content chunk arriving after the
// real usage-bearing chunk cannot zero out token counts that already
// arrived; this is pinned by a dedicated test, not left to be caught only by
// the usage tests that happen never to send a second, usage-less chunk
// afterward. A choice with a nil Delta (the synchronous ChatChoice.Message
// shape) contributes only its FinishReason, if set: this file drives item
// output from Delta alone, deliberately — see the Accumulator's own doc note
// that this is a streaming accumulator, not a dual-mode one, even though
// ChatChoice's shape happens to allow either. A choice whose FinishReason
// pointer is non-nil but dereferences to the empty string is treated as not
// having reported one: a malformed follow-up chunk carrying that must not
// overwrite an already-recorded real reason.
//
// The field selection between ReasoningContent and Reasoning is BY VALUE,
// not by nilness: a non-nil pointer to an empty string must never be chosen
// over a non-nil pointer to a real one, in either field, or a chunk shaped
// like ReasoningContent: ptr(""), Reasoning: ptr("real thinking") would
// silently discard "real thinking" and produce zero reasoning events — this
// is exactly the invisible-thinking failure class this whole component
// exists to prevent, so it is guarded explicitly (see Ingest's field
// selection) and pinned by a dedicated test, not left to the emptiness of
// BOTH fields being the only case anything happened to test.
//
// A Delta whose Content and reasoning field are both empty is fed to Split
// exactly like any other (Split defines this as a no-op that returns the
// zero Delta, both in general and specifically for the trailing chunk shape
// that carries only usage after finish_reason already arrived) rather than
// special-cased here, which is what keeps this file from needing its own
// second opinion about what an empty delta means. textDelta itself also
// treats an empty content as a complete no-op, checked before any
// close/open decision (see textDelta and REFUSAL): this is what keeps an
// empty call from ever padding a turn with a synthetic item, regardless of
// what calls it or when. A Delta carrying ToolCalls is not inspected at all
// by this half: routing those belongs to the paired addition that also
// supplies closeCall.
//
// # ROUTING ORDER
//
// When a single Split call yields BOTH a non-empty Delta.Content and a
// non-empty Delta.Reasoning — which a coarsely chunked inline-marker stream
// does routinely, any time one delivered fragment spans a marker, not just
// in the pathological BUFFER shapes below — the two spans are routed in an
// order that depends on exactly ONE thing, read once before either routing
// call touches a.open: whether a MESSAGE item was already open when this
// chunk arrived. There are three states this reads, and each gets its own
// argument below; none of them is entitled to borrow another's:
//
//   - A message was already open: content is routed FIRST. This is the
//     only branch with a genuine, positive argument, not a default: the
//     model wrote whatever this chunk's content continuation is BEFORE
//     whatever comes next in the same chunk, because that continuation
//     belongs to an item that was already accumulating text before this
//     chunk even arrived. Its continuation must be appended, and the item
//     it belongs to must close, before a new reasoning item can open and
//     claim a lower position in the output than text that chronologically
//     preceded it. Getting this backwards renders a thinking block ABOVE
//     text the model wrote before it and fuses two message spans together
//     with nothing that looks wrong in either single call's own event
//     sequence — this was fix round 1's Critical, reproduced with
//     TestContentSpanBeforeReasoningSpanWhenMessageAlreadyOpen.
//   - A reasoning item was already open: reasoning is routed FIRST. This
//     mirrors the branch above exactly, for exactly the same reason: it is
//     that item's OWN continuation, and it must close before content can
//     open anything new. Equally well-argued, not an afterthought.
//   - NOTHING was open: reasoning is routed FIRST, and this branch has NO
//     positive argument the way the two above do — say so plainly rather
//     than letting it borrow either neighbour's reasoning. A Split call
//     that opens fresh and yields both spans could mean either "the model
//     wrote real prose, then started thinking" (content genuinely came
//     first) or "the model started directly with a marker, and everything
//     Delta.Content carries arrived AFTER the reasoning closed" (reasoning
//     genuinely came first) — and Delta{} carries no positional information
//     that tells these two shapes apart; both produce a non-empty Content
//     string. Reasoning-first is chosen because it matches the shape that
//     is actually common for an inline-think deployment — a turn begins
//     with the model thinking, not with unprompted prose before its first
//     marker — and because getting the common shape right matters more
//     than getting the rare one right: fix round 1 got this branch backwards
//     by treating it as an extension of the message-already-open argument,
//     which does not apply here, and the measured consequence was the
//     opposite failure this component exists to prevent — the message's
//     own done event firing before a single reasoning event, so a client
//     that finalises a turn on that event renders the answer complete and
//     the thinking as trailing junk it never shows. See TWO MARKERS IN ONE
//     BUFFER below for exactly what this branch does and does not preserve.
//
// # TWO MARKERS IN ONE BUFFER
//
// reasoningsplit.Splitter.scan concatenates every same-family fragment it finds
// within ONE Split call into that call's single Delta.Content /
// Delta.Reasoning string, with no separator and no record of how many times
// they alternated inside that one call (see internal/reasoning; this file
// must not, and does not, re-derive or second-guess that). Both shapes below
// fall under ROUTING ORDER's "nothing open" branch, and neither is a case
// this file can recover a true order for — that branch's own argument above
// is a default, not a claim that the order below is provably correct:
//
//   - ONE marker pair in the buffer, e.g. "before<think>A</think>after":
//     Delta{Content: "beforeafter", Reasoning: "A"}. If "before" is
//     genuine leading prose, the boundary between it and "after" is
//     already lost — nothing downstream can tell them apart once the
//     splitter has merged them — AND, since this file cannot tell "before"
//     apart from the marker-leading shape below, the reasoning item still
//     opens first, ahead of the merged message: the rare cost of this
//     default. The "after" portion also ends up stuck inside that same
//     message rather than a later one, since reasoning has already closed
//     it by the time reasoning opens.
//   - Marker-leading, ZERO OR MORE further pairs, e.g.
//     "<think>A</think>x<think>B</think>" or the simpler
//     "<think>A</think>answer": Delta{Content: "x"/"answer",
//     Reasoning: "AB"/"A"}, collapsing what a byte-by-byte delivery of the
//     identical text would render as three (or two) separate items into
//     two. Reasoning-first is CORRECT here, not merely consistent: nothing
//     preceded the first marker, so there is no leading content to place
//     ahead of it, and the model's own turn genuinely began with thinking.
//
// Both shapes require a delivered fragment to straddle a marker, which grows
// less likely as delivered fragments grow larger, but a real upstream can
// and does deliver arbitrarily large fragments in one chunk under load or
// under a buffering proxy — this is not a theoretical edge dismissed as "does
// not arise in practice"; accumulator_test.go's chunking-invariance tests
// exercise a chunking that deliberately cuts inside spans, not just at
// marker or byte boundaries, for exactly this reason.
//
// # Ordering and indices this file guarantees
//
// Every event this file returns from one Ingest call is already in the
// order it must be written in; nothing downstream may reorder them. This
// file assigns no sequence number and performs no IO (see
// AccumulatorOptions.OnChunkCPU's own note): a sequence number is a durable
// resume cursor a higher layer owns, not a per-chunk counter this pure
// translator could own correctly. This file also never emits
// response.created, response.in_progress or any of the three terminators —
// those describe the RESPONSE, not one chunk's items, and belong to
// whatever layer calls Ingest in a loop. Output index is assigned once, at
// open, dense and ascending from zero across every item this Accumulator
// ever opens regardless of kind (a reasoning item and a message item share
// the one sequence, they do not each keep their own). content_index and
// summary_index are always 0 in this half: a new interleaved span becomes a
// NEW item at the NEXT output index rather than a second paragraph or
// content fragment appended to the item that was already open once and
// closed (see TWO MARKERS IN ONE BUFFER for the one place that boundary is
// not this file's to draw). A turn whose only output item is a reasoning
// item — the model thought and then the stream ended, or hit its output cap
// mid-thought — is a normal, complete result on its own terms: Items() must
// never pad it with a synthetic empty message item to make it look like a
// turn that also answered.
//
// # CLOSING THE STREAM — STATUS: NOT IMPLEMENTED IN THIS FILE, OWED BY THE
// CLOSING PATH THE PAIRED ADDITION SUPPLIES. This is not a future nicety and
// not optional polish on top of closeCall: closeCall alone, with nothing
// else added, still leaves both gaps below exactly as described. A change
// that lands closeCall without also discharging both bullets has not
// finished this obligation, regardless of what else it does.
//
// Ingest never calls splitter.Flush, and nothing in this file closes an
// item that is still open when the stream truly ends. Both are real,
// present gaps, verified by running an unclosed stream through this file
// and observing exactly this: a held-back byte never asked for, an item
// Items() reports in_progress forever. This section exists so the paired
// addition cannot land without also closing them:
//
//   - Held-back bytes. reasoningsplit.Splitter can hold back up to
//     len(marker)-1 bytes between calls, waiting to see whether they
//     complete a marker (see that package's own doc comments). Nothing
//     drains that buffer except Flush. A stream that ends mid-marker — the
//     last chunk's tail bytes still sitting in the splitter when the
//     upstream connection closes — loses those bytes silently today: they
//     are simply never asked for. Ingest itself cannot fix this: it runs
//     once per chunk and has no way to know a given chunk is the LAST one,
//     and calling Flush before that would end the splitter's lifecycle
//     early and make every subsequent Split call an error (see
//     reasoningsplit.Splitter's own single-use contract). The paired
//     addition MUST call splitter.Flush() itself, exactly once, strictly
//     after the true last chunk, and route its returned Delta through
//     reasoningDelta/textDelta exactly like any other fragment, including
//     ROUTING ORDER's rule for when Flush's Delta carries both spans.
//   - An item left open forever. If the stream ends while a.open is
//     openReasoning or openMessage (openCall, once it exists), nothing in
//     THIS file ever closes it: Items() keeps reporting it in_progress
//     indefinitely, correct for as long as the stream is still live and
//     wrong the instant it is not. The paired addition must close whatever
//     is left open when the stream ends, and it can reuse
//     closeReasoning/closeMessage exactly as they are: both already take an
//     explicit status argument for this. The status is NOT always
//     ItemStatusCompleted — the brief's own contract states that a stream
//     ending because the output cap was hit mid-thought is a normal
//     outcome, not an error, and ItemStatusIncomplete exists precisely to
//     represent that. FinishReason() == FinishLength is the signal: when
//     the recorded finish reason is FinishLength, whatever item is still
//     open when the stream ends must close with ItemStatusIncomplete, not
//     ItemStatusCompleted; every other case (FinishStop, FinishToolCalls,
//     FinishContentFilter, or the stream simply disconnecting with no
//     finish reason at all) closes it with ItemStatusCompleted, the same
//     status every mid-stream transition in this file already uses.
type Accumulator struct {
	opts     AccumulatorOptions
	splitter *reasoningsplit.Splitter

	items []Item

	usage        *Usage
	finishReason string

	open      openKind
	reasoning *reasoningState
	message   *messageState
}

// NewAccumulator builds an Accumulator for one stream. Each Accumulator is
// single-use, mirroring the Splitter it owns for its whole life (see
// reasoningsplit.Splitter's own single-use contract): a fresh stream gets a
// fresh Accumulator, never a reset one.
func NewAccumulator(opts AccumulatorOptions) *Accumulator {
	return &Accumulator{
		opts:     opts,
		splitter: reasoningsplit.NewSplitter(opts.ReasoningMode),
	}
}

// Ingest translates one upstream chunk into the Responses events it
// produces, in the order they must be written. See the Accumulator doc
// comment for the full state machine this drives.
func (a *Accumulator) Ingest(chunk *ChatChunk) ([]Event, error) {
	start := time.Now()
	defer func() {
		if a.opts.OnChunkCPU != nil {
			a.opts.OnChunkCPU(time.Since(start))
		}
	}()

	if chunk == nil {
		return nil, nil
	}
	if chunk.Usage != nil {
		a.usage = UsageFromChat(chunk.Usage)
	}

	var events []Event
	for i := range chunk.Choices {
		choice := &chunk.Choices[i]
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			a.finishReason = *choice.FinishReason
		}
		if choice.Delta == nil {
			continue
		}

		field := ""
		switch {
		case choice.Delta.ReasoningContent != nil && *choice.Delta.ReasoningContent != "":
			field = *choice.Delta.ReasoningContent
		case choice.Delta.Reasoning != nil:
			field = *choice.Delta.Reasoning
		}

		// wasMessage is read BEFORE either routing call below touches
		// a.open: it is what decides ROUTING ORDER when a single Split call
		// yields both spans (see that doc section — content only ever goes
		// first when a message was ALREADY open; every other state,
		// including nothing open, routes reasoning first). Reading it after
		// even one of the two calls below would already reflect that call's
		// own close/open, not the state this chunk actually arrived in.
		wasMessage := a.open == openMessage

		split := a.splitter.Split(choice.Delta.Content, field)
		if err := a.splitter.Err(); err != nil {
			return events, err
		}

		if wasMessage {
			if split.Content != "" {
				events = a.textDelta(events, split.Content)
			}
			if split.Reasoning != "" {
				events = a.reasoningDelta(events, split.Reasoning)
			}
		} else {
			if split.Reasoning != "" {
				events = a.reasoningDelta(events, split.Reasoning)
			}
			if split.Content != "" {
				events = a.textDelta(events, split.Content)
			}
		}
	}

	return events, nil
}

// Items returns every output item this Accumulator has opened so far,
// ascending by output index, each one a deep, independent snapshot (see
// snapshotItem): mutating the returned slice, or a later Ingest call
// continuing an item that was still open at the time Items was called,
// never changes what an earlier Items() call already returned.
func (a *Accumulator) Items() []Item {
	out := make([]Item, len(a.items))
	for i, it := range a.items {
		out[i] = snapshotItem(it)
	}
	return out
}

// Usage reports the most recently recorded usage, or nil if no chunk has
// carried one yet.
func (a *Accumulator) Usage() *Usage { return a.usage }

// FinishReason reports the most recently recorded non-empty finish reason,
// or the empty string if none has arrived yet.
func (a *Accumulator) FinishReason() string { return a.finishReason }

// OutputIndex reports the output index the next item this Accumulator opens
// will receive, equivalently the number of items it has opened so far.
func (a *Accumulator) OutputIndex() int { return len(a.items) }

// closeOpenExcept closes whatever is open other than keep, through exactly
// one call site per kind, so opening a new kind of item always closes out a
// different kind that was open through the same choke point rather than a
// call duplicated (and eventually left to drift) at every place that might
// need it. Once closeCall exists it must have the same shape as
// closeReasoning and closeMessage: append its close events to events,
// return the extended slice, and clear a.open back to openNone.
func (a *Accumulator) closeOpenExcept(events []Event, keep openKind) []Event {
	switch a.open {
	case openReasoning:
		if keep != openReasoning {
			// Always ItemStatusCompleted here: every call site that reaches
			// this is a live transition mid-stream (something else arrived
			// to take over), never the stream ending, so the item being
			// closed always genuinely finished being what it was. See the
			// CLOSING THE STREAM section for the other case, which is not
			// this file's to reach.
			events = a.closeReasoning(events, ItemStatusCompleted)
		}
	case openMessage:
		if keep != openMessage {
			events = a.closeMessage(events, ItemStatusCompleted)
		}
	case openCall:
		if keep != openCall {
			events = a.closeCall(events)
		}
	}
	return events
}

// reasoningDelta routes one already-split fragment of reasoning text. text
// is always non-empty; Ingest only calls this when the splitter actually
// produced reasoning text for the current chunk. See the Accumulator doc
// comment's Transitions section for the full contract.
func (a *Accumulator) reasoningDelta(events []Event, text string) []Event {
	events = a.closeOpenExcept(events, openReasoning)
	if a.open != openReasoning {
		events = a.openReasoning(events)
	}

	st := a.reasoning
	st.summary.WriteString(text)
	st.text.WriteString(text)
	st.item.Summary[0].Text = st.summary.String()
	st.item.Content[0].Text = st.text.String()

	return append(events,
		Event{Type: EventReasoningSummaryTextDelta, Payload: ReasoningSummaryTextDeltaPayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, SummaryIndex: 0, Delta: text,
		}},
		Event{Type: EventReasoningTextDelta, Payload: ReasoningTextDeltaPayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, ContentIndex: 0, Delta: text,
		}},
	)
}

// openReasoning mints and opens a fresh reasoning item at the next output
// index, emitting output_item.added and reasoning_summary_part.added for
// its empty starting state. Callers must have already closed out whatever
// else was open (see closeOpenExcept) and must not call this while a
// reasoning item is already open.
func (a *Accumulator) openReasoning(events []Event) []Event {
	id := a.opts.MintID(reasoningItemPrefix)
	idx := len(a.items)
	a.items = append(a.items, newReasoningItem(id))
	a.open = openReasoning
	a.reasoning = &reasoningState{outputIndex: idx, item: a.items[idx].Reasoning}

	events = append(events,
		Event{Type: EventOutputItemAdded, Payload: OutputItemPayload{OutputIndex: idx, Item: snapshotItem(a.items[idx])}},
		Event{Type: EventReasoningSummaryPartAdded, Payload: ReasoningSummaryPartPayload{
			ItemID: id, OutputIndex: idx, SummaryIndex: 0, Part: SummaryPart{Type: PartTypeSummaryText, Text: ""},
		}},
	)

	// The item's own summary array only grows to hold this part now, AFTER
	// the added event above was already built from newReasoningItem's empty
	// array: see that function's doc comment for why the two events differ
	// in when they populate their respective arrays.
	a.reasoning.item.Summary = append(a.reasoning.item.Summary, SummaryPart{Type: PartTypeSummaryText, Text: ""})
	return events
}

// closeReasoning finalises and closes the open reasoning item with the
// given status. Callers must only call this while a.open == openReasoning.
// status is a parameter, not a hardcoded ItemStatusCompleted, specifically
// so the paired addition that ends the stream can reuse this exact method
// to close an item left open when the output cap was hit, passing
// ItemStatusIncomplete instead — see the doc comment's CLOSING THE STREAM
// section. Every call site inside THIS file always passes
// ItemStatusCompleted, since every one of them is a live mid-stream
// transition, never the stream ending.
func (a *Accumulator) closeReasoning(events []Event, status string) []Event {
	st := a.reasoning
	st.item.Status = status
	summary := st.summary.String()
	text := st.text.String()

	events = append(events,
		Event{Type: EventReasoningSummaryTextDone, Payload: ReasoningSummaryTextDonePayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, SummaryIndex: 0, Text: summary,
		}},
		Event{Type: EventReasoningSummaryPartDone, Payload: ReasoningSummaryPartPayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, SummaryIndex: 0, Part: SummaryPart{Type: PartTypeSummaryText, Text: summary},
		}},
		Event{Type: EventReasoningTextDone, Payload: ReasoningTextDonePayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, ContentIndex: 0, Text: text,
		}},
		Event{Type: EventOutputItemDone, Payload: OutputItemPayload{OutputIndex: st.outputIndex, Item: snapshotItem(a.items[st.outputIndex])}},
	)

	a.open = openNone
	a.reasoning = nil
	return events
}

// textDelta routes one already-split fragment of visible content. An empty
// content is a complete no-op — it neither closes whatever was open nor
// opens a message of its own — checked FIRST, before any close/open
// decision, so this method cannot be talked into padding a turn with an
// empty message item no matter what calls it later: Ingest today only ever
// calls this with a non-empty content, but that guarantee living in the
// CALLER rather than the callee is exactly the shape that broke once before
// in this file's own no-padding rule (see the doc comment's REFUSAL
// section for why a future refusal-only call must not reuse this path
// as-is).
func (a *Accumulator) textDelta(events []Event, content string) []Event {
	if content == "" {
		return events
	}

	events = a.closeOpenExcept(events, openMessage)
	if a.open != openMessage {
		events = a.openMessage(events)
	}

	st := a.message
	st.content.WriteString(content)
	st.item.Content[0].Text = st.content.String()

	return append(events, Event{Type: EventOutputTextDelta, Payload: OutputTextDeltaPayload{
		ItemID: st.item.ID, OutputIndex: st.outputIndex, ContentIndex: 0, Delta: content, Logprobs: []json.RawMessage{},
	}})
}

// openMessage mints and opens a fresh message item at the next output
// index, emitting output_item.added and content_part.added for its empty
// starting output_text part. Callers must have already closed out whatever
// else was open and must not call this while a message is already open.
func (a *Accumulator) openMessage(events []Event) []Event {
	id := a.opts.MintID(messageItemPrefix)
	idx := len(a.items)
	a.items = append(a.items, newMessageItem(id))
	a.open = openMessage
	a.message = &messageState{outputIndex: idx, item: a.items[idx].Message}

	return append(events,
		Event{Type: EventOutputItemAdded, Payload: OutputItemPayload{OutputIndex: idx, Item: snapshotItem(a.items[idx])}},
		Event{Type: EventContentPartAdded, Payload: ContentPartPayload{ItemID: id, OutputIndex: idx, ContentIndex: 0, Part: NewOutputText("")}},
	)
}

// closeMessage finalises and closes the open message item with the given
// status, appending a refusal content part first when refusal text arrived
// (see the Accumulator doc comment's REFUSAL section). Callers must only
// call this while a.open == openMessage. status exists for the same reason
// closeReasoning's does: see that method's doc comment and the CLOSING THE
// STREAM section.
func (a *Accumulator) closeMessage(events []Event, status string) []Event {
	st := a.message
	text := st.content.String()
	st.item.Content[0].Text = text
	if refusal := st.refusal.String(); refusal != "" {
		st.item.Content = append(st.item.Content, ContentPart{Type: PartTypeRefusal, Refusal: refusal})
	}
	st.item.Status = status
	part := st.item.Content[0]

	events = append(events,
		Event{Type: EventOutputTextDone, Payload: OutputTextDonePayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, ContentIndex: 0, Text: text, Logprobs: []json.RawMessage{},
		}},
		Event{Type: EventContentPartDone, Payload: ContentPartPayload{
			ItemID: st.item.ID, OutputIndex: st.outputIndex, ContentIndex: 0, Part: part,
		}},
		Event{Type: EventOutputItemDone, Payload: OutputItemPayload{OutputIndex: st.outputIndex, Item: snapshotItem(a.items[st.outputIndex])}},
	)

	a.open = openNone
	a.message = nil
	return events
}

// newReasoningItem builds the item openReasoning stores at open time: an
// in-progress reasoning item with a genuinely EMPTY summary array and one
// pre-filled empty content fragment. The two are deliberately shaped
// differently, matching the two families' different event contracts: a
// summary paragraph is announced by its own event
// (reasoning_summary_part.added), so the item must not already show one
// before that event fires — openReasoning grows this array itself, right
// after building the output_item.added snapshot from this empty state, so
// the "added" event and the item's own array agree with each other about
// when the part started existing. The reasoning_text family has no
// announcing event of its own (see the Transitions section), so its one
// content fragment is pre-filled here instead, the same shape a message
// item's output_text part gets from content_part.added.
func newReasoningItem(id string) Item {
	return Item{
		Type: ItemTypeReasoning,
		Reasoning: &ReasoningItem{
			Type:    ItemTypeReasoning,
			ID:      id,
			Status:  ItemStatusInProgress,
			Summary: []SummaryPart{},
			Content: []ReasoningText{{Type: PartTypeReasoningText, Text: ""}},
		},
	}
}

// newMessageItem builds the item openMessage stores at open time: an
// in-progress assistant message with exactly one empty output_text content
// part, the shape content_part.added's payload is built from before any
// fragment has been written. This MUST stay NewOutputText("") rather than a
// raw ContentPart{Type: PartTypeOutputText, ...} literal: NewOutputText is
// the only thing that sets Annotations to a non-nil empty slice, and
// ContentPart's own MarshalJSON papering over a nil Annotations with []
// hides a nil from the wire but not from a Go caller that reads
// item.Message.Content[0].Annotations before anything marshals it — see
// content_part.added and openMessage below, both of which rely on this
// same guarantee for the identical reason.
func newMessageItem(id string) Item {
	return Item{
		Type: ItemTypeMessage,
		Message: &MessageItem{
			Type:    ItemTypeMessage,
			ID:      id,
			Role:    ChatRoleAssistant,
			Status:  ItemStatusInProgress,
			Content: []ContentPart{NewOutputText("")},
		},
	}
}

// snapshotItem deep-copies a message or reasoning item for embedding in an
// event payload or an Items() result. Item.Message and Item.Reasoning are
// pointers this file keeps mutating in place as more of the stream arrives;
// an event payload built from a bare reference to one of them would not
// show the state it was documented to carry at the moment it was built, it
// would show whatever that pointer happens to hold by the time something
// finally marshals it — which, for output_item.added specifically, is
// AFTER this same Ingest call has gone on to write the very fragment that
// triggered opening the item in the first place. Every real caller of this
// package marshals events after Ingest returns the whole batch, not
// mid-call, so that failure mode is not hypothetical: it is what a bare
// reference would produce on the very first fragment of every stream. A
// future item kind (function_call, once the paired addition lands) needs
// its own case here only if it holds a slice field this file mutates in
// place the same way; today's default branch is exercised only by whatever
// this file itself never modifies after construction, and is safe as a
// plain pass-through until that changes.
func snapshotItem(it Item) Item {
	switch {
	case it.Message != nil:
		m := *it.Message
		m.Content = append([]ContentPart(nil), it.Message.Content...)
		return Item{Type: it.Type, Message: &m}
	case it.Reasoning != nil:
		r := *it.Reasoning
		r.Summary = append([]SummaryPart(nil), it.Reasoning.Summary...)
		r.Content = append([]ReasoningText(nil), it.Reasoning.Content...)
		return Item{Type: it.Type, Reasoning: &r}
	default:
		return it
	}
}
