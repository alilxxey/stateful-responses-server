package translate

import (
	"encoding/json"
	"errors"
	"sort"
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

// reasoningItemPrefix, messageItemPrefix, functionCallItemPrefix and
// toolCallIDPrefix name the id prefixes this file mints under. They are
// copied literals, not an import of internal/ids: this package stays a leaf
// with no sibling internal-package dependency beyond internal/reasoning
// (see AccumulatorOptions.MintID), and the copies are pinned against
// internal/ids's own constants by a test in accumulator_test.go rather than
// by sharing a symbol, the same technique
// internal/upstream/reasoning_test.go already uses to keep two constant sets
// in step across a package boundary this one must not cross.
// functionCallItemPrefix names the function_call ITEM's own id (fc_, the id
// a client addresses the item by); toolCallIDPrefix names the CALL id
// minted only when the upstream sends none of its own (call_, the id the
// model uses to correlate a result) — see the doc comment's TOOL CALLS
// section for why these are two different ids and both matter.
const (
	reasoningItemPrefix    = "rs_"
	messageItemPrefix      = "msg_"
	functionCallItemPrefix = "fc_"
	toolCallIDPrefix       = "call_"
)

// toolCallIDMaxLen mirrors ids.MaxLen locally (see boundedCallID), the same
// no-sibling-import technique reasoningItemPrefix's own comment explains,
// pinned against the real constant by a test rather than by sharing a
// symbol.
const toolCallIDMaxLen = 64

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
	// openCall marks the tool-calling PHASE of a turn: one or more entries
	// in a.calls (see the Accumulator struct and callState) are currently
	// open, unlike a.reasoning/a.message which each track exactly one live
	// item. toolDelta is the only thing that ever sets a.open to openCall;
	// closeOpenExcept, closeCall and Close are the only things that ever
	// clear it back. See the doc comment's TOOL CALLS section.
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
// nothing in this file's own Ingest ever writes to it: ChatDelta carries no
// refusal field today. See the Accumulator doc comment's REFUSAL rule.
type messageState struct {
	outputIndex int
	item        *MessageItem
	content     strings.Builder
	refusal     strings.Builder
}

// callState is the live accumulation for one tool call item, keyed in
// a.calls by the upstream's own stream index at the moment it opened.
// Unlike reasoningState/messageState, more than one callState can be
// simultaneously live: real acceptance upstreams stream several calls'
// argument fragments genuinely interleaved by index — see the doc
// comment's TOOL CALLS section — so this Accumulator tracks each open call
// independently rather than assuming only one is ever in flight. An index
// is only a disambiguator among calls CURRENTLY in flight together, not a
// lifetime-unique key: once a callState's done is true, toolDelta simply
// overwrites a.calls' entry for that same index with a fresh callState if
// the upstream reuses it, never mutates the old one back open (see
// toolDelta and TOOL CALLS).
type callState struct {
	outputIndex int
	item        *FunctionCallItem
	done        bool
}

// Accumulator turns a stream of upstream chat.completions chunks into the
// ordered Responses output-item events for one response: reasoning and
// visible text, tool calls, and the final close-out when the stream ends
// (see closeOpenExcept's openCall case, closeCall and Close).
//
// # States
//
// At any moment exactly one of four things is true: no output item is open,
// a reasoning item is open, a message item is open, or one or more tool
// call items are open. This is a.open, one field, not three independent
// booleans, specifically so "reasoning and message both open at once" is
// not a representable state to accidentally reach. openCall is the one
// exception to "exactly one item of that kind": it means "the turn is
// currently in its tool-calling phase," not "exactly one call is open" —
// see the TOOL CALLS section for why more than one call genuinely needs to
// be open simultaneously, and why reasoning and a message still can never
// be open together, or open at the same time as a call.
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
// nothing. Finally, still within the same choice, every entry of
// delta.tool_calls (if any) is routed through toolDelta in array order —
// see the TOOL CALLS section below for its own, separately argued contract:
// a tool call fragment never touches the reasoningsplit.Splitter at all, so
// nothing about its routing depends on what content/reasoning routing just
// did in the same choice.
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
// have and does not invent. Per CROSS-FILE JUSTIFICATIONS above, BOTH
// halves of this premise are pinned, not merely asserted:
// TestChatDeltaHasNoRefusalField fails the instant ChatDelta gains a
// "refusal" field, and TestNoRefusalEventFamilyDeclaredInTypesEvents fails
// the instant types_events.go so much as mentions "refusal" anywhere in its
// source — a stricter check than one specific constant name, since a new
// event family could arrive under any name and this still needs to be
// revisited regardless of what the author called it.
//
// Whoever wires a real refusal field into ChatDelta must NOT simply pass it
// to textDelta's content parameter: textDelta's empty-content check (see
// EMPTY DELTAS) makes a refusal-only fragment (content empty, refusal
// non-empty) a complete no-op through that path, silently dropping the
// refusal instead of opening a message item to hold it. That case needs its
// own explicit call into whatever ensures a message is open, not a reuse of
// textDelta's existing contract as-is.
//
// # TOOL CALLS
//
// A function_call item has no content-part layer at all: its id is
// announced once, by output_item.added, and every argument fragment after
// that attaches straight to the item by id and output index
// (FunctionCallArgumentsDeltaPayload), with no analogue of
// content_part.added/done in between — real acceptance upstreams shape the
// wire this way themselves, so matching it exactly is what a client already
// expects rather than an extra layer this file would have to invent and
// then justify.
//
// toolDelta routes ONE entry of one chunk's delta.tool_calls array, keyed
// by that entry's own Index. A nil Index defaults to 0, argued on its own:
// an upstream that only ever streams a single call at a time commonly
// omits the index field entirely, since there is nothing for it to
// disambiguate, and 0 is the natural stand-in for "the only one." This
// default carries a real, accepted risk once more than one call can be
// open (see below): TWO index-less fragments arriving in the SAME turn
// both resolve to index 0 and merge into ONE item — the second fragment's
// own id and name are silently discarded and its Arguments concatenated
// onto the first's, pinned exactly by
// TestToolDeltaTwoIndexlessFragmentsMergeAcceptedRisk. This is accepted,
// not fixed, because no acceptance upstream this service targets is known
// to omit Index on more than one fragment in the same turn: a real
// implementation of ChatRequest.ParallelToolCalls needs SOME way to tell
// its own concurrent calls apart, and Index is the only field the wire
// format offers for that, so an upstream streaming several calls at once
// while also omitting Index on more than one of them would be internally
// inconsistent about its own concurrency, not merely terse — a shape this
// file has never been asked to defend against and is not defending against
// here, stated rather than left to be discovered as a surprise, per
// CROSS-FILE JUSTIFICATIONS above (this claim, unlike the parallel-call one
// that rotted, is not pinnable — it is an absence of evidence about every
// upstream this service might ever talk to, not a fact about one file this
// repository owns — so it is stated as an accepted risk instead).
//
// MORE THAN ONE call can be open at once, unlike reasoning or a message:
// ChatRequest.ParallelToolCalls (types_chat.go) is forwarded to the
// upstream verbatim, and an upstream honouring it streams several calls'
// argument fragments genuinely interleaved by index, none finishing before
// the others start — this is the ORDINARY shape under that setting, not an
// edge case, and a design that assumes only one call is ever open at a time
// gets it wrong on exactly this shape (see the paragraph below for what
// that mistake measured as). Three cases, each carrying its OWN argument —
// none borrowed from a neighbour, and the middle one stated as needing
// none, rather than silently inheriting the third's:
//
//   - The fragment's index names a call that is CURRENTLY OPEN: this is its
//     continuation, regardless of whether any OTHER call also happens to be
//     open right now — the two are tracked independently in a.calls and
//     never interact. Its Arguments fragment is appended to that item's own
//     stored Arguments string and echoed as one
//     function_call_arguments.delta event (skipped when the fragment's own
//     Arguments is empty, the same no-event-for-nothing shape textDelta's
//     own empty-content guard already uses); nothing opens, and no OTHER
//     call is touched.
//   - The fragment's index has never been seen before: it opens a fresh
//     function_call item, the same way any first fragment always has. This
//     needs no argument beyond that — it is the base case, unchanged by
//     everything below, and is called out only so the THIRD case is not
//     mistaken for an extension of it.
//   - The fragment's index belongs to a call that has ALREADY closed: it
//     ALSO opens a fresh function_call item at a NEW output index — same
//     mechanism as the case above, minting fc_ for the item's own id always
//     and call_ for the call id only when this fragment carried none of its
//     own or one over the shared id length ceiling (see boundedCallID) —
//     but for a genuinely different reason, which is the one place in this
//     file a real, measured defect lived: it does NOT try to append into
//     whatever the closed item's Arguments already were. A stream index is
//     only a disambiguator among calls CURRENTLY in flight together, not a
//     lifetime-unique key, so an index reappearing after its call closed is
//     treated exactly like a brand new one, never as a continuation of a
//     call the client was already told is finished. Appending into an
//     already-closed item's Arguments in place — the alternative this
//     deliberately avoids — either corrupts already-final JSON a client
//     already parsed from that call's function_call_arguments.done, or
//     silently misattributes a genuinely NEW call's own id, name and
//     arguments onto an unrelated finished item; opening a fresh item
//     instead is what keeps both of those impossible, at the cost of a
//     rare, mostly-empty extra item on the wire when the reused fragment
//     turns out to have been a genuinely stray trailing one — a real but
//     far smaller cost than corruption.
//
// Only two things ever close a call, through the SAME closeOpenExcept choke
// point every other transition uses: a kind transition away from calls
// entirely (a reasoning item or a message wants to open while a.open ==
// openCall — closeOpenExcept's existing openCall case, unchanged), and
// Close, at the true end of the stream, using the FinishReason()-derived
// status exactly like closeReasoning/closeMessage already do (see CLOSING
// THE STREAM). Both close EVERY call still open, never a single one
// selectively, in the reverse of the order they were opened (see closeCall).
// The mere arrival of a DIFFERENT call's own index is deliberately NOT a
// closing signal: treating it as one would close whatever call was open
// the instant a different index appeared, and under genuinely interleaved
// parallel-call streaming — the ordinary shape, not a theoretical one —
// would close calls that were still receiving fragments. The wire would
// then carry a premature function_call_arguments.done for those calls,
// marked completed with truncated, syntactically invalid JSON, while their
// fragments kept arriving anyway and were (correctly) routed into the
// still-live stored item: a client parsing the event this file's own
// CONTRACT says is authoritative would get broken JSON while the server's
// own history held the correct string, with nothing anywhere reporting an
// error — exactly the invisible client/store divergence this whole file
// exists to prevent. accumulator_test.go's interleaved multi-fragment test
// reproduces this directly, with two calls whose argument fragments
// interleave by index.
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
// what calls it or when. A choice's delta.tool_calls, when present, is
// routed through toolDelta once per entry — see the TOOL CALLS section for
// its own contract, including its own empty-fragment no-op shape.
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
//     sequence, which is exactly why this needs a dedicated regression
//     test rather than relying on some other case to catch it:
//     TestContentSpanBeforeReasoningSpanWhenMessageAlreadyOpen reproduces
//     it directly.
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
//     than getting the rare one right. Treating this branch as an
//     extension of the message-already-open argument does not work here:
//     nothing was open, so there is no prior continuation whose ordering
//     needs protecting, and content-first has no such continuation to
//     justify it. Doing content-first anyway produces the opposite failure
//     this component exists to prevent — the message's own done event
//     firing before a single reasoning event, so a client that finalises a
//     turn on that event renders the answer complete and the thinking as
//     trailing junk it never shows. See TWO MARKERS IN ONE BUFFER below for
//     exactly what this branch does and does not preserve.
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
// # CROSS-FILE JUSTIFICATIONS
//
// One rule, stated once, learned directly from a defect this file shipped
// with: a justification that depends on a fact in another file must either
// pin that fact with a test or not be used as the basis for a limitation —
// the TOOL CALLS section's own history is the cautionary example (a claim
// that ChatRequest named no field for parallel calls was true when written
// and silently false by the time it mattered), and every cross-file claim
// below this line is held to the rule that claim was not.
//
// # MULTIPLE CHOICES IN ONE CHUNK
//
// Ingest's own "for each choice, in order" loop shares ONE splitter, ONE
// a.open, ONE a.reasoning/a.message and ONE a.calls map across every choice
// in chunk.Choices, with no per-choice partition of any of them.
// When a chunk carries more than one choice — a client that set the
// upstream request's own n above 1 — every choice's content, reasoning and
// tool-call fragments are routed through that ONE shared state as if they
// all belonged to a single ongoing turn, so two choices arriving in the
// same chunk merge into ONE item rather than each growing its own. This is
// stated here rather than left silent because it is the one branch of this
// file's whole design that has never been given a positive argument one way
// or the other: it is not claimed correct, and it is not fixed, because
// ChatRequest (types_chat.go) names no field for n at all, so every upstream
// this service actually talks to defaults it to 1 — no chunk this file has
// ever really processed carries more than one choice. Per CROSS-FILE
// JUSTIFICATIONS above, that claim is pinned, not merely asserted:
// TestChatRequestHasNoChoiceCountField fails the instant ChatRequest gains
// an "n" field, so this paragraph cannot quietly outlive its own premise.
// Should that pin ever fail, this sharing becomes live and wrong, and would
// need per-choice state (keyed by ChatChoice.Index, the same field
// toolDelta already keys tool calls by, or by each choice's own position)
// before that change could ship.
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
// # CLOSING THE STREAM
//
// Close discharges both gaps the rest of this file cannot close on its own,
// since Ingest runs once per chunk and has no way to know a given chunk is
// the last one:
//
//   - Held-back bytes. reasoningsplit.Splitter can hold back up to
//     len(marker)-1 bytes between calls, waiting to see whether they
//     complete a marker (see that package's own doc comments). Close calls
//     splitter.Flush() exactly once, which both drains that buffer and ends
//     the splitter's single-use lifecycle (see Splitter's own single-use
//     contract — this is why nothing else in this file may call Flush).
//     Flush's own contract guarantees its returned Delta carries AT MOST
//     ONE of Content/Reasoning, never both (unlike an ordinary Split call,
//     which TWO MARKERS IN ONE BUFFER above shows routinely yields both) —
//     inside an unclosed think block the held-back bytes are truncated
//     thinking and come back as Reasoning, outside one they were never
//     confirmed to be the start of a tag at all and come back as Content —
//     so Close routes whichever one is non-empty through
//     reasoningDelta/textDelta exactly like any other fragment, with no
//     ROUTING ORDER ambiguity to resolve since only one span can ever be
//     present.
//   - Items left open forever. Whatever a.open still is after that flush —
//     openReasoning, openMessage, openCall, or openNone if the turn's own
//     last real event already closed everything — closes with a status
//     that depends on FinishReason(): ItemStatusIncomplete when it is
//     exactly FinishLength (the model hit its output cap mid-item — a
//     normal outcome, not an error: the client's own requested token limit
//     ending generation partway through, never a failure of the model or
//     this service), and
//     ItemStatusCompleted for every other case (FinishStop, FinishToolCalls,
//     FinishContentFilter, or the stream simply disconnecting with no
//     finish reason at all) — the same status every mid-stream transition
//     in this file already uses. closeReasoning, closeMessage and closeCall
//     all take status as an explicit parameter for exactly this: every call
//     site INSIDE this file other than Close's own passes ItemStatusCompleted
//     unconditionally, since every one of those is a live mid-stream
//     transition where something else arrived to take over, never the
//     stream ending — only Close's own call sites use the
//     FinishReason()-derived value. When a.open == openCall this can mean
//     SEVERAL items, not one — every call still in flight when the stream
//     truly ends closes together, in the reverse of the order each one was
//     opened (see closeCall); "the finish reason" is what this file uses to
//     decide their status, and "Close" is the one place that decision is
//     ever acted on — a different call's index arriving is never itself a
//     closing signal (see the doc comment's TOOL CALLS section for the
//     measured cost of getting that wrong).
//
// Close is idempotent: a second call returns (nil, nil) and touches
// nothing, checked before Flush runs so a caller that reaches this from
// more than one place on some error paths (see internal/api's streaming
// handler) is free to call it again without double-closing whatever item
// was left open or double-flushing the splitter — Splitter.Flush itself has
// no such guard of its own (a second real call would just return an
// already-drained empty Delta rather than erroring), so this file's own
// idempotency check is what actually prevents a second, pointless close
// attempt from running at all.
//
// Close never produces a terminator event (response.completed/.failed/
// .incomplete): a terminator carries the fully materialised Response
// object — the request's own echoed parameters, the final id, whatever
// error or usage accompanies it — none of which this pure, per-item
// translator has or invents. Assembling and emitting that object is the
// caller's job, using whatever Close and FinishReason() report.
type Accumulator struct {
	opts     AccumulatorOptions
	splitter *reasoningsplit.Splitter

	items []Item

	usage        *Usage
	finishReason string
	// model is the upstream's own resolved model name, last seen on any
	// chunk that carried one - a deployment sitting behind a gateway that
	// resolves aliases or model groups can answer with a concrete model
	// different from what the client requested, and Model() is how a
	// caller learns what actually generated the reply rather than merely
	// echoing the request back. Empty until a chunk actually carries one.
	model string

	open      openKind
	reasoning *reasoningState
	message   *messageState

	// calls holds every tool call index this Accumulator has ever opened,
	// live or already closed, for the whole of its life — see callState's
	// own doc comment for why more than one entry can be open (done ==
	// false) at once, unlike reasoning/message.
	calls map[int]*callState

	// closed is true once Close has run. It is what makes Close idempotent
	// (see the doc comment's CLOSING THE STREAM section) and what
	// AssistantMessages checks before rendering: see that method's own
	// comment for why rendering before the turn has actually finished would
	// silently truncate it.
	closed bool
}

// NewAccumulator builds an Accumulator for one stream. Each Accumulator is
// single-use, mirroring the Splitter it owns for its whole life (see
// reasoningsplit.Splitter's own single-use contract): a fresh stream gets a
// fresh Accumulator, never a reset one.
func NewAccumulator(opts AccumulatorOptions) *Accumulator {
	return &Accumulator{
		opts:     opts,
		splitter: reasoningsplit.NewSplitter(opts.ReasoningMode),
		calls:    make(map[int]*callState),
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
	if chunk.Model != "" {
		a.model = chunk.Model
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

		for _, tc := range choice.Delta.ToolCalls {
			events = a.toolDelta(events, tc)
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

// Model reports the upstream's own most recently recorded resolved model
// name, or the empty string if no chunk has carried one yet - a caller
// falls back to the client's own requested model in that case, never
// treats the empty string itself as a real answer.
func (a *Accumulator) Model() string { return a.model }

// OutputIndex reports the output index the next item this Accumulator opens
// will receive, equivalently the number of items it has opened so far.
func (a *Accumulator) OutputIndex() int { return len(a.items) }

// closeOpenExcept closes whatever is open other than keep, through exactly
// one call site per kind, so opening a new kind of item always closes out a
// different kind that was open through the same choke point rather than a
// call duplicated (and eventually left to drift) at every place that might
// need it. closeCall has the same shape as closeReasoning and closeMessage
// at this call site: append its close events to events, return the
// extended slice, and clear a.open back to openNone — internally it may
// close several call items at once (see closeCall), never just one, since
// keep == openCall here means "leave every currently open call alone,"
// not "leave at most one call alone": toolDelta passes openCall from its
// own new-call branch specifically so a DIFFERENT call that is still open
// is never touched by this choke point, only reasoning/message are (see the
// doc comment's TOOL CALLS section for why a different call's own index
// must never close it).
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
			events = a.closeCall(events, ItemStatusCompleted)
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
// so Close can reuse this exact method to close an item left open when the
// output cap was hit, passing ItemStatusIncomplete instead — see the doc
// comment's CLOSING THE STREAM section. Every call site other than Close's
// own always passes ItemStatusCompleted, since each of those is a live
// mid-stream transition, never the stream ending.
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
//
// a.items[idx] itself keeps the pre-populated single empty ContentPart
// newMessageItem gives it: textDelta and closeMessage both write straight
// into that slot (st.item.Content[0]) for as long as this item stays open,
// and neither one ever grows the slice by appending, so the slot has to
// already exist before the first delta arrives. The output_item.added EVENT
// this function emits is a SEPARATE, independent snapshot instead of that
// same live item, with content left empty: the reference API ships an empty
// content: [] on output_item.added, and the content_part.added event right
// after it is what a real client's own accumulator appends the first part
// from - openai-python's own ResponseTextDeltaEvent handling APPENDS rather
// than replacing index 0, so echoing the live item's own pre-populated slot
// here would leave a client holding two content parts: a real one
// accumulating deltas, and a permanent empty duplicate that only
// self-heals once response.completed resends the full, correct snapshot.
func (a *Accumulator) openMessage(events []Event) []Event {
	id := a.opts.MintID(messageItemPrefix)
	idx := len(a.items)
	a.items = append(a.items, newMessageItem(id))
	a.open = openMessage
	a.message = &messageState{outputIndex: idx, item: a.items[idx].Message}

	added := Item{Type: ItemTypeMessage, Message: &MessageItem{
		Type:   ItemTypeMessage,
		ID:     id,
		Role:   ChatRoleAssistant,
		Status: ItemStatusInProgress,
	}}

	return append(events,
		Event{Type: EventOutputItemAdded, Payload: OutputItemPayload{OutputIndex: idx, Item: added}},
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

// snapshotItem deep-copies a message, reasoning or function-call item for
// embedding in an event payload or an Items() result. Item.Message,
// Item.Reasoning and Item.FunctionCall are pointers this file keeps
// mutating in place as more of the stream arrives; an event payload built
// from a bare reference to one of them would not show the state it was
// documented to carry at the moment it was built, it would show whatever
// that pointer happens to hold by the time something finally marshals it —
// which, for output_item.added specifically, is AFTER this same Ingest (or
// toolDelta) call has gone on to write the very fragment that triggered
// opening the item in the first place. Every real caller of this package
// marshals events after Ingest returns the whole batch, not mid-call, so
// that failure mode is not hypothetical: it is what a bare reference would
// produce on the very first fragment of every stream. FunctionCallItem
// holds no slice field the way Message.Content/Reasoning.Summary do, but it
// still needs its own case here rather than the default pass-through: its
// Arguments and Status fields are reassigned in place by every later
// toolDelta/closeCall call, on the SAME struct a captured output_item.added
// snapshot would otherwise still be pointing at — exactly the aliasing bug
// this function exists to prevent; a slice needing a fresh backing array is
// one way a field gets mutated in place, not the only one. An item_reference
// or an unmodelled Unknown item takes the default branch: this file never
// opens, stores or mutates either kind, so a plain pass-through is safe for
// them.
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
	case it.FunctionCall != nil:
		f := *it.FunctionCall
		return Item{Type: it.Type, FunctionCall: &f}
	default:
		return it
	}
}

// toolDelta routes one entry of one chunk's delta.tool_calls array. See the
// doc comment's TOOL CALLS section for the full, argued contract; this is
// the mechanism it describes. A call's own index is looked up ONCE, in
// a.calls, and reused whether this fragment continues it or (because it is
// unseen or already closed) starts a fresh one: there is deliberately no
// third path that closes a DIFFERENT open call just because this fragment's
// index differs from it — see closeOpenExcept(events, openCall) below, which
// closes reasoning/message if either is open but leaves every OTHER call
// alone by construction.
func (a *Accumulator) toolDelta(events []Event, tc ChatToolCall) []Event {
	idx := 0
	if tc.Index != nil {
		idx = *tc.Index
	}

	st, open := a.calls[idx]
	if !open || st.done {
		events = a.closeOpenExcept(events, openCall)
		events = a.openCall(events, idx, tc)
		st = a.calls[idx]
	}

	if tc.Function.Arguments == "" {
		return events
	}
	st.item.Arguments += tc.Function.Arguments
	return append(events, Event{Type: EventFunctionCallArgumentsDelta, Payload: FunctionCallArgumentsDeltaPayload{
		ItemID: st.item.ID, OutputIndex: st.outputIndex, Delta: tc.Function.Arguments,
	}})
}

// boundedCallID returns id verbatim, or a freshly minted call id when id is
// empty or longer than toolCallIDMaxLen. CONTRACT requires every id this
// file hands out stay inside the shared 64-character ceiling; every OTHER
// id this file mints already does, by construction (ids.Mint enforces it
// itself), but a call id can also arrive VERBATIM from the upstream
// fragment — the one path where a foreign, unbounded string would otherwise
// reach a client as this service's own id. A hundred-character upstream id
// is not hypothetical: it is what an unbounded pass-through was measured
// producing.
func boundedCallID(id string, mint func(string) string) string {
	if id == "" || len(id) > toolCallIDMaxLen {
		return mint(toolCallIDPrefix)
	}
	return id
}

// openCall mints and opens a fresh function_call item at the next output
// index for tc's own stream index idx, emitting the single
// output_item.added event a function call's open gets (see the TOOL CALLS
// section for why there is no second, content-part-layer event to follow
// it the way openReasoning/openMessage each emit one). Callers must have
// already closed out whatever else needed to close (toolDelta's own job,
// via closeOpenExcept) and must not call this while idx's own call is
// already open — a.calls[idx] is simply overwritten here, which is exactly
// right whether idx was never seen before or belonged to a call that has
// since closed (see the doc comment's TOOL CALLS section for why a closed
// entry is replaced, never appended into).
func (a *Accumulator) openCall(events []Event, idx int, tc ChatToolCall) []Event {
	callID := boundedCallID(tc.ID, a.opts.MintID)
	id := a.opts.MintID(functionCallItemPrefix)
	outIdx := len(a.items)
	a.items = append(a.items, functionCallItem(id, callID, tc.Function.Name))
	a.open = openCall

	a.calls[idx] = &callState{outputIndex: outIdx, item: a.items[outIdx].FunctionCall}

	return append(events, Event{Type: EventOutputItemAdded, Payload: OutputItemPayload{OutputIndex: outIdx, Item: snapshotItem(a.items[outIdx])}})
}

// closeCall closes EVERY tool call item still open with the given status,
// not just one — see callState's own doc comment for why more than one can
// be open at once — emitting, for each, function_call_arguments.done
// (carrying the complete, concatenated argument string, since CONTRACT is
// explicit that a client parses arguments from THIS event rather than
// reassembling deltas itself) then output_item.done. The calls close in the
// REVERSE of the order they were opened (descending output index), per the
// CONTRACT rule that everything opened closes in the reverse of the order
// it was opened. Callers must only call this while a.open == openCall.
// status is a parameter for the same reason closeReasoning's and
// closeMessage's is: see the CLOSING THE STREAM section for the case where
// it is ItemStatusIncomplete; every call site inside this file other than
// Close's own always passes ItemStatusCompleted, since each of those is a
// live transition mid-stream (a reasoning item or a message opening while
// calls are active — see closeOpenExcept), never the stream ending.
func (a *Accumulator) closeCall(events []Event, status string) []Event {
	open := make([]*callState, 0, len(a.calls))
	for _, st := range a.calls {
		if !st.done {
			open = append(open, st)
		}
	}
	sort.Slice(open, func(i, j int) bool { return open[i].outputIndex > open[j].outputIndex })

	for _, st := range open {
		st.item.Status = status
		st.done = true
		events = append(events,
			Event{Type: EventFunctionCallArgumentsDone, Payload: FunctionCallArgumentsDonePayload{
				ItemID: st.item.ID, OutputIndex: st.outputIndex, Arguments: st.item.Arguments,
			}},
			Event{Type: EventOutputItemDone, Payload: OutputItemPayload{OutputIndex: st.outputIndex, Item: snapshotItem(a.items[st.outputIndex])}},
		)
	}

	a.open = openNone
	return events
}

// functionCallItem builds the item openCall stores when a stream reports a
// brand new tool call index: an in-progress function_call item with empty
// starting Arguments. Unlike newReasoningItem/newMessageItem it has no
// announcing "part added" event to defer any field to (see the TOOL CALLS
// section): a function call's argument stream attaches straight to the item
// from the very first delta, so there is no empty placeholder layer to grow
// later the way a message's output_text part or a reasoning item's summary
// part does.
func functionCallItem(id, callID, name string) Item {
	return Item{
		Type: ItemTypeFunctionCall,
		FunctionCall: &FunctionCallItem{
			Type:   ItemTypeFunctionCall,
			ID:     id,
			CallID: callID,
			Name:   name,
			Status: ItemStatusInProgress,
		},
	}
}

// Close ends the stream. See the doc comment's CLOSING THE STREAM section
// for the full argument; this is its mechanism.
func (a *Accumulator) Close() ([]Event, error) {
	if a.closed {
		return nil, nil
	}
	a.closed = true

	flush := a.splitter.Flush()
	if err := a.splitter.Err(); err != nil {
		// Unreachable through this file's own public API today: Flush is
		// the only thing that ever sets the splitter's flushed flag, only
		// Close ever calls Flush, and the idempotency check above means
		// Flush can never run twice from here — so nothing can trigger the
		// sticky error only Split (never called by Close) actually sets.
		// Checked anyway, for the same reason Ingest checks it after every
		// Split call: a defensive habit this file applies uniformly rather
		// than only where it currently happens to be reachable.
		return nil, err
	}

	// Flush's own contract (see reasoningsplit.Splitter.Flush) guarantees
	// its Delta carries AT MOST ONE of Content/Reasoning, unlike an
	// ordinary Split call: no ROUTING ORDER ambiguity applies here.
	var events []Event
	switch {
	case flush.Reasoning != "":
		events = a.reasoningDelta(events, flush.Reasoning)
	case flush.Content != "":
		events = a.textDelta(events, flush.Content)
	}

	status := ItemStatusCompleted
	if a.finishReason == FinishLength {
		status = ItemStatusIncomplete
	}
	switch a.open {
	case openReasoning:
		events = a.closeReasoning(events, status)
	case openMessage:
		events = a.closeMessage(events, status)
	case openCall:
		events = a.closeCall(events, status)
	}

	return events, nil
}

// errAccumulatorNotClosed is AssistantMessages's error when the stream has
// not actually ended yet.
var errAccumulatorNotClosed = errors.New("translate: accumulator: AssistantMessages called before Close")

// originOutput mirrors store.OriginOutput's own value without importing
// internal/store (this package stays a leaf; see reasoningItemPrefix's own
// comment for the same technique). Per CROSS-FILE JUSTIFICATIONS above,
// this is pinned against the real constant by
// TestOriginOutputMatchesStorePackage in accumulator_test.go rather than
// trusted by inspection, the same as the id prefix constants and
// toolCallIDMaxLen already are.
const originOutput int16 = 1

// AssistantMessages renders this Accumulator's own output — whatever mix of
// reasoning, a final answer and tool calls the turn actually produced —
// into the ChatMessage(s) a follow-up call appends after its stored prefix.
// It requires Close to have already run: Items() while a.open is still
// anything other than openNone would include an item whose text or argument
// string is only PARTWAY accumulated, and rendering that into what becomes
// permanent history for the next turn would silently truncate what the
// model actually said or called, with no error anywhere to notice by —
// exactly the invisible-truncation failure class RenderMessages's own
// OnUnknown* callbacks exist to rule out everywhere else in this package,
// extended here to the one input RenderMessages has no way to detect on its
// own, since a half-finished item looks structurally identical to a
// finished one to that function.
//
// Items() is wrapped as HistoryItem{Origin: originOutput, Seq: i}, since
// every item this Accumulator ever produces IS this turn's output, never
// its input. Seq is simply the item's position: the only ordering this
// Accumulator's own output ever needs, since it has no database row of its
// own yet to carry a real one. opts.Instructions is always cleared before
// rendering: this call renders one turn's OUTPUT, never a conversation's
// leading instructions message, which belongs to a full-history render and
// would otherwise duplicate onto every later turn.
func (a *Accumulator) AssistantMessages(opts RenderOptions) ([]ChatMessage, error) {
	if !a.closed {
		return nil, errAccumulatorNotClosed
	}

	items := a.Items()
	history := make([]HistoryItem, len(items))
	for i, it := range items {
		history[i] = HistoryItem{Origin: originOutput, Seq: int32(i), Item: it}
	}

	opts.Instructions = nil
	return RenderMessages(history, opts), nil
}
