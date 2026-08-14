package translate

import (
	"bytes"
	"encoding/json"
	"strings"
)

// CompletionResult is what TranslateCompletion produces from one
// synchronous /v1/chat/completions response: the output items a client must see
// identically whether it asked for a stream or not, the mandatory usage
// object, and the response-level completeness the caller stamps onto the
// assembled Response (see StatusFromFinishReason).
type CompletionResult struct {
	Output     []Item
	Usage      *Usage
	Status     string
	Incomplete *IncompleteDetails
	// Model is the upstream's own resolved model name, empty when chunk
	// carried none. A deployment sitting behind a gateway that resolves
	// aliases or model groups can answer with a concrete model different
	// from what the client requested; a caller falls back to the client's
	// own requested model when this is empty, never treats the empty
	// string itself as a real answer.
	Model string
}

// TranslateCompletion converts one synchronous /v1/chat/completions response
// into Responses output items. It reads Choices[0].Message, never Delta: a
// synchronous choice carries no delta at all, only the settled message a
// stream's own accumulation would have converged to.
//
// This is built directly on top of the streaming Accumulator rather than
// beside it: the whole message is handed to a fresh Accumulator as ONE
// synthetic delta, Close()d immediately, and its Items() returned as-is.
// Every rule the accumulator's own doc comment argues for — which family
// opens first, how a held-back marker tail at the very end of the text is
// resolved, when an item is completed versus incomplete, how a call id is
// bounded and minted, that a reasoning- or call-only turn is never padded
// with a synthetic empty message — applies here for free and cannot drift
// out of step with the streaming path, because it is the same code running
// once instead of many times, not a second implementation of the same
// rules. See that file's doc comment, especially ROUTING ORDER and TWO
// MARKERS IN ONE BUFFER, for what "one synthetic delta" means below.
//
// # Item order is fixed, not observed
//
// A synchronous message carries no record of when any byte of it arrived,
// so there is no interleaving to preserve. Handing the whole message to the
// accumulator as one Ingest call is exactly the "nothing was open" case
// ROUTING ORDER's third branch describes for a single Split call yielding
// both a reasoning and a content span: reasoning is routed first. Tool
// calls, routed through the same call's own delta.tool_calls loop, always
// come after both, since Ingest itself only reaches that loop once the
// content/reasoning routing for the choice has already run. The result is
// always reasoning, then message, then calls, skipping any of the three
// that produced no text or no calls at all.
//
// # Tool call indices
//
// A synchronous Choices[0].Message.ToolCalls entry carries no Index at all
// — that field exists only to disambiguate interleaved STREAMING fragments,
// see ChatToolCall's own doc comment — so every entry decodes with Index
// nil. Handing these straight into one Ingest call would make toolDelta
// default every one of them to index 0 (see that function's own doc
// comment) and MERGE two or more calls into a single item, keeping only the
// first one's id, name and status and silently folding the rest into its
// Arguments string — the "two indexless fragments" case the accumulator's
// own TOOL CALLS section accepts as a rare risk for genuinely index-free
// STREAMING, which would fire here on the ORDINARY case instead (any
// synchronous completion with more than one tool call). This file avoids it
// by stamping each call with its own array position as a synthetic Index
// before handing it to Ingest — exactly what a real upstream's own Index
// field would have said had this arrived as a stream — so every entry opens
// its own item, in array order, and all of them close together at Close()
// under one shared, finish-reason-derived status.
//
// # Where the two paths cannot agree
//
// One shape genuinely cannot be reconciled, and is not smoothed over here:
// inline-marker content with visible prose BEFORE the first marker, e.g.
// "before<think>T</think>after". Real streaming, delivered in more than one
// chunk, keeps "before" and "after" as two separate message items around
// the reasoning item — TestCoarseVsMiddleVsByteByByteInterleaveProducesIdenticalItems
// proves this holds at any chunk granularity, because each piece arrives as
// its own Split call and the accumulator can tell them apart by arrival
// order. A synchronous completion's content is one flat string with no
// chunk boundaries to replay, so it is necessarily ONE Split call over the
// whole thing, which falls under the "ONE marker pair" default TWO MARKERS
// IN ONE BUFFER already documents and argues for: "before" and "after"
// merge into a single message item, positioned after the reasoning item,
// losing the fact that "before" chronologically preceded the thinking. This
// is that same already-argued default, not a new gap this file introduces,
// and TestSyncPathCollapsesTextBeforeAMarkerWhereStreamingWouldNot pins it
// against genuine streaming of the identical text rather than leaving it as
// an unverified claim.
//
// This is NOT confined to an explicitly configured inline-think mode.
// Assuming otherwise on the premise that one particular deployment happens
// to run a different mode would be exactly the CROSS-FILE JUSTIFICATIONS
// mistake the accumulator's own doc comment warns against: this file has
// no way to verify which mode any given deployment actually runs, so the
// claim below holds across modes, pinned directly rather than assumed.
// ModeContentField is the only branch of reasoning.Splitter.Split that
// never scans content for a marker at all (see reasoning/split.go); every
// other mode — ModeInlineThink(Preseeded), and ModeAuto despite trusting a
// dedicated field for which signal resolves Mode() — still scans content on
// every call regardless of whether the field is also populated
// (`out, reasoning := s.scan(content); return Delta{Content: out,
// Reasoning: field + reasoning}`). So this divergence is live under the
// AUTO default too, whenever a backend's content happens to carry a raw
// marker, not only under an operator's explicit choice of an inline-think
// mode. TestReasoningAutoModeStillScansContentForMarkersEvenWithFieldPresent
// pins that directly against the reasoning package, which is the only kind
// of claim this file may rest a limitation on (see accumulator.go's own
// CROSS-FILE JUSTIFICATIONS section): a fact about a leaf package this
// package already depends on, not a fact about which mode any particular
// deployment's configuration happens to select today.
//
// # Malformed input
//
// A nil chunk, an empty Choices slice or a nil Message is not a normal,
// completed turn with nothing to say — it is upstream failing to return a
// usable synchronous reply at all (a chunk.Choices == nil is the documented
// shape a genuinely aborted generation upstream returns, alongside a
// populated Usage the caller is still billed for; see the Usage note
// below). Routing it through StatusFromFinishReason("") the way an
// ordinary empty finish reason would resolve reports StatusCompleted,
// which would silently tell a client "your model answered with nothing"
// instead of "upstream did not answer" — the two have very different
// correct client behaviour (accept an empty answer versus retry) and must
// not share one status.
// StatusFailed is used instead, decided here rather than deferred to
// StatusFromFinishReason: that function's whole contract is a table keyed
// on a real finish reason string, and a malformed reply never produced one
// to key on in the first place.
//
// # Refusal
//
// A synchronous message whose whole answer is a moderation refusal (real
// /v1/chat/completions upstreams carry this in its own "refusal" field,
// separate from "content") currently produces ZERO output items and
// whatever status the turn's finish reason maps to — the refusal text
// itself is lost, not merely unlabelled. This is a genuine, known gap, not
// a silent one: ChatMessage has no field to decode "refusal" into
// (TestChatMessageHasNoRefusalField pins the absence, mirroring
// TestChatDeltaHasNoRefusalField in accumulator_test.go), which is a THIRD
// instance of the same premise the accumulator's own REFUSAL section
// already pins twice for ChatDelta and for the event payloads — stated and
// pinned here rather than left as an implicit, unexamined assumption this
// file would otherwise be quietly resting on. Fixing it properly needs a
// field on ChatMessage AND ChatDelta (so streaming and synchronous stay in
// step, per this file's own central requirement) AND a way for the
// Accumulator to open a message item for refusal text alone, since
// closeMessage today only ever appends a refusal part to a message that
// textDelta already opened for real content — three changes spanning
// accumulator.go's own state machine, not something a "carry the field
// through" fix at this layer alone can safely make.
// TestTranslateCompletionRefusalOnlyMessageProducesNoItemsDeclaredLimitation
// pins the current, limited behaviour so it cannot silently get worse
// (or silently get treated as fixed) before that work happens.
func TranslateCompletion(chunk *ChatChunk, opts AccumulatorOptions) (CompletionResult, error) {
	result := CompletionResult{Usage: UsageFromChat(nil)}

	// Usage is captured before the malformed-input guard below, not after:
	// an aborted generation (see that section) is exactly the shape that
	// has no choices AND a real, non-zero usage object the caller is still
	// billed for. Capturing it only on the well-formed path silently
	// zeroed a real token count on precisely the turn an accounting system
	// most needs to see it.
	if chunk != nil && chunk.Usage != nil {
		result.Usage = UsageFromChat(chunk.Usage)
	}
	// Model is captured on the identical footing as Usage, immediately
	// above, and for the same reason: an aborted generation with no usable
	// choice still tells the caller which concrete model produced (or
	// declined to produce) it, which matters just as much on a malformed
	// reply as on a well-formed one.
	if chunk != nil {
		result.Model = chunk.Model
	}

	if chunk == nil || len(chunk.Choices) == 0 || chunk.Choices[0].Message == nil {
		result.Status = StatusFailed
		return result, nil
	}

	choice := chunk.Choices[0]
	msg := choice.Message

	delta := &ChatDelta{Content: completionText(msg.Content)}
	if msg.ReasoningContent != "" {
		reasoningContent := msg.ReasoningContent
		delta.ReasoningContent = &reasoningContent
	}
	// msg.Reasoning is the alternate dialect spelling (see ChatMessage's own
	// doc comment on that field). BOTH are carried into the synthetic delta,
	// exactly mirroring what a real streaming delta can carry, rather than
	// this function pre-selecting one of the two by reading only
	// ReasoningContent: pre-selecting here would make the accumulator's own
	// by-value field-selection rule (see its EMPTY DELTAS section) something
	// this file can never actually exercise for the alternate spelling,
	// silently dropping any completion whose upstream happens to use it —
	// the exact invisible-thinking failure class this project has already
	// been bitten by more than once.
	if msg.Reasoning != "" {
		reasoning := msg.Reasoning
		delta.Reasoning = &reasoning
	}
	for i, tc := range msg.ToolCalls {
		idx := i
		delta.ToolCalls = append(delta.ToolCalls, ChatToolCall{
			// Type is carried on the wire struct but not forwarded here as
			// tc.Type: nothing downstream (functionCallItem, called from
			// openCall) ever reads a tool call's Type at all, streamed or
			// synchronous — every tool call this service opens becomes a
			// function_call item regardless of what the wire said, the same
			// declared stance render.go's own chatToolCallTypeFunction
			// comment already takes for the replay direction. Passing
			// tc.Type through here would look like it mattered without
			// ever being read, which is worse than not passing it: a non-
			// function tool call already cannot be represented as any Item
			// variant this package models (see types_items.go), so nothing
			// downstream of this function can tell the difference either
			// way, and the literal makes that fact visible at the call site
			// instead of implying a distinction the rest of this package
			// does not honour.
			Index: &idx, ID: tc.ID, Type: chatToolCallTypeFunction, Function: tc.Function,
		})
	}

	acc := NewAccumulator(opts)
	syntheticChunk := &ChatChunk{Choices: []ChatChoice{{Index: 0, Delta: delta, FinishReason: choice.FinishReason}}}
	if _, err := acc.Ingest(syntheticChunk); err != nil {
		return result, err
	}
	if _, err := acc.Close(); err != nil {
		return result, err
	}

	result.Output = acc.Items()

	var finish string
	if choice.FinishReason != nil {
		finish = *choice.FinishReason
	}
	result.Status, result.Incomplete = StatusFromFinishReason(finish)
	return result, nil
}

// completionText flattens a /v1/chat/completions message's content field into
// the plain text the accumulator's own splitter operates on. A synchronous
// assistant message ordinarily carries a bare JSON string, but some
// OpenAI-compatible backends send an array of content parts instead, each
// carrying its own "text" field, even for an assistant reply — the same two
// shapes MessageItem.UnmarshalJSON and ParseInput already allow for on the
// Responses side of this package, restated here because ChatMessage.Content
// is decoded independently as raw bytes rather than through either of those
// types. An empty, absent or unrecognised shape yields the empty string
// rather than an error: a malformed content field on a completion this
// service is about to translate and serve straight back is not reason
// enough to fail every other field this function can still recover.
//
// The JSON literal null is checked explicitly, not left to fall through the
// unrecognised-shape default by accident of 'n' matching neither '"' nor
// '[': "content": null decoded into a json.RawMessage field is the literal
// 4 bytes "null", not a nil or empty slice (encoding/json calls
// RawMessage.UnmarshalJSON with that literal even for a JSON null), and it
// is the ACTUAL wire shape a real tool-call-only completion sends — a
// message whose whole answer is a tool call carries no visible text at all,
// so upstreams commonly send content: null there rather than omitting the
// key. Handled here as its own case so a future edit to the unrecognised-
// shape default cannot reintroduce a phantom empty message on every such
// turn without visibly touching this line.
func completionText(content json.RawMessage) string {
	trimmed := bytes.TrimSpace(content)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	switch trimmed[0] {
	case '"':
		var text string
		if err := json.Unmarshal(trimmed, &text); err == nil {
			return text
		}
		return ""
	case '[':
		var parts []struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(trimmed, &parts); err != nil {
			return ""
		}
		var b strings.Builder
		for _, p := range parts {
			b.WriteString(p.Text)
		}
		return b.String()
	default:
		return ""
	}
}
