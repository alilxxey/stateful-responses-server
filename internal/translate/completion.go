package translate

import (
	"bytes"
	"encoding/json"
	"strings"
)

// CompletionResult is what TranslateCompletion produces from one
// synchronous chat.completions response: the output items a client must see
// identically whether it asked for a stream or not, the mandatory usage
// object, and the response-level completeness the caller stamps onto the
// assembled Response (see Task 18's StatusFromFinishReason).
type CompletionResult struct {
	Output     []Item
	Usage      *Usage
	Status     string
	Incomplete *IncompleteDetails
}

// TranslateCompletion converts one synchronous chat.completions response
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
// an unverified claim. It only matters for ModeInlineThink(Preseeded)
// content that happens to carry prose before its first marker:
// reasoning_content FIELD mode — this deployment's actual mode — never
// merges anything, because content and the reasoning field are two
// independent strings with no shared scan to collapse in the first place.
func TranslateCompletion(chunk *ChatChunk, opts AccumulatorOptions) (CompletionResult, error) {
	result := CompletionResult{Usage: UsageFromChat(nil)}

	if chunk == nil || len(chunk.Choices) == 0 || chunk.Choices[0].Message == nil {
		// Nothing to translate: the same "no error, no output" shape Ingest
		// gives a chunk with no choices (see the accumulator doc comment's
		// EMPTY DELTAS section). A malformed synchronous reply is an
		// upstream problem the caller's own HTTP layer is positioned to
		// report; this pure layer has no error vocabulary of its own to
		// invent one with.
		result.Status, result.Incomplete = StatusFromFinishReason("")
		return result, nil
	}
	if chunk.Usage != nil {
		result.Usage = UsageFromChat(chunk.Usage)
	}

	choice := chunk.Choices[0]
	msg := choice.Message

	delta := &ChatDelta{Content: completionText(msg.Content)}
	if msg.ReasoningContent != "" {
		reasoningContent := msg.ReasoningContent
		delta.ReasoningContent = &reasoningContent
	}
	for i, tc := range msg.ToolCalls {
		idx := i
		delta.ToolCalls = append(delta.ToolCalls, ChatToolCall{
			Index: &idx, ID: tc.ID, Type: tc.Type, Function: tc.Function,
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

// completionText flattens a chat.completions message's content field into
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
func completionText(content json.RawMessage) string {
	trimmed := bytes.TrimSpace(content)
	if len(trimmed) == 0 {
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
