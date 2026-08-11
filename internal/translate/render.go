package translate

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
)

// chatToolCallTypeFunction is the only tool call type this service ever
// replays: every FunctionCall item becomes a "function" call on the wire.
const chatToolCallTypeFunction = "function"

// HistoryItem pairs a decoded Item with the (response, origin, seq) triple
// it was stored under. RenderMessages and AppendMessages only ever read
// Item and walk the slice in the order given; ResponseID, Origin and Seq
// exist for the caller that assembled that ordering from several stored
// turns, and for attributing a determinism mismatch back to the row it came
// from after the fact.
type HistoryItem struct {
	ResponseID string
	Origin     int16
	Seq        int32
	Item       Item
}

// RenderOptions configures one RenderMessages call.
type RenderOptions struct {
	// Instructions, when set, renders as the very first message: a leading
	// system-role entry. A nil pointer omits it entirely; an explicit empty
	// string still renders an (empty) leading message, the same distinction
	// *string draws everywhere else in this package between "not sent" and
	// "sent empty on purpose".
	Instructions *string

	// OnUnknownRole fires once per item dropped because its role is none of
	// user, system or developer (assistant items never reach this path; see
	// RenderMessages). The chat template has no branch for any other role
	// and renders nothing for it, silently, which would otherwise be an
	// invisible truncation of the caller's own history.
	OnUnknownRole func(string)

	// OnUnknownItem fires once per item dropped because it is not one of
	// the four kinds RenderMessages renders (message, function_call,
	// function_call_output, reasoning). An item_reference reaching here was
	// never resolved to the item it points at; anything else is a type this
	// layer does not model at all. Both render nothing, and both are worth
	// counting for the same reason OnUnknownRole is: silent, invisible
	// truncation of what a client believes it sent.
	OnUnknownItem func(string)

	// OnUnknownCallID fires once per function_call_output whose call_id was
	// never issued by the assistant turn it is replayed against (or was
	// already matched by an earlier output in the same run) — a "ghost"
	// output, the ordinary shape of a cancelled parallel tool call or a
	// user interjection spliced into edited or branched history. It is
	// dropped rather than rendered: matching is positional, so letting a
	// ghost occupy a slot in the tool-result run would shift every result
	// after it onto the wrong call, which is worse than simply losing the
	// ghost's own content.
	OnUnknownCallID func(string)
}

// pendingAssistant accumulates one assistant turn's reasoning, tool calls
// and final text across however many Responses items it arrived as, so
// RenderMessages can flush it as exactly one ChatMessage: the chat template
// renders reasoning_content, content and tool_calls off a single assistant
// turn, never off several turns stitched together.
type pendingAssistant struct {
	open       bool
	reasoning  strings.Builder
	content    strings.Builder
	hasContent bool
	toolCalls  []ChatToolCall
}

// flush emits the accumulated turn as one ChatMessage, if anything was
// accumulated at all, and resets the accumulator for the next turn. It
// returns the tool calls the flushed message carried (nil if none): exactly
// the set of call ids a subsequent run of function_call_output items is
// expected to answer, tracked by RenderMessages as expectedCallIDs.
func (p *pendingAssistant) flush(out []ChatMessage) ([]ChatMessage, []ChatToolCall) {
	if !p.open {
		return out, nil
	}
	m := ChatMessage{
		Role:             ChatRoleAssistant,
		ReasoningContent: p.reasoning.String(),
	}
	if p.hasContent {
		m.Content = mustMarshalString(p.content.String())
	}
	calls := p.toolCalls
	if len(calls) > 0 {
		m.ToolCalls = calls
	}
	*p = pendingAssistant{}
	return append(out, m), calls
}

// RenderMessages walks a conversation's stored items in order and renders
// them into the chat.completions message array the upstream chat template
// expects. One assistant turn, however many Responses items it arrived as,
// collapses into exactly one ChatMessage: a pending assistant message stays
// open across a reasoning item and any run of function_call items, and is
// flushed the moment a non-assistant item arrives or the walk ends. Neither
// a reasoning item that contributes no text (Content empty, only Summary
// set — the standard shape when the engine does not expose thinking text)
// nor an assistant message whose text is entirely whitespace opens or
// extends the pending message: the chat template renders both as nothing,
// so counting either as "this turn has content" would flush a message that
// is pure noise on the wire (bare {"role":"assistant"}, or one turn split
// into two). Padding around REAL text is a different case and is kept
// byte-for-byte; see PromptHash for where that padding is meant to be
// stripped instead.
//
// N parallel function calls must be replayed as N consecutive tool-role
// messages in the same order the calls themselves were made, with nothing
// else interleaved between them: the chat template matches a tool result to
// its call positionally, by counting tool messages after an assistant turn,
// never by id, so RenderMessages never sorts or otherwise reorders
// function_call_output items — the order they arrive in is the order they
// render in. That run must also never be split by something else arriving
// between two of its outputs (a stray reasoning item replayed out of order,
// say): once a tool-call-carrying assistant message is flushed,
// RenderMessages holds back anything that is not itself a
// function_call_output — deferring it rather than opening a new pending
// assistant or rendering it early — until every call the turn actually
// issued has been answered, then replays the held-back items in their own
// original order.
//
// A function_call_output is matched to that expected set by its own
// call_id, not merely counted: an output whose call_id was never issued (or
// was already matched by an earlier output in the same run) is a ghost —
// ordinary in a cancelled parallel tool call or a user interjection
// spliced into edited or branched history — and is dropped and reported
// through OnUnknownCallID rather than rendered. Rendering it anyway would
// still occupy a position in the run even though matching is positional at
// the wire level, silently shifting every later real result onto the wrong
// call; counting outputs instead of matching call ids has the same failure
// mode, since a ghost would then complete the count one output early and
// let the run be split after all.
//
// Two invariants hold for every item RenderMessages consumes, checked by
// the tests for the specific scenarios above: first, every item this
// function discards — an unknown role, an unknown item, a ghost output —
// is reported through exactly one of OnUnknownRole, OnUnknownItem or
// OnUnknownCallID; nothing is ever dropped silently. Second, no path
// through this function may return with items still sitting in the
// held-back queue: if the input ends while a run is still incomplete (the
// stored history is truncated, or the run's remaining calls were simply
// never answered), the wait is abandoned and every held-back item is
// still rendered, in its original relative order, rather than lost.
//
// Callers split a conversation across RenderMessages/AppendMessages calls
// only at turn boundaries: one response's items (its inputs plus the whole
// assistant turn it produced) must never be split across two calls. Doing
// so anyway is not a supported input shape — RenderMessages's per-call
// pending-turn accumulator has no memory of a still-open turn from an
// earlier call, so a turn split that way renders as more than one assistant
// message where an unsplit render of the same items would merge them into
// one. See AppendMessages for the corresponding prefix contract.
func RenderMessages(items []HistoryItem, opts RenderOptions) []ChatMessage {
	var out []ChatMessage
	if opts.Instructions != nil {
		out = append(out, ChatMessage{Role: ChatRoleSystem, Content: mustMarshalString(*opts.Instructions)})
	}

	var pending pendingAssistant
	// expectedCallIDs is the set of call ids the last flushed tool-calling
	// assistant turn issued and has not yet been answered for. While it is
	// non-empty, only a function_call_output may render; everything else is
	// held in deferred, in arrival order, and replayed once the set empties
	// (or, failing that, once input runs out — see the forced drain below).
	var expectedCallIDs map[string]struct{}
	var deferred []HistoryItem

	flushAndTrack := func(out []ChatMessage) []ChatMessage {
		var calls []ChatToolCall
		out, calls = pending.flush(out)
		if len(calls) > 0 {
			expectedCallIDs = make(map[string]struct{}, len(calls))
			for _, c := range calls {
				expectedCallIDs[c.ID] = struct{}{}
			}
		}
		return out
	}

	queue := append([]HistoryItem(nil), items...)
	for len(queue) > 0 || len(deferred) > 0 {
		if len(queue) == 0 {
			// The run expectedCallIDs describes can never complete: input
			// ran out before every call it issued was answered. Abandon the
			// wait and render whatever was held back instead of leaving it
			// stranded in deferred, which is the one outcome this function
			// must never reach; see the invariant in the doc comment above.
			expectedCallIDs = nil
			queue, deferred = deferred, nil
		}

		hi := queue[0]
		queue = queue[1:]
		item := hi.Item

		if len(expectedCallIDs) > 0 && item.FunctionCallOutput == nil {
			deferred = append(deferred, hi)
			continue
		}

		switch {
		case item.Reasoning != nil:
			// Reasoning is replayed only through ReasoningContent: no think
			// tags are ever hand-written here. Summary feeds a different,
			// UI-facing event family and is never part of the prompt, so a
			// summary-only item (Content empty) contributes no text and
			// must not open an otherwise-empty pending message on its own.
			if text := reasoningText(item.Reasoning); text != "" {
				pending.open = true
				pending.reasoning.WriteString(text)
			}

		case item.FunctionCall != nil:
			pending.open = true
			pending.toolCalls = append(pending.toolCalls, ChatToolCall{
				ID:   item.FunctionCall.CallID,
				Type: chatToolCallTypeFunction,
				Function: ChatToolFunction{
					Name: item.FunctionCall.Name,
					// Carried through as the stored string, never decoded
					// and re-encoded: arguments are the model's own JSON
					// bytes, and a map round trip can reorder keys or
					// reformat a number.
					Arguments: item.FunctionCall.Arguments,
				},
			})

		case item.Message != nil && item.Message.Role == ChatRoleAssistant:
			// Stored verbatim (including any padding) if the text has any
			// non-whitespace content; a message that is only whitespace
			// renders as nothing on the wire, the same as never having
			// arrived, since the template strips it to nothing anyway.
			text := renderContentText(item.Message.Content)
			if strings.TrimSpace(text) != "" {
				pending.open = true
				pending.hasContent = true
				pending.content.WriteString(text)
			}

		case item.Message != nil:
			out = flushAndTrack(out)
			role, ok := renderedRole(item.Message.Role)
			if !ok {
				if opts.OnUnknownRole != nil {
					opts.OnUnknownRole(item.Message.Role)
				}
				continue
			}
			out = append(out, ChatMessage{Role: role, Content: mustMarshalString(renderContentText(item.Message.Content))})

		case item.FunctionCallOutput != nil:
			out = flushAndTrack(out)

			callID := item.FunctionCallOutput.CallID
			if _, expected := expectedCallIDs[callID]; !expected {
				// A ghost: dropped and reported rather than rendered, so it
				// cannot occupy a position in the run and shift everything
				// after it onto the wrong call.
				if opts.OnUnknownCallID != nil {
					opts.OnUnknownCallID(callID)
				}
				continue
			}
			delete(expectedCallIDs, callID)

			out = append(out, ChatMessage{
				Role: ChatRoleTool,
				// The wire schema still requires a non-empty tool_call_id
				// even though the template itself never reads one:
				// matching is positional, this field only satisfies a
				// stricter upstream validator.
				ToolCallID: callID,
				Content:    mustMarshalString(item.FunctionCallOutput.Output),
			})

			if len(expectedCallIDs) == 0 && len(deferred) > 0 {
				queue = append(append([]HistoryItem(nil), deferred...), queue...)
				deferred = nil
			}

		default:
			out = flushAndTrack(out)
			if opts.OnUnknownItem != nil {
				opts.OnUnknownItem(unknownItemLabel(item))
			}
		}
	}
	out, _ = pending.flush(out)
	return out
}

// reasoningText concatenates a reasoning item's own text fragments, the
// ones RenderMessages actually replays. It is empty whenever the item only
// carries a Summary, the standard shape when the upstream engine does not
// expose its raw thinking text back to this service.
func reasoningText(r *ReasoningItem) string {
	var b strings.Builder
	for _, part := range r.Content {
		b.WriteString(part.Text)
	}
	return b.String()
}

// renderedRole maps an item's role onto the role the chat template
// understands. developer and system both become system, the one slot the
// template has for "this text sets context, it is not the conversation";
// user passes through unchanged. Every other role is not a typo to
// normalise but a role the template has no branch for at all, so it is
// reported through OnUnknownRole rather than guessed at.
func renderedRole(role string) (string, bool) {
	switch role {
	case ChatRoleUser:
		return ChatRoleUser, true
	case ChatRoleSystem, ChatRoleDeveloper:
		return ChatRoleSystem, true
	default:
		return "", false
	}
}

// renderContentText flattens a message's content parts into the plain
// string the chat template's content field carries. Parts concatenate
// directly with no separator between them, a deliberate choice matching how
// this service has only ever needed to render one part per message in
// practice: text is text, and this function does not invent structure (a
// newline, a space) that was never in the stored parts themselves. A
// refusal part contributes its Refusal text, which is where that part keeps
// its text; every other part contributes Text as-is.
func renderContentText(parts []ContentPart) string {
	if len(parts) == 0 {
		return ""
	}
	var b strings.Builder
	for _, part := range parts {
		if part.Type == PartTypeRefusal {
			b.WriteString(part.Refusal)
			continue
		}
		b.WriteString(part.Text)
	}
	return b.String()
}

// unknownItemLabel names an item RenderMessages does not render, for
// OnUnknownItem. It is derived from the item's own variant rather than read
// off Item.Type directly, so a caller building an ItemReference (or an
// Unknown item) in Go, without going through JSON unmarshalling, still gets
// a correct label instead of an empty string.
func unknownItemLabel(item Item) string {
	if item.Reference != nil {
		return ItemTypeItemReference
	}
	if item.Type != "" {
		return item.Type
	}
	return unknownTypeLabel
}

// AppendMessages renders items and appends the result after prefix, for a
// follow-up turn whose earlier history already lives in a stored prefix.
//
// Contract: callers split a conversation across RenderMessages/
// AppendMessages calls only at turn boundaries (see RenderMessages); one
// response's items are always a whole assistant turn plus its inputs, never
// half of one on either side of prefix.
//
// Instructions render as the leading message of the very first turn only.
// The call that starts a conversation from nothing passes an empty prefix,
// and AppendMessages honours opts.Instructions in exactly that case, the
// same as a direct RenderMessages call would. Every following turn's prefix
// already contains that leading message from whichever earlier call built
// it, so once prefix is non-empty AppendMessages strips Instructions before
// rendering, whatever opts carries, to avoid duplicating it on every later
// turn.
func AppendMessages(prefix []ChatMessage, items []HistoryItem, opts RenderOptions) []ChatMessage {
	if len(prefix) > 0 {
		opts.Instructions = nil
	}
	return ConcatMessages(prefix, RenderMessages(items, opts))
}

// ConcatMessages joins prefix and messages into a new slice. It never
// appends into prefix's own backing array: prefix is typically a
// materialized blob shared across concurrent requests that branch off the
// same stored turn, and reusing its backing array would let one branch's
// append silently corrupt bytes another branch already treats as final.
func ConcatMessages(prefix, messages []ChatMessage) []ChatMessage {
	out := make([]ChatMessage, 0, len(prefix)+len(messages))
	out = append(out, prefix...)
	out = append(out, messages...)
	return out
}

// MarshalMessages is the wire encoding of a rendered message array: the
// exact bytes stored as a prefix blob and the exact bytes sent upstream.
func MarshalMessages(messages []ChatMessage) ([]byte, error) {
	return json.Marshal(messages)
}

// UnmarshalMessages is MarshalMessages's inverse, for loading a stored
// prefix blob back into a slice AppendMessages can extend.
func UnmarshalMessages(data []byte) ([]ChatMessage, error) {
	var messages []ChatMessage
	if err := json.Unmarshal(data, &messages); err != nil {
		return nil, fmt.Errorf("translate: unmarshal messages: %w", err)
	}
	return messages, nil
}

// PromptHash hashes a rendered message array the way the chat template
// actually consumes it, not the way it was stored: the template strips
// leading and trailing whitespace off ASSISTANT content before the model
// ever sees it, so two renderings that differ only in that whitespace must
// hash identically, or a real upstream cache hit would be reported as a
// determinism mismatch. That stripping applies regardless of whether the
// same assistant message also carries tool calls: the tool_calls field is
// untouched either way, only Content is ever rewritten here. Every other
// role's content is hashed verbatim, since the template does not strip it;
// trimming a user or system message here would make two prompts the model
// actually sees differently hash as the same prompt, silently disabling the
// determinism check this hash exists to provide.
func PromptHash(messages []ChatMessage) []byte {
	copied := make([]ChatMessage, len(messages))
	copy(copied, messages)
	for i := range copied {
		if copied[i].Role != ChatRoleAssistant {
			continue
		}
		copied[i].Content = trimmedAssistantContent(copied[i].Content)
	}

	// copied's only non-scalar fields are Content and ToolCalls, and both
	// are either nil or bytes this package itself produced (here and in
	// RenderMessages), so marshalling cannot fail here. The error is
	// intentionally discarded rather than threading a return that can never
	// actually fire through every caller that just wants a hash to compare.
	data, _ := json.Marshal(copied)
	sum := sha256.Sum256(data)
	return sum[:]
}

// trimmedAssistantContent strips the JSON string raw decodes to and
// re-encodes it, leaving raw untouched if it is not a plain JSON string.
// RenderMessages only ever produces one for assistant content, but a stored
// blob loaded through UnmarshalMessages is not this package's own
// invariant to enforce, so an unrecognised shape is left exactly as it
// arrived rather than guessed at.
func trimmedAssistantContent(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return raw
	}
	trimmed := strings.TrimSpace(text)
	if trimmed == text {
		return raw
	}
	return mustMarshalString(trimmed)
}

// mustMarshalString encodes s as a JSON string. json.Marshal of a Go string
// only ever fails on invalid UTF-8, which it repairs by substitution rather
// than erroring, so this never actually returns an error; every call site
// is kept error-free instead of threading a check that can never trigger.
func mustMarshalString(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}
