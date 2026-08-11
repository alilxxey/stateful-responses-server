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
// accumulated at all, and resets the accumulator for the next turn.
func (p *pendingAssistant) flush(out []ChatMessage) []ChatMessage {
	if !p.open {
		return out
	}
	m := ChatMessage{
		Role:             ChatRoleAssistant,
		ReasoningContent: p.reasoning.String(),
	}
	if p.hasContent {
		m.Content = mustMarshalString(p.content.String())
	}
	if len(p.toolCalls) > 0 {
		m.ToolCalls = p.toolCalls
	}
	*p = pendingAssistant{}
	return append(out, m)
}

// RenderMessages walks a conversation's stored items in order and renders
// them into the chat.completions message array the upstream chat template
// expects. One assistant turn, however many Responses items it arrived as,
// collapses into exactly one ChatMessage: a pending assistant message stays
// open across a reasoning item and any run of function_call items, and is
// flushed the moment a non-assistant item arrives or the walk ends.
//
// N parallel function calls must be replayed as N consecutive tool-role
// messages in the same order the calls themselves were made, with nothing
// else interleaved between them: the chat template matches a tool result to
// its call positionally, by counting tool messages after an assistant turn,
// never by id. That order is exactly the arrival order of
// function_call_output items in the input slice, so RenderMessages never
// sorts or otherwise reorders them.
func RenderMessages(items []HistoryItem, opts RenderOptions) []ChatMessage {
	var out []ChatMessage
	if opts.Instructions != nil {
		out = append(out, ChatMessage{Role: ChatRoleSystem, Content: mustMarshalString(*opts.Instructions)})
	}

	var pending pendingAssistant
	for _, hi := range items {
		item := hi.Item
		switch {
		case item.Reasoning != nil:
			// Reasoning is replayed only through ReasoningContent: no think
			// tags are ever hand-written here. Summary feeds a different,
			// UI-facing event family and is never part of the prompt.
			pending.open = true
			for _, part := range item.Reasoning.Content {
				pending.reasoning.WriteString(part.Text)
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
			pending.open = true
			pending.hasContent = true
			pending.content.WriteString(renderContentText(item.Message.Content))

		case item.Message != nil:
			out = pending.flush(out)
			role, ok := renderedRole(item.Message.Role)
			if !ok {
				if opts.OnUnknownRole != nil {
					opts.OnUnknownRole(item.Message.Role)
				}
				continue
			}
			out = append(out, ChatMessage{Role: role, Content: mustMarshalString(renderContentText(item.Message.Content))})

		case item.FunctionCallOutput != nil:
			out = pending.flush(out)
			out = append(out, ChatMessage{
				Role: ChatRoleTool,
				// The wire schema still requires a non-empty tool_call_id
				// even though the template itself never reads one:
				// matching is positional, this field only satisfies a
				// stricter upstream validator.
				ToolCallID: item.FunctionCallOutput.CallID,
				Content:    mustMarshalString(item.FunctionCallOutput.Output),
			})

		default:
			out = pending.flush(out)
			if opts.OnUnknownItem != nil {
				opts.OnUnknownItem(unknownItemLabel(item))
			}
		}
	}
	return pending.flush(out)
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
// string the chat template's content field carries. A refusal part
// contributes its Refusal text, which is where that part keeps its text;
// every other part contributes Text as-is.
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
// follow-up turn whose earlier history already lives in a stored prefix. It
// always renders as though opts.Instructions were unset, regardless of what
// opts carries: instructions are a leading message, meaningful only once,
// at the very start of a conversation's whole message array. A follow-up
// turn's prefix already contains that leading message from whichever
// earlier call built it (a direct RenderMessages call, since the first turn
// has no prefix yet); AppendMessages re-rendering it here would duplicate
// it on every later turn. Callers therefore pass Instructions only on the
// one RenderMessages call that starts a conversation from nothing, and use
// AppendMessages for every turn after that, where the field would silently
// do nothing anyway.
func AppendMessages(prefix []ChatMessage, items []HistoryItem, opts RenderOptions) []ChatMessage {
	opts.Instructions = nil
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
// leading and trailing whitespace off assistant content before the model
// ever sees it, so two renderings that differ only in that whitespace must
// hash identically, or a real upstream cache hit would be reported as a
// determinism mismatch. Every other role's content is hashed verbatim,
// since the template does not strip it.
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
