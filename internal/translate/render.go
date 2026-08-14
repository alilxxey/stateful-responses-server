package translate

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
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

	// OpenCallIDs seeds a run before the walk begins: call ids the caller
	// already knows are open (issued, not yet answered) from context this
	// render does not itself contain. AppendMessages is the ordinary
	// source: it UNIONS whatever the caller already put here with its own
	// scan of the prefix argument (see AppendMessages), rather than
	// replacing it, so a caller with its own reason to know about an open
	// call is never silently overridden. A direct RenderMessages call
	// passes this only if it has its own reason to know a call is open.
	// See the Turn boundary rules on RenderMessages for exactly how this
	// interacts with a run this render opens on its own.
	OpenCallIDs []string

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

	// OnUnknownCallID fires once per function_call_output whose call_id is
	// not open — not in OpenCallIDs, and not issued by a tool-calling
	// assistant turn this render itself flushed — a "ghost" output. It is
	// dropped rather than rendered: matching is positional, so letting a
	// ghost occupy a slot in a tool-result run would shift every result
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
// returns the tool calls the flushed message carried (nil if none): the
// set of call ids that MAY open a new run, if none is already open; see
// the Turn boundary rules on RenderMessages.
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

// toolCallIDSet builds the membership set flush's calls open a run with.
func toolCallIDSet(calls []ChatToolCall) map[string]struct{} {
	if len(calls) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(calls))
	for _, c := range calls {
		set[c.ID] = struct{}{}
	}
	return set
}

// stringIDSet is toolCallIDSet for the plain call ids opts.OpenCallIDs
// carries, seeded before a ChatToolCall exists for any of them.
func stringIDSet(ids []string) map[string]struct{} {
	if len(ids) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		set[id] = struct{}{}
	}
	return set
}

// RenderMessages walks a conversation's stored items in order and renders
// them into the /v1/chat/completions message array the upstream chat template
// expects.
//
// # Turn boundary rules
//
// Four rounds of fixes to this function each solved one symptom of the same
// underlying gap: nowhere had the rules of this state machine been written
// down, so each fix reasoned from a test rather than from a model. These
// are that model, stated once so a future change has something to check
// itself against instead of another test to satisfy by accident:
//
//   - A pending assistant turn accumulates reasoning, tool calls and final
//     text across however many items it arrives as, and is flushed as
//     exactly one ChatMessage. A reasoning item (with actual text — see
//     below) and a function_call item always extend it; an assistant-role
//     message item extends it only if its text has any non-whitespace
//     content; every other kind of item flushes it first. A reasoning item
//     whose Content is empty (only Summary set — the standard shape when
//     the upstream engine does not expose its raw thinking) and an
//     assistant message whose text is entirely whitespace both contribute
//     nothing and do not extend (or open) the pending turn on their own:
//     the chat template renders both as nothing, so treating either as
//     real content would flush a message that is pure noise on the wire.
//   - A run is the state where one or more call ids are still owed an
//     answer, tracked as expectedCallIDs, a set of call ids.
//   - A run OPENS in exactly two ways, and only these two: (1)
//     opts.OpenCallIDs seeds it before the walk begins, unioned with any
//     ids already in expectedCallIDs — call ids the caller already knows
//     are open from context this render does not itself contain (see
//     AppendMessages, which seeds it from whatever its prefix argument
//     leaves unanswered: the ordinary shape in the Responses API, where a
//     call lives in one turn's OUTPUT and its answer arrives as the NEXT
//     turn's INPUT, so the render of that next turn never contains the
//     call itself at all); or (2) flushing a pending assistant turn, for
//     any reason, yields one or more tool calls while no run is currently
//     open — those become the newly open run. A run's membership, once
//     open, is NEVER replaced by a later flush: only case (2), and only
//     while expectedCallIDs is empty, ever assigns it, so an open run's
//     calls always finish being answered (or the walk ends) before a
//     different set could take their place.
//   - Case (2) is triggered by ANY flush that reveals tool calls, not only
//     one a function_call_output triggers. If the item that triggered the
//     flush is not itself a function_call_output — a user message
//     interjected between a call and its answer is the ordinary shape;
//     an unrecognised item is the same case — that item did not arrive
//     inside the run, it arrived AT THE INSTANT the run opened, and is
//     itself deferred and replayed once the run closes, exactly like a
//     reasoning item interleaved mid-run. It is not rendered or reported
//     as an unknown role/item until it is replayed with no run open to
//     interrupt.
//   - While a run is open, only a function_call_output item renders
//     immediately (per the previous rule, this includes the one that
//     opens the run in the first place). Everything else — reasoning,
//     function_call, message, an unrecognised item — is held back
//     (deferred) in arrival order, never rendered and never used to
//     extend a pending assistant turn while the run is open. A call id
//     seeded via OpenCallIDs that is ALSO reissued as a function_call
//     item inside this render is therefore deferred along with everything
//     else until the seeded run closes; once replayed, it accumulates
//     into a fresh pending turn like any other function_call, with no
//     memory of having shared an id with the run that just closed.
//   - A function_call_output's call_id must be a member of the open run to
//     render as a tool message. One that is not — a ghost, whether its id
//     appears nowhere in this render, nowhere in opts.OpenCallIDs, was
//     already matched earlier in the same run, or was answered earlier IN
//     THE PREFIX and is not open again — is dropped and reported through
//     OnUnknownCallID rather than rendered, never sorted, never matched by
//     any means other than this membership check: the chat template
//     matches a tool result to its call positionally, by counting tool
//     messages after an assistant turn, never by id, so a ghost rendered
//     inline would occupy a position and shift every real result after it
//     onto the wrong call — worse than simply losing the ghost's own
//     content.
//   - A run CLOSES the instant every id it opened with has been matched.
//     At that instant, anything held back while it was open is replayed
//     immediately — spliced back to the front of the remaining walk, ahead
//     of whatever item comes next — not merely "eventually" and not
//     reordered to the end of the walk: replaying late instead of at
//     closure would let a later item (a new user message, say) land ahead
//     of an item that was actually held back earlier, moving every byte
//     after it.
//   - If the walk runs out of items entirely while a run is still open —
//     the stored history is truncated, or the run's remaining calls simply
//     have no answer in this render at all — the run is abandoned rather
//     than left open forever: whatever was held back for it is still
//     rendered, in its original order, rather than silently lost. This is
//     the only case in which a run closes without every id it opened with
//     having been matched.
//   - Every item this function discards outright — an unknown role, an
//     unknown item, a ghost output — is reported through exactly one of
//     OnUnknownRole, OnUnknownItem or OnUnknownCallID; nothing is ever
//     dropped silently. No path through this function may return with
//     items still sitting in the held-back queue; the two rules above
//     (replay at closure, abandon and render at end of input) are jointly
//     what guarantees that.
//
// See AppendMessages for the corresponding rule about splitting a
// conversation across more than one RenderMessages/AppendMessages call.
func RenderMessages(items []HistoryItem, opts RenderOptions) []ChatMessage {
	var out []ChatMessage
	if opts.Instructions != nil {
		out = append(out, ChatMessage{Role: ChatRoleSystem, Content: mustMarshalString(*opts.Instructions)})
	}

	var pending pendingAssistant
	// expectedCallIDs is the open run's membership; see the Turn boundary
	// rules above. It starts seeded from opts.OpenCallIDs rather than nil,
	// so a run opened by an earlier, separately rendered turn behaves
	// exactly like a run this render opens itself: the same deferral,
	// matching, ghost-reporting and replay-at-closure logic applies either
	// way, with no special case for which one seeded it.
	expectedCallIDs := stringIDSet(opts.OpenCallIDs)
	var deferred []HistoryItem

	// tryOpenRun records calls as the newly open run's membership, but only
	// when calls is non-empty AND no run is already open — the second half
	// is stated explicitly here (rather than left as a fact that merely
	// happens to hold, since the deferral rule above already prevents
	// pending from accumulating anything new while a run is open) so a
	// future change to this function cannot silently replace an in-progress
	// run's membership just by adding a new flush call site. It reports
	// whether it actually opened a run, which callers that are not
	// themselves a function_call_output use to decide whether they must
	// defer themselves too.
	tryOpenRun := func(calls []ChatToolCall) bool {
		if len(calls) == 0 || len(expectedCallIDs) > 0 {
			return false
		}
		expectedCallIDs = toolCallIDSet(calls)
		return true
	}

	queue := append([]HistoryItem(nil), items...)
	for len(queue) > 0 || len(deferred) > 0 {
		if len(queue) == 0 {
			// The open run can never complete: input ran out before every
			// call it opened with was answered. Abandon it and render
			// whatever was held back instead of leaving it stranded in
			// deferred, which is the one outcome this function must never
			// reach; see the Turn boundary rules above.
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
			if text := ReasoningItemText(item.Reasoning); text != "" {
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
			var calls []ChatToolCall
			out, calls = pending.flush(out)
			if tryOpenRun(calls) {
				// This item arrived at the instant its own flush opened a
				// run: it is not itself a tool output, so it is deferred
				// and replayed once the run closes, the same treatment a
				// reasoning item interleaved mid-run gets.
				deferred = append(deferred, hi)
				continue
			}
			role, ok := renderedRole(item.Message.Role)
			if !ok {
				if opts.OnUnknownRole != nil {
					opts.OnUnknownRole(item.Message.Role)
				}
				continue
			}
			out = append(out, ChatMessage{Role: role, Content: mustMarshalString(renderContentText(item.Message.Content))})

		case item.FunctionCallOutput != nil:
			var calls []ChatToolCall
			out, calls = pending.flush(out)
			tryOpenRun(calls)

			callID := item.FunctionCallOutput.CallID
			if _, open := expectedCallIDs[callID]; !open {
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
				// The run just closed: replay what it held back immediately,
				// ahead of whatever this render's own remaining items are,
				// rather than waiting for input to run out. See the Turn
				// boundary rules above for why the timing matters.
				queue = append(append([]HistoryItem(nil), deferred...), queue...)
				deferred = nil
			}

		default:
			var calls []ChatToolCall
			out, calls = pending.flush(out)
			if tryOpenRun(calls) {
				deferred = append(deferred, hi)
				continue
			}
			if opts.OnUnknownItem != nil {
				opts.OnUnknownItem(unknownItemLabel(item))
			}
		}
	}
	out, _ = pending.flush(out)
	return out
}

// ReasoningItemText concatenates a reasoning item's own text fragments, the
// ones RenderMessages actually replays. It is empty whenever the item only
// carries a Summary, the standard shape when the upstream engine does not
// expose its raw thinking text back to this service.
//
// Exported so a caller outside this package that needs the same plaintext
// this function feeds into the rendered prompt - internal/api's own sealing
// wiring is the one that exists today - reads it through this single
// implementation rather than keeping its own copy of the concatenation
// rule. Two divergent copies is exactly how a caller could seal one string
// while the stored/replayed path renders a different one from the same
// item, silently.
func ReasoningItemText(r *ReasoningItem) string {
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
// A turn boundary is not the same thing as a closed run, though. In the
// Responses API a tool call's own function_call item is emitted as part of
// the turn that MADE the call, but the matching function_call_output is
// input to the NEXT turn — so a perfectly ordinary, contract-compliant
// prefix/delta split routinely lands with an open run straddling the
// boundary: the call in prefix, its answer at the very start of items.
// AppendMessages accounts for that by scanning prefix for exactly the call
// ids it leaves unanswered (an assistant message's tool_calls not yet
// matched by a LATER tool message — one answered earlier in the prefix does
// not count, and does not reopen just because its id is scanned again) and
// UNIONING them into opts.OpenCallIDs before rendering: whatever the caller
// already put there survives, rather than being silently overwritten the
// way opts.Instructions itself is (deliberately) below, once prefix is
// non-empty. See RenderMessages's Turn boundary rules for what OpenCallIDs
// does from there.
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
	opts.OpenCallIDs = append(append([]string(nil), opts.OpenCallIDs...), unansweredCallIDs(prefix)...)
	return ConcatMessages(prefix, RenderMessages(items, opts))
}

// unansweredCallIDs scans prefix in order and returns the call ids of every
// assistant tool_calls entry that no later tool message in prefix answers:
// an id a tool message DOES answer is removed from the open set the moment
// that answer is seen, so a call closed earlier in the prefix is not
// reported just because its id was scanned at all — reopening an
// already-answered id would let a later, unrelated output for a reused id
// render into a run it does not belong to. Given turn-boundary-compliant
// history the result is always just the most recent assistant message's
// own calls (an earlier turn cannot have ended without answering its own),
// but the scan itself does not assume that: it walks the whole slice so a
// caller that violates the turn-boundary contract still gets a real answer
// rather than one correct only by construction. The returned slice never
// contains a duplicate (an id answered and later reissued would otherwise
// appear twice) and is sorted only for determinism; RenderMessages consumes
// it as a set, order carries no meaning downstream.
func unansweredCallIDs(prefix []ChatMessage) []string {
	open := make(map[string]struct{})
	for _, m := range prefix {
		switch m.Role {
		case ChatRoleAssistant:
			for _, c := range m.ToolCalls {
				if c.ID != "" {
					open[c.ID] = struct{}{}
				}
			}
		case ChatRoleTool:
			delete(open, m.ToolCallID)
		}
	}
	if len(open) == 0 {
		return nil
	}
	ids := make([]string, 0, len(open))
	for id := range open {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// ConcatMessages joins prefix and messages into a new slice. It never
// appends into prefix's own backing array: prefix is typically a
// materialised blob shared across concurrent requests that branch off the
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
