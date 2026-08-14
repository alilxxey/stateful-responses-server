package translate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// unknownTypeLabel marks an item whose wire payload carried no type, role or
// id at all, so nothing could route it anywhere. A concrete type string that
// did arrive (mcp_call, custom_tool_call, ...) is kept as-is instead: callers
// counting or storing unmodelled items need to tell one kind from another.
const unknownTypeLabel = "unknown"

// Item type discriminators. Only the five kinds this service both accepts
// and emits get a constant here; everything else is preserved opaquely in
// Item.Unknown and never needs its own name in Go.
const (
	ItemTypeMessage            = "message"
	ItemTypeFunctionCall       = "function_call"
	ItemTypeFunctionCallOutput = "function_call_output"
	ItemTypeReasoning          = "reasoning"
	ItemTypeItemReference      = "item_reference"
)

// Content and summary part discriminators.
const (
	PartTypeInputText     = "input_text"
	PartTypeOutputText    = "output_text"
	PartTypeRefusal       = "refusal"
	PartTypeSummaryText   = "summary_text"
	PartTypeReasoningText = "reasoning_text"
)

// ItemStatus values, as read and written on message, function_call and
// reasoning items.
const (
	ItemStatusInProgress = "in_progress"
	ItemStatusCompleted  = "completed"
	ItemStatusIncomplete = "incomplete"
)

// ChatRole values. A Responses message item's role and a rendered
// /v1/chat/completions message's role share one set of constants so the two
// never drift into different spellings of the same word.
const (
	ChatRoleUser      = "user"
	ChatRoleAssistant = "assistant"
	ChatRoleSystem    = "system"
	ChatRoleDeveloper = "developer"
	ChatRoleTool      = "tool"
)

// ErrUnsupportedContentPart marks a content part whose type names a real,
// well-formed shape this milestone has deliberately chosen not to support —
// multimodal input (images, files, audio), never a shape this layer merely
// fails to parse. That distinction is why this is a sentinel a caller can
// detect with errors.Is rather than an ordinary decode failure: everywhere
// else in this package, an item or a part this layer does not recognise
// degrades silently (see parseInputItem's own doc comment) because a client
// replaying its history cannot be made to pay for a future item type it had
// no way to know this build lacks. A non-text content part is different in
// kind, not merely in degree — accepting it and silently dropping the image
// itself produces a confident answer that never saw what the client sent,
// which is worse than any error this layer could return, so this one case
// must never be swallowed by that same leniency and must reach the client
// as a loud, named rejection instead.
var ErrUnsupportedContentPart = errors.New("translate: unsupported content part type")

// UnsupportedContentPartError names the specific part type
// ErrUnsupportedContentPart was raised for, so a caller building a
// client-facing message can name it without re-parsing the request.
type UnsupportedContentPartError struct {
	PartType string
}

func (e *UnsupportedContentPartError) Error() string {
	return fmt.Sprintf("translate: content part type %q is not supported by this build", e.PartType)
}

func (e *UnsupportedContentPartError) Unwrap() error { return ErrUnsupportedContentPart }

// supportedContentPartTypes is the CLOSED set of content part types this
// milestone accepts, on input or output: input_text and output_text for the
// two directions this service actually renders and reads back, refusal for
// the one other field a client dereferences unconditionally. Multimodal
// input (input_image, input_file, input_audio, ...) is a deliberate
// out-of-scope decision, not an oversight — see ErrUnsupportedContentPart's own
// doc comment — so every type outside this set is rejected, never silently
// stripped down to {type, text}.
var supportedContentPartTypes = map[string]bool{
	PartTypeInputText:  true,
	PartTypeOutputText: true,
	PartTypeRefusal:    true,
}

// ContentPart is one piece of a message's content array. Only the shapes
// this service renders and reads back get typed fields: input_text and
// output_text for the tiers it both accepts and emits, refusal for the one
// other field a client dereferences unconditionally. Every other part type
// is rejected outright by UnmarshalJSON below, never silently reduced to
// {type, text}.
type ContentPart struct {
	Type        string
	Text        string
	Annotations []json.RawMessage
	Refusal     string
}

// UnmarshalJSON decodes a content part and rejects any type outside
// supportedContentPartTypes with ErrUnsupportedContentPart, naming the
// offending type. This is the one place a non-text content part (an image,
// a file, ...) is recognised for what it is, so it is also the only place
// that can refuse it loudly instead of letting it silently lose every field
// this struct has no room for — see ContentPart's own doc comment.
func (p *ContentPart) UnmarshalJSON(data []byte) error {
	var raw struct {
		Type        string            `json:"type"`
		Text        string            `json:"text"`
		Annotations []json.RawMessage `json:"annotations"`
		Refusal     string            `json:"refusal"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("translate: content part: %w", err)
	}
	if !supportedContentPartTypes[raw.Type] {
		return &UnsupportedContentPartError{PartType: raw.Type}
	}
	p.Type = raw.Type
	p.Text = raw.Text
	p.Annotations = raw.Annotations
	p.Refusal = raw.Refusal
	return nil
}

// MarshalJSON emits exactly the keys each part type's consumers dereference
// without a nil guard: output_text always carries annotations, even empty,
// because a strict client throws mid-stream on a missing array.
func (p ContentPart) MarshalJSON() ([]byte, error) {
	switch p.Type {
	case PartTypeOutputText:
		annotations := p.Annotations
		if annotations == nil {
			annotations = []json.RawMessage{}
		}
		return json.Marshal(struct {
			Type        string            `json:"type"`
			Text        string            `json:"text"`
			Annotations []json.RawMessage `json:"annotations"`
		}{p.Type, p.Text, annotations})
	case PartTypeRefusal:
		return json.Marshal(struct {
			Type    string `json:"type"`
			Refusal string `json:"refusal"`
		}{p.Type, p.Refusal})
	default:
		return json.Marshal(struct {
			Type string `json:"type"`
			Text string `json:"text,omitempty"`
		}{p.Type, p.Text})
	}
}

// NewOutputText builds an output_text part with its annotations array
// already present, matching what MarshalJSON would otherwise have to inject.
func NewOutputText(text string) ContentPart {
	return ContentPart{Type: PartTypeOutputText, Text: text, Annotations: []json.RawMessage{}}
}

// NewInputText builds an input_text part. Unlike NewOutputText it carries no
// annotations field: input items are never annotated, and a client that
// echoed one back would be seeing a field it never sent.
func NewInputText(text string) ContentPart {
	return ContentPart{Type: PartTypeInputText, Text: text}
}

// SummaryPart is one paragraph of a reasoning item's summary, feeding the
// reasoning_summary event family.
type SummaryPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// ReasoningText is one fragment of a reasoning item's own text. It is
// distinct from SummaryPart because it feeds a different event family
// (reasoning_text rather than reasoning_summary_text); the Vercel AI SDK
// renders only from the summary, Codex reads the reasoning item itself.
type ReasoningText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// MessageItem is an input or output message: the loose EasyInputMessage
// shape real SDKs send on the way in (just role and content, content
// possibly a bare string), and the strict shape this service emits on the
// way out.
type MessageItem struct {
	Type    string        `json:"type"`
	ID      string        `json:"id,omitempty"`
	Role    string        `json:"role"`
	Status  string        `json:"status,omitempty"`
	Content []ContentPart `json:"content"`
}

// UnmarshalJSON accepts content as either a bare string or an array of
// parts. Rejecting the string form breaks the OpenAI SDK's own
// EasyInputMessage, the Vercel AI SDK, and n8n, all of which send it. A
// string is folded into one part, output_text for an assistant role and
// input_text for everything else, since a loose assistant echo is replaying
// prior output rather than posing a new question.
func (m *MessageItem) UnmarshalJSON(data []byte) error {
	var raw struct {
		Type    string          `json:"type"`
		ID      string          `json:"id"`
		Role    string          `json:"role"`
		Status  string          `json:"status"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("translate: message item: %w", err)
	}

	m.Type = ItemTypeMessage
	m.ID = raw.ID
	m.Role = raw.Role
	m.Status = raw.Status

	content := bytes.TrimSpace(raw.Content)
	switch {
	case len(content) == 0:
		m.Content = nil
	case content[0] == '"':
		var text string
		if err := json.Unmarshal(content, &text); err != nil {
			return fmt.Errorf("translate: message item content: %w", err)
		}
		if m.Role == ChatRoleAssistant {
			m.Content = []ContentPart{NewOutputText(text)}
		} else {
			m.Content = []ContentPart{NewInputText(text)}
		}
	default:
		var parts []ContentPart
		if err := json.Unmarshal(content, &parts); err != nil {
			return fmt.Errorf("translate: message item content: %w", err)
		}
		m.Content = parts
	}
	return nil
}

// FunctionCallItem is a tool call the model emitted.
type FunctionCallItem struct {
	Type      string `json:"type"`
	ID        string `json:"id,omitempty"`
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	Status    string `json:"status,omitempty"`
}

// FunctionCallOutputItem is the client's reply to a FunctionCallItem,
// matched by CallID rather than by position in the item list: N parallel
// calls are matched positionally when rendered, but stored and looked up by
// this id.
type FunctionCallOutputItem struct {
	Type   string `json:"type"`
	ID     string `json:"id,omitempty"`
	CallID string `json:"call_id"`
	Output string `json:"output"`
	Status string `json:"status,omitempty"`
}

// ReasoningItem carries both event families a reasoning turn produces:
// Summary for reasoning_summary, Content for reasoning_text.
//
// EncryptedContent is the sealed-reasoning mechanism (internal/sealed): an
// opaque token standing in for Content on a turn a client asked not to have
// stored, so it still has something to echo back on its next turn instead
// of either losing its reasoning entirely or being handed the raw text to
// keep in its own session store. It is populated only when a caller asks
// for it (see internal/api's own wiring) and carries no meaning to this
// package itself — this type only transports the string, byte for byte,
// the same way every other field here does.
type ReasoningItem struct {
	Type             string          `json:"type"`
	ID               string          `json:"id,omitempty"`
	Summary          []SummaryPart   `json:"summary"`
	Content          []ReasoningText `json:"content,omitempty"`
	EncryptedContent *string         `json:"encrypted_content,omitempty"`
	Status           string          `json:"status,omitempty"`
}

// ItemReference points at a previously stored item by id, used to splice an
// earlier turn's output back into a later turn's input without replaying it.
type ItemReference struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// Item is a variant over every shape an input or output item can take.
// Exactly one of Message, FunctionCall, FunctionCallOutput, Reasoning,
// Reference is set for a modelled kind; Unknown holds the raw bytes of
// anything else, byte for byte. Clients replay their whole history on every
// turn, so an item type this layer does not model must come back exactly as
// it went in rather than being dropped or normalised.
type Item struct {
	Type               string
	Message            *MessageItem
	FunctionCall       *FunctionCallItem
	FunctionCallOutput *FunctionCallOutputItem
	Reasoning          *ReasoningItem
	Reference          *ItemReference
	Unknown            json.RawMessage
}

// ID reads through whichever variant is set. An Unknown item has no typed id
// field to read: mutating its raw bytes to inject one would be the
// re-marshal-through-a-map move that reorders keys and breaks replay for a
// type this layer does not understand, so it reports empty instead.
func (i Item) ID() string {
	switch {
	case i.Message != nil:
		return i.Message.ID
	case i.FunctionCall != nil:
		return i.FunctionCall.ID
	case i.FunctionCallOutput != nil:
		return i.FunctionCallOutput.ID
	case i.Reasoning != nil:
		return i.Reasoning.ID
	case i.Reference != nil:
		return i.Reference.ID
	default:
		return ""
	}
}

// SetID stamps an id onto whichever variant is set, for an item that arrived
// without one, and reports whether it actually stamped one. It is
// deliberately a no-op on an Unknown item, for the same reason ID() reports
// empty for one: rewriting its raw bytes is not safe. The bool return is the
// signal: a caller that must guarantee every item it persists has an id
// (SetID(id) fine to ignore for a modelled item, not fine to ignore blindly)
// is forced to look at it instead of finding the no-op by reading this body.
func (i *Item) SetID(id string) bool {
	switch {
	case i.Message != nil:
		i.Message.ID = id
	case i.FunctionCall != nil:
		i.FunctionCall.ID = id
	case i.FunctionCallOutput != nil:
		i.FunctionCallOutput.ID = id
	case i.Reasoning != nil:
		i.Reasoning.ID = id
	case i.Reference != nil:
		i.Reference.ID = id
	default:
		return false
	}
	return true
}

// CallID reads the call correlation id from a function call or its output.
// Every other kind has no notion of a call id.
func (i Item) CallID() string {
	switch {
	case i.FunctionCall != nil:
		return i.FunctionCall.CallID
	case i.FunctionCallOutput != nil:
		return i.FunctionCallOutput.CallID
	default:
		return ""
	}
}

// MarshalJSON flattens whichever variant is set into one JSON object, with
// Type folded back onto that variant's own type field, and forces the two
// arrays real clients iterate without a nil guard to be non-nil. An Unknown
// item is returned as its stored bytes, untouched: re-marshalling it through
// a map would reorder its keys and break the byte-for-byte replay contract.
func (i Item) MarshalJSON() ([]byte, error) {
	switch {
	case i.Message != nil:
		m := *i.Message
		m.Type = ItemTypeMessage
		if m.Content == nil {
			m.Content = []ContentPart{}
		}
		return json.Marshal(m)
	case i.FunctionCall != nil:
		f := *i.FunctionCall
		f.Type = ItemTypeFunctionCall
		return json.Marshal(f)
	case i.FunctionCallOutput != nil:
		f := *i.FunctionCallOutput
		f.Type = ItemTypeFunctionCallOutput
		return json.Marshal(f)
	case i.Reasoning != nil:
		r := *i.Reasoning
		r.Type = ItemTypeReasoning
		if r.Summary == nil {
			r.Summary = []SummaryPart{}
		}
		return json.Marshal(r)
	case i.Reference != nil:
		ref := *i.Reference
		ref.Type = ItemTypeItemReference
		return json.Marshal(ref)
	case len(i.Unknown) > 0:
		return i.Unknown, nil
	default:
		return nil, fmt.Errorf("translate: item has no variant set")
	}
}

// UnmarshalJSON probes {type, role, id} and routes to a typed variant, or
// keeps the item's raw bytes untouched in Unknown. The two heuristic
// branches exist because real clients omit type entirely: the OpenAI SDK's
// own EasyInputMessage carries just role and content, and Vercel's AI SDK
// sends a bare {"id": "..."} for an item_reference. An unknown item type
// must never fail here; it is a first-class case, not an error.
func (i *Item) UnmarshalJSON(data []byte) error {
	var peek struct {
		Type string `json:"type"`
		Role string `json:"role"`
		ID   string `json:"id"`
	}
	if err := json.Unmarshal(data, &peek); err != nil {
		return fmt.Errorf("translate: item: %w", err)
	}

	switch {
	case peek.Type == ItemTypeMessage || (peek.Type == "" && peek.Role != ""):
		var m MessageItem
		if err := json.Unmarshal(data, &m); err != nil {
			return err
		}
		*i = Item{Type: ItemTypeMessage, Message: &m}
	case peek.Type == ItemTypeFunctionCall:
		var f FunctionCallItem
		if err := json.Unmarshal(data, &f); err != nil {
			return fmt.Errorf("translate: function_call item: %w", err)
		}
		*i = Item{Type: ItemTypeFunctionCall, FunctionCall: &f}
	case peek.Type == ItemTypeFunctionCallOutput:
		var f FunctionCallOutputItem
		if err := json.Unmarshal(data, &f); err != nil {
			return fmt.Errorf("translate: function_call_output item: %w", err)
		}
		*i = Item{Type: ItemTypeFunctionCallOutput, FunctionCallOutput: &f}
	case peek.Type == ItemTypeReasoning:
		var r ReasoningItem
		if err := json.Unmarshal(data, &r); err != nil {
			return fmt.Errorf("translate: reasoning item: %w", err)
		}
		*i = Item{Type: ItemTypeReasoning, Reasoning: &r}
	case peek.Type == ItemTypeItemReference || (peek.Type == "" && peek.ID != ""):
		var ref ItemReference
		if err := json.Unmarshal(data, &ref); err != nil {
			return fmt.Errorf("translate: item_reference: %w", err)
		}
		ref.Type = ItemTypeItemReference
		*i = Item{Type: ItemTypeItemReference, Reference: &ref}
	default:
		t := peek.Type
		if t == "" {
			t = unknownTypeLabel
		}
		*i = Item{Type: t, Unknown: append(json.RawMessage(nil), bytes.TrimSpace(data)...)}
	}
	return nil
}
