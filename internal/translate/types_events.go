package translate

import "encoding/json"

// Event type discriminators for every event a Responses stream can emit.
const (
	EventResponseCreated    = "response.created"
	EventResponseInProgress = "response.in_progress"

	EventOutputItemAdded = "response.output_item.added"
	EventOutputItemDone  = "response.output_item.done"

	EventContentPartAdded = "response.content_part.added"
	EventContentPartDone  = "response.content_part.done"

	EventOutputTextDelta = "response.output_text.delta"
	EventOutputTextDone  = "response.output_text.done"

	EventFunctionCallArgumentsDelta = "response.function_call_arguments.delta"
	EventFunctionCallArgumentsDone  = "response.function_call_arguments.done"

	// The summary family is mandatory in M1: Vercel AI SDK renders thinking
	// from it and from nothing else.
	EventReasoningSummaryPartAdded = "response.reasoning_summary_part.added"
	EventReasoningSummaryPartDone  = "response.reasoning_summary_part.done"
	EventReasoningSummaryTextDelta = "response.reasoning_summary_text.delta"
	EventReasoningSummaryTextDone  = "response.reasoning_summary_text.done"

	// The text family rides alongside it: it is what Codex has been reading.
	EventReasoningTextDelta = "response.reasoning_text.delta"
	EventReasoningTextDone  = "response.reasoning_text.done"

	EventResponseCompleted  = "response.completed"
	EventResponseFailed     = "response.failed"
	EventResponseIncomplete = "response.incomplete"
	EventError              = "error"
)

// Event is one Responses stream event. Neither "type" nor "sequence_number"
// appears in any payload struct: the emitter splices both into the frame, and a
// payload declaring either would emit a duplicate JSON key.
type Event struct {
	Type    string
	Payload any
}

// ResponseSnapshotPayload carries the whole response object. It is the
// payload for response.created, response.in_progress and all three
// terminating events: a client re-renders its entire view of the response
// from this one field on each of them, so none of these five events carries
// a delta of its own.
type ResponseSnapshotPayload struct {
	Response *Response `json:"response"`
}

// OutputItemPayload carries one output item and its position in the output
// array, for response.output_item.added and response.output_item.done. A
// client indexes its local item list by OutputIndex as items stream in and
// out, well before the item has settled into its final place in
// Response.Output.
type OutputItemPayload struct {
	OutputIndex int  `json:"output_index"`
	Item        Item `json:"item"`
}

// ContentPartPayload carries one content part opening or closing within a
// message item, for response.content_part.added and
// response.content_part.done. Only a message item has this layer: a
// function call's argument deltas attach directly to the item, with no
// content-part event in between (see FunctionCallArgumentsDeltaPayload).
type ContentPartPayload struct {
	ItemID       string      `json:"item_id"`
	OutputIndex  int         `json:"output_index"`
	ContentIndex int         `json:"content_index"`
	Part         ContentPart `json:"part"`
}

// OutputTextDeltaPayload carries one fragment of streamed assistant text.
// Logprobs carries no omitempty and is forced non-nil by MarshalJSON: a
// client that iterates it without a nil guard would crash on the common
// case where the upstream sent no logprobs at all.
type OutputTextDeltaPayload struct {
	ItemID       string            `json:"item_id"`
	OutputIndex  int               `json:"output_index"`
	ContentIndex int               `json:"content_index"`
	Delta        string            `json:"delta"`
	Logprobs     []json.RawMessage `json:"logprobs"`
}

// MarshalJSON forces Logprobs to serialise as [] rather than null when nil,
// matching the same empty-collection contract Response.MarshalJSON and
// ContentPart.MarshalJSON already enforce elsewhere in this package.
func (p OutputTextDeltaPayload) MarshalJSON() ([]byte, error) {
	type alias OutputTextDeltaPayload
	out := alias(p)
	if out.Logprobs == nil {
		out.Logprobs = []json.RawMessage{}
	}
	return json.Marshal(out)
}

// OutputTextDonePayload carries the fully assembled text once a text
// content part closes. Logprobs has the same non-nil guarantee as its delta
// counterpart.
type OutputTextDonePayload struct {
	ItemID       string            `json:"item_id"`
	OutputIndex  int               `json:"output_index"`
	ContentIndex int               `json:"content_index"`
	Text         string            `json:"text"`
	Logprobs     []json.RawMessage `json:"logprobs"`
}

// MarshalJSON forces Logprobs to serialise as [] rather than null when nil.
func (p OutputTextDonePayload) MarshalJSON() ([]byte, error) {
	type alias OutputTextDonePayload
	out := alias(p)
	if out.Logprobs == nil {
		out.Logprobs = []json.RawMessage{}
	}
	return json.Marshal(out)
}

// FunctionCallArgumentsDeltaPayload carries one fragment of a tool call's
// streamed argument string. A function_call item has no content-part layer,
// so this attaches directly to the item by id and output index rather than
// through a content_index.
type FunctionCallArgumentsDeltaPayload struct {
	ItemID      string `json:"item_id"`
	OutputIndex int    `json:"output_index"`
	Delta       string `json:"delta"`
}

// FunctionCallArgumentsDonePayload carries the fully assembled argument
// string once a function call finishes streaming.
type FunctionCallArgumentsDonePayload struct {
	ItemID      string `json:"item_id"`
	OutputIndex int    `json:"output_index"`
	Arguments   string `json:"arguments"`
}

// ReasoningSummaryPartPayload carries one summary paragraph opening or
// closing, for the event family the Vercel AI SDK renders thinking from and
// from nothing else.
type ReasoningSummaryPartPayload struct {
	ItemID       string      `json:"item_id"`
	OutputIndex  int         `json:"output_index"`
	SummaryIndex int         `json:"summary_index"`
	Part         SummaryPart `json:"part"`
}

// ReasoningSummaryTextDeltaPayload carries one fragment of a streamed
// summary paragraph, indexed by summary_index rather than content_index:
// the summary array and the reasoning item's own content array are
// separate layers with separate cursors.
type ReasoningSummaryTextDeltaPayload struct {
	ItemID       string `json:"item_id"`
	OutputIndex  int    `json:"output_index"`
	SummaryIndex int    `json:"summary_index"`
	Delta        string `json:"delta"`
}

// ReasoningSummaryTextDonePayload carries the fully assembled summary
// paragraph once it closes.
type ReasoningSummaryTextDonePayload struct {
	ItemID       string `json:"item_id"`
	OutputIndex  int    `json:"output_index"`
	SummaryIndex int    `json:"summary_index"`
	Text         string `json:"text"`
}

// ReasoningTextDeltaPayload carries one fragment of a reasoning item's own
// text, the family Codex reads instead of the summary. It is indexed by
// content_index against ReasoningItem.Content, the same shape a message
// item's own text content uses.
type ReasoningTextDeltaPayload struct {
	ItemID       string `json:"item_id"`
	OutputIndex  int    `json:"output_index"`
	ContentIndex int    `json:"content_index"`
	Delta        string `json:"delta"`
}

// ReasoningTextDonePayload carries the fully assembled reasoning text once
// it closes.
type ReasoningTextDonePayload struct {
	ItemID       string `json:"item_id"`
	OutputIndex  int    `json:"output_index"`
	ContentIndex int    `json:"content_index"`
	Text         string `json:"text"`
}

// ErrorPayload is the terminal error event's payload. Code and Param carry
// no omitempty: both are legitimately null when unset, and a client only
// needs the key present to test that safely, the same contract Response
// applies to its own error, incomplete_details and usage fields.
type ErrorPayload struct {
	Code    *string `json:"code"`
	Message string  `json:"message"`
	Param   *string `json:"param"`
}

// eventPayload is implemented by every payload type this package declares.
// It exists so a future payload can be found by TestPayloadStructListIsSelfExtending
// even if it is declared in a different file than this one, or given a name
// that does not end in "Payload": that test's whole-package scan looks for
// this method, not just the naming convention, so a payload only has to
// satisfy one of the two to be caught as unregistered coverage.
type eventPayload interface {
	isEventPayload()
}

func (ResponseSnapshotPayload) isEventPayload()           {}
func (OutputItemPayload) isEventPayload()                 {}
func (ContentPartPayload) isEventPayload()                {}
func (OutputTextDeltaPayload) isEventPayload()            {}
func (OutputTextDonePayload) isEventPayload()             {}
func (FunctionCallArgumentsDeltaPayload) isEventPayload() {}
func (FunctionCallArgumentsDonePayload) isEventPayload()  {}
func (ReasoningSummaryPartPayload) isEventPayload()       {}
func (ReasoningSummaryTextDeltaPayload) isEventPayload()  {}
func (ReasoningSummaryTextDonePayload) isEventPayload()   {}
func (ReasoningTextDeltaPayload) isEventPayload()         {}
func (ReasoningTextDonePayload) isEventPayload()          {}
func (ErrorPayload) isEventPayload()                      {}
