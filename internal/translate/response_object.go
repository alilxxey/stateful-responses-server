package translate

import (
	"encoding/json"
	"time"
)

// objectTypeResponse is the constant value of Response.Object on every
// object this file ever builds; the Responses API names the object kind
// itself, it is not derived from anything on AssembleOptions.
const objectTypeResponse = "response"

// AssembleOptions carries everything AssembleResponse and Skeleton need to
// build one Response object.
//
// ID and CreatedAt are SUPPLIED, never minted or read off the clock here:
// this package performs no IO and touches no clock (see translate.go's own
// doc comment), and a response's identity is decided exactly once, before
// its first event, by whatever layer owns starting a turn - it must stay
// IDENTICAL across every snapshot of that same response this file goes on to
// build (the in-progress Skeleton, and later the terminal AssembleResponse
// result), so minting or stamping either one fresh per call would hand a
// client two different identities for one turn. ID is expected to already
// respect the wire id ceiling (internal/ids.Mint enforces internal/ids.MaxLen
// itself, by panicking rather than truncating); this package stays a leaf
// with no dependency on internal/ids to mint it, mirroring
// AccumulatorOptions.MintID's own injected-rather-than-called design
// (accumulator.go) for the identical reason: keeping a crypto/rand-backed
// minting authority out of a pure, deterministic translator.
type AssembleOptions struct {
	ID        string
	CreatedAt time.Time
	Model     string

	// Request is the client's original create-a-response body. See
	// AssembleResponse's own doc comment for exactly which of its fields are
	// echoed onto the built object and why; ToolsRaw, Store, Background,
	// ConversationID and PreviousResponseID below are the one bucket
	// deliberately NOT read off Request even though Request itself carries a
	// same-named or same-shaped field for each.
	Request *ResponseRequest

	// ToolsRaw is the LIVE tool set the caller decided for this turn, not
	// necessarily Request.ToolsRaw verbatim - the same split
	// BuildOptions.ToolsRaw already makes in request.go, for the same
	// reason: whatever tools were actually offered to the model is what this
	// object must report, and deciding that set is not this file's job.
	ToolsRaw json.RawMessage

	// Store and Background are the caller's own RESOLVED values, not
	// Request.Store/Request.Background. Request.Store is a three-state
	// pointer whose "is this turn actually persisted" resolution is
	// Request.Stateful()'s job, not this file's, and a background turn's
	// resolved store value can legitimately differ from what the client
	// asked for (the Responses API forces store:true for background work
	// regardless of the client's own store field). Re-deriving either
	// decision here would let this object's own answer drift from whatever
	// the caller that actually persists, or doesn't, the turn decided.
	Store      bool
	Background bool

	// ConversationID is the caller's own resolved conversation id.
	// Request.Conversation is raw, possibly-absent JSON the caller has
	// already parsed or created a row for; this file has no business
	// reinterpreting it, only rendering the id it is given. Empty means no
	// conversation, and Response.Conversation is left nil for it rather than
	// a ConversationRef with an empty id.
	ConversationID string

	// PreviousResponseID mirrors Request.PreviousResponseID as its own field
	// for the same reason Store/Background are: the caller may have
	// resolved or validated it, and this file must not re-derive that
	// decision from Request on its own.
	PreviousResponseID *string

	// Output, Usage, Status, Error and Incomplete are this turn's OUTCOME:
	// what actually happened, as opposed to every field above, which is what
	// was ASKED for. AssembleResponse alone reads these five; Skeleton
	// deliberately ignores all of them, since an in-progress snapshot has no
	// outcome yet - see Skeleton's own doc comment.
	Output     []Item
	Usage      *Usage
	Status     string
	Error      *ResponseError
	Incomplete *IncompleteDetails
}

// echoRequest builds the request-echoing portion of a Response that
// AssembleResponse and Skeleton share verbatim: every field EXCEPT the five
// outcome fields (Status, Output, Usage, Error, IncompleteDetails), which
// mean genuinely different things at the two moments those two callers build
// a Response for - see their own doc comments. Kept as one function rather
// than two copies of the same field list so the two can never drift out of
// step with each other on what "echo the request" means.
//
// # What is echoed, bucketed by why
//
//   - Genuinely applied, forwarded to the upstream chat.completions call by
//     BuildChatRequest (request.go): Instructions (spent already by the time
//     this runs, by whatever rendered history - kept here only for the
//     client's own record, mirroring render.go's own note that instructions
//     belong to turn one, not a re-render), MaxOutputTokens, the whole
//     Reasoning object (its Effort field is what request.go actually
//     forwards; Summary has no chat.completions analogue and is echoed as
//     the client's own declared choice, the same as Truncation below),
//     ToolChoice, Text (its "format" sub-key specifically reaches the
//     upstream via request.go's textFormat) and Temperature, TopP,
//     ParallelToolCalls, User. The last four are the one gap this function
//     must get right: they were parsed off the client's request from day
//     one but were NOT forwarded to the upstream call until request.go's
//     BuildChatRequest was fixed to carry them through - see that file's own
//     doc comment on this exact group, and
//     request_test.go's TestBuildChatRequestCopiesTemperatureTopPParallelToolCallsAndUserThrough,
//     TestBuildChatRequestZeroTemperatureFalseParallelToolCallsAndEmptyUserSurvive
//     and TestBuildChatRequestZeroTopPSurvives, which pin that fact for this
//     file to rest on (per CROSS-FILE JUSTIFICATIONS, accumulator.go).
//     Before that fix landed, echoing these four here would have told a
//     client its temperature was honoured while generation silently used the
//     server default - an undetectable lie, worse than omitting the field.
//     Now that they are genuinely forwarded, omitting them would itself be
//     the lie: a client that set them would see its own request reflected
//     as though it had never set anything.
//   - Responses-API bookkeeping with no chat.completions meaning of its own:
//     PreviousResponseID, Conversation and Metadata describe how THIS
//     service threads and stores a turn, not anything asserted about
//     generation, so there is no "was it applied" question to get wrong by
//     echoing them. Truncation is the same: an API-managed context strategy
//     the client asked for, not a sampling parameter whose truth generation
//     could contradict.
//   - Deliberately NOT read off Request at all: ToolsRaw, Store and
//     Background come from their own AssembleOptions fields instead - see
//     that struct's own doc comment for why the caller's resolved values,
//     not the client's raw ask, belong here.
//
// ParallelToolCalls defaults to true when the client never set it:
// Request.ParallelToolCalls is nil in that case, and true is both what the
// upstream request implicitly uses (request.go never sends the key at all
// when the pointer is nil, and the upstream's own documented default is
// true) and the value Response's own doc comment requires be a concrete
// boolean rather than an omitted key.
func echoRequest(opts AssembleOptions) *Response {
	resp := &Response{
		ID:                opts.ID,
		Object:            objectTypeResponse,
		CreatedAt:         unixSeconds(opts.CreatedAt),
		Model:             opts.Model,
		Background:        opts.Background,
		Store:             opts.Store,
		ToolsRaw:          opts.ToolsRaw,
		ParallelToolCalls: true,
	}

	if opts.ConversationID != "" {
		resp.Conversation = &ConversationRef{ID: opts.ConversationID}
	}
	resp.PreviousResponseID = opts.PreviousResponseID

	if req := opts.Request; req != nil {
		resp.Instructions = req.Instructions
		resp.MaxOutputTokens = req.MaxOutputTokens
		resp.Reasoning = req.Reasoning
		resp.Temperature = req.Temperature
		resp.TopP = req.TopP
		resp.Text = req.Text
		resp.ToolChoice = req.ToolChoice
		resp.Truncation = req.Truncation
		resp.User = req.User
		resp.Metadata = req.Metadata
		if req.ParallelToolCalls != nil {
			resp.ParallelToolCalls = *req.ParallelToolCalls
		}
	}

	return resp
}

// defaultFailureError is stamped on a failed response whose caller supplied
// no error object of its own. TranslateCompletion's own CompletionResult
// (completion.go) is exactly this shape today: it reports StatusFailed for a
// malformed upstream body (see that function's "Malformed input" section)
// but carries no error field at all to explain why, so any caller building
// AssembleOptions straight from a CompletionResult can only ever pass
// Error: nil alongside Status: StatusFailed. A client that dereferences
// response.error the same way it dereferences usage's nested details (see
// AssembleResponse's own Usage note) would see null on a status the wire
// format documents as always carrying a real one, so this file - the last
// place a Response is assembled before it reaches the wire - invents one
// rather than letting that combination ship silently. CodeServerError, not a
// new string: error.code is a closed enum this layer must never invent a
// member of (see ResponseError's own doc comment), and "the upstream did not
// return a usable reply" is a server-side failure from the client's
// perspective, not a malformed request, an auth problem, a missing resource
// or a rate limit - the other four members of the set.
var defaultFailureError = &ResponseError{
	Code:    CodeServerError,
	Message: "the upstream did not return a usable response",
}

// AssembleResponse builds the Response object for one finished (or failing)
// turn: the object a create or retrieve call returns, and the payload every
// terminal stream event (see TerminalEvent) carries. Request-parameter
// echoing is documented on echoRequest, which this function shares with
// Skeleton verbatim; this comment covers only the five OUTCOME fields that
// are this function's own.
//
// Output is never left nil: a caller-supplied nil (or a turn with nothing to
// say) still becomes a real, empty slice here, on the Go value itself, not
// only on the wire. Response.MarshalJSON repairs a nil Output for the wire
// regardless of what this function does, but a caller that reads
// resp.Output before anything marshals it deserves the identical non-nil
// guarantee - the same argument NewOutputText's own doc comment (types_items.go)
// makes for ContentPart.Annotations.
//
// Usage is never left nil either, defaulting to UsageFromChat(nil) - a real,
// fully-shaped zero object, never a bare nil - exactly like
// TranslateCompletion's own CompletionResult already guarantees on the
// upstream side of this package (completion.go): a widely deployed client
// dereferences usage.input_tokens_details and usage.output_tokens_details
// unconditionally and throws mid-stream if either is absent, so null usage
// on a response this function builds cannot happen, whatever the caller
// passed in.
//
// Error is stamped from opts.Error when the caller supplied one; when the
// status is StatusFailed and the caller did not, defaultFailureError is
// stamped instead - see that variable's own doc comment for the gap this
// closes. Every other status leaves a nil opts.Error as nil: inventing an
// error object for a turn that did not fail would be exactly the same class
// of falsehood this file exists to prevent elsewhere, pointed the other way.
func AssembleResponse(opts AssembleOptions) *Response {
	resp := echoRequest(opts)

	resp.Status = opts.Status
	resp.Output = opts.Output
	if resp.Output == nil {
		resp.Output = []Item{}
	}
	resp.Usage = opts.Usage
	if resp.Usage == nil {
		resp.Usage = UsageFromChat(nil)
	}
	resp.Error = opts.Error
	if resp.Status == StatusFailed && resp.Error == nil {
		resp.Error = defaultFailureError
	}
	resp.IncompleteDetails = opts.Incomplete

	return resp
}

// Skeleton builds the Response object for a stream's opening snapshot: the
// payload response.created and response.in_progress both carry (see
// ResponseSnapshotPayload's own doc comment in types_events.go - a client
// re-renders its whole view of the response from this same field on every
// one of those events, this one included). It shares echoRequest with
// AssembleResponse - the exact same request-echoing rules apply, so the two
// can never disagree about what the client asked for - but forces the five
// OUTCOME fields to their genuinely-unknown-yet state rather than reading
// opts.Status/Output/Usage/Error/Incomplete at all: status is always
// in_progress, output is an empty (never nil) slice because nothing has
// streamed yet, and usage, error and incomplete_details are all null because
// none of them is knowable before the turn finishes. This is the one place
// this file's own Usage guarantee deliberately does NOT apply: usage is
// mandatory on a COMPLETED response (see AssembleResponse's own doc
// comment), not on one that has not run yet, and a real numeric usage
// object on a Skeleton would be a bigger lie than a null one - it would
// claim token counts for generation that has not happened.
func Skeleton(opts AssembleOptions) *Response {
	resp := echoRequest(opts)
	resp.Status = StatusInProgress
	resp.Output = []Item{}
	resp.Usage = nil
	resp.Error = nil
	resp.IncompleteDetails = nil
	return resp
}

// StatusFromFinishReason maps a chat.completions finish_reason onto this
// service's own Status/IncompleteDetails pair. Only FinishLength and
// FinishContentFilter ever produce StatusIncomplete; every other input,
// including FinishStop, FinishToolCalls, the empty string and any string
// this table does not recognise at all, maps to StatusCompleted with a nil
// IncompleteDetails - the FinishReason constants' own doc comment
// (types_response.go) already states this rule ("an unrecognised one is
// treated the same as the empty string"); this function is that rule's one
// implementation, not a second, independently-argued copy of it.
//
// This is deliberately a DIFFERENT table from the one Accumulator.Close uses
// for an individual ITEM's own status (accumulator.go's CLOSING THE STREAM
// section): an item is only ever incomplete on FinishLength there, with
// content_filter folded into "every other case," because closing an item
// mid-turn is about whether THAT item was cut off mid-output. This function
// answers a coarser question about the RESPONSE as a whole, where
// content_filter is its own, client-visible reason distinct from hitting the
// token cap. The two tables intentionally disagree on that one input;
// neither is a bug in the other.
func StatusFromFinishReason(reason string) (string, *IncompleteDetails) {
	switch reason {
	case FinishLength:
		return StatusIncomplete, &IncompleteDetails{Reason: IncompleteReasonMaxOutputTokens}
	case FinishContentFilter:
		return StatusIncomplete, &IncompleteDetails{Reason: IncompleteReasonContentFilter}
	default:
		return StatusCompleted, nil
	}
}

// TerminalEventType maps a Response's own Status onto the SSE event type its
// terminal frame must carry. Only StatusCompleted, StatusIncomplete and
// StatusFailed have a dedicated terminator in this API (types_events.go);
// every other status - StatusQueued, StatusInProgress and StatusCancelled
// (none of which a stream should still be reporting once it reaches its
// last frame), and any string this table does not recognise at all - maps to
// EventResponseFailed. This is a deliberate fail-closed default, not an
// omission: a stream that ends without emitting one of the three real
// terminators is already a hard client error (see ResponseSnapshotPayload's
// own doc comment in types_events.go - a client re-renders its whole view
// from the terminal event's own type), and reporting it as response.failed
// is the one choice among the three that does not additionally claim the
// turn succeeded or merely fell short of completing.
func TerminalEventType(status string) string {
	switch status {
	case StatusCompleted:
		return EventResponseCompleted
	case StatusIncomplete:
		return EventResponseIncomplete
	case StatusFailed:
		return EventResponseFailed
	default:
		return EventResponseFailed
	}
}

// TerminalEvent wraps response in the ResponseSnapshotPayload its own
// Status-derived terminator event carries. It is the one place this package
// couples "what event type is this" to "what response does it describe";
// TerminalEventType alone is what a caller building a terminator event some
// other way (or merely inspecting what type a status would produce) should
// reach for instead.
func TerminalEvent(response *Response) Event {
	return Event{Type: TerminalEventType(response.Status), Payload: ResponseSnapshotPayload{Response: response}}
}
