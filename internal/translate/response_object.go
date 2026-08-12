package translate

import (
	"encoding/json"
	"time"
)

// objectTypeResponse is the constant value of Response.Object on every
// object this file ever builds; the Responses API names the object kind
// itself, it is not derived from anything on AssembleOptions.
const objectTypeResponse = "response"

// # What this file may echo
//
// This is the object that reports the service's OWN behaviour back to the
// client, so it is held to one rule: a field copied from the request may be
// echoed only if the service actually honours it, and a field this service
// drops, ignores or only partially applies must not be reported as applied.
// Getting this backwards tells the client a falsehood it has no way to
// detect - the exact shape whether the field is a sampling parameter never
// forwarded upstream, an instructions block the history renderer silently
// strips after turn one, a truncation strategy this service has never
// implemented, or a reasoning summary verbosity this service never varies.
// Four fields below exist only because a fix round found this rule broken
// for each of them; every remaining echoed field states in echoRequest's own
// doc comment which bucket - genuinely applied, or bookkeeping with no
// applied/not-applied question to get wrong - it falls into, and why.

// responseIDMaxLen mirrors ids.MaxLen locally, the same no-sibling-import
// technique accumulator.go's own toolCallIDMaxLen already uses (see that
// file's reasoningItemPrefix comment): this package has no dependency on
// internal/ids, so the ceiling is a copied literal, pinned against the real
// constant by TestResponseIDMaxLenMatchesIDsPackage rather than trusted by
// inspection.
const responseIDMaxLen = 64

// boundResponseID enforces the wire id ceiling on a response id that arrived
// through AssembleOptions, rather than trusting the caller blindly. The
// measured production defect this ceiling exists to prevent - a 449
// character identifier that a real client's 64 character limit, and later
// its 408 character one, both failed on - reached production through a
// SECOND minting path that never went through ids.Mint's own enforcement
// (see internal/ids's package doc comment: "One implementation on purpose").
// This function is the backstop for exactly that: the last pure boundary
// before an id reaches a client, checking rather than assuming the ceiling
// already holds.
//
// It truncates rather than substitutes a freshly minted replacement, unlike
// accumulator.go's boundedCallID for an oversized upstream call id. The two
// situations differ in a way that makes the same mechanism wrong here:
// boundedCallID mints ONCE, at a call's own open, and the Accumulator caches
// that mint in callState for every later event of the SAME call, so one
// mint is authoritative for that call's whole life. A response id has no
// such shared cache - AssembleOptions.ID is handed fresh to Skeleton and to
// AssembleResponse as two SEPARATE calls into this pure package, for what
// must remain ONE response's one identity throughout a stream. If this
// function minted a fresh replacement per call, an oversized (already
// invalid) input would make Skeleton and the terminal AssembleResponse
// result disagree on the response's own id - a second, worse defect on top
// of the first. Truncation is deterministic: the same oversized input always
// produces the same bounded output, so both calls still agree.
func boundResponseID(id string) string {
	if len(id) > responseIDMaxLen {
		return id[:responseIDMaxLen]
	}
	return id
}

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
	// echoRequest's own doc comment for exactly which of its fields are
	// echoed onto the built object and why; ToolsRaw, Store, Background,
	// ConversationID, PreviousResponseID and InstructionsApplied below are
	// the one bucket deliberately NOT read (or not read unconditionally) off
	// Request even though Request itself carries a same-named or
	// same-shaped field for each.
	Request *ResponseRequest

	// InstructionsApplied reports whether Request.Instructions was actually
	// part of the prompt this turn's generation saw. Instructions render as
	// the leading system message only on a turn whose stored prefix is
	// empty (render.go's AppendMessages: "once prefix is non-empty
	// AppendMessages strips Instructions before rendering, whatever opts
	// carries"), so a client that changes its instructions on turn two of an
	// existing conversation has them silently dropped by the renderer while
	// the raw field is still sitting on Request. Echoing Request.Instructions
	// unconditionally would report an instructions block the model never
	// saw, with nothing on the wire to tell the client so - the same
	// undetectable-lie shape the four sampling parameters had before
	// request.go was fixed to forward them. This package cannot compute
	// "was the prefix empty" itself (it never sees the stored prefix; that
	// lives in a layer this package does not import), so the caller resolves
	// it, the same as Store/Background/ConversationID below.
	InstructionsApplied bool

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
// Every bucket below follows the rule stated above objectTypeResponse: echo
// only what is actually applied, or what carries no applied/not-applied
// question at all.
//
//   - Genuinely applied, forwarded to the upstream chat.completions call by
//     BuildChatRequest (request.go): MaxOutputTokens, Reasoning.Effort
//     (Summary is NOT echoed - see below), ToolChoice, Text's "format"
//     sub-key ONLY (every sibling key, e.g. verbosity, is NOT echoed - see
//     below), and Temperature, TopP, ParallelToolCalls, User. The last four
//     were parsed off the client's request from day one but were NOT
//     forwarded to the upstream call until request.go's BuildChatRequest was
//     fixed to carry them through - see that file's own doc comment on this
//     exact group, and request_test.go's
//     TestBuildChatRequestCopiesTemperatureTopPParallelToolCallsAndUserThrough,
//     TestBuildChatRequestZeroTemperatureFalseParallelToolCallsAndEmptyUserSurvive
//     and TestBuildChatRequestZeroTopPSurvives, which pin that fact for this
//     file to rest on (per CROSS-FILE JUSTIFICATIONS, accumulator.go).
//     Before that fix landed, echoing these four here would have told a
//     client its temperature was honoured while generation silently used the
//     server default - an undetectable lie, worse than omitting the field.
//   - Instructions is applied conditionally, not unconditionally: it is
//     echoed only when opts.InstructionsApplied is true - see that field's
//     own doc comment on AssembleOptions for exactly why Request.Instructions
//     alone is not enough to decide this.
//   - NOT echoed, because this service does not apply them: Reasoning.Summary
//     (the Accumulator mirrors full reasoning text into both the summary and
//     text event families unconditionally - accumulator.go's THE TWO
//     REASONING FAMILIES section - so a client's chosen verbosity is never
//     actually varied by anything this service does, regardless of what
//     value it asks for) and every sibling of Text's "format" key (verbosity
//     and any other key travels no further than this object today - only
//     "format" reaches request.go's textFormat and the upstream
//     response_format). Truncation is dropped entirely, for a sharper
//     reason than either of those two: request.go's own BuildChatRequest doc
//     comment already lists it among the fields with "no chat.completions
//     meaning," because this service implements NO truncation strategy at
//     all - unlike a sampling parameter, where the question is whether the
//     MODEL honoured a value this service forwarded, truncation is this
//     SERVICE's own behaviour to perform or not, and it does not, so
//     reporting the client's requested strategy back would claim a behaviour
//     that no layer, anywhere, ever carries out.
//   - Responses-API bookkeeping with no applied/not-applied question to get
//     wrong: PreviousResponseID, Conversation and Metadata describe how THIS
//     service threads and stores a turn, not anything asserted about
//     generation or about this service's own processing.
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
//
// ToolsRaw and Metadata are defaulted to non-nil HERE, on the Go value, not
// only at the wire (Response.MarshalJSON repairs both regardless): the same
// argument AssembleResponse's own doc comment makes for Output and Usage
// applies identically to these two, and there is no principled reason for
// this file to guarantee it for two collections and not the other two a
// caller might read before anything marshals the object.
//
// Reasoning, Text and Metadata are never simply pointer/slice-aliased onto
// the request's own value: Reasoning and Text are freshly built (they carry
// only the subset actually applied, per the bucket list above, which already
// rules out aliasing the whole request field), and Metadata is defensively
// copied so a caller that later mutates Request.Metadata's backing bytes in
// place cannot retroactively change a Response this function already
// returned.
func echoRequest(opts AssembleOptions) *Response {
	resp := &Response{
		ID:                boundResponseID(opts.ID),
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
		if opts.InstructionsApplied {
			resp.Instructions = req.Instructions
		}
		resp.MaxOutputTokens = req.MaxOutputTokens
		if req.Reasoning != nil && req.Reasoning.Effort != nil {
			resp.Reasoning = &ReasoningConfig{Effort: req.Reasoning.Effort}
		}
		resp.Temperature = req.Temperature
		resp.TopP = req.TopP
		if format, ok := textFormat(req.Text); ok {
			resp.Text = json.RawMessage(`{"format":` + string(format) + `}`)
		}
		resp.ToolChoice = req.ToolChoice
		// Truncation is never assigned: this service implements no
		// truncation strategy, so Response.Truncation stays at its zero
		// value (nil, omitted by its own omitempty tag) regardless of what
		// req.Truncation carries - see this function's own doc comment.
		resp.User = req.User
		if len(req.Metadata) > 0 {
			resp.Metadata = append(json.RawMessage(nil), req.Metadata...)
		}
		if req.ParallelToolCalls != nil {
			resp.ParallelToolCalls = *req.ParallelToolCalls
		}
	}

	if len(resp.ToolsRaw) == 0 {
		resp.ToolsRaw = json.RawMessage("[]")
	}
	if len(resp.Metadata) == 0 {
		resp.Metadata = json.RawMessage("{}")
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
