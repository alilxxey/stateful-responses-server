package translate

import (
	"encoding/json"
	"time"
)

// Status is the lifecycle state carried on the wire in Response.Status. The
// set is closed and mirrors store.Status; a background-work caller depends
// on StatusQueued to tell "not started" apart from "running".
const (
	StatusQueued     = "queued"
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
	StatusIncomplete = "incomplete"
	StatusFailed     = "failed"
	StatusCancelled  = "cancelled"
)

// Finish reasons as reported by the /v1/chat/completions upstream. Only these
// four are ever mapped into a Responses status; an unrecognised one is
// treated the same as the empty string (see StatusFromFinishReason).
const (
	FinishStop          = "stop"
	FinishLength        = "length"
	FinishToolCalls     = "tool_calls"
	FinishContentFilter = "content_filter"
)

// IncompleteDetails.Reason values. MaxOutputTokens is the one that matters
// most: it is what a finish_reason of "length" becomes, and it is the
// reason a client checks to decide whether to resubmit with a higher cap.
const (
	IncompleteReasonMaxOutputTokens = "max_output_tokens"
	IncompleteReasonContentFilter   = "content_filter"
)

// Code* is the HTTP error-envelope vocabulary: the value internal/api's own
// error responses (a 400, a 401, a 404, ...) carry on ErrorBody.Code. It is
// a DIFFERENT, wider vocabulary than ResponseError.Code below - the real
// Responses API validates the two fields against separate enums, and only
// CodeServerError and CodeRateLimitExceeded are members of both. Referenced
// from internal/api rather than redeclared there, so the envelope
// vocabulary is defined once, here.
const (
	CodeInvalidRequest    = "invalid_request_error"
	CodeInvalidAPIKey     = "invalid_api_key"
	CodeNotFound          = "not_found"
	CodeRateLimitExceeded = "rate_limit_exceeded"
	CodeServerError       = "server_error"
)

// ResponseError is the terminal error object on a failed response. Code
// must only ever be one of the two values NewResponseError can produce -
// this type never invents a code of its own, only carries one through - not
// the wider Code* set above, which shares a name with two of these values
// but is a genuinely different, more permissive enum meant for a different
// field (see NewResponseError's own doc comment).
type ResponseError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// NewResponseError is the ONE place a *ResponseError is built from a raw,
// caller-classified code (an upstream failure's own Code, or one of this
// package's own HTTP envelope Code* constants): every caller must go
// through here rather than writing &ResponseError{Code: rawCode, ...}
// directly, so the narrowing rule lives in one function instead of being
// repeated, and possibly forgotten, at each call site.
//
// The real Responses API validates Response.error.code as its own closed
// Literal - server_error, rate_limit_exceeded, invalid_prompt, and roughly
// twenty more, every other one naming an image- or vector-store-specific
// failure mode this text-only service can never produce. The HTTP
// error-envelope vocabulary this package's own Code* constants model
// (invalid_request_error, invalid_api_key, not_found, ...) is a WIDER,
// separate enum for a different field, and three of its five members are
// not legal here at all: stamping one of them onto ResponseError.Code puts
// an upstream 400/401/403/404 on the wire as a value the SDK's own strict
// model rejects outright, which is off-enum specifically because it was
// carried over from the wrong vocabulary, not because this layer invented
// anything.
//
// rawCode passes through unchanged only when it already names
// CodeRateLimitExceeded, a real member of both enums; every other rawCode -
// including every envelope-only code above - collapses to CodeServerError,
// the one member that always fits "something kept this turn from
// completing" without asserting a classification the narrower enum has no
// room to express.
func NewResponseError(rawCode, message string) *ResponseError {
	code := CodeServerError
	if rawCode == CodeRateLimitExceeded {
		code = CodeRateLimitExceeded
	}
	return &ResponseError{Code: code, Message: message}
}

// IncompleteDetails explains why a response stopped short of completion.
type IncompleteDetails struct {
	Reason string `json:"reason"`
}

// ConversationRef is the minimal echo of a conversation a response belongs
// to.
type ConversationRef struct {
	ID string `json:"id"`
}

// ReasoningConfig carries the reasoning parameters, both as the caller sent
// them on the request and as they are echoed back on the response object.
type ReasoningConfig struct {
	Effort  *string `json:"effort,omitempty"`
	Summary *string `json:"summary,omitempty"`
}

// InputTokensDetails is the nested breakdown of Usage.InputTokens.
type InputTokensDetails struct {
	CachedTokens int `json:"cached_tokens"`
}

// OutputTokensDetails is the nested breakdown of Usage.OutputTokens.
type OutputTokensDetails struct {
	ReasoningTokens int `json:"reasoning_tokens"`
}

// Usage is the Responses API usage object. Every field, including both
// nested detail objects, carries no omitempty: a widely used client
// dereferences input_tokens_details and output_tokens_details
// unconditionally and throws mid-stream if either is missing, so a
// legitimate zero must still serialise as a real number and a real nested
// object rather than be dropped.
type Usage struct {
	InputTokens         int                 `json:"input_tokens"`
	InputTokensDetails  InputTokensDetails  `json:"input_tokens_details"`
	OutputTokens        int                 `json:"output_tokens"`
	OutputTokensDetails OutputTokensDetails `json:"output_tokens_details"`
	TotalTokens         int                 `json:"total_tokens"`
}

// UsageFromChat renders the Responses usage shape from whatever the
// /v1/chat/completions upstream carried, including no usage object at all. The
// result is never nil and never has a nil nested details object.
func UsageFromChat(u *ChatUsage) *Usage {
	usage := &Usage{}
	if u == nil {
		return usage
	}

	usage.InputTokens = u.PromptTokens
	usage.OutputTokens = u.CompletionTokens
	usage.TotalTokens = u.TotalTokens
	if usage.TotalTokens == 0 {
		usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	}
	if u.PromptTokensDetails != nil {
		usage.InputTokensDetails.CachedTokens = u.PromptTokensDetails.CachedTokens
	}
	if u.CompletionTokensDetails != nil {
		usage.OutputTokensDetails.ReasoningTokens = u.CompletionTokensDetails.ReasoningTokens
	}
	return usage
}

// ResponseRequest is the client's create-a-response request body. Anything
// this layer does not interpret is kept as raw bytes rather than decoded
// and re-encoded, so an unmodelled shape round-trips instead of being
// silently reinterpreted, reordered or dropped.
type ResponseRequest struct {
	Model              string           `json:"model"`
	Input              json.RawMessage  `json:"input"`
	Instructions       *string          `json:"instructions,omitempty"`
	PreviousResponseID *string          `json:"previous_response_id,omitempty"`
	Conversation       json.RawMessage  `json:"conversation,omitempty"`
	Store              *bool            `json:"store,omitempty"`
	Stream             bool             `json:"stream,omitempty"`
	Background         bool             `json:"background,omitempty"`
	Include            []string         `json:"include,omitempty"`
	MaxOutputTokens    *int             `json:"max_output_tokens,omitempty"`
	Metadata           json.RawMessage  `json:"metadata,omitempty"`
	ParallelToolCalls  *bool            `json:"parallel_tool_calls,omitempty"`
	Reasoning          *ReasoningConfig `json:"reasoning,omitempty"`
	Temperature        *float64         `json:"temperature,omitempty"`
	TopP               *float64         `json:"top_p,omitempty"`
	ToolChoice         json.RawMessage  `json:"tool_choice,omitempty"`
	ToolsRaw           json.RawMessage  `json:"tools,omitempty"`
	Truncation         *string          `json:"truncation,omitempty"`
	User               *string          `json:"user,omitempty"`
	Text               json.RawMessage  `json:"text,omitempty"`
	ChatTemplateKwargs json.RawMessage  `json:"chat_template_kwargs,omitempty"`
}

// Stateful reports whether this turn should be persisted. store defaults to
// true on the wire: only an explicit "store": false opts a turn out.
func (r *ResponseRequest) Stateful() bool {
	return r.Store == nil || *r.Store
}

// IncludeReasoningEncryptedContent is the one member of the Responses API's
// include enum this service acts on: a client naming it is asking for a
// sealed token on every reasoning output item that carries real text (see
// internal/sealed and internal/api's own wiring). Every other include value
// a real client might send is accepted and simply has no effect, the same
// as an operator who never configured a seal key at all — refusing the
// whole request over an optional field this build does not act on would
// break a client that merely asked for something extra it can live
// without.
const IncludeReasoningEncryptedContent = "reasoning.encrypted_content"

// WantsReasoningEncryptedContent reports whether the client's own include
// list named IncludeReasoningEncryptedContent. It says nothing about
// whether sealing will actually happen: that also needs a configured
// sealer, a decision this package has no way to make since it never
// touches configuration or cryptography (see translate.go's own doc
// comment) — the caller that does hold both answers combines them.
func (r *ResponseRequest) WantsReasoningEncryptedContent() bool {
	for _, v := range r.Include {
		if v == IncludeReasoningEncryptedContent {
			return true
		}
	}
	return false
}

// Response is the OpenAI Responses API response object: what a create,
// retrieve, or the terminal event of a stream carries in full.
//
// omitempty is deliberately left off output, error, incomplete_details,
// usage, tools, metadata, store and parallel_tool_calls: these are the
// fields real clients dereference unconditionally, so a missing key (as
// opposed to an explicit null, empty array or false) is a client-side
// crash rather than a graceful "not present". error, incomplete_details and
// usage are legitimately null when absent, a client only needs the key
// present to safely check that; output, tools and metadata are iterated or
// read as a plain object directly, with no nil check at all, so
// MarshalJSON below additionally guarantees those three are never null.
type Response struct {
	ID                 string             `json:"id"`
	Object             string             `json:"object"`
	CreatedAt          int64              `json:"created_at"`
	Status             string             `json:"status"`
	Background         bool               `json:"background,omitempty"`
	Error              *ResponseError     `json:"error"`
	IncompleteDetails  *IncompleteDetails `json:"incomplete_details"`
	Instructions       *string            `json:"instructions,omitempty"`
	MaxOutputTokens    *int               `json:"max_output_tokens,omitempty"`
	Model              string             `json:"model"`
	Output             []Item             `json:"output"`
	ParallelToolCalls  bool               `json:"parallel_tool_calls"`
	PreviousResponseID *string            `json:"previous_response_id,omitempty"`
	Conversation       *ConversationRef   `json:"conversation,omitempty"`
	Reasoning          *ReasoningConfig   `json:"reasoning,omitempty"`
	Store              bool               `json:"store"`
	Temperature        *float64           `json:"temperature,omitempty"`
	Text               json.RawMessage    `json:"text,omitempty"`
	ToolChoice         json.RawMessage    `json:"tool_choice,omitempty"`
	ToolsRaw           json.RawMessage    `json:"tools"`
	TopP               *float64           `json:"top_p,omitempty"`
	Truncation         *string            `json:"truncation,omitempty"`
	Usage              *Usage             `json:"usage"`
	User               *string            `json:"user,omitempty"`
	Metadata           json.RawMessage    `json:"metadata"`
}

// MarshalJSON repairs the empty-collection contract that plain struct tags
// cannot express: a client iterates response.output and response.tools
// directly and reads response.metadata as a plain object, none of them
// behind a nil check, so a Response left at (or reset to) its Go zero value
// must still encode [] and {} rather than null for these three.
func (r Response) MarshalJSON() ([]byte, error) {
	type alias Response
	out := alias(r)
	if out.Output == nil {
		out.Output = []Item{}
	}
	if len(out.ToolsRaw) == 0 {
		out.ToolsRaw = json.RawMessage("[]")
	}
	if len(out.Metadata) == 0 {
		out.Metadata = json.RawMessage("{}")
	}
	return json.Marshal(out)
}

// unixSeconds renders a Go time as the Unix-seconds integer the wire format
// uses. A zero time returns 0 rather than the large negative value
// time.Time{}.Unix() would otherwise produce (year 1, not epoch): 0 is an
// obviously wrong timestamp, which makes a caller that forgot to stamp a
// time visible instead of merely implausible.
func unixSeconds(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}
