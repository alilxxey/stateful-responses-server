package translate

import "encoding/json"

// StreamOptions requests the final usage-bearing chunk on a streamed
// /v1/chat/completions call.
type StreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// ChatToolFunction is the name/arguments pair inside a tool call.
type ChatToolFunction struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// ChatToolCall is reused for both a settled tool call inside a message and
// a partial fragment inside a streaming delta. Index is only meaningful in
// the latter: it is the key the accumulator merges fragments across chunks
// by, since a streamed call's id and name may each arrive in a different
// chunk than its arguments.
type ChatToolCall struct {
	Index    *int             `json:"index,omitempty"`
	ID       string           `json:"id,omitempty"`
	Type     string           `json:"type,omitempty"`
	Function ChatToolFunction `json:"function"`
}

// ChatMessage is a /v1/chat/completions message, both the shape this service
// sends upstream and the shape a synchronous completion's choice carries
// back.
//
// Field order here is the byte order of the stored prefix: the materialised
// prefix blob and PromptHash are both computed from this exact struct's
// JSON encoding, so reordering these fields moves the cache key of every
// previously stored prefix, not just new ones.
type ChatMessage struct {
	Role             string          `json:"role"`
	Content          json.RawMessage `json:"content,omitempty"`
	ReasoningContent string          `json:"reasoning_content,omitempty"`
	Name             string          `json:"name,omitempty"`
	ToolCalls        []ChatToolCall  `json:"tool_calls,omitempty"`
	ToolCallID       string          `json:"tool_call_id,omitempty"`

	// Reasoning is the alternate spelling of the same thinking field,
	// mirroring ChatDelta.Reasoning: two upstream dialects spell it
	// differently, and a synchronous completion needs to model both exactly
	// like a streamed one already does (see ChatDelta's own doc comment).
	// Appended last, not inserted next to ReasoningContent, so it cannot
	// move any EXISTING field's position in the JSON this struct renders
	// for the stored prefix (see the struct's own byte-order warning
	// above): nothing in this package ever sets this field when RENDERING
	// an outbound message, only when READING one back from a synchronous
	// completion, so omitempty keeps every already-stored prefix byte for
	// byte unchanged.
	Reasoning string `json:"reasoning,omitempty"`
}

// ChatDelta is one streamed fragment of an assistant message.
// ReasoningContent and Reasoning are pointers, not plain strings: the
// accumulator must tell "this chunk carried no reasoning field at all"
// apart from "this chunk carried an empty reasoning fragment", and two
// upstream dialects spell the same field differently, so both are checked.
type ChatDelta struct {
	Role             string         `json:"role,omitempty"`
	Content          string         `json:"content,omitempty"`
	ReasoningContent *string        `json:"reasoning_content,omitempty"`
	Reasoning        *string        `json:"reasoning,omitempty"`
	ToolCalls        []ChatToolCall `json:"tool_calls,omitempty"`
}

// ChatChoice models both the streaming and the synchronous response shape
// on one struct: Delta is populated on a streamed chunk, Message on a
// synchronous completion. Exactly one is set at a time, matching the
// upstream's own contract, which lets one fixture type drive either path in
// a test.
type ChatChoice struct {
	Index        int          `json:"index"`
	Delta        *ChatDelta   `json:"delta,omitempty"`
	Message      *ChatMessage `json:"message,omitempty"`
	FinishReason *string      `json:"finish_reason"`
}

// ChatCompletionTokensDetails is the nested breakdown of
// ChatUsage.CompletionTokens.
type ChatCompletionTokensDetails struct {
	ReasoningTokens int `json:"reasoning_tokens,omitempty"`
}

// ChatPromptTokensDetails is the nested breakdown of ChatUsage.PromptTokens.
type ChatPromptTokensDetails struct {
	CachedTokens int `json:"cached_tokens,omitempty"`
}

// ChatUsage is the /v1/chat/completions usage shape, distinct from the
// Responses Usage type: it names its counters prompt_tokens/
// completion_tokens rather than input_tokens/output_tokens, and every field
// is optional because a chunk mid-stream typically carries none of them at
// all.
type ChatUsage struct {
	PromptTokens            int                          `json:"prompt_tokens,omitempty"`
	CompletionTokens        int                          `json:"completion_tokens,omitempty"`
	TotalTokens             int                          `json:"total_tokens,omitempty"`
	PromptTokensDetails     *ChatPromptTokensDetails     `json:"prompt_tokens_details,omitempty"`
	CompletionTokensDetails *ChatCompletionTokensDetails `json:"completion_tokens_details,omitempty"`
}

// ChatChunk is the /v1/chat/completions response envelope, for both a single
// synchronous completion and one frame of a streamed one.
type ChatChunk struct {
	ID      string       `json:"id,omitempty"`
	Object  string       `json:"object,omitempty"`
	Created int64        `json:"created,omitempty"`
	Model   string       `json:"model,omitempty"`
	Choices []ChatChoice `json:"choices"`
	Usage   *ChatUsage   `json:"usage,omitempty"`
}

// ChatRequest is the /v1/chat/completions request this service sends upstream.
type ChatRequest struct {
	Model    string        `json:"model"`
	Messages []ChatMessage `json:"messages"`

	// Stream carries no omitempty on purpose. A typed upstream schema
	// rejects stream: null and rejects a request with the key missing
	// entirely just the same, since the field has no default; leaving
	// this a plain bool with no omitempty guarantees stream:false or
	// stream:true is always the literal value sent.
	Stream        bool           `json:"stream"`
	StreamOptions *StreamOptions `json:"stream_options,omitempty"`

	MaxCompletionTokens *int    `json:"max_completion_tokens,omitempty"`
	ReasoningEffort     *string `json:"reasoning_effort,omitempty"`

	// Temperature, TopP, ParallelToolCalls and User are all real
	// /v1/chat/completions parameters the client can set on the Responses
	// request; dropping them here would be an active misrepresentation, not
	// merely a missing feature, because the response object built from this
	// same request echoes the caller's requested values back regardless of
	// whether generation ever saw them. omitempty is safe on all four
	// despite that: these are pointers, and encoding/json's omitempty on a
	// pointer field checks nilness, not the pointed-to value, so an
	// explicit zero (Temperature: 0, ParallelToolCalls: false, ...) still
	// serialises as the literal zero while a caller who never set the
	// field at all still omits the key. Only a plain (non-pointer) field
	// with omitempty would conflate "unset" with "explicitly zero"; that
	// distinction is exactly what a zero temperature needs to survive.
	Temperature       *float64 `json:"temperature,omitempty"`
	TopP              *float64 `json:"top_p,omitempty"`
	ParallelToolCalls *bool    `json:"parallel_tool_calls,omitempty"`
	User              *string  `json:"user,omitempty"`

	ToolChoice json.RawMessage `json:"tool_choice,omitempty"`
	Tools      json.RawMessage `json:"tools,omitempty"`

	// ResponseFormat is the Responses request's text.format object,
	// relocated to the field /v1/chat/completions expects for the same
	// concept. Only its position moves; the bytes are never decoded and
	// rebuilt, so a caller-specified schema's key order survives.
	ResponseFormat json.RawMessage `json:"response_format,omitempty"`

	// ChatTemplateKwargs is forwarded byte for byte: it reaches the
	// inference engine's chat template untouched, and decoding it into a
	// Go map and re-encoding would reorder keys and can reformat numbers.
	ChatTemplateKwargs json.RawMessage `json:"chat_template_kwargs,omitempty"`
}
