package translate

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// BuildOptions carries everything BuildChatRequest needs to assemble the
// /v1/chat/completions request that goes upstream. Messages and ToolsRaw are
// taken as given rather than derived from Request here: by the time this
// runs, Messages is already the renderer's output and ToolsRaw is whatever
// the caller decided the live tool set is, and neither decision belongs to
// this file. Model and Stream are likewise passed in explicitly rather than
// read off Request: this function copies them verbatim either way, so
// taking them as plain fields keeps that guarantee visible at every call
// site instead of resting on "and BuildChatRequest also happens not to
// override Request.Model".
type BuildOptions struct {
	Request  *ResponseRequest
	Messages []ChatMessage
	ToolsRaw json.RawMessage
	Model    string
	Stream   bool
}

// BuildChatRequest assembles the /v1/chat/completions request this service
// sends upstream from a Responses request plus its already-rendered
// history.
//
// Every ResponseRequest field falls into one of three buckets, and which
// bucket is deliberate, not an oversight:
//   - Copied through as-is: MaxOutputTokens, Reasoning.Effort,
//     ChatTemplateKwargs, ToolChoice, Temperature, TopP, ParallelToolCalls,
//     User, and text.format (see textFormat). ChatTemplateKwargs and
//     ToolChoice are forwarded as the caller's exact bytes, never decoded
//     into a Go value and re-encoded, for the same reason ToolsRaw is: a
//     map round trip can reorder keys or reformat a number, and
//     chat_template_kwargs in particular is known to change model
//     behaviour, so its bytes must reach the engine exactly as sent.
//     Temperature, TopP, ParallelToolCalls and User are real
//     /v1/chat/completions parameters, not Responses-only bookkeeping: the
//     response object this service later builds echoes whatever the
//     caller asked for on these regardless of whether generation ever saw
//     them, so silently dropping them here would leave a response
//     asserting a value that was never actually applied upstream.
//   - Already spent before this call: Input and Instructions are the
//     source material the history renderer already turned into Messages;
//     forwarding them again here would resend the same content under a
//     field /v1/chat/completions does not have.
//   - Responses-API bookkeeping with no /v1/chat/completions meaning:
//     PreviousResponseID, Conversation, Store and Background describe how
//     THIS service threads and persists a turn, not anything about the
//     model call itself; Metadata and Truncation are Responses-object
//     concepts (arbitrary tags on the stored response, and an
//     API-managed context-truncation strategy) that /v1/chat/completions has
//     no field for. Include controls what this service attaches to its
//     OWN output items after the model has already answered (see
//     ResponseRequest.WantsReasoningEncryptedContent) and has no upstream
//     counterpart either. None of these belong in the request that
//     reaches the model.
//
// Model and Stream come from opts, copied verbatim: this function does not
// consult opts.Request for either, so it can never end up silently routing
// or rewriting the model a caller asked for.
func BuildChatRequest(opts BuildOptions) (*ChatRequest, error) {
	if opts.Model == "" {
		return nil, fmt.Errorf("translate: build chat request: model is required")
	}

	messages := opts.Messages
	if messages == nil {
		messages = []ChatMessage{}
	}

	req := &ChatRequest{
		Model:    opts.Model,
		Messages: messages,
		// Stream carries no omitempty on ChatRequest for exactly this
		// reason: a request whose stream field is absent or null is
		// rejected outright by the upstream, so this assignment (a plain
		// bool, always present on the wire) is what keeps every built
		// request valid regardless of which way opts.Stream goes.
		Stream: opts.Stream,
		// Tools is opts.ToolsRaw untouched. Their array order, and the key
		// order inside each tool, reach the rendered prompt; the router in
		// front of the engine keys its cache on that same prompt, so
		// reordering so much as one key here would land the request on a
		// worker whose cached prefix no longer matches.
		Tools: opts.ToolsRaw,
	}

	if opts.Stream {
		// A completed response with no numeric usage crashes a widely
		// deployed client mid-stream, and the upstream only reports usage
		// on the final streamed chunk if asked to; without this, a
		// streaming call would silently never carry the numbers a
		// non-streaming call gets for free.
		req.StreamOptions = &StreamOptions{IncludeUsage: true}
	}

	if opts.Request != nil {
		req.MaxCompletionTokens = opts.Request.MaxOutputTokens
		if opts.Request.Reasoning != nil {
			req.ReasoningEffort = opts.Request.Reasoning.Effort
		}
		req.ChatTemplateKwargs = opts.Request.ChatTemplateKwargs
		req.ToolChoice = opts.Request.ToolChoice
		// Pointers copied directly, never dereferenced and reassigned: a
		// nil pointer (never sent) must stay nil (omitted on the wire) and
		// a non-nil pointer to a zero value (Temperature: 0, User: "",
		// ParallelToolCalls: false — all legitimate, explicit choices) must
		// stay non-nil, so it is still sent as that literal zero rather
		// than collapsing into the same wire shape as "never sent".
		req.Temperature = opts.Request.Temperature
		req.TopP = opts.Request.TopP
		req.ParallelToolCalls = opts.Request.ParallelToolCalls
		req.User = opts.Request.User
		if format, ok := textFormat(opts.Request.Text); ok {
			req.ResponseFormat = format
		}
	}

	return req, nil
}

// textFormat pulls the format object out of a Responses text field
// (`{"format": {...}, ...}`) so BuildChatRequest can relocate it onto
// response_format, the /v1/chat/completions field for the same concept. Only
// the field is relocated; its own bytes are returned exactly as decoded,
// never re-marshalled from a rebuilt value, so key order inside the format
// object survives. A missing, empty or non-object text field reports false
// rather than a zero value that could be mistaken for an explicit
// response_format the caller never sent.
func textFormat(text json.RawMessage) (json.RawMessage, bool) {
	if len(text) == 0 {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(text, &fields); err != nil {
		return nil, false
	}
	format, ok := fields["format"]
	if !ok || len(format) == 0 {
		return nil, false
	}
	return format, true
}

// MarshalChatRequest is the wire encoding of the request BuildChatRequest
// produces: the exact bytes sent upstream.
func MarshalChatRequest(req *ChatRequest) ([]byte, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("translate: marshal chat request: %w", err)
	}
	return data, nil
}

// StripInput returns a Responses create-request body with its input key
// removed and every other key left exactly as the caller sent it: same
// order, same value bytes, right down to number formatting and nested key
// order. It exists because responses.request_raw stores the caller's
// request for later inspection, and input is routinely the single largest
// field in that body (a client's entire replayed history); storing it a
// second time, on top of the items it was already parsed into, wastes
// space for no one who ever reads request_raw to answer "what did input
// contain", which the parsed items already answer.
//
// Every remaining value is captured as json.RawMessage, never decoded into
// a typed Go value at all, so nothing here ever gets the chance to
// reformat a number or reorder a nested object's keys in the first place;
// this is stricter than merely preserving number precision through a
// number-preserving decode mode, since no decode of the value's contents
// happens at all. Only the object's own keys and delimiters pass through
// dec.Token().
func StripInput(data []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(data))

	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("translate: strip input: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("translate: strip input: body is not a JSON object")
	}

	var out bytes.Buffer
	out.WriteByte('{')
	wroteField := false
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("translate: strip input: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("translate: strip input: object key is not a string")
		}

		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, fmt.Errorf("translate: strip input: %w", err)
		}

		if key == "input" {
			continue
		}

		if wroteField {
			out.WriteByte(',')
		}
		wroteField = true

		keyBytes, err := json.Marshal(key)
		if err != nil {
			return nil, fmt.Errorf("translate: strip input: %w", err)
		}
		out.Write(keyBytes)
		out.WriteByte(':')
		out.Write(bytes.TrimSpace(value))
	}
	out.WriteByte('}')

	// Consumes the closing '}' so the decoder's own state is left
	// consistent; the token itself carries nothing this function needs.
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("translate: strip input: %w", err)
	}

	return out.Bytes(), nil
}
