package fakeupstream

import (
	"encoding/json"
	"net/http"
)

// The eight models Default registers. Every downstream test that needs a
// specific upstream behaviour reaches it by naming one of these, rather
// than by hand-building its own Scenario: a clean answer, a reasoning
// answer, one whose thinking tags happen to straddle a chunk boundary, a
// tool-call turn followed by its answer, an answer cut short by the token
// budget, a connection that dies mid-stream, a call that only succeeds
// after being retried, and a backend that stays down.
const (
	ModelText        = "fake-text"
	ModelReasoning   = "fake-reasoning"
	ModelInlineThink = "fake-inline-think"
	ModelTools       = "fake-tools"
	ModelLength      = "fake-length"
	ModelTruncate    = "fake-truncate"
	ModelFlaky       = "fake-flaky"
	ModelUnavailable = "fake-unavailable"
)

// fixedCreated is the "created" timestamp every scripted chunk and
// completion carries. A fake upstream that varied this per call would make
// nothing else about its output easier to assert on; a fixed value keeps
// two runs of the same scenario byte-for-byte identical.
const fixedCreated = 1755000000

// chunkDelta is the "delta" object one chat.completion.chunk choice
// carries: whichever of these fields is non-empty is what the frame
// contributes to the running message, matching how a real streaming
// chat.completions upstream never sends more than one kind of content in a
// single delta.
type chunkDelta struct {
	Role             string          `json:"role,omitempty"`
	Content          string          `json:"content,omitempty"`
	ReasoningContent string          `json:"reasoning_content,omitempty"`
	ToolCalls        []toolCallDelta `json:"tool_calls,omitempty"`
}

type toolCallDelta struct {
	Index    int            `json:"index"`
	ID       string         `json:"id,omitempty"`
	Type     string         `json:"type,omitempty"`
	Function *functionDelta `json:"function,omitempty"`
}

type functionDelta struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// deltaChunk renders one chat.completion.chunk carrying d as its single
// choice's delta and finish_reason left null — the shape a streaming
// chat.completions upstream sends for every token or tool-call fragment
// before the turn ends.
func deltaChunk(model string, d chunkDelta) string {
	return mustMarshal(map[string]any{
		"id":      "chatcmpl-fake-" + model,
		"object":  "chat.completion.chunk",
		"created": fixedCreated,
		"model":   model,
		"choices": []any{map[string]any{"index": 0, "delta": d, "finish_reason": nil}},
	})
}

// finishChunk renders the chunk that closes a choice: an empty delta and
// the given finish_reason, exactly how chat.completions marks a turn's end
// before the trailing usage frame and the [DONE] sentinel.
func finishChunk(model, reason string) string {
	return mustMarshal(map[string]any{
		"id":      "chatcmpl-fake-" + model,
		"object":  "chat.completion.chunk",
		"created": fixedCreated,
		"model":   model,
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": reason}},
	})
}

// usageChunk renders the trailing chunk a chat.completions upstream sends
// with an empty choices array and the call's token accounting — the last
// real frame before [DONE].
func usageChunk(model string, u usage) string {
	return mustMarshal(map[string]any{
		"id":      "chatcmpl-fake-" + model,
		"object":  "chat.completion.chunk",
		"created": fixedCreated,
		"model":   model,
		"choices": []any{},
		"usage":   u,
	})
}

// completionBody renders one non-streaming chat.completion response: a
// single assistant message carrying content and, when set, reasoning
// content alongside it, with the same usage accounting a streaming call's
// usageChunk carries.
func completionBody(model, content, reasoningContent, finishReason string, u usage) string {
	msg := map[string]any{"role": "assistant", "content": content}
	if reasoningContent != "" {
		msg["reasoning_content"] = reasoningContent
	}
	return mustMarshal(map[string]any{
		"id":      "chatcmpl-fake-" + model,
		"object":  "chat.completion",
		"created": fixedCreated,
		"model":   model,
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finishReason}},
		"usage":   u,
	})
}

// mustMarshal panics on a marshal failure rather than returning one: every
// call site passes a value built from this file's own fixed struct types
// and literals, so a failure here could only mean this file itself is
// broken, not that a caller supplied bad data. Every call site is reached
// only while a Scenario is being built (Register time), never from inside
// ServeHTTP, so this can never panic from within a request handler.
func mustMarshal(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// TextChunk renders one ready-to-write SSE frame — "data: " plus a plain
// content delta plus the blank terminating line — for a caller building
// its own handler by hand instead of registering a Scenario: exactly what
// a test standing up a bespoke stalling or malformed-response fixture
// needs to write a single, realistic content frame without retyping the
// chat.completion.chunk envelope itself.
func TextChunk(content string) string {
	return "data: " + deltaChunk(ModelText, chunkDelta{Content: content}) + "\n\n"
}

// Default returns a Server with all eight named models registered, ready
// to answer for any test that reaches a behaviour by naming a model rather
// than constructing its own Scenario.
func Default() *Server {
	s := New()
	s.Register(ModelText, textScenario())
	s.Register(ModelReasoning, reasoningScenario())
	s.Register(ModelInlineThink, inlineThinkScenario())
	s.Register(ModelTools, toolsScenario())
	s.Register(ModelLength, lengthScenario())
	s.Register(ModelTruncate, truncateScenario())
	s.Register(ModelFlaky, flakyScenario())
	s.Register(ModelUnavailable, unavailableScenario())
	return s
}

// textScenario is the clean, single-turn case every other scenario is a
// variation on: a role delta, one content delta, a stop finish, and a
// trailing usage frame.
func textScenario() Scenario {
	u := usage{PromptTokens: 12, CompletionTokens: 4, TotalTokens: 16}
	return Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(ModelText, chunkDelta{Role: "assistant"}),
			deltaChunk(ModelText, chunkDelta{Content: "Hello"}),
			finishChunk(ModelText, "stop"),
			usageChunk(ModelText, u),
		},
		Completion: completionBody(ModelText, "Hello", "", "stop", u),
	}}}
}

// reasoningScenario carries its thinking in the dedicated
// reasoning_content field, distinct from inlineThinkScenario below, which
// carries the same idea inline inside content instead.
func reasoningScenario() Scenario {
	u := usage{PromptTokens: 20, CompletionTokens: 30, TotalTokens: 50}
	const reasoning = "Considering the request before answering."
	const answer = "Here is the answer."
	return Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(ModelReasoning, chunkDelta{Role: "assistant"}),
			deltaChunk(ModelReasoning, chunkDelta{ReasoningContent: reasoning}),
			deltaChunk(ModelReasoning, chunkDelta{Content: answer}),
			finishChunk(ModelReasoning, "stop"),
			usageChunk(ModelReasoning, u),
		},
		Completion: completionBody(ModelReasoning, answer, reasoning, "stop", u),
	}}}
}

// inlineThinkScenario deliberately splits the literal "<think>" opening tag
// across two separate content deltas — "<thi" then "nk>..." — rather than
// ever sending it whole in one frame. A caller that only reassembles
// content correctly when a tag happens to land inside a single chunk would
// pass against every other scenario here and still be wrong; this is the
// one built specifically to catch that.
func inlineThinkScenario() Scenario {
	u := usage{PromptTokens: 18, CompletionTokens: 26, TotalTokens: 44}
	const full = "<think>weighing the options</think>Final answer."
	return Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(ModelInlineThink, chunkDelta{Role: "assistant"}),
			deltaChunk(ModelInlineThink, chunkDelta{Content: "<thi"}),
			deltaChunk(ModelInlineThink, chunkDelta{Content: "nk>weighing the options</think>Final answer."}),
			finishChunk(ModelInlineThink, "stop"),
			usageChunk(ModelInlineThink, u),
		},
		Completion: completionBody(ModelInlineThink, full, "", "stop", u),
	}}}
}

// toolsScenario is two calls long on purpose: the first turn asks for a
// tool call and stops there (finish_reason "tool_calls"), the second turn
// — a fresh call to the same model, as a real client would make once it
// has the tool's result — answers in plain text (finish_reason "stop").
// Nothing about routing depends on what the second call's own request body
// contains; advancing by call count alone is what a real multi-turn tool
// exchange looks like from a stateless upstream's point of view.
func toolsScenario() Scenario {
	callUsage := usage{PromptTokens: 40, CompletionTokens: 12, TotalTokens: 52}
	answerUsage := usage{PromptTokens: 60, CompletionTokens: 8, TotalTokens: 68}
	const toolName = "get_weather"
	const args = `{"city":"Paris"}`
	const answer = "It is sunny in Paris."

	toolCallCompletion := mustMarshal(map[string]any{
		"id":      "chatcmpl-fake-" + ModelTools,
		"object":  "chat.completion",
		"created": fixedCreated,
		"model":   ModelTools,
		"choices": []any{map[string]any{
			"index": 0,
			"message": map[string]any{
				"role":    "assistant",
				"content": nil,
				"tool_calls": []any{map[string]any{
					"id":       "call_fake_1",
					"type":     "function",
					"function": map[string]any{"name": toolName, "arguments": args},
				}},
			},
			"finish_reason": "tool_calls",
		}},
		"usage": callUsage,
	})

	return Scenario{Steps: []Step{
		{
			Status: http.StatusOK,
			Chunks: []string{
				deltaChunk(ModelTools, chunkDelta{Role: "assistant"}),
				deltaChunk(ModelTools, chunkDelta{ToolCalls: []toolCallDelta{{
					Index: 0, ID: "call_fake_1", Type: "function",
					Function: &functionDelta{Name: toolName, Arguments: `{"city"`},
				}}}),
				deltaChunk(ModelTools, chunkDelta{ToolCalls: []toolCallDelta{{
					Index:    0,
					Function: &functionDelta{Arguments: `:"Paris"}`},
				}}}),
				finishChunk(ModelTools, "tool_calls"),
				usageChunk(ModelTools, callUsage),
			},
			Completion: toolCallCompletion,
		},
		{
			Status: http.StatusOK,
			Chunks: []string{
				deltaChunk(ModelTools, chunkDelta{Role: "assistant"}),
				deltaChunk(ModelTools, chunkDelta{Content: answer}),
				finishChunk(ModelTools, "stop"),
				usageChunk(ModelTools, answerUsage),
			},
			Completion: completionBody(ModelTools, answer, "", "stop", answerUsage),
		},
	}}
}

// lengthScenario ends with finish_reason "length": the token budget ran
// out before the model itself chose to stop, distinct from every other
// scenario's "stop".
func lengthScenario() Scenario {
	u := usage{PromptTokens: 8, CompletionTokens: 64, TotalTokens: 72}
	const content = "This answer runs out of budget before it can finish"
	return Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(ModelLength, chunkDelta{Role: "assistant"}),
			deltaChunk(ModelLength, chunkDelta{Content: content}),
			finishChunk(ModelLength, "length"),
			usageChunk(ModelLength, u),
		},
		Completion: completionBody(ModelLength, content, "", "length", u),
	}}}
}

// truncateScenario sends exactly two frames and then stops the connection
// without ever sending [DONE] — the same wire shape a pod killed mid-reply
// leaves behind. It answers streaming calls only: a backend that dies
// mid-stream has nothing coherent to say to a non-streaming caller either,
// but that shape belongs to a different scenario, not this one.
func truncateScenario() Scenario {
	return Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(ModelTruncate, chunkDelta{Role: "assistant"}),
			deltaChunk(ModelTruncate, chunkDelta{Content: "Connection drops before this reply finishes"}),
		},
		TruncateAfter: 2,
	}}}
}

// flakyScenario fails its first call with a retryable 429 and succeeds on
// the second — and every call after that, since the scenario's last Step
// repeats — modelling a backend that recovers after one transient error.
func flakyScenario() Scenario {
	u := usage{PromptTokens: 10, CompletionTokens: 6, TotalTokens: 16}
	const answer = "Succeeded on retry."
	return Scenario{Steps: []Step{
		{
			Status:     http.StatusTooManyRequests,
			StatusBody: `{"error":{"message":"rate limit exceeded","type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
		},
		{
			Status: http.StatusOK,
			Chunks: []string{
				deltaChunk(ModelFlaky, chunkDelta{Role: "assistant"}),
				deltaChunk(ModelFlaky, chunkDelta{Content: answer}),
				finishChunk(ModelFlaky, "stop"),
				usageChunk(ModelFlaky, u),
			},
			Completion: completionBody(ModelFlaky, answer, "", "stop", u),
		},
	}}
}

// unavailableScenario fails every call, unlike flakyScenario: two identical
// 503 Steps, so the second call is provably still a scripted failure and
// not merely the first one's Step being reused past the scenario's end,
// and every call after that keeps repeating the same 503 too.
func unavailableScenario() Scenario {
	step := Step{
		Status:     http.StatusServiceUnavailable,
		StatusBody: `{"error":{"message":"backend unavailable","type":"server_error","code":"server_error"}}`,
	}
	return Scenario{Steps: []Step{step, step}}
}
