package fakeupstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// newFakeHTTPServer wraps srv in a real listening httptest.Server, closed
// automatically when t ends, so every test in this file exercises the same
// real net/http round trip a production caller would: nothing here talks
// to *Server directly through ServeHTTP as a bare function call.
func newFakeHTTPServer(t *testing.T, srv *Server) *httptest.Server {
	t.Helper()
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	return hs
}

// chatBody builds the minimal request body a real chat.completions caller
// sends: this fake routes and records purely on "model" and "stream", so
// that is all a test needs to control, plus one message so the body still
// looks like a real request in Requests().Body.
func chatBody(model string, stream bool) []byte {
	b, err := json.Marshal(map[string]any{
		"model":    model,
		"stream":   stream,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// rawPost issues one POST against hs's chat.completions endpoint outside
// of upstream.Client entirely, so a test can inspect the literal response
// headers and bytes upstream.Client would otherwise parse away.
func rawPost(t *testing.T, hs *httptest.Server, model string, stream bool, bearer string) (status int, header http.Header, body string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, hs.URL+"/chat/completions", bytes.NewReader(chatBody(model, stream)))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, resp.Header, string(got)
}

// newUpstreamClient builds a real internal/upstream.Client against hs, the
// same package the api layer and both SDK suites actually use, so tests
// that call it prove this fake works for its intended consumer rather than
// only for a bespoke test-only HTTP call.
func newUpstreamClient(t *testing.T, hs *httptest.Server, mutate func(*upstream.Options)) *upstream.Client {
	t.Helper()
	opts := upstream.Options{
		BaseURL:    hs.URL,
		MaxRetries: 0,
		Timeout:    5 * time.Second,
	}
	if mutate != nil {
		mutate(&opts)
	}
	c, err := upstream.New(opts)
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// wireChunk decodes just enough of one chat.completion.chunk frame for
// these tests to check the fields the fake claims to control: which kind
// of delta it carries, the finish reason, and the trailing usage frame.
type wireChunk struct {
	Choices []struct {
		Delta struct {
			Role      string `json:"role"`
			Content   string `json:"content"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		TotalTokens int `json:"total_tokens"`
	} `json:"usage"`
}

// TestServeHTTPStreamingCleanRoundTripWireBytes pins the raw wire shape of
// a clean streaming answer, read outside of upstream.Client so nothing
// smooths it over first: the content-type header, the literal "Hello"
// content and the specific usage numbers textScenario scripted (not merely
// that a "usage" key exists), the response ending in exactly one [DONE]
// frame, and the request landing in Requests with its model, stream flag
// and forwarded bearer recorded as actual values, not merely present.
func TestServeHTTPStreamingCleanRoundTripWireBytes(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)

	if got := srv.Requests(); len(got) != 0 {
		t.Fatalf("Requests() before any call = %v, want empty: nothing has been sent yet", got)
	}

	status, header, body := rawPost(t, hs, ModelText, true, "secret-bearer-42")

	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	if ct := header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want %q", ct, "text/event-stream")
	}
	if !strings.Contains(body, `"content":"Hello"`) {
		t.Fatalf("body does not contain the scripted content delta; body = %q", body)
	}
	if !strings.Contains(body, `"total_tokens":16`) {
		t.Fatalf("body does not contain the scripted usage total (16); body = %q", body)
	}
	if !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("body does not end in the done sentinel; body = %q", body)
	}
	if n := strings.Count(body, "data: [DONE]"); n != 1 {
		t.Fatalf("done sentinel appears %d times, want exactly 1", n)
	}

	reqs := srv.Requests()
	if len(reqs) != 1 {
		t.Fatalf("Requests() = %v, want exactly 1 recorded call", reqs)
	}
	if reqs[0].Model != ModelText {
		t.Fatalf("Requests()[0].Model = %q, want %q", reqs[0].Model, ModelText)
	}
	if !reqs[0].Stream {
		t.Fatal("Requests()[0].Stream = false, want true: the call asked to stream")
	}
	if want := "Bearer secret-bearer-42"; reqs[0].Auth != want {
		t.Fatalf("Requests()[0].Auth = %q, want %q", reqs[0].Auth, want)
	}
}

// TestServeHTTPStreamingConsumedByRealUpstreamClient drives the same
// fake-text model through the real internal/upstream.Client.Stream, the
// actual consumer this fake exists for, and checks the exact sequence of
// frames it hands back: a role delta, the "Hello" content delta (Data
// compared byte for byte, not just checked for a substring), a stop finish
// frame, a usage frame, then a clean end with Err() nil.
func TestServeHTTPStreamingConsumedByRealUpstreamClient(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)
	c := newUpstreamClient(t, hs, nil)

	st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(ModelText, true)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	var frames []wireChunk
	for st.Next() {
		var wc wireChunk
		if err := json.Unmarshal(st.Data(), &wc); err != nil {
			t.Fatalf("unmarshal frame %d (%q): %v", len(frames), st.Data(), err)
		}
		frames = append(frames, wc)
	}
	if err := st.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil: the stream ended on the done marker", err)
	}
	if len(frames) != 4 {
		t.Fatalf("got %d frames, want exactly 4 (role, content, finish, usage)", len(frames))
	}
	if got := frames[0].Choices[0].Delta.Role; got != "assistant" {
		t.Fatalf("frame 0 role = %q, want %q", got, "assistant")
	}
	if got := frames[1].Choices[0].Delta.Content; got != "Hello" {
		t.Fatalf("frame 1 content = %q, want %q", got, "Hello")
	}
	if got := frames[2].Choices[0].FinishReason; got == nil || *got != "stop" {
		t.Fatalf("frame 2 finish_reason = %v, want \"stop\"", got)
	}
	if frames[3].Usage == nil || frames[3].Usage.TotalTokens != 16 {
		t.Fatalf("frame 3 usage = %v, want total_tokens 16", frames[3].Usage)
	}
}

// TestServeHTTPNonStreamingCompletionFinishReasonStop pins the
// non-streaming path through the real client: a plain JSON body with
// finish_reason "stop" and the exact scripted content and usage, not
// merely a 200 status.
func TestServeHTTPNonStreamingCompletionFinishReasonStop(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)
	c := newUpstreamClient(t, hs, nil)

	raw, err := c.Complete(context.Background(), upstream.ChatOptions{Body: chatBody(ModelText, false)})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}

	var got struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal completion body: %v; body = %s", err, raw)
	}
	if len(got.Choices) != 1 {
		t.Fatalf("choices = %d, want exactly 1", len(got.Choices))
	}
	if got.Choices[0].FinishReason != "stop" {
		t.Fatalf("finish_reason = %q, want %q", got.Choices[0].FinishReason, "stop")
	}
	if got.Choices[0].Message.Content != "Hello" {
		t.Fatalf("message.content = %q, want %q", got.Choices[0].Message.Content, "Hello")
	}
	if got.Usage.TotalTokens != 16 {
		t.Fatalf("usage.total_tokens = %d, want 16", got.Usage.TotalTokens)
	}

	reqs := srv.Requests()
	if len(reqs) != 1 || reqs[0].Stream {
		t.Fatalf("Requests() = %v, want exactly 1 entry with Stream = false", reqs)
	}
}

// TestServeHTTPTruncateSendsExactlyTwoFramesNeverSentinel proves
// fake-truncate's claim at both the wire level and through the real
// client's own classification: the raw body carries exactly two "data: "
// frames and no [DONE] anywhere, and upstream.Client's Stream reports the
// two real frames first, then ErrTruncated, not a clean end.
func TestServeHTTPTruncateSendsExactlyTwoFramesNeverSentinel(t *testing.T) {
	srv := New()
	srv.Register(ModelTruncate, truncateScenario())
	hs := newFakeHTTPServer(t, srv)

	_, _, body := rawPost(t, hs, ModelTruncate, true, "")
	if n := strings.Count(body, "data: "); n != 2 {
		t.Fatalf("body contains %d \"data: \" frames, want exactly 2; body = %q", n, body)
	}
	if strings.Contains(body, "[DONE]") {
		t.Fatalf("body contains the done sentinel, want none at all; body = %q", body)
	}

	c := newUpstreamClient(t, hs, nil)
	st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(ModelTruncate, true)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the first scripted frame; Err = %v", st.Err())
	}
	if !st.Next() {
		t.Fatalf("Next() = false, want the second scripted frame; Err = %v", st.Err())
	}
	var second wireChunk
	if err := json.Unmarshal(st.Data(), &second); err != nil {
		t.Fatalf("unmarshal second frame: %v", err)
	}
	if !strings.Contains(second.Choices[0].Delta.Content, "Connection drops") {
		t.Fatalf("second frame content = %q, want the scripted truncation content", second.Choices[0].Delta.Content)
	}
	if st.Next() {
		t.Fatal("Next() = true after two frames, want false: the connection ends without a third frame or a sentinel")
	}
	if !errors.Is(st.Err(), upstream.ErrTruncated) {
		t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
	}
}

// TestServeHTTPScenarioAdvancesPerCallAndRepeatsLastStep is the direct,
// model-agnostic proof of the advancement contract every named model's
// multi-step behaviour (fake-flaky, fake-unavailable, fake-tools) relies
// on: call 1 gets Steps[0], call 2 gets Steps[1], and every call after
// that keeps getting Steps[1] too, compared against distinguishable
// literal bodies rather than inferred from status codes alone. A second,
// independently registered model on the same Server is exercised in
// between to prove the two models' call counts are tracked separately,
// not off one shared counter.
func TestServeHTTPScenarioAdvancesPerCallAndRepeatsLastStep(t *testing.T) {
	const modelA = "fake-test-scenario-a"
	const modelB = "fake-test-scenario-b"

	srv := New()
	srv.Register(modelA, Scenario{Steps: []Step{
		{Status: http.StatusOK, Completion: "STEP-A"},
		{Status: http.StatusOK, Completion: "STEP-B"},
	}})
	srv.Register(modelB, Scenario{Steps: []Step{
		{Status: http.StatusOK, Completion: "ONLY-STEP"},
	}})
	hs := newFakeHTTPServer(t, srv)

	_, _, first := rawPost(t, hs, modelA, false, "")
	if first != "STEP-A" {
		t.Fatalf("call 1 body = %q, want %q", first, "STEP-A")
	}

	// modelB's own first call, interleaved between modelA's calls, must not
	// disturb modelA's own progression: modelA's next call below still has
	// to land on Steps[1], not skip ahead because some other model was
	// also called in between.
	_, _, bFirst := rawPost(t, hs, modelB, false, "")
	if bFirst != "ONLY-STEP" {
		t.Fatalf("modelB call 1 body = %q, want %q", bFirst, "ONLY-STEP")
	}

	_, _, second := rawPost(t, hs, modelA, false, "")
	if second != "STEP-B" {
		t.Fatalf("call 2 body = %q, want %q", second, "STEP-B")
	}
	_, _, third := rawPost(t, hs, modelA, false, "")
	if third != "STEP-B" {
		t.Fatalf("call 3 body = %q, want %q: the last step must repeat, not run out", third, "STEP-B")
	}
	_, _, fourth := rawPost(t, hs, modelA, false, "")
	if fourth != "STEP-B" {
		t.Fatalf("call 4 body = %q, want %q: the last step must keep repeating", fourth, "STEP-B")
	}

	_, _, bSecond := rawPost(t, hs, modelB, false, "")
	if bSecond != "ONLY-STEP" {
		t.Fatalf("modelB call 2 body = %q, want %q: a single-step scenario also repeats", bSecond, "ONLY-STEP")
	}
}

// TestServeHTTPFlakyModelSucceedsOnRetryThroughRealClient drives
// fake-flaky through the real client's own retry loop: the first attempt
// gets the scripted 429 (retryable, reported through OnUpstreamError), the
// retry succeeds, and exactly two requests reach the fake — not one
// (meaning the retry never happened) and not three (meaning it retried
// past the successful attempt).
func TestServeHTTPFlakyModelSucceedsOnRetryThroughRealClient(t *testing.T) {
	srv := New()
	srv.Register(ModelFlaky, flakyScenario())
	hs := newFakeHTTPServer(t, srv)

	var reasons []string
	c := newUpstreamClient(t, hs, func(o *upstream.Options) {
		o.MaxRetries = 1
		o.OnUpstreamError = func(r string) { reasons = append(reasons, r) }
	})

	raw, err := c.Complete(context.Background(), upstream.ChatOptions{Body: chatBody(ModelFlaky, false)})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	var got struct {
		Choices []struct {
			Message struct{ Content string } `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v; body = %s", err, raw)
	}
	if want := "Succeeded on retry."; got.Choices[0].Message.Content != want {
		t.Fatalf("message.content = %q, want %q", got.Choices[0].Message.Content, want)
	}
	if len(reasons) != 1 || reasons[0] != "429" {
		t.Fatalf("OnUpstreamError reasons = %v, want exactly [\"429\"]", reasons)
	}

	reqs := srv.Requests()
	if len(reqs) != 2 {
		t.Fatalf("Requests() = %v, want exactly 2: the failed attempt plus the retry that succeeded", reqs)
	}
}

// TestServeHTTPUnavailableModelFailsEveryCall proves fake-unavailable never
// recovers: three consecutive raw calls each get the identical scripted
// 503 body, and the response, run through the real package's own Classify,
// is reported as retryable — a caller's retry policy would keep trying,
// this fake would keep saying no.
func TestServeHTTPUnavailableModelFailsEveryCall(t *testing.T) {
	srv := New()
	srv.Register(ModelUnavailable, unavailableScenario())
	hs := newFakeHTTPServer(t, srv)

	const wantBody = `{"error":{"message":"backend unavailable","type":"server_error","code":"server_error"}}`
	for i := 1; i <= 3; i++ {
		status, _, body := rawPost(t, hs, ModelUnavailable, false, "")
		if status != http.StatusServiceUnavailable {
			t.Fatalf("call %d status = %d, want 503", i, status)
		}
		if body != wantBody {
			t.Fatalf("call %d body = %q, want %q", i, body, wantBody)
		}
		cerr := upstream.Classify(status, []byte(body))
		if !upstream.IsRetryable(cerr) {
			t.Fatalf("call %d IsRetryable = false, want true: a 503 is retryable by classification", i)
		}
	}

	if got := len(srv.Requests()); got != 3 {
		t.Fatalf("Requests() has %d entries, want exactly 3", got)
	}
}

// TestServeHTTPToolsModelAsksThenAnswersAcrossTwoCalls drives fake-tools
// through two independent real Stream calls, the same shape a caller
// executing a tool locally and then continuing the conversation would
// make: the first call's frames carry a tool_calls delta and end
// finish_reason "tool_calls", the second call's frames carry the plain
// text answer and end finish_reason "stop".
func TestServeHTTPToolsModelAsksThenAnswersAcrossTwoCalls(t *testing.T) {
	srv := New()
	srv.Register(ModelTools, toolsScenario())
	hs := newFakeHTTPServer(t, srv)
	c := newUpstreamClient(t, hs, nil)

	drain := func() []wireChunk {
		t.Helper()
		st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(ModelTools, true)})
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		defer st.Close()
		var frames []wireChunk
		for st.Next() {
			var wc wireChunk
			if err := json.Unmarshal(st.Data(), &wc); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			frames = append(frames, wc)
		}
		if err := st.Err(); err != nil {
			t.Fatalf("Err() = %v, want nil", err)
		}
		return frames
	}

	turn1 := drain()
	var sawToolCall bool
	var sawToolCallsFinish bool
	for _, f := range turn1 {
		// The trailing usage frame carries an empty choices array (see
		// usageChunk), so it is skipped here rather than indexed.
		if len(f.Choices) == 0 {
			continue
		}
		for _, tc := range f.Choices[0].Delta.ToolCalls {
			if tc.Function.Name == "get_weather" {
				sawToolCall = true
			}
		}
		if r := f.Choices[0].FinishReason; r != nil && *r == "tool_calls" {
			sawToolCallsFinish = true
		}
	}
	if !sawToolCall {
		t.Fatalf("turn 1 frames never carried the get_weather tool call: %+v", turn1)
	}
	if !sawToolCallsFinish {
		t.Fatalf("turn 1 never finished with tool_calls: %+v", turn1)
	}

	turn2 := drain()
	var answer string
	var sawStopFinish bool
	for _, f := range turn2 {
		if len(f.Choices) == 0 {
			continue
		}
		answer += f.Choices[0].Delta.Content
		if r := f.Choices[0].FinishReason; r != nil && *r == "stop" {
			sawStopFinish = true
		}
	}
	if answer != "It is sunny in Paris." {
		t.Fatalf("turn 2 assembled content = %q, want %q", answer, "It is sunny in Paris.")
	}
	if !sawStopFinish {
		t.Fatalf("turn 2 never finished with stop: %+v", turn2)
	}

	if got := len(srv.Requests()); got != 2 {
		t.Fatalf("Requests() has %d entries, want exactly 2 (one per turn)", got)
	}
}

// TestServeHTTPInlineThinkSplitsOpeningTagAcrossChunkBoundary reads the raw
// SSE frames directly (bypassing upstream.Client, which would just hand
// back each frame's bytes unreassembled anyway) and checks the two
// specific adjacent frames scenarios.go scripts: one whose content is
// exactly "<thi" and the very next one whose content starts with "nk>". A
// scenario that assembled the whole "<think>" tag into a single frame
// before sending it would still produce a stream that "contains
// <think>...</think>" overall, so that weaker check would not catch a
// regression here — only checking the exact two-frame split does.
func TestServeHTTPInlineThinkSplitsOpeningTagAcrossChunkBoundary(t *testing.T) {
	srv := New()
	srv.Register(ModelInlineThink, inlineThinkScenario())
	hs := newFakeHTTPServer(t, srv)

	_, _, body := rawPost(t, hs, ModelInlineThink, true, "")

	var frames []wireChunk
	for _, line := range strings.Split(body, "\n\n") {
		line = strings.TrimPrefix(line, "data: ")
		if line == "" || line == "[DONE]" {
			continue
		}
		var wc wireChunk
		if err := json.Unmarshal([]byte(line), &wc); err != nil {
			t.Fatalf("unmarshal frame %q: %v", line, err)
		}
		frames = append(frames, wc)
	}
	if len(frames) != 5 {
		t.Fatalf("got %d frames, want exactly 5 (role, \"<thi\", \"nk>...\", finish, usage)", len(frames))
	}
	if got := frames[1].Choices[0].Delta.Content; got != "<thi" {
		t.Fatalf("frame 1 content = %q, want exactly %q", got, "<thi")
	}
	if got := frames[2].Choices[0].Delta.Content; !strings.HasPrefix(got, "nk>") {
		t.Fatalf("frame 2 content = %q, want it to start with %q", got, "nk>")
	}
	reassembled := frames[1].Choices[0].Delta.Content + frames[2].Choices[0].Delta.Content
	if !strings.HasPrefix(reassembled, "<think>") {
		t.Fatalf("reassembled content = %q, want it to start with a whole %q tag once the two frames are joined", reassembled, "<think>")
	}
}

// TestServeHTTPUnregisteredModelIs404 pins both the raw status and, run
// through the real package's own classifier, the resulting Code and
// non-retryability — and that the call still shows up in Requests, loudly,
// rather than the fake silently dropping a request it did not recognise.
func TestServeHTTPUnregisteredModelIs404(t *testing.T) {
	srv := New()
	hs := newFakeHTTPServer(t, srv)

	status, _, body := rawPost(t, hs, "fake-never-registered", false, "")
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", status)
	}
	if !strings.Contains(body, "fake-never-registered") {
		t.Fatalf("body does not name the unrecognised model; body = %q", body)
	}

	cerr := upstream.Classify(status, []byte(body))
	if cerr.Code != "not_found" {
		t.Fatalf("Classify(...).Code = %q, want %q", cerr.Code, "not_found")
	}
	if upstream.IsRetryable(cerr) {
		t.Fatal("IsRetryable(...) = true, want false: 404 is not retryable")
	}

	reqs := srv.Requests()
	if len(reqs) != 1 {
		t.Fatalf("Requests() = %v, want exactly 1: an unrecognised model must still be recorded, not silently dropped", reqs)
	}
	if reqs[0].Model != "fake-never-registered" {
		t.Fatalf("Requests()[0].Model = %q, want %q", reqs[0].Model, "fake-never-registered")
	}
}

// TestServerRequestsReturnsIndependentCopy proves Requests hands back a
// snapshot, not a live view into the Server's own internal slice: mutating
// what one call returns must never be visible to a later call.
func TestServerRequestsReturnsIndependentCopy(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)
	rawPost(t, hs, ModelText, false, "")

	got := srv.Requests()
	if len(got) != 1 {
		t.Fatalf("Requests() = %v, want exactly 1", got)
	}
	got[0].Model = "tampered"

	again := srv.Requests()
	if again[0].Model != ModelText {
		t.Fatalf("Requests()[0].Model after mutating a previous copy = %q, want %q: the two calls must not share backing storage", again[0].Model, ModelText)
	}
}

// TestServerResetClearsRequestsAndRewindsScenarios proves Reset does both
// halves of its contract, not just the more obviously visible one: the
// request log is emptied, AND a multi-step scenario that had already
// advanced past its first Step goes back to answering with Steps[0] again,
// as if the Server were freshly registered.
func TestServerResetClearsRequestsAndRewindsScenarios(t *testing.T) {
	const model = "fake-test-reset"
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{
		{Status: http.StatusOK, Completion: "FIRST"},
		{Status: http.StatusOK, Completion: "SECOND"},
	}})
	hs := newFakeHTTPServer(t, srv)

	rawPost(t, hs, model, false, "")
	_, _, second := rawPost(t, hs, model, false, "")
	if second != "SECOND" {
		t.Fatalf("call 2 body = %q, want %q: scenario must have advanced before Reset", second, "SECOND")
	}
	if got := len(srv.Requests()); got != 2 {
		t.Fatalf("Requests() has %d entries before Reset, want 2", got)
	}

	srv.Reset()

	if got := srv.Requests(); len(got) != 0 {
		t.Fatalf("Requests() after Reset = %v, want empty", got)
	}
	_, _, afterReset := rawPost(t, hs, model, false, "")
	if afterReset != "FIRST" {
		t.Fatalf("call after Reset body = %q, want %q: Reset must rewind the scenario back to its first step", afterReset, "FIRST")
	}
}

// TestServeHTTPConcurrentRequestsRecordedWithoutRacing hits the same
// registered model from many goroutines at once (run under -race) and
// checks the Server ends up with exactly one recorded Request per call,
// each with a genuine, non-empty body — proving the mutex actually
// serialises the request log and per-model call counters under real
// contention, not merely that no goroutine happened to crash.
func TestServeHTTPConcurrentRequestsRecordedWithoutRacing(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)

	const n = 40
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, _, body := rawPost(t, hs, ModelText, i%2 == 0, "")
			if status != http.StatusOK {
				t.Errorf("concurrent call status = %d, want 200", status)
			}
			if body == "" {
				t.Error("concurrent call body is empty, want a scripted response")
			}
		}()
	}
	wg.Wait()

	reqs := srv.Requests()
	if len(reqs) != n {
		t.Fatalf("Requests() has %d entries, want exactly %d", len(reqs), n)
	}
	for i, r := range reqs {
		if len(r.Body) == 0 {
			t.Fatalf("Requests()[%d].Body is empty, want the recorded request payload", i)
		}
	}
}

// TestScenarioStepAtClampsToLastStepAndHandlesEmptyScenario is the direct
// unit-level counterpart to the HTTP-level advancement test above: it pins
// stepAt's own contract (0-based call index, clamped once the script runs
// out) without a network round trip, plus the one degenerate input a
// Server could be handed — a Scenario with no Steps at all — that the
// HTTP-level test never constructs.
func TestScenarioStepAtClampsToLastStepAndHandlesEmptyScenario(t *testing.T) {
	sc := Scenario{Steps: []Step{{StatusBody: "A"}, {StatusBody: "B"}}}
	cases := []struct {
		call int
		want string
	}{
		{0, "A"},
		{1, "B"},
		{2, "B"},
		{100, "B"},
	}
	for _, c := range cases {
		if got := sc.stepAt(c.call).StatusBody; got != c.want {
			t.Fatalf("stepAt(%d).StatusBody = %q, want %q", c.call, got, c.want)
		}
	}

	empty := Scenario{}
	got := empty.stepAt(0)
	if got.Status != 0 || got.StatusBody != "" || got.Chunks != nil || got.Completion != "" || got.TruncateAfter != 0 {
		t.Fatalf("empty Scenario stepAt(0) = %+v, want the zero Step", got)
	}
}
