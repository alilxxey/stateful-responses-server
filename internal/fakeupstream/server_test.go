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

	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// newFakeHTTPServer wraps srv in a real listening httptest.Server, closed
// automatically when t ends, so every test in this file exercises the same
// real net/http round trip a production caller would: nothing here talks
// to *Server directly through ServeHTTP as a bare function call.
//
// Cleanup registers srv.Close before hs.Close, in that order, so — since
// t.Cleanup runs registered functions last-added-first-called — srv.Close
// always runs first: any request a test left holding open via Timing is
// released before hs.Close blocks waiting for it, so a test that forgets
// to close its own Release channel cannot wedge the whole suite.
func newFakeHTTPServer(t *testing.T, srv *Server) *httptest.Server {
	t.Helper()
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	t.Cleanup(srv.Close)
	return hs
}

// chatBody builds the minimal request body a real /v1/chat/completions caller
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

// rawPost issues one POST against hs's /v1/chat/completions endpoint outside
// of upstream.Client entirely, so a test can inspect the literal response
// headers and bytes upstream.Client would otherwise parse away. It reports
// every failure through t.Errorf rather than t.Fatalf/t.Fatal: this is
// called from spawned goroutines in the concurrency test below, and Fatal*
// is documented as legal only from the goroutine running the test itself.
func rawPost(t *testing.T, hs *httptest.Server, model string, stream bool, bearer string) (status int, header http.Header, body string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, hs.URL+"/chat/completions", bytes.NewReader(chatBody(model, stream)))
	if err != nil {
		t.Errorf("build request: %v", err)
		return 0, nil, ""
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Errorf("do request: %v", err)
		return 0, nil, ""
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Errorf("read response body: %v", err)
		return resp.StatusCode, resp.Header, ""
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
	if reqs[0].Method != http.MethodPost {
		t.Fatalf("Requests()[0].Method = %q, want %q", reqs[0].Method, http.MethodPost)
	}
	if reqs[0].Path != "/chat/completions" {
		t.Fatalf("Requests()[0].Path = %q, want %q", reqs[0].Path, "/chat/completions")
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
		cerr := upstream.Classify(status, []byte(body), upstream.APIKeyPassthrough)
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

	cerr := upstream.Classify(status, []byte(body), upstream.APIKeyPassthrough)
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
// snapshot, not a live view into the Server's own internal slice or a
// shallow copy that still aliases the Body backing array. Model is
// reassigned too, for documentation, but that alone would prove nothing:
// a Go string is immutable, so a shallow struct copy can never fail that
// half of the check regardless of whether Requests actually clones
// anything. Body is a []byte-backed json.RawMessage, so writing through
// its first element is the check that can actually fail if Requests ever
// stops cloning it.
func TestServerRequestsReturnsIndependentCopy(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)
	rawPost(t, hs, ModelText, false, "")

	got := srv.Requests()
	if len(got) != 1 {
		t.Fatalf("Requests() = %v, want exactly 1", got)
	}
	if len(got[0].Body) == 0 {
		t.Fatal("Requests()[0].Body is empty, want the recorded request payload")
	}
	originalFirstByte := got[0].Body[0]
	got[0].Body[0] = originalFirstByte + 1
	got[0].Model = "tampered"

	again := srv.Requests()
	if again[0].Model != ModelText {
		t.Fatalf("Requests()[0].Model after mutating a previous copy = %q, want %q: the two calls must not share backing storage", again[0].Model, ModelText)
	}
	if again[0].Body[0] != originalFirstByte {
		t.Fatalf("Requests()[0].Body[0] after writing through a previous copy's Body = %q, want the original %q: Body must be cloned per entry, not shared with the internal record", again[0].Body[0], originalFirstByte)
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

// TestDefaultRegistersAllEightModelsAndAnswersEachOne is the direct proof
// Default's own registration works end to end: every other test in this
// file builds its own New() plus an explicit Register, so nothing else
// would notice Default silently dropping one of its eight Register calls.
func TestDefaultRegistersAllEightModelsAndAnswersEachOne(t *testing.T) {
	srv := Default()
	hs := newFakeHTTPServer(t, srv)

	for _, model := range []string{
		ModelText, ModelReasoning, ModelInlineThink, ModelTools,
		ModelLength, ModelTruncate, ModelFlaky, ModelUnavailable,
	} {
		t.Run(model, func(t *testing.T) {
			status, _, body := rawPost(t, hs, model, true, "")
			if status == http.StatusNotFound {
				t.Fatalf("status = 404, want %q to be registered by Default()", model)
			}
			if body == "" {
				t.Fatal("body is empty, want a scripted response")
			}
		})
	}
}

// TestServeHTTPRecordsRequestBodyByteForByte proves Requests' Body is the
// exact bytes the caller posted, not merely a non-empty placeholder:
// checked against a body carrying a marker string that only the real
// posted bytes, not some fixed literal a mutation might substitute for
// them, could ever contain.
func TestServeHTTPRecordsRequestBodyByteForByte(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)

	const marker = "byte-fidelity-marker-4f2c9a1e"
	sent, err := json.Marshal(map[string]any{
		"model":    ModelText,
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": marker}},
	})
	if err != nil {
		t.Fatalf("marshal request body: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, hs.URL+"/chat/completions", bytes.NewReader(sent))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	reqs := srv.Requests()
	if len(reqs) != 1 {
		t.Fatalf("Requests() = %v, want exactly 1", reqs)
	}
	if !bytes.Equal(reqs[0].Body, sent) {
		t.Fatalf("Requests()[0].Body = %s, want exactly %s", reqs[0].Body, sent)
	}
	if !strings.Contains(string(reqs[0].Body), marker) {
		t.Fatalf("Requests()[0].Body does not contain the marker %q; got %s", marker, reqs[0].Body)
	}
}

// TestServeHTTPTruncateAfterCapsWhenShorterThanChunks proves the cap
// itself, not merely the sentinel suppression truncateScenario alone
// already pins (that scenario's TruncateAfter equals its own chunk count,
// so the cap there is a no-op): a scenario with four chunks and
// TruncateAfter:2 must stop after exactly the first two, never reaching
// the third or fourth.
func TestServeHTTPTruncateAfterCapsWhenShorterThanChunks(t *testing.T) {
	const model = "fake-test-truncate-cap"
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{{
		Status:        http.StatusOK,
		Chunks:        []string{"FRAME-A", "FRAME-B", "FRAME-C", "FRAME-D"},
		TruncateAfter: 2,
	}}})
	hs := newFakeHTTPServer(t, srv)

	_, _, body := rawPost(t, hs, model, true, "")
	if n := strings.Count(body, "data: "); n != 2 {
		t.Fatalf("body contains %d frames, want exactly 2: TruncateAfter=2 must cap the 4 scripted chunks", n)
	}
	if !strings.Contains(body, "data: FRAME-A\n\n") || !strings.Contains(body, "data: FRAME-B\n\n") {
		t.Fatalf("body is missing one of the two capped frames; body = %q", body)
	}
	if strings.Contains(body, "FRAME-C") || strings.Contains(body, "FRAME-D") {
		t.Fatalf("body contains a chunk past the cap; body = %q", body)
	}
}

// flushRecorder wraps httptest.NewRecorder and records, at each Flush
// call, how many bytes had been written to Body so far — letting a test
// prove writeStream flushes after every individual frame rather than
// buffering the whole response until the handler returns, without relying
// on real network read timing or granularity.
type flushRecorder struct {
	*httptest.ResponseRecorder
	flushLens []int
}

func (r *flushRecorder) Flush() {
	r.flushLens = append(r.flushLens, r.Body.Len())
}

// TestServeHTTPFlushesAfterEveryIndividualFrame proves each scripted frame
// is flushed the moment it is written, not accumulated and sent once at
// the end: a Flush call's own recorded length must equal the cumulative
// bytes through exactly that many frames, one Flush call per frame
// including the final [DONE].
func TestServeHTTPFlushesAfterEveryIndividualFrame(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())

	req := httptest.NewRequest(http.MethodPost, "/chat/completions", bytes.NewReader(chatBody(ModelText, true)))
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}

	srv.ServeHTTP(rec, req)

	full := rec.Body.String()
	var frames []string
	for _, part := range strings.Split(full, "\n\n") {
		if part == "" {
			continue
		}
		frames = append(frames, part+"\n\n")
	}
	const wantFrames = 5 // role, content, finish, usage, [DONE] -- see textScenario
	if len(frames) != wantFrames {
		t.Fatalf("got %d frames, want exactly %d", len(frames), wantFrames)
	}
	if len(rec.flushLens) != wantFrames {
		t.Fatalf("Flush was called %d times, want exactly %d (one per frame)", len(rec.flushLens), wantFrames)
	}

	cum := 0
	for i, f := range frames {
		cum += len(f)
		if rec.flushLens[i] != cum {
			t.Fatalf("Flush #%d recorded length %d, want %d (cumulative bytes through frame %d): each frame must be flushed immediately after it is written, not batched", i, rec.flushLens[i], cum, i)
		}
	}
}

// TestServeHTTPWrongMethodOrPathIsRejectedButStillRecorded proves neither
// the method nor the path is a formality: a GET must never receive the
// scripted stream a POST would, a POST to the wrong path must never reach
// any registered model, and both are still recorded so a suite can assert
// on what actually happened rather than only on what should have.
func TestServeHTTPWrongMethodOrPathIsRejectedButStillRecorded(t *testing.T) {
	srv := New()
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)

	t.Run("wrong_method", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, hs.URL+"/chat/completions", bytes.NewReader(chatBody(ModelText, true)))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405: a GET must never receive the scripted stream", resp.StatusCode)
		}
		if strings.Contains(string(got), "[DONE]") {
			t.Fatalf("GET response leaked the scripted stream body: %q", got)
		}
	})

	t.Run("wrong_path", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, hs.URL+"/totally/wrong/path", bytes.NewReader(chatBody(ModelText, false)))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", resp.StatusCode)
		}
		if strings.Contains(string(got), "Hello") {
			t.Fatalf("wrong-path response leaked the scripted completion: %q", got)
		}
	})

	reqs := srv.Requests()
	if len(reqs) != 2 {
		t.Fatalf("Requests() = %v, want exactly 2: a misrouted call must still be recorded, not silently dropped", reqs)
	}
	if reqs[0].Method != http.MethodGet || reqs[0].Path != "/chat/completions" {
		t.Fatalf("Requests()[0] Method/Path = %q %q, want %q %q", reqs[0].Method, reqs[0].Path, http.MethodGet, "/chat/completions")
	}
	if reqs[1].Method != http.MethodPost || reqs[1].Path != "/totally/wrong/path" {
		t.Fatalf("Requests()[1] Method/Path = %q %q, want %q %q", reqs[1].Method, reqs[1].Path, http.MethodPost, "/totally/wrong/path")
	}
}

// decodeStepChunks decodes every element of step.Chunks into
// translate.ChatChunk, the same type internal/translate's own golden tests
// decode a recorded upstream into. Sharing the type this way, rather than
// sharing the recorded golden bytes themselves, is what lets this catch a
// scenario's shape drifting from the real wire contract without also
// letting a failure here be silenced by regenerating that golden corpus:
// the two stay two independent claims about the same contract.
func decodeStepChunks(t *testing.T, step Step) []translate.ChatChunk {
	t.Helper()
	out := make([]translate.ChatChunk, len(step.Chunks))
	for i, raw := range step.Chunks {
		if err := json.Unmarshal([]byte(raw), &out[i]); err != nil {
			t.Fatalf("decode chunk %d into translate.ChatChunk: %v; raw = %s", i, err, raw)
		}
	}
	return out
}

func assembleChatContent(chunks []translate.ChatChunk) string {
	var b strings.Builder
	for _, c := range chunks {
		for _, ch := range c.Choices {
			if ch.Delta != nil {
				b.WriteString(ch.Delta.Content)
			}
		}
	}
	return b.String()
}

func assembleChatReasoning(chunks []translate.ChatChunk) string {
	var b strings.Builder
	for _, c := range chunks {
		for _, ch := range c.Choices {
			if ch.Delta != nil && ch.Delta.ReasoningContent != nil {
				b.WriteString(*ch.Delta.ReasoningContent)
			}
		}
	}
	return b.String()
}

func lastChatFinishReason(chunks []translate.ChatChunk) string {
	for i := len(chunks) - 1; i >= 0; i-- {
		for _, ch := range chunks[i].Choices {
			if ch.FinishReason != nil && *ch.FinishReason != "" {
				return *ch.FinishReason
			}
		}
	}
	return ""
}

// TestScenarioChunksDecodeAsTranslateChatChunkWithExpectedShape decodes
// every registered scenario's Chunks into translate.ChatChunk and checks
// the specific fields a caller acting on this fake's scripted behaviour
// would depend on by name: fake-reasoning's reasoning_content,
// fake-inline-think's reassembled think tag, fake-tools' two-turn
// call-then-answer shape, and fake-length's own finish_reason, none of
// which any earlier test in this file independently asserted.
func TestScenarioChunksDecodeAsTranslateChatChunkWithExpectedShape(t *testing.T) {
	t.Run(ModelText, func(t *testing.T) {
		chunks := decodeStepChunks(t, textScenario().Steps[0])
		if got := assembleChatContent(chunks); got != "Hello" {
			t.Fatalf("assembled content = %q, want %q", got, "Hello")
		}
		if got := lastChatFinishReason(chunks); got != "stop" {
			t.Fatalf("finish_reason = %q, want %q", got, "stop")
		}
	})

	t.Run(ModelReasoning, func(t *testing.T) {
		chunks := decodeStepChunks(t, reasoningScenario().Steps[0])
		const wantReasoning = "Considering the request before answering."
		if got := assembleChatReasoning(chunks); got != wantReasoning {
			t.Fatalf("assembled reasoning_content = %q, want %q", got, wantReasoning)
		}
		if got := assembleChatContent(chunks); got != "Here is the answer." {
			t.Fatalf("assembled content = %q, want %q", got, "Here is the answer.")
		}
		if got := lastChatFinishReason(chunks); got != "stop" {
			t.Fatalf("finish_reason = %q, want %q", got, "stop")
		}
	})

	t.Run(ModelInlineThink, func(t *testing.T) {
		chunks := decodeStepChunks(t, inlineThinkScenario().Steps[0])
		const want = "<think>weighing the options</think>Final answer."
		if got := assembleChatContent(chunks); got != want {
			t.Fatalf("assembled content = %q, want %q", got, want)
		}
	})

	t.Run(ModelTools+"/turn1", func(t *testing.T) {
		chunks := decodeStepChunks(t, toolsScenario().Steps[0])
		var name, args string
		for _, c := range chunks {
			for _, ch := range c.Choices {
				if ch.Delta == nil {
					continue
				}
				for _, tc := range ch.Delta.ToolCalls {
					if tc.Function.Name != "" {
						name = tc.Function.Name
					}
					args += tc.Function.Arguments
				}
			}
		}
		if name != "get_weather" {
			t.Fatalf("assembled tool call name = %q, want %q", name, "get_weather")
		}
		if args != `{"city":"Paris"}` {
			t.Fatalf("assembled tool call arguments = %q, want %q", args, `{"city":"Paris"}`)
		}
		if got := lastChatFinishReason(chunks); got != "tool_calls" {
			t.Fatalf("finish_reason = %q, want %q", got, "tool_calls")
		}
	})

	t.Run(ModelTools+"/turn2", func(t *testing.T) {
		chunks := decodeStepChunks(t, toolsScenario().Steps[1])
		if got := assembleChatContent(chunks); got != "It is sunny in Paris." {
			t.Fatalf("assembled content = %q, want %q", got, "It is sunny in Paris.")
		}
		if got := lastChatFinishReason(chunks); got != "stop" {
			t.Fatalf("finish_reason = %q, want %q", got, "stop")
		}
	})

	t.Run(ModelLength, func(t *testing.T) {
		chunks := decodeStepChunks(t, lengthScenario().Steps[0])
		if got := lastChatFinishReason(chunks); got != "length" {
			t.Fatalf("finish_reason = %q, want %q", got, "length")
		}
	})

	t.Run(ModelTruncate, func(t *testing.T) {
		chunks := decodeStepChunks(t, truncateScenario().Steps[0])
		if len(chunks) != 2 {
			t.Fatalf("decoded %d chunks, want exactly 2", len(chunks))
		}
	})

	t.Run(ModelFlaky, func(t *testing.T) {
		chunks := decodeStepChunks(t, flakyScenario().Steps[1])
		if got := assembleChatContent(chunks); got != "Succeeded on retry." {
			t.Fatalf("assembled content = %q, want %q", got, "Succeeded on retry.")
		}
		if got := lastChatFinishReason(chunks); got != "stop" {
			t.Fatalf("finish_reason = %q, want %q", got, "stop")
		}
	})
}

// holdAt returns a pointer to n, for building a Timing whose HoldAfter is
// set: Go has no address-of operator for a literal, and Timing.HoldAfter
// is a pointer specifically so its zero value, nil, can mean "no hold" —
// every test in this file that wants an actual hold needs one of these.
func holdAt(n int) *int { return &n }

// TestServeHTTPTimingHoldsUntilReleased proves a Timing-held connection
// genuinely stays open rather than ending immediately: after the scripted
// HoldAfter frames arrive, a further read must still be blocked a bounded
// interval later, and only unblocks once Release is closed — ending, as
// documented, without the sentinel.
func TestServeHTTPTimingHoldsUntilReleased(t *testing.T) {
	const model = "fake-test-timing-hold"
	release := make(chan struct{})
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{
			deltaChunk(model, chunkDelta{Role: "assistant"}),
			deltaChunk(model, chunkDelta{Content: "before the hold"}),
		},
		Timing: &Timing{HoldAfter: holdAt(2), Release: release},
	}}})
	hs := newFakeHTTPServer(t, srv)
	c := newUpstreamClient(t, hs, func(o *upstream.Options) { o.Timeout = 10 * time.Second })

	st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(model, true)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the role delta; Err = %v", st.Err())
	}
	if !st.Next() {
		t.Fatalf("Next() = false, want the content delta; Err = %v", st.Err())
	}

	nextDone := make(chan bool, 1)
	go func() { nextDone <- st.Next() }()

	select {
	case <-nextDone:
		t.Fatal("Next() returned before Release was closed, want it still blocked on the hold")
	case <-time.After(150 * time.Millisecond):
		// still blocked, as required
	}

	close(release)

	select {
	case got := <-nextDone:
		if got {
			t.Fatal("Next() = true after Release, want false: a held stream ends without the sentinel")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Next() never returned after Release was closed")
	}
	if !errors.Is(st.Err(), upstream.ErrTruncated) {
		t.Fatalf("errors.Is(Err(), ErrTruncated) = false, err = %v", st.Err())
	}
}

// TestServeHTTPTimingFirstByteDelaysAtLeastConfigured proves FirstByte is
// a genuine delay, asserted one-sided only (>=): CI scheduling jitter can
// only make the observed delay longer than scripted, never shorter, so an
// upper bound here would be a source of flakes this package exists to
// avoid, not a stronger check. HoldAfter is left nil: a Timing with no
// hold completes the whole scenario normally once the delay elapses (see
// TestServeHTTPTimingSeparatesDelayFromHold for the proof that this one
// still ends with the sentinel), so no extra cleanup is needed to end it.
func TestServeHTTPTimingFirstByteDelaysAtLeastConfigured(t *testing.T) {
	const model = "fake-test-timing-delay"
	const delay = 150 * time.Millisecond
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{deltaChunk(model, chunkDelta{Content: "late"}), finishChunk(model, "stop")},
		Timing: &Timing{FirstByte: delay},
	}}})
	hs := newFakeHTTPServer(t, srv)
	c := newUpstreamClient(t, hs, nil)

	start := time.Now()
	st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(model, true)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the first delayed frame; Err = %v", st.Err())
	}
	if elapsed := time.Since(start); elapsed < delay {
		t.Fatalf("time to first frame = %v, want at least the scripted %v delay", elapsed, delay)
	}
	for st.Next() {
	}
	if st.Err() != nil {
		t.Fatalf("Err() = %v, want nil: a delay-only Timing must still end cleanly on the sentinel", st.Err())
	}
}

// TestServeHTTPTimingSeparatesDelayFromHold is the direct proof that
// FirstByte and HoldAfter are independent: a Timing carrying only
// FirstByte reaches the "[DONE]" sentinel exactly like a nil Timing would,
// while a Timing whose HoldAfter is set — even to a value past the
// scenario's own chunk count, with Release already closed before the
// request is ever made — never reaches it, because reaching the hold at
// all is what forbids the sentinel, independent of how many chunks were
// written first.
func TestServeHTTPTimingSeparatesDelayFromHold(t *testing.T) {
	t.Run("delay_only_ends_with_sentinel", func(t *testing.T) {
		const model = "fake-test-timing-delay-only"
		srv := New()
		srv.Register(model, Scenario{Steps: []Step{{
			Status: http.StatusOK,
			Chunks: []string{
				deltaChunk(model, chunkDelta{Content: "late"}),
				finishChunk(model, "stop"),
			},
			Timing: &Timing{FirstByte: 20 * time.Millisecond},
		}}})
		hs := newFakeHTTPServer(t, srv)

		_, _, body := rawPost(t, hs, model, true, "")
		if !strings.HasSuffix(body, "data: [DONE]\n\n") {
			t.Fatalf("body = %q, want it to end with the sentinel: a delay-only Timing must still complete cleanly", body)
		}
	})

	t.Run("hold_past_chunk_count_ends_without_sentinel", func(t *testing.T) {
		const model = "fake-test-timing-hold-past-count"
		release := make(chan struct{})
		close(release) // already closed: the hold must still be reached and still suppress the sentinel
		srv := New()
		srv.Register(model, Scenario{Steps: []Step{{
			Status: http.StatusOK,
			Chunks: []string{
				deltaChunk(model, chunkDelta{Content: "a"}),
				deltaChunk(model, chunkDelta{Content: "b"}),
			},
			Timing: &Timing{HoldAfter: holdAt(99), Release: release},
		}}})
		hs := newFakeHTTPServer(t, srv)

		_, _, body := rawPost(t, hs, model, true, "")
		if strings.Contains(body, "[DONE]") {
			t.Fatalf("body = %q, want no sentinel: a Timing with HoldAfter set must never reach it, even when HoldAfter exceeds the scripted chunk count", body)
		}
		if !strings.Contains(body, `"a"`) || !strings.Contains(body, `"b"`) {
			t.Fatalf("body = %q, want both scripted chunks still written before the hold", body)
		}
	})
}

// TestServerCloseReleasesAHeldRequestEvenWithoutItsOwnRelease proves the
// escape hatch: a Step whose Timing deliberately leaves Release nil (so
// nothing but the request context or Server.Close can ever end the hold)
// is still released the moment Server.Close runs, and the outer
// httptest.Server can then close without wedging on the still-outstanding
// handler.
func TestServerCloseReleasesAHeldRequestEvenWithoutItsOwnRelease(t *testing.T) {
	const model = "fake-test-timing-serverclose"
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{deltaChunk(model, chunkDelta{Content: "x"})},
		Timing: &Timing{HoldAfter: holdAt(1)}, // Release deliberately left nil
	}}})
	hs := httptest.NewServer(srv)

	c := newUpstreamClient(t, hs, func(o *upstream.Options) { o.Timeout = 10 * time.Second })
	st, err := c.Stream(context.Background(), upstream.ChatOptions{Body: chatBody(model, true)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer st.Close()

	if !st.Next() {
		t.Fatalf("Next() = false, want the one frame before the hold; Err = %v", st.Err())
	}

	nextDone := make(chan bool, 1)
	go func() { nextDone <- st.Next() }()

	select {
	case <-nextDone:
		t.Fatal("Next() returned before Server.Close, want it blocked on the hold")
	case <-time.After(100 * time.Millisecond):
	}

	srv.Close()

	select {
	case <-nextDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Next() never returned after Server.Close: the escape hatch must free every held request")
	}

	closeDone := make(chan struct{})
	go func() { hs.Close(); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("httptest.Server.Close wedged even after Server.Close released the held handler")
	}
}

// TestServeHTTPTimingOnAlreadyClosedServerIsLoudNotSilentSuccess proves a
// Server that has already been closed refuses a Timing step rather than
// answering it with an instant, empty 200 — the same silent-success shape
// a missing Completion gets refused for on the non-streaming path. A
// second call, against a model with no Timing at all, checks that Close
// only affects the Timing path: an ordinary scripted response is still
// answered normally on an otherwise-closed Server.
func TestServeHTTPTimingOnAlreadyClosedServerIsLoudNotSilentSuccess(t *testing.T) {
	const timingModel = "fake-test-timing-already-closed"
	srv := New()
	srv.Register(timingModel, Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{deltaChunk(timingModel, chunkDelta{Content: "x"})},
		Timing: &Timing{HoldAfter: holdAt(0)},
	}}})
	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)

	srv.Close()

	status, _, body := rawPost(t, hs, timingModel, true, "")
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500, not a silent empty success", status)
	}
	if body == "" {
		t.Fatal("body is empty, want an error explaining the Server is closed")
	}

	status2, _, body2 := rawPost(t, hs, ModelText, true, "")
	if status2 != http.StatusOK {
		t.Fatalf("non-Timing status = %d, want 200: Close must not affect a Step that never touches a hold", status2)
	}
	if !strings.Contains(body2, "Hello") {
		t.Fatalf("non-Timing body = %q, want the normal scripted content", body2)
	}
}

// TestTextChunkRendersAReadyToWriteSSEFrame proves the exported helper
// renders a complete, valid SSE frame ready for a caller to io.WriteString
// directly with no further framing of its own: the "data: " prefix, a
// chat.completion.chunk JSON body decodable as translate.ChatChunk
// carrying exactly the given content, and the blank terminating line.
func TestTextChunkRendersAReadyToWriteSSEFrame(t *testing.T) {
	got := TextChunk("partial")
	if !strings.HasPrefix(got, "data: ") {
		t.Fatalf("TextChunk(...) = %q, want it to start with %q", got, "data: ")
	}
	if !strings.HasSuffix(got, "\n\n") {
		t.Fatalf("TextChunk(...) = %q, want it to end with a blank line", got)
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(got, "data: "), "\n\n")
	var chunk translate.ChatChunk
	if err := json.Unmarshal([]byte(raw), &chunk); err != nil {
		t.Fatalf("decode TextChunk(...) payload into translate.ChatChunk: %v; raw = %s", err, raw)
	}
	if len(chunk.Choices) != 1 || chunk.Choices[0].Delta == nil {
		t.Fatalf("decoded chunk = %+v, want exactly one choice carrying a delta", chunk)
	}
	if chunk.Choices[0].Delta.Content != "partial" {
		t.Fatalf("decoded delta content = %q, want %q", chunk.Choices[0].Delta.Content, "partial")
	}
}

// TestServerRequestCountAndLastRequestAreLoudByDefault proves both
// convenience accessors report the true state instead of quietly looking
// like "nothing happened yet" or "an unrelated call" — the loud-by-default
// shape a test that just wants to know "did the fake receive anything"
// should reach for instead of indexing Requests()[0] or skipping the check
// entirely.
func TestServerRequestCountAndLastRequestAreLoudByDefault(t *testing.T) {
	srv := New()
	if got := srv.RequestCount(); got != 0 {
		t.Fatalf("RequestCount() before any call = %d, want 0", got)
	}
	if _, ok := srv.LastRequest(); ok {
		t.Fatal("LastRequest() before any call: ok = true, want false")
	}

	srv.Register(ModelText, textScenario())
	hs := newFakeHTTPServer(t, srv)
	rawPost(t, hs, ModelText, false, "")
	rawPost(t, hs, ModelText, true, "")

	if got := srv.RequestCount(); got != 2 {
		t.Fatalf("RequestCount() = %d, want 2", got)
	}
	last, ok := srv.LastRequest()
	if !ok {
		t.Fatal("LastRequest() ok = false after two calls, want true")
	}
	if !last.Stream {
		t.Fatal("LastRequest().Stream = false, want true: the second, most recent call asked to stream")
	}
}

// TestNotFoundBodyEscapesAdversarialModelNames proves notFoundBody's
// escaping against adversarial input: every one of these must still decode
// as valid JSON carrying the exact model name back out, not merely "not
// crash".
func TestNotFoundBodyEscapesAdversarialModelNames(t *testing.T) {
	cases := []string{
		`a"b`,
		"a\nb",
		`a\b`,
		"a\x00b",
		"héllo-ünïcode",
		`"},"x":{"`,
	}
	for _, model := range cases {
		t.Run(model, func(t *testing.T) {
			got := notFoundBody(model)
			var decoded struct {
				Error struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(got), &decoded); err != nil {
				t.Fatalf("notFoundBody(%q) = %q, not valid JSON: %v", model, got, err)
			}
			if !strings.Contains(decoded.Error.Message, model) {
				t.Fatalf("decoded message = %q, want it to contain the exact model name %q", decoded.Error.Message, model)
			}
		})
	}
}

// TestRegisterPanicsOnNegativeTruncateAfter proves a negative TruncateAfter
// is rejected loudly at Register time: TruncateAfter counts frames to cap
// at, and a negative count names nothing.
func TestRegisterPanicsOnNegativeTruncateAfter(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Register did not panic on a negative TruncateAfter, want it to")
		}
	}()
	New().Register("fake-test-negative-truncate", Scenario{Steps: []Step{{
		Status:        http.StatusOK,
		Chunks:        []string{"A"},
		TruncateAfter: -1,
	}}})
}

// TestRegisterPanicsOnNegativeTimingHoldAfter is
// TestRegisterPanicsOnNegativeTruncateAfter's counterpart for
// Timing.HoldAfter, which counts frames the same way TruncateAfter does.
func TestRegisterPanicsOnNegativeTimingHoldAfter(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Register did not panic on a negative Timing.HoldAfter, want it to")
		}
	}()
	New().Register("fake-test-negative-holdafter", Scenario{Steps: []Step{{
		Status: http.StatusOK,
		Chunks: []string{"A"},
		Timing: &Timing{HoldAfter: holdAt(-1)},
	}}})
}

// TestServeHTTPNonStandard2xxStatusIsTreatedAsSuccess proves a Step
// scripting a real but unusual success status (202) answers with its
// Completion: every status in [200,300) is a success, not just 200.
func TestServeHTTPNonStandard2xxStatusIsTreatedAsSuccess(t *testing.T) {
	const model = "fake-test-202-success"
	srv := New()
	srv.Register(model, Scenario{Steps: []Step{{
		Status:     http.StatusAccepted,
		Completion: `{"choices":[{"message":{"content":"accepted"}}]}`,
	}}})
	hs := newFakeHTTPServer(t, srv)

	status, _, body := rawPost(t, hs, model, false, "")
	if status != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", status)
	}
	if !strings.Contains(body, "accepted") {
		t.Fatalf("body = %q, want the scripted Completion, not an empty StatusBody", body)
	}
}

// TestServeHTTPNonStreamingWithNoCompletionScriptedIsLoud proves a success
// Step that only scripted a streaming response answers a non-streaming
// call with a loud failure, not a silent empty-body 200 that a caller
// checking only the status code would read as success. fake-truncate is
// exactly this shape: it never sets Completion, on purpose, since it
// exists to script a mid-stream death.
func TestServeHTTPNonStreamingWithNoCompletionScriptedIsLoud(t *testing.T) {
	srv := New()
	srv.Register(ModelTruncate, truncateScenario())
	hs := newFakeHTTPServer(t, srv)

	status, _, body := rawPost(t, hs, ModelTruncate, false, "")
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500, not a silent empty success", status)
	}
	if body == "" {
		t.Fatal("body is empty, want an error explaining the missing Completion")
	}
}
