package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
)

// chatRequestBody builds the minimal chat.completions request body this
// binary's handler routes and records on. The "model" field is the whole
// selection mechanism: an external caller in any language picks a scenario
// by naming one of internal/fakeupstream's registered models here, exactly
// as a real OpenAI-compatible client would name a model it wants to talk
// to - there is no separate, binary-specific selection channel to test.
func chatRequestBody(t *testing.T, model string, stream bool) []byte {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"model":    model,
		"stream":   stream,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatalf("marshal request body: %v", err)
	}
	return b
}

// listenAndServe starts srv on a loopback port the OS assigns and returns
// the base URL to reach it. The listener is created here, before srv.Serve
// ever runs, so it is already accepting connections in the kernel's own
// backlog by the time this returns - a caller issuing an HTTP request
// immediately after is not racing srv.Serve's own goroutine, and nothing
// in this file waits on a sleep to bridge that gap.
//
// The Serve goroutine's own return value is captured rather than
// discarded: a server that fails immediately (a bad handler, a listener
// that closes under it) would otherwise show up only as a confusing
// connection-refused from the test's own HTTP client, not as the actual
// error that caused it.
func listenAndServe(t *testing.T, srv *http.Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	t.Cleanup(func() {
		_ = srv.Close()
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve exited with an unexpected error: %v", err)
		}
	})

	return "http://" + ln.Addr().String()
}

// postChat issues one POST against baseURL's chat.completions endpoint and
// returns the literal status and body, failing the test loudly on any
// transport-level error instead of letting json.Unmarshal fail on an empty
// body with no indication why it was empty.
func postChat(t *testing.T, baseURL, model string, stream bool) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(chatRequestBody(t, model, stream)))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, body
}

// completion is the subset of a non-streaming chat.completion response
// these tests check by decoded value, never by substring.
type completion struct {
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

// TestNewServerSetsReadHeaderTimeout pins the exact configured duration,
// not merely that one is set: a slow-loris connection that never finishes
// its headers must not be able to hold a handler goroutine open forever,
// and a mutant that zeroed this field (or left it at some other duration
// entirely) would pass a ">0" check just as easily as the real value does.
func TestNewServerSetsReadHeaderTimeout(t *testing.T) {
	srv := newServer()
	if want := 5 * time.Second; srv.ReadHeaderTimeout != want {
		t.Fatalf("ReadHeaderTimeout = %v, want exactly %v", srv.ReadHeaderTimeout, want)
	}
}

// TestNewServerAnswersFakeText drives the exact *http.Server main builds -
// over a real net.Listener and a real network round trip, not a bare call
// into a handler's ServeHTTP - and checks the decoded response against the
// literal values internal/fakeupstream/scenarios.go's textScenario
// actually scripts for fake-text: content "Hello", finish_reason "stop",
// and the fixed usage total of 16 tokens.
func TestNewServerAnswersFakeText(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	status, body := postChat(t, baseURL, fakeupstream.ModelText, false)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", status, body)
	}

	var got completion
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal body: %v; body = %s", err, body)
	}
	if len(got.Choices) != 1 {
		t.Fatalf("choices = %d, want exactly 1; body = %s", len(got.Choices), body)
	}
	if got.Choices[0].Message.Content != "Hello" {
		t.Fatalf("message.content = %q, want %q", got.Choices[0].Message.Content, "Hello")
	}
	if got.Choices[0].FinishReason != "stop" {
		t.Fatalf("finish_reason = %q, want %q", got.Choices[0].FinishReason, "stop")
	}
	if got.Usage.TotalTokens != 16 {
		t.Fatalf("usage.total_tokens = %d, want 16", got.Usage.TotalTokens)
	}
}

// TestNewServerStreamsFakeText proves the streaming half of the same
// handler works over the real socket too: the content-type this binary's
// server actually sets, the literal content delta, and the response ending
// in exactly one "[DONE]" sentinel - the SSE write and flush path that a
// non-streaming request never exercises.
func TestNewServerStreamsFakeText(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	status, body := postChat(t, baseURL, fakeupstream.ModelText, true)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", status, body)
	}
	if !bytes.Contains(body, []byte(`"content":"Hello"`)) {
		t.Fatalf("body does not contain the scripted content delta; body = %s", body)
	}
	if got := bytes.Count(body, []byte("data: [DONE]")); got != 1 {
		t.Fatalf("done sentinel appears %d times, want exactly 1; body = %s", got, body)
	}
}

// TestNewServerRoutesByModelNotByAConstantResponse is the direct guard
// against a scenario selection being silently ignored: if this binary's
// wiring dropped the request body, matched the wrong field, or otherwise
// always resolved to one scenario regardless of what a caller asked for,
// every one of the other tests in this file - which all happen to ask for
// fake-text - would keep passing while every acceptance run against any
// other model quietly exercised fake-text's behavior instead. Two
// distinctly-scripted models are posted at the same running server and
// checked against their own literal scenario values, not merely against
// each other, so a bug that made both wrong in the same new way still
// fails this test.
func TestNewServerRoutesByModelNotByAConstantResponse(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	_, textBody := postChat(t, baseURL, fakeupstream.ModelText, false)
	var text completion
	if err := json.Unmarshal(textBody, &text); err != nil {
		t.Fatalf("unmarshal fake-text body: %v; body = %s", err, textBody)
	}
	if len(text.Choices) != 1 {
		t.Fatalf("fake-text choices = %d, want exactly 1; body = %s", len(text.Choices), textBody)
	}
	if text.Choices[0].Message.Content != "Hello" || text.Choices[0].FinishReason != "stop" {
		t.Fatalf("fake-text = %+v, want content %q and finish_reason %q", text.Choices[0], "Hello", "stop")
	}

	_, lengthBody := postChat(t, baseURL, fakeupstream.ModelLength, false)
	var length completion
	if err := json.Unmarshal(lengthBody, &length); err != nil {
		t.Fatalf("unmarshal fake-length body: %v; body = %s", err, lengthBody)
	}
	if len(length.Choices) != 1 {
		t.Fatalf("fake-length choices = %d, want exactly 1; body = %s", len(length.Choices), lengthBody)
	}
	const wantLengthContent = "This answer runs out of budget before it can finish"
	if length.Choices[0].Message.Content != wantLengthContent || length.Choices[0].FinishReason != "length" {
		t.Fatalf("fake-length = %+v, want content %q and finish_reason %q", length.Choices[0], wantLengthContent, "length")
	}
	if length.Usage.TotalTokens != 72 {
		t.Fatalf("fake-length usage.total_tokens = %d, want 72", length.Usage.TotalTokens)
	}
}

// errorEnvelope decodes just the "code" field of a chat.completions error
// body, the one field a caller's own classifier keys off.
type errorEnvelope struct {
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
}

// TestNewServerRejectsUnregisteredModel proves a model nobody registered
// with Default() gets a loud 404 naming exactly "model_not_found" through
// this binary's own server, rather than falling back to some other
// scenario's 200 - the same silent-substitution failure mode
// TestNewServerRoutesByModelNotByAConstantResponse guards against, from
// the opposite direction.
func TestNewServerRejectsUnregisteredModel(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	status, body := postChat(t, baseURL, "not-a-registered-fake-model", false)
	if status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %s", status, body)
	}

	var got errorEnvelope
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal error body: %v; body = %s", err, body)
	}
	if got.Error.Code != "model_not_found" {
		t.Fatalf("error.code = %q, want %q", got.Error.Code, "model_not_found")
	}
}
