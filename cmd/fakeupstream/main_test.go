package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
)

// chatRequestBody builds the minimal /v1/chat/completions request body this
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

// postChat issues one POST against baseURL's /v1/chat/completions endpoint and
// returns the literal status, response headers and body, failing the test
// loudly on any transport-level error instead of letting json.Unmarshal
// fail on an empty body with no indication why it was empty.
func postChat(t *testing.T, baseURL, model string, stream bool) (int, http.Header, []byte) {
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
	return resp.StatusCode, resp.Header, body
}

// postReset issues one POST against baseURL's reset endpoint and returns
// the literal status, the one field an external caller of this binary can
// actually act on.
func postReset(t *testing.T, baseURL string) int {
	t.Helper()
	resp, err := http.Post(baseURL+"/reset", "", nil)
	if err != nil {
		t.Fatalf("post reset: %v", err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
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
	if want := 10 * time.Second; srv.ReadHeaderTimeout != want {
		t.Fatalf("ReadHeaderTimeout = %v, want exactly %v", srv.ReadHeaderTimeout, want)
	}
}

// TestNewServerSetsIdleTimeout pins the exact idle keep-alive bound: this
// binary is meant to be left running by hand, so an idle connection nobody
// is using must not be able to sit open forever, the same policy the main
// server binary in this module already applies to its own public server.
func TestNewServerSetsIdleTimeout(t *testing.T) {
	srv := newServer()
	if want := 120 * time.Second; srv.IdleTimeout != want {
		t.Fatalf("IdleTimeout = %v, want exactly %v", srv.IdleTimeout, want)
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

	status, _, body := postChat(t, baseURL, fakeupstream.ModelText, false)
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
// handler works over the real socket too: the exact Content-Type header
// this binary's server actually sets on a streaming response (read from
// the real response, not assumed), the literal content delta, and the
// response ending in exactly one "[DONE]" sentinel - the SSE write and
// flush path that a non-streaming request never exercises.
func TestNewServerStreamsFakeText(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	status, header, body := postChat(t, baseURL, fakeupstream.ModelText, true)
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", status, body)
	}
	if ct := header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want %q", ct, "text/event-stream")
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
// other model quietly exercised fake-text's behaviour instead. Two
// distinctly-scripted models are posted at the same running server and
// checked against their own literal scenario values, not merely against
// each other, so a bug that made both wrong in the same new way still
// fails this test.
func TestNewServerRoutesByModelNotByAConstantResponse(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	_, _, textBody := postChat(t, baseURL, fakeupstream.ModelText, false)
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

	_, _, lengthBody := postChat(t, baseURL, fakeupstream.ModelLength, false)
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

// errorEnvelope decodes just the "code" field of a /v1/chat/completions error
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

	status, _, body := postChat(t, baseURL, "not-a-registered-fake-model", false)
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

// TestResetEndpointRejectsNonPost proves the reset endpoint is not a plain
// GET-able trigger a stray crawler or health check could fire by accident:
// only POST rewinds anything.
func TestResetEndpointRejectsNonPost(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	resp, err := http.Get(baseURL + "/reset")
	if err != nil {
		t.Fatalf("get reset: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /reset status = %d, want 405", resp.StatusCode)
	}
}

// TestResetEndpointRewindsScenarioToFirstStep is the direct evidence a
// second manual walkthrough of a multi-step scenario behaves like the
// first: fake-flaky's own two-step script (429 then a repeating 200) is
// driven to its repeating steady state, reset over HTTP, and driven again
// from scratch, comparing the two walkthroughs call for call rather than
// merely checking the state changed somehow.
func TestResetEndpointRewindsScenarioToFirstStep(t *testing.T) {
	baseURL := listenAndServe(t, newServer())

	firstWalkthrough := func() (call1, call2, call3 int) {
		call1, _, _ = postChat(t, baseURL, fakeupstream.ModelFlaky, false)
		call2, _, _ = postChat(t, baseURL, fakeupstream.ModelFlaky, false)
		call3, _, _ = postChat(t, baseURL, fakeupstream.ModelFlaky, false)
		return
	}

	c1, c2, c3 := firstWalkthrough()
	if c1 != http.StatusTooManyRequests {
		t.Fatalf("walkthrough 1 call 1 status = %d, want 429 (the scenario's own first step)", c1)
	}
	if c2 != http.StatusOK {
		t.Fatalf("walkthrough 1 call 2 status = %d, want 200 (the scenario's second, repeating step)", c2)
	}
	if c3 != http.StatusOK {
		t.Fatalf("walkthrough 1 call 3 status = %d, want 200 (still the repeating step, before any reset)", c3)
	}

	if got := postReset(t, baseURL); got != http.StatusNoContent {
		t.Fatalf("POST /reset status = %d, want 204", got)
	}

	// Without the reset, this second walkthrough would see 200, 200, 200:
	// the scenario stuck on its final repeating step, exactly the silent
	// wrong-step failure mode a long-lived hand-driven process would
	// otherwise hit on any second run.
	r1, r2, r3 := firstWalkthrough()
	if r1 != c1 || r2 != c2 || r3 != c3 {
		t.Fatalf("walkthrough after reset = %d,%d,%d, want it to reproduce walkthrough 1 exactly = %d,%d,%d", r1, r2, r3, c1, c2, c3)
	}
}

// signalWriter forwards every Write to an underlying buffer and closes its
// own ready channel the first time a write happens, letting a test block
// until a concurrently-running goroutine has actually logged something
// instead of racing it with a sleep. Safe for the single-writer,
// single-reader-after-ready pattern every test below uses: the writer side
// (serve's own logger) and the reader side (the test, only after <-ready)
// never touch buf at the same time.
type signalWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	ready chan struct{}
	once  sync.Once
}

func newSignalWriter() *signalWriter {
	return &signalWriter{ready: make(chan struct{})}
}

func (w *signalWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	w.mu.Unlock()
	w.once.Do(func() { close(w.ready) })
	return n, err
}

func (w *signalWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// TestRunBindsFlagAddrAndServes drives run itself, not serve directly, so
// the -addr flag's own parsing is on the hook too: a caller passes
// "-addr 127.0.0.1:0", the log line is awaited via signalWriter rather
// than a sleep, the logged address is checked for exact equality (not mere
// non-emptiness) against a real successful request, and canceling ctx
// proves the graceful-shutdown branch returns 0.
func TestRunBindsFlagAddrAndServes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newSignalWriter()
	logger := log.New(out, "", 0)
	var stderr bytes.Buffer

	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"-addr", "127.0.0.1:0"}, &stderr, logger) }()

	select {
	case <-out.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not log the bound address before the deadline")
	}

	const prefix = "fakeupstream listening on "
	logged := out.String()
	if !strings.HasPrefix(logged, prefix) {
		t.Fatalf("log output = %q, want it to start with %q", logged, prefix)
	}
	addr := strings.TrimSpace(strings.TrimPrefix(logged, prefix))
	if addr == "" || addr == "127.0.0.1:0" {
		t.Fatalf("logged address = %q, want the OS-assigned port, not the raw -addr value", addr)
	}

	status, _, body := postChat(t, "http://"+addr, fakeupstream.ModelText, false)
	if status != http.StatusOK {
		t.Fatalf("request against the logged address: status = %d, want 200; body = %s", status, body)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run exit code = %d, want 0 on a graceful shutdown; stderr = %s", code, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after ctx was canceled")
	}
}

// TestRunReportsListenFailure occupies a real loopback port first, then
// points -addr at that exact same address: run's own net.Listen is
// guaranteed to fail, deterministically, with no reliance on any
// unavailable-port assumption. The exit code and the address named in
// stderr are both checked, not merely that run returned non-zero.
func TestRunReportsListenFailure(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy a port: %v", err)
	}
	defer occupied.Close()

	var stderr bytes.Buffer
	code := run(context.Background(), []string{"-addr", occupied.Addr().String()}, &stderr, log.New(io.Discard, "", 0))
	if code != 1 {
		t.Fatalf("run(...) = %d, want 1 on a listen failure; stderr = %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), occupied.Addr().String()) {
		t.Fatalf("stderr = %q, want it to name the address that failed to bind (%s)", stderr.String(), occupied.Addr().String())
	}
}

// TestServeReportsGenuineServeError forces srv.Serve to fail for a reason
// that is not the server's own graceful shutdown, by closing the listener
// before serve is ever called: Accept fails immediately regardless of
// goroutine scheduling, so this needs no synchronisation at all to be
// deterministic. This is the branch a mutant that inverted or dropped the
// "!errors.Is(err, http.ErrServerClosed)" check would get wrong: such a
// mutant would report this exact case as a clean exit (0) instead of a
// failure (1).
func TestServeReportsGenuineServeError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener before serve: %v", err)
	}

	var stderr bytes.Buffer
	code := serve(context.Background(), ln, &stderr, log.New(io.Discard, "", 0))
	if code != 1 {
		t.Fatalf("serve(...) = %d, want 1: Serve returned a genuine error, not http.ErrServerClosed", code)
	}
	if stderr.Len() == 0 {
		t.Fatal("stderr is empty, want the genuine Serve error reported")
	}
}
