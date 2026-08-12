// Package fakeupstream is a scriptable stand-in for an OpenAI-compatible
// chat.completions backend. It answers every request purely from a
// pre-registered script keyed by the request's own "model" field, so a
// caller gets the same behaviour on every run: no live model, no network
// dependency, no ordering left to chance.
//
// A Scenario is a fixed sequence of Steps. The first call to a given model
// gets Steps[0], the second gets Steps[1], and so on; once the sequence is
// exhausted, every further call keeps getting the last Step — a permanently
// broken backend and a backend that recovers after N attempts are both just
// a Scenario with the failing Steps first and the steady-state one last.
package fakeupstream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// Step is one scripted response. A Status of zero, or anything in
// [200,300), is a success: Chunks answers a streaming call, Completion a
// non-streaming one, picked by the request's own "stream" field. Any other
// Status is answered with that status and StatusBody verbatim, for both
// call shapes alike — a real chat.completions upstream returns an ordinary
// JSON error body even for a request that asked to stream, never a partial
// SSE response, so this fake does the same.
//
// TruncateAfter, when positive, caps how many elements of Chunks a
// streaming response actually writes and suppresses the trailing "[DONE]"
// sentinel: the connection ends normally, but without ever having said it
// is done — the same wire shape as a body that ran out before signalling
// completion. It has no meaning for a non-streaming call: a Step that
// scripts only a truncated stream is a success step whose Completion is
// left unset on purpose, and a non-streaming request against it is treated
// as a scenario misconfiguration rather than answered with a silently
// empty body (see ServeHTTP).
type Step struct {
	Status        int
	StatusBody    string
	Chunks        []string
	Completion    string
	TruncateAfter int
}

// stepAt clamps call (0-based) to the last Step once the scenario runs out,
// so a caller never needs to special-case "what happens after the script
// ends" separately from "what the steady state looks like".
func (sc Scenario) stepAt(call int) Step {
	if len(sc.Steps) == 0 {
		return Step{}
	}
	if call >= len(sc.Steps) {
		call = len(sc.Steps) - 1
	}
	return sc.Steps[call]
}

// Scenario is the full scripted behaviour for one model.
type Scenario struct {
	Steps []Step
}

// Request is one call this fake actually received, recorded exactly as it
// arrived: Method and Path are the literal request line, Model and Stream
// are read from the body so a test can assert on what the caller under
// test actually asked for, Body keeps the whole payload for anything
// Model/Stream does not already surface, and Auth is the literal
// Authorization header value — empty when the caller sent none at all,
// which is itself an assertable fact, not an omission.
type Request struct {
	Method string
	Path   string
	Model  string
	Stream bool
	Body   json.RawMessage
	Auth   string
}

// Server is a scriptable chat.completions double. The zero value is not
// usable; construct one with New or Default. All methods are safe to call
// concurrently, including ServeHTTP, since a caller under test may issue
// several calls at once.
type Server struct {
	mu        sync.Mutex
	scenarios map[string]Scenario
	calls     map[string]int
	requests  []Request
}

// New returns an empty Server with no models registered. Every model must
// be added with Register before a request against it can succeed; a
// request naming an unregistered model gets 404, the same as a real
// deployment that was never told about that model.
func New() *Server {
	return &Server{
		scenarios: make(map[string]Scenario),
		calls:     make(map[string]int),
	}
}

// validateStep panics on a Step whose fields have no coherent meaning
// rather than letting Register accept it and having the misconfiguration
// surface later as a confusing response to whatever request happens to
// reach it: TruncateAfter counts frames, and a negative count has no
// meaning to cap at.
func validateStep(model string, index int, step Step) {
	if step.TruncateAfter < 0 {
		panic(fmt.Sprintf("fakeupstream: Register(%q): Steps[%d].TruncateAfter is negative (%d)", model, index, step.TruncateAfter))
	}
}

// Register scripts model's behaviour, replacing anything registered for it
// before, and resets that model's own call count to zero: a model that has
// already been called several times and then gets a new Scenario starts
// that Scenario's progression from its own beginning, not partway through.
func (s *Server) Register(model string, sc Scenario) {
	for i, step := range sc.Steps {
		validateStep(model, i, step)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.scenarios[model] = sc
	s.calls[model] = 0
}

// cloneRequest deep-copies r's Body so the returned Request shares no
// backing storage with the Server's own record: everything else on Request
// is either a string (immutable in Go) or a bool, so only Body needs it.
func cloneRequest(r Request) Request {
	r.Body = append(json.RawMessage(nil), r.Body...)
	return r
}

// Requests returns every request this fake has received so far, in
// arrival order, as an independent copy: mutating the returned slice, or
// writing through a returned Request's Body, or a later request arriving,
// never changes what an earlier call to Requests already returned.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Request, len(s.requests))
	for i, r := range s.requests {
		out[i] = cloneRequest(r)
	}
	return out
}

// Reset clears the recorded request log and rewinds every registered
// model's Scenario back to its first Step, without unregistering any
// model. This is what lets one Server, and its Default eight models, be
// reused across independent test cases instead of rebuilt for each one.
func (s *Server) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = nil
	for model := range s.calls {
		s.calls[model] = 0
	}
}

// requestEnvelope reads the two body fields this fake routes and records
// on: everything else in the body is opaque to it and kept only in
// Request.Body.
type requestEnvelope struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

// chatCompletionsSuffix is the one path a real caller ever posts to: every
// internal/upstream.Client appends exactly this to its configured base URL
// (see that package's own New), so this is what ServeHTTP checks a
// request's path against rather than accepting any path at all.
const chatCompletionsSuffix = "/chat/completions"

// writeJSONError writes one JSON error envelope with the given status,
// the shape every non-success response in this file uses.
func writeJSONError(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	io.WriteString(w, body)
}

// ServeHTTP answers exactly one chat.completions call: it records the
// request, rejects a wrong method or path loudly, advances the named
// model's Scenario by one call, and writes whatever the resulting Step
// scripts. Recording happens before any of those checks can fail, so a
// misrouted or unrecognised call still shows up in Requests — a fake that
// silently dropped a request it did not know how to answer would hide the
// difference between "never called" and "called and rejected" from every
// test built on top of it.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, `{"error":{"message":"could not read request body"}}`)
		return
	}

	var env requestEnvelope
	// A body that is not even valid JSON still gets routed: env stays its
	// zero value, Model is "", which the lookup below treats exactly like
	// any other unregistered model rather than a special error shape — one
	// fewer distinct failure mode for a caller to special-case.
	_ = json.Unmarshal(body, &env)

	req := Request{
		Method: r.Method,
		Path:   r.URL.Path,
		Model:  env.Model,
		Stream: env.Stream,
		Body:   json.RawMessage(body),
		Auth:   r.Header.Get("Authorization"),
	}

	s.mu.Lock()
	s.requests = append(s.requests, req)
	s.mu.Unlock()

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, `{"error":{"message":"method not allowed","type":"invalid_request_error","code":"method_not_allowed"}}`)
		return
	}
	if !strings.HasSuffix(r.URL.Path, chatCompletionsSuffix) {
		writeJSONError(w, http.StatusNotFound, `{"error":{"message":"the requested endpoint does not exist","type":"invalid_request_error","code":"not_found"}}`)
		return
	}

	s.mu.Lock()
	sc, ok := s.scenarios[env.Model]
	var step Step
	if ok {
		call := s.calls[env.Model]
		s.calls[env.Model] = call + 1
		step = sc.stepAt(call)
	}
	s.mu.Unlock()

	if !ok {
		writeJSONError(w, http.StatusNotFound, notFoundBody(env.Model))
		return
	}

	status := step.Status
	if status == 0 {
		status = http.StatusOK
	}
	if status < 200 || status >= 300 {
		writeJSONError(w, status, step.StatusBody)
		return
	}

	if !req.Stream {
		if step.Completion == "" {
			// A Step with no scripted Completion answering a non-streaming
			// call is (see Step's own doc comment) a scenario built for
			// streaming only, asked for the shape it was never given —
			// almost always a caller that forgot "stream": true, not an
			// intentional empty response. A silent 200 with a zero-byte
			// body would look like success to anything that only checks
			// the status code.
			writeJSONError(w, http.StatusInternalServerError, `{"error":{"message":"this scenario step scripts no non-streaming Completion; the request asked stream:false","type":"server_error","code":"fakeupstream_misconfigured"}}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, step.Completion)
		return
	}

	s.writeStream(w, step, status)
}

// notFoundBody is the JSON error envelope for a model nobody registered,
// shaped like a real chat.completions 404 so a caller's own error
// classifier sees the same fields it would against a live backend. model
// is JSON-escaped rather than interpolated raw, since it comes straight
// from the caller's own request body.
func notFoundBody(model string) string {
	b, _ := json.Marshal(model)
	return `{"error":{"message":"the model ` + string(b[1:len(b)-1]) + ` does not exist","type":"invalid_request_error","code":"model_not_found"}}`
}

// writeStream sends step's Chunks as one SSE response, each flushed
// individually and immediately: a client reading this connection sees each
// frame arrive as its own event, the same arrival pattern a real streaming
// backend produces, rather than the whole body appearing at once the
// moment the handler returns. TruncateAfter, when set, caps how many
// Chunks are written and suppresses the closing "[DONE]" frame.
func (s *Server) writeStream(w http.ResponseWriter, step Step, status int) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(status)

	rc := http.NewResponseController(w)

	n := len(step.Chunks)
	if step.TruncateAfter > 0 && step.TruncateAfter < n {
		n = step.TruncateAfter
	}

	for i := 0; i < n; i++ {
		io.WriteString(w, "data: "+step.Chunks[i]+"\n\n")
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			// The connection can no longer sustain more writes; continuing
			// to write into it would just accumulate errors this fake has
			// nowhere to report. Ending here, without the sentinel, is the
			// same shape a genuinely broken connection already has.
			return
		}
	}

	if step.TruncateAfter == 0 {
		io.WriteString(w, "data: [DONE]\n\n")
		rc.Flush()
	}
}
