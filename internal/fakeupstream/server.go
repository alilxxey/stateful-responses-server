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
	"io"
	"net/http"
	"sync"
)

// Step is one scripted response. A Status of zero or http.StatusOK is a
// success: Chunks answers a streaming call, Completion a non-streaming one,
// picked by the request's own "stream" field. Any other Status is answered
// with that status and StatusBody verbatim, for both call shapes alike —
// a real chat.completions upstream returns an ordinary JSON error body even
// for a request that asked to stream, never a partial SSE response, so this
// fake does the same.
//
// TruncateAfter, when non-zero, caps how many elements of Chunks a
// streaming response actually writes and unconditionally suppresses the
// trailing "[DONE]" sentinel — a live connection that stops without ever
// signalling completion, indistinguishable on the wire from an upstream
// pod that died mid-response.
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
// arrived: Model and Stream are read from the request body so a test can
// assert on what the caller under test actually asked for, Body keeps the
// whole payload for anything Model/Stream does not already surface, and
// Auth is the literal Authorization header value — empty when the caller
// sent none at all, which is itself an assertable fact, not an omission.
type Request struct {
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

// Register scripts model's behaviour, replacing anything registered for it
// before, and resets that model's own call count to zero: a model that has
// already been called several times and then gets a new Scenario starts
// that Scenario's progression from its own beginning, not partway through.
func (s *Server) Register(model string, sc Scenario) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scenarios[model] = sc
	s.calls[model] = 0
}

// Requests returns every request this fake has received so far, in
// arrival order, as an independent copy: mutating the returned slice, or a
// later request arriving, never changes what an earlier call to Requests
// already returned.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Request, len(s.requests))
	copy(out, s.requests)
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

// requestEnvelope reads the two fields this fake routes and records on:
// everything else in the body is opaque to it and kept only in Request.Body.
type requestEnvelope struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

// ServeHTTP answers exactly one chat.completions call: it records the
// request, advances that model's Scenario by one call, and writes whatever
// the resulting Step scripts. The recording happens before the model lookup
// can fail, so a request against an unregistered model still shows up in
// Requests — a fake that silently dropped requests it did not know how to
// answer would hide the difference between "never called" and "called and
// rejected" from every test built on top of it.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		http.Error(w, `{"error":{"message":"could not read request body"}}`, http.StatusBadRequest)
		return
	}

	var env requestEnvelope
	// A body that is not even valid JSON still gets routed: env stays its
	// zero value, Model is "", which the lookup below treats exactly like
	// any other unregistered model rather than a special error shape — one
	// fewer distinct failure mode for a caller to special-case.
	_ = json.Unmarshal(body, &env)

	req := Request{
		Model:  env.Model,
		Stream: env.Stream,
		Body:   json.RawMessage(body),
		Auth:   r.Header.Get("Authorization"),
	}

	s.mu.Lock()
	s.requests = append(s.requests, req)
	sc, ok := s.scenarios[env.Model]
	var step Step
	if ok {
		call := s.calls[env.Model]
		s.calls[env.Model] = call + 1
		step = sc.stepAt(call)
	}
	s.mu.Unlock()

	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, notFoundBody(env.Model))
		return
	}

	if step.Status != 0 && step.Status != http.StatusOK {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(step.Status)
		io.WriteString(w, step.StatusBody)
		return
	}

	if req.Stream {
		s.writeStream(w, step)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	io.WriteString(w, step.Completion)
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
// moment the handler returns. TruncateAfter, when set, both limits how
// many Chunks are written and suppresses the closing "[DONE]" frame,
// modelling a connection that stops without ever saying it is done.
func (s *Server) writeStream(w http.ResponseWriter, step Step) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)

	n := len(step.Chunks)
	if step.TruncateAfter > 0 && step.TruncateAfter < n {
		n = step.TruncateAfter
	}
	for _, chunk := range step.Chunks[:n] {
		io.WriteString(w, "data: "+chunk+"\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}
	if step.TruncateAfter == 0 {
		io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}
}
