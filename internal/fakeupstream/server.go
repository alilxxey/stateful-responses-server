// Package fakeupstream is a scriptable stand-in for an OpenAI-compatible
// /v1/chat/completions backend. It answers every request purely from a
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
	"time"
)

// Timing scripts how a streaming response unfolds in real time, on top of
// what Chunks already scripts in content, as two independent concerns.
// FirstByte delays the response's first byte by that long; the stream
// still completes normally afterward, respecting TruncateAfter and ending
// with the "[DONE]" sentinel exactly as it would with a nil Timing — a
// slow-starting backend that otherwise answers cleanly. HoldAfter is the
// separate, second concern: its zero value, nil, means no hold at all, so
// a Timing carrying only FirstByte is a pure delay with a real ending. Set
// to a non-nil value, it names how many of the (possibly TruncateAfter-
// capped) Chunks to write before holding the connection open instead —
// neither closing it nor ever sending the sentinel, because that is what a
// hold is — until Release is closed, the request's own context ends, or
// the Server itself is closed. A Step with a nil Timing behaves exactly as
// if this field did not exist.
//
// Release is deliberately a channel a test closes, not a duration this
// package waits out: a hold that ended on its own timer would be exactly
// the kind of sequencing-by-sleep this package exists to avoid elsewhere.
// A nil Release holds until the request's context ends on its own —
// modelling a backend that goes silent and stays silent until the client
// gives up — so a caller relying on that fallback never has to remember to
// close anything.
type Timing struct {
	FirstByte time.Duration
	HoldAfter *int
	Release   <-chan struct{}
}

// Step is one scripted response. A Status of zero, or anything in
// [200,300), is a success: Chunks answers a streaming call, Completion a
// non-streaming one, picked by the request's own "stream" field. Any other
// Status is answered with that status and StatusBody verbatim, for both
// call shapes alike — a real /v1/chat/completions upstream returns an ordinary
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
	Timing        *Timing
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

// Server is a scriptable /v1/chat/completions double. The zero value is not
// usable; construct one with New or Default. All methods are safe to call
// concurrently, including ServeHTTP, since a caller under test may issue
// several calls at once.
type Server struct {
	mu        sync.Mutex
	scenarios map[string]Scenario
	calls     map[string]int
	requests  []Request

	closeOnce sync.Once
	closed    chan struct{}
}

// New returns an empty Server with no models registered. Every model must
// be added with Register before a request against it can succeed; a
// request naming an unregistered model gets 404, the same as a real
// deployment that was never told about that model.
func New() *Server {
	return &Server{
		scenarios: make(map[string]Scenario),
		calls:     make(map[string]int),
		closed:    make(chan struct{}),
	}
}

// validateStep panics on a Step whose fields have no coherent meaning
// rather than letting Register accept it and having the misconfiguration
// surface later as a confusing response to whatever request happens to
// reach it: TruncateAfter and Timing.HoldAfter both count frames, and a
// negative count has no meaning to cap or hold at.
func validateStep(model string, index int, step Step) {
	if step.TruncateAfter < 0 {
		panic(fmt.Sprintf("fakeupstream: Register(%q): Steps[%d].TruncateAfter is negative (%d)", model, index, step.TruncateAfter))
	}
	if step.Timing != nil && step.Timing.HoldAfter != nil && *step.Timing.HoldAfter < 0 {
		panic(fmt.Sprintf("fakeupstream: Register(%q): Steps[%d].Timing.HoldAfter is negative (%d)", model, index, *step.Timing.HoldAfter))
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

// RequestCount reports how many requests this fake has received so far —
// the same number Requests' own length would report, without paying for a
// copy of the whole log just to check it.
func (s *Server) RequestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

// LastRequest returns the most recently received request and true, or the
// zero Request and false if none has arrived yet. This is the loud-by-
// default shape a test checking "did anything reach the fake" should use
// instead of indexing Requests()[0] (which panics with no message naming
// what went missing) or, worse, never checking Requests at all.
func (s *Server) LastRequest() (Request, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.requests) == 0 {
		return Request{}, false
	}
	return cloneRequest(s.requests[len(s.requests)-1]), true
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

// Close releases every request currently held open by a Step's Timing,
// regardless of whether that Step's own Release channel was ever closed,
// and makes every hold a no-op from then on. httptest.Server.Close blocks
// until every handler it dispatched has returned, so a Timing-scripted
// hold whose Release a caller forgot to close would otherwise wedge that
// Close call — and the whole test binary along with it — with nothing in
// the failure to point at why. Calling Close more than once is safe; only
// the first call has any effect.
//
// A caller pairing this with an httptest.Server wrapping the same Server
// must call this one first: `defer hs.Close(); defer srv.Close()` runs
// srv.Close before hs.Close, in that order, since deferred calls run in
// reverse of how they were registered.
func (s *Server) Close() {
	s.closeOnce.Do(func() { close(s.closed) })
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

// ServeHTTP answers exactly one /v1/chat/completions call: it records the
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

	s.writeStream(w, r, step, status)
}

// notFoundBody is the JSON error envelope for a model nobody registered,
// shaped like a real /v1/chat/completions 404 so a caller's own error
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
// Chunks are written and suppresses the closing "[DONE]" frame. Timing, if
// set, delays the first write by FirstByte; if it also names a HoldAfter,
// the connection holds open — on Release, the request context, or the
// Server's own Close — once that many of the (possibly TruncateAfter-
// capped) Chunks have been written, instead of ever reaching the sentinel.
// A Timing with no HoldAfter completes exactly like a nil Timing once
// FirstByte has elapsed: the delay and the hold are independent, and a
// Step can script the first without the second.
func (s *Server) writeStream(w http.ResponseWriter, r *http.Request, step Step, status int) {
	if step.Timing != nil {
		// A Server that has already been told to Close cannot honour a
		// delay or a hold: nothing would ever unblock either wait again
		// once s.closed already fired. Refusing loudly here, before any
		// byte of the response exists to commit to a status code, is what
		// keeps that case from looking identical to a genuinely clean,
		// empty-bodied success.
		select {
		case <-s.closed:
			writeJSONError(w, http.StatusInternalServerError, `{"error":{"message":"this fake Server has been closed; a Timing-scripted delay or hold can no longer be honoured","type":"server_error","code":"fakeupstream_closed"}}`)
			return
		default:
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(status)

	rc := http.NewResponseController(w)

	if step.Timing != nil && step.Timing.FirstByte > 0 {
		if !s.wait(r, step.Timing.FirstByte) {
			return
		}
	}

	n := len(step.Chunks)
	if step.TruncateAfter > 0 && step.TruncateAfter < n {
		n = step.TruncateAfter
	}

	holds := step.Timing != nil && step.Timing.HoldAfter != nil
	var hold int
	if holds {
		hold = min(*step.Timing.HoldAfter, n)
	}

	for i := 0; i <= n; i++ {
		if holds && i == hold {
			s.hold(r, step.Timing.Release)
			return
		}
		if i == n {
			break
		}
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

// wait blocks for d or until r's context ends or the Server is closed,
// reporting which happened: true only for the full delay elapsing. Used
// for Timing.FirstByte, the one genuine time-based wait this package
// performs — a scripted delay, not a sequencing mechanism, so nothing else
// in this package needs to wait on real time to stay correct.
func (s *Server) wait(r *http.Request, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-r.Context().Done():
		return false
	case <-s.closed:
		return false
	}
}

// hold blocks until release is closed, r's context ends, or the Server is
// closed — whichever happens first. A nil release blocks forever on its
// own case (a nil channel is never ready in a select), which is exactly
// how "hold until the request context ends, with no other way out" is
// expressed: the other two arms are what actually end it.
func (s *Server) hold(r *http.Request, release <-chan struct{}) {
	select {
	case <-release:
	case <-r.Context().Done():
	case <-s.closed:
	}
}
