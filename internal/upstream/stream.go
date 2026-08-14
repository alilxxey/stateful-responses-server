package upstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"sync"
	"time"

	"github.com/tmaxmax/go-sse"
)

// maxEventBytes bounds the total on-wire size of one SSE frame — every
// field line plus the terminating blank line — that sse.Read will accept
// before failing instead of parsing it: generous enough for the largest
// legitimate delta a /v1/chat/completions upstream sends in one event (a long
// tool-call argument fragment, or an uninterrupted content span), while
// still bounding how much of a single frame this package buffers before
// giving up on it. A frame whose on-wire size is exactly this many bytes
// is accepted; one byte more is refused with bufio.ErrTooLong, which
// ClassifyTransport classifies under its own reason distinct from an
// ordinary truncation (see fail and errors.go's own reasonFrameTooLarge).
const maxEventBytes = 1 << 20

// doneMarker is the sentinel /v1/chat/completions upstreams send as the final
// SSE data frame in place of any other close signal. It is compared
// against a frame's raw Data verbatim, the same as every other frame this
// file hands back through Data: this package frames bytes, it does not
// decode them.
const doneMarker = "[DONE]"

// Stream reads one server-sent-events /v1/chat/completions response frame by
// frame, undecoded. Next, and Data/Err/FirstByteAt (which only ever report
// what the most recent Next call left behind), are for a single goroutine
// to drive sequentially — the same contract a *bufio.Scanner or an
// *http.Response.Body already asks of its caller. Close is the one
// exception: it is safe to call from a different goroutine while Next is
// still blocked reading the network, or concurrently with another Close
// call, which is exactly the shape a caller abandoning a stalled or
// disconnected stream needs — that decision routinely arrives on a
// goroutine other than the one pulling frames. Calling Close is mandatory,
// even after Next has already returned false on its own: until it runs,
// the stream holds its connection open and leaks the goroutine sse.Read's
// pull iterator runs on.
type Stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *http.Response
	opts   Options

	next func() (sse.Event, error, bool)
	stop func()

	// pullMu is held for the full duration of any call that touches next,
	// stop or resp.Body: every Next call, from entry to return, and
	// Close's own cleanup. iter.Pull2 forbids calling next and stop
	// concurrently from two goroutines; this mutex is what actually
	// enforces that a Close running on another goroutine never touches
	// either while a Next call might still be mid-read, rather than only
	// documenting the requirement and hoping a caller respects it.
	pullMu sync.Mutex

	start       time.Time
	firstByteAt time.Time

	data      []byte
	completed bool
	err       error

	// finishOnce guards OnTTFT/OnLatency, fired exactly once regardless of
	// which of two places ends up calling finish: Next, the moment the
	// stream is exhausted, or Close, as the fallback for one Close ends
	// before that ever happens. See finish's own doc comment.
	finishOnce sync.Once

	closeOnce sync.Once
	closeErr  error
}

// Stream opens one /v1/chat/completions call and returns a live reader
// positioned before its first frame. opts.Body is forwarded exactly as
// Complete forwards it — this package does not inject "stream": true or
// otherwise inspect the body — asking the upstream to stream is the
// caller's own responsibility.
//
// Establishing the connection is retried under the exact policy Complete
// uses (IsRetryable, MaxRetries, sleepBackoff's schedule), but that retry
// loop stops the instant a 2xx response exists: from that point on this
// function hands the response to a *Stream and returns, permanently. A
// failure discovered later, while the caller pulls frames through Next,
// never reaches back into this loop — there is no path left that could
// retry it — which is what makes a partially delivered stream structurally
// impossible to resend, rather than merely policy-forbidden (see
// ErrTruncated's own doc comment for why resending one would be wrong).
//
// OnLatency fires exactly once for every call to Stream, success or
// failure, the same guarantee Complete gives it. A call that never
// establishes a connection has no *Stream to report through later, so it
// fires here, from this function's own exit; a call that does establish
// one hands that responsibility to the returned *Stream instead, which
// reports it the moment the stream is exhausted — covering its full
// lifetime rather than only how long establishing it took — or, for a
// stream the caller abandons before that, from Close as a fallback (see
// finish).
func (c *Client) Stream(ctx context.Context, opts ChatOptions) (*Stream, error) {
	start := time.Now()
	callCtx, cancel := callContext(ctx, c.opts.Timeout)
	established := false
	defer func() {
		// Every exit below this point that does NOT reach the success
		// return leaves callCtx with nothing left to ever cancel it, and
		// OnLatency with no *Stream left to fire it later, since a
		// *Stream (whose own finish would do both) never gets built on
		// those paths. The success path sets established, skipping both:
		// cancel and the one OnLatency observation both become the
		// *Stream's own to give out.
		if !established {
			cancel()
			if c.opts.OnLatency != nil {
				c.opts.OnLatency(true, time.Since(start))
			}
		}
	}()

	authHeader, setAuth := c.Authorization(opts.Bearer)

	for attempt := 0; ; attempt++ {
		req, err := newRequest(callCtx, c.endpoint, opts.Body, opts.Headers, authHeader, setAuth)
		if err != nil {
			return nil, err
		}
		// A /v1/chat/completions error response is still ordinary JSON even
		// for a request that asked to stream (see the non-2xx branch
		// below), so this only tells the upstream what a SUCCESSFUL
		// response should look like.
		req.Header.Set("Accept", "text/event-stream")

		resp, doErr := c.httpClient.Do(req)
		if doErr != nil {
			cerr := ClassifyTransport(doErr)
			countUpstreamError(c.opts, cerr)
			if attempt >= c.opts.MaxRetries || !IsRetryable(cerr) {
				return nil, cerr
			}
			if serr := sleepBackoff(callCtx, attempt); serr != nil {
				scerr := ClassifyTransport(serr)
				countUpstreamError(c.opts, scerr)
				return nil, scerr
			}
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			cerr := Classify(resp.StatusCode, body, c.opts.APIKeyMode)
			countUpstreamError(c.opts, cerr)
			if attempt >= c.opts.MaxRetries || !IsRetryable(cerr) {
				return nil, cerr
			}
			if serr := sleepBackoff(callCtx, attempt); serr != nil {
				scerr := ClassifyTransport(serr)
				countUpstreamError(c.opts, scerr)
				return nil, scerr
			}
			continue
		}

		established = true
		next, stop := iter.Pull2(sse.Read(resp.Body, &sse.ReadConfig{MaxEventSize: maxEventBytes}))
		return &Stream{
			ctx:    callCtx,
			cancel: cancel,
			resp:   resp,
			opts:   c.opts,
			next:   next,
			stop:   stop,
			start:  start,
		}, nil
	}
}

// Next advances to the next non-empty data frame, filing its bytes for Data
// to return, and reports whether one was found. A comment frame or a blank
// keepalive never reaches this file at all (sse.Read itself never yields
// either), but a frame carrying only an event/id/retry field with no data
// line does, as an event whose Data is empty; Next skips it and pulls
// again rather than surfacing an empty frame.
//
// Next returns false once the stream is over, for any of three reasons Err
// distinguishes afterward: the doneMarker sentinel arrived (Err returns
// nil), the body ended without it while the context was still live (Err
// wraps ErrTruncated — see that sentinel's own doc comment for why this is
// the dangerous ending, not merely an ordinary one), or the context itself
// ended first (Err wraps whichever of context.Canceled /
// context.DeadlineExceeded ctx.Err() reports, never ErrTruncated — a
// caller that walked away or hit its own deadline is told exactly that,
// not a generic truncation warning that implies something went wrong
// upstream). Once Next has returned false it keeps returning false without
// pulling any further frame.
func (s *Stream) Next() bool {
	if s.completed || s.err != nil {
		return false
	}

	s.pullMu.Lock()
	defer s.pullMu.Unlock()

	for {
		ev, rawErr, ok := s.next()
		if !ok {
			s.fail(nil)
			return false
		}
		if rawErr != nil {
			s.fail(rawErr)
			return false
		}
		if s.firstByteAt.IsZero() {
			s.firstByteAt = time.Now()
		}
		if ev.Data == "" {
			continue
		}
		if ev.Data == doneMarker {
			s.completed = true
			s.finish()
			return false
		}
		s.data = []byte(ev.Data)
		return true
	}
}

// fail classifies why Next is ending in failure and reports it through
// opts.OnUpstreamError exactly once — the same one-classification,
// one-count-per-failure shape Complete's own retry loop uses (see
// countUpstreamError) — then calls finish, since a failure is as much an
// exhaustion of the stream as the done marker arriving is. raw is nil for
// a clean body close with no sentinel ever seen; non-nil for a genuine
// read or parse failure from sse.Read itself (an oversized frame, a
// mid-frame connection failure, ...).
//
// s.ctx is consulted BEFORE raw, not folded into the same wrapped error
// alongside ErrTruncated: a race between the peer closing cleanly and the
// context ending can leave raw nil even though the context is what
// actually ended the read, so ctx.Err() is the only reliable signal for
// that case, and checking it first (rather than only when raw also happens
// to mention it) is what keeps the two reasons from ever colliding into
// one label for both.
//
// A raw error wrapping bufio.ErrTooLong — sse.Read's own parser rejecting a
// frame past maxEventBytes — is routed straight to ClassifyTransport
// rather than wrapped in ErrTruncated first: ClassifyTransport itself now
// names bufio.ErrTooLong as its own case, checked after the two context
// cases so a cancelled or expired context still outranks it exactly the
// way it outranks ErrTruncated and ErrIncompleteBody, and wrapping
// ErrTruncated around it here would make ErrTruncated's own, earlier case
// win the label instead, erasing the distinction ClassifyTransport now
// draws.
func (s *Stream) fail(raw error) {
	var cerr *Error
	switch {
	case s.ctx.Err() != nil && raw != nil:
		cerr = ClassifyTransport(fmt.Errorf("%w: %w", s.ctx.Err(), raw))
	case s.ctx.Err() != nil:
		cerr = ClassifyTransport(s.ctx.Err())
	case raw != nil && errors.Is(raw, bufio.ErrTooLong):
		cerr = ClassifyTransport(raw)
	case raw != nil:
		cerr = ClassifyTransport(fmt.Errorf("%w: %w", ErrTruncated, raw))
	default:
		cerr = ClassifyTransport(ErrTruncated)
	}

	s.err = cerr
	countUpstreamError(s.opts, cerr)
	s.finish()
}

// Data returns the current frame's raw SSE data payload exactly as
// received: never parsed, never validated as JSON, so a frame that is not
// even JSON-shaped still comes through untouched. Valid only after a Next
// call that returned true; the returned slice is not reused by a later
// Next call, so a caller may hold onto it past that call.
func (s *Stream) Data() []byte { return s.data }

// Err reports why Next returned false: nil if the doneMarker sentinel
// ended the stream normally, the classified failure otherwise. It is nil
// until Next has returned false at least once.
func (s *Stream) Err() error { return s.err }

// FirstByteAt reports when the first frame arrived, or the zero Time if
// none ever has: it answers whether a frame has reached the client, and
// nothing more. It is NOT a licence to retry on its own. By the time
// Stream has returned at all, the request has already reached the
// upstream, which may already be generating — and billing for — a full
// completion regardless of whether any frame has been forwarded yet, the
// same reasoning ErrIncompleteBody's own doc comment gives for its
// non-streaming counterpart: an established stream that has emitted
// nothing during a slow prefill, or that died with only keepalives sent so
// far, still reports a zero FirstByteAt while the upstream may already be
// committed to producing output. A caller deciding whether re-issuing the
// request is safe needs to reason about that possibility too, not treat
// this value alone as the answer.
func (s *Stream) FirstByteAt() time.Time { return s.firstByteAt }

// finish reports OnTTFT and OnLatency exactly once, no matter which of two
// places calls it: Next, the moment the stream is actually exhausted (the
// done marker arrived, or a terminal failure was classified — see Next and
// fail), which is what keeps a successful stream's own latency from
// growing by however long the caller takes to get around to calling Close
// afterward; or Close, as the fallback for a stream the caller abandons
// before either of those ever happens. Both call sites already hold
// pullMu when they call this, which is what makes reading firstByteAt here
// safe: it is written only by Next, itself only while holding the same
// lock.
func (s *Stream) finish() {
	s.finishOnce.Do(func() {
		if !s.firstByteAt.IsZero() && s.opts.OnTTFT != nil {
			s.opts.OnTTFT(s.firstByteAt.Sub(s.start))
		}
		if s.opts.OnLatency != nil {
			s.opts.OnLatency(true, time.Since(s.start))
		}
	})
}

// Close ends the stream. It is safe to call more than once — every call
// after the first is a no-op, both when they run one after another and
// when they run concurrently — and it is safe to call from a different
// goroutine while a Next call on this same Stream is still blocked reading
// the network, which is the shape a caller abandoning a stalled or
// disconnected stream actually needs (see the struct doc). Every effect
// below runs exactly once no matter how many goroutines call this or how
// many times. It also calls finish, but for an already-exhausted stream —
// the ordinary case, since a caller almost always drains Next to
// completion before closing — that call finds OnTTFT and OnLatency already
// reported and does nothing further; see finish's own doc comment for the
// one case where Close is what actually reports them.
//
// The context is cancelled before this method touches next, stop or
// resp.Body at all: that is what actually interrupts a Next call currently
// blocked reading the network on another goroutine, the same mechanism
// Complete's own context-cancellation path already relies on. Once that
// read unblocks, the blocked Next call's own hold on pullMu is released,
// and the Lock below — already waiting on it — proceeds: this method never
// calls into the pull iterator or the response body while a Next call
// might still own them, so the two are fully serialised rather than merely
// unlikely to collide. The unlock is deferred, not explicit, so a panic
// inside Body.Close or stop still releases pullMu on the way out instead
// of wedging it forever with closeOnce already spent — every later Next or
// Close call on this same Stream would otherwise block on that lock with
// no way left to ever acquire it.
func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()

		s.pullMu.Lock()
		defer s.pullMu.Unlock()

		s.closeErr = s.resp.Body.Close()
		s.stop()
		s.finish()
	})
	return s.closeErr
}
