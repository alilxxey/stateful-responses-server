package upstream

import (
	"context"
	"fmt"
	"io"
	"iter"
	"net/http"
	"time"

	"github.com/tmaxmax/go-sse"
)

// maxEventBytes bounds a single SSE frame sse.Read will accept before
// failing with a parse error: generous enough for the largest legitimate
// delta a chat.completions upstream sends in one event (a long tool-call
// argument fragment, or an uninterrupted content span), while still
// bounding how much of a runaway frame this package buffers before giving
// up on it.
const maxEventBytes = 1 << 20

// doneMarker is the sentinel chat.completions upstreams send as the final
// SSE data frame in place of any other close signal. It is compared
// against a frame's raw Data verbatim, the same as every other frame this
// file hands back through Data: this package frames bytes, it does not
// decode them.
const doneMarker = "[DONE]"

// Stream reads one server-sent-events chat.completions response frame by
// frame, undecoded. It is single-use and not safe for concurrent Next/Close
// calls, the same contract iter.Pull2's own next/stop pair carries: a
// caller drives Next from one goroutine until it returns false, then Close
// from that same goroutine (or after it), the same shape a *bufio.Scanner
// or an *http.Response.Body already asks of its caller.
type Stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *http.Response
	opts   Options

	next func() (sse.Event, error, bool)
	stop func()

	start       time.Time
	firstByteAt time.Time

	data      []byte
	completed bool
	err       error
	closed    bool
}

// Stream opens one chat.completions call and returns a live reader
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
func (c *Client) Stream(ctx context.Context, opts ChatOptions) (*Stream, error) {
	start := time.Now()
	callCtx, cancel := callContext(ctx, c.opts.Timeout)
	established := false
	defer func() {
		// Every exit below this point that does NOT reach the success
		// return leaves callCtx with nothing left to ever cancel it,
		// since a *Stream (whose own Close would do that) never gets
		// built on those paths. The success path sets established and
		// hands cancel to the *Stream instead.
		if !established {
			cancel()
		}
	}()

	authHeader, setAuth := c.Authorization(opts.Bearer)

	for attempt := 0; ; attempt++ {
		req, err := newRequest(callCtx, c.endpoint, opts.Body, opts.Headers, authHeader, setAuth)
		if err != nil {
			return nil, err
		}
		// A chat.completions error response is still ordinary JSON even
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
			cerr := Classify(resp.StatusCode, body)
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
			return false
		}
		s.data = []byte(ev.Data)
		return true
	}
}

// fail classifies why Next is ending in failure and reports it through
// opts.OnUpstreamError exactly once — the same one-classification,
// one-count-per-failure shape Complete's own retry loop uses (see
// countUpstreamError). raw is nil for a clean body close with no sentinel
// ever seen; non-nil for a genuine read or parse failure from sse.Read
// itself (an oversized frame, a mid-frame connection failure, ...).
//
// s.ctx is consulted BEFORE raw, not folded into the same wrapped error
// alongside ErrTruncated: a race between the peer closing cleanly and the
// context ending can leave raw nil even though the context is what
// actually ended the read, so ctx.Err() is the only reliable signal for
// that case, and checking it first (rather than only when raw also happens
// to mention it) is what keeps the two reasons from ever colliding into
// one label for both.
func (s *Stream) fail(raw error) {
	var cerr *Error
	switch {
	case s.ctx.Err() != nil && raw != nil:
		cerr = ClassifyTransport(fmt.Errorf("%w: %w", s.ctx.Err(), raw))
	case s.ctx.Err() != nil:
		cerr = ClassifyTransport(s.ctx.Err())
	case raw != nil:
		cerr = ClassifyTransport(fmt.Errorf("%w: %w", ErrTruncated, raw))
	default:
		cerr = ClassifyTransport(ErrTruncated)
	}

	s.err = cerr
	countUpstreamError(s.opts, cerr)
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
// none ever has. This is the observable fact a caller enforcing "a stream
// that has begun delivering bytes is never retried" needs: a zero value
// means nothing has reached the client yet and a fresh attempt would
// duplicate nothing, a set value means it would.
func (s *Stream) FirstByteAt() time.Time { return s.firstByteAt }

// Close ends the stream and is safe to call more than once; every call
// after the first is a no-op. The first call cancels the context before
// touching anything else: that is what actually interrupts a Next call
// still blocked reading the network, the same mechanism Complete's own
// context-cancellation path already relies on, so closing the response
// body and stopping the pull iterator afterward are both fast, already-
// unblocked operations rather than ones that could themselves hang waiting
// on a stalled peer. It then reports this call's total duration and, if
// any frame ever arrived, the time to the first one — both exactly once,
// since a caller may reasonably defer Close after Next has already
// returned false on its own.
func (s *Stream) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true

	s.cancel()
	closeErr := s.resp.Body.Close()
	s.stop()

	if !s.firstByteAt.IsZero() && s.opts.OnTTFT != nil {
		s.opts.OnTTFT(s.firstByteAt.Sub(s.start))
	}
	if s.opts.OnLatency != nil {
		s.opts.OnLatency(true, time.Since(s.start))
	}

	return closeErr
}
