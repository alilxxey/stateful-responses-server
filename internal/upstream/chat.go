package upstream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// ChatOptions is one non-streaming chat.completions call. Body is the
// caller's already-rendered request, forwarded unchanged: this package
// knows nothing about what shape it carries.
type ChatOptions struct {
	Bearer  string
	Body    []byte
	Headers map[string]string
}

// ErrIncompleteBody marks a non-streaming response whose body could not be
// read to completion. It exists because retrying here is actively wrong
// rather than merely wasteful: the request already reached the upstream,
// which may already have produced (and billed) the full generation before
// the read broke, so resending it risks paying for the same completion
// twice rather than recovering anything. Complete treats it as terminal
// regardless of what remains of the retry budget or what IsRetryable would
// otherwise say about the wrapped read error.
var ErrIncompleteBody = errors.New("upstream: response body incomplete")

// backoffBase and backoffCeiling bound sleepBackoff's schedule: 100ms
// doubling on every attempt up to a 2s ceiling, so a long outage degrades
// into a steady 2s retry cadence instead of an ever-growing wait.
const (
	backoffBase    = 100 * time.Millisecond
	backoffCeiling = 2 * time.Second
)

// timeAfter is sleepBackoff's only source of real time, indirected through
// a package variable so a test can replace it with an instantly-firing
// stub that records the durations it was asked to wait on, and assert the
// schedule without ever actually waiting for it.
var timeAfter = time.After

// backoffDuration is the wait before retrying after the given zero-based
// attempt index has failed: attempt 0 waits backoffBase, each further
// attempt doubles, capped at backoffCeiling.
func backoffDuration(attempt int) time.Duration {
	d := backoffBase
	for i := 0; i < attempt; i++ {
		if d >= backoffCeiling {
			return backoffCeiling
		}
		d *= 2
	}
	if d > backoffCeiling {
		d = backoffCeiling
	}
	return d
}

// sleepBackoff waits out backoffDuration(attempt) or returns ctx's error
// early if ctx ends first, so a caller shutting down or hitting its own
// deadline mid-backoff is not held past either.
func sleepBackoff(ctx context.Context, attempt int) error {
	select {
	case <-timeAfter(backoffDuration(attempt)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// callContext derives the single deadline that bounds one Complete call in
// full, including every retry and backoff wait it takes. The shared
// http.Client carries no timeout of its own (see New's own comment: a
// client-level timeout would cut a long stream mid-flight for whichever
// future call shares this Client), so this context is the only thing that
// ever bounds a non-streaming call's wall time. A non-positive timeout
// leaves ctx's own deadline, if any, as the only bound.
func callContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

// newRequest builds one POST to endpoint carrying body unchanged. Caller
// headers are applied first so they can carry things like a request id,
// then Authorization is set (or, if setAuth is false, removed) last and
// unconditionally, so nothing in headers can ever override the credential
// this package's own APIKeyMode decided to present. GetBody is installed
// explicitly, rather than relied on implicitly via bytes.Reader's own
// support in net/http, so the transport can always replay the exact same
// bytes onto a fresh connection if the pooled one it picked was closed by
// the peer just as the request went out.
func newRequest(ctx context.Context, endpoint string, body []byte, headers map[string]string, authHeader string, setAuth bool) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	req.Header.Del("Authorization")
	if setAuth {
		req.Header.Set("Authorization", authHeader)
	}

	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}

	return req, nil
}

// countUpstreamError reports one failed attempt's classification through
// opts' callbacks: the reason label every failed attempt gets (whether or
// not the loop goes on to retry it), and, additionally, the raw error
// behind it when that reason is reasonConnection — the one value
// ClassifyTransport assigns only by falling through its switch's default,
// never by matching a named case, so it is the exact signal
// OnUnknownTransportError exists to surface (see Options' own doc comment).
func countUpstreamError(opts Options, cerr *Error) {
	if opts.OnUpstreamError != nil {
		opts.OnUpstreamError(cerr.Reason())
	}
	if cerr.reason == reasonConnection && opts.OnUnknownTransportError != nil {
		opts.OnUnknownTransportError(cerr.Err)
	}
}

// Complete posts one chat.completions request and returns the response
// body exactly as received, undecoded: this package does not know, and
// must not assume, what shape the caller expects back, so the JSON cost is
// paid wherever that shape is actually needed. A failed attempt is retried
// up to MaxRetries times when IsRetryable agrees it is worth retrying,
// waiting sleepBackoff's schedule between attempts, with one deliberate
// exception: a response whose body could not be read to completion (see
// ErrIncompleteBody) is never retried, because unlike every other failure
// here the request was already delivered.
func (c *Client) Complete(ctx context.Context, opts ChatOptions) ([]byte, error) {
	start := time.Now()
	defer func() {
		if c.opts.OnLatency != nil {
			c.opts.OnLatency(false, time.Since(start))
		}
	}()

	callCtx, cancel := callContext(ctx, c.opts.Timeout)
	defer cancel()

	authHeader, setAuth := c.Authorization(opts.Bearer)

	for attempt := 0; ; attempt++ {
		req, err := newRequest(callCtx, c.endpoint, opts.Body, opts.Headers, authHeader, setAuth)
		if err != nil {
			return nil, err
		}

		resp, doErr := c.httpClient.Do(req)
		if doErr != nil {
			cerr := ClassifyTransport(doErr)
			countUpstreamError(c.opts, cerr)
			if attempt >= c.opts.MaxRetries || !IsRetryable(cerr) {
				return nil, cerr
			}
			if serr := sleepBackoff(callCtx, attempt); serr != nil {
				return nil, ClassifyTransport(serr)
			}
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			cerr := ClassifyTransport(fmt.Errorf("%w: %v", ErrIncompleteBody, readErr))
			countUpstreamError(c.opts, cerr)
			// Terminal by construction, not by consulting IsRetryable:
			// ClassifyTransport does not recognise ErrIncompleteBody, so
			// its own fail-open default would otherwise call this
			// retryable, which is exactly the case ErrIncompleteBody's
			// doc comment says must never be retried.
			return nil, cerr
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return body, nil
		}

		cerr := Classify(resp.StatusCode, body)
		countUpstreamError(c.opts, cerr)
		if attempt >= c.opts.MaxRetries || !IsRetryable(cerr) {
			return nil, cerr
		}
		if serr := sleepBackoff(callCtx, attempt); serr != nil {
			return nil, ClassifyTransport(serr)
		}
	}
}
