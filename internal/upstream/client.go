// Package upstream talks to the single configured OpenAI-compatible
// /v1/chat/completions endpoint. It knows nothing about models, routing or billing.
//
// This package never imports internal/obs, so it raises no metrics and owns
// no counter of its own. Every observable signal it produces — a failed
// call's classification, an unrecognised transport failure, a call's
// latency — is reported through a caller-supplied callback on Options
// instead, the same shape internal/translate uses for OnUnknownRole and
// OnUnknownItem: this package decides WHAT happened, the caller decides
// what that means for its own metrics.
package upstream

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// APIKeyMode selects the credential presented upstream.
type APIKeyMode string

const (
	APIKeyPassthrough APIKeyMode = "passthrough"
	APIKeyStatic      APIKeyMode = "static"
	APIKeyNone        APIKeyMode = "none"
)

// ReasoningMode selects how reasoning text is recovered from a chunk: a
// dedicated field, inline think tags, or whichever of the two appears.
type ReasoningMode string

const (
	ReasoningAuto            ReasoningMode = "auto"
	ReasoningContentField    ReasoningMode = "reasoning_content"
	ReasoningInlineThinkTags ReasoningMode = "inline_think"
	// ReasoningInlineThinkTagsPreseeded is ReasoningInlineThinkTags for a
	// backend whose chat template pre-seeds the opening think marker before
	// the model's own tokens start, so a streamed delta only ever carries
	// the eventual close. A delta stream that never shows an opening marker
	// looks identical whether the backend pre-seeds it or simply never
	// thinks at all, so neither ReasoningAuto's own detection nor the plain
	// ReasoningInlineThinkTags mode can ever resolve to this one: it is
	// reachable only by an operator naming it here, in configuration.
	ReasoningInlineThinkTagsPreseeded ReasoningMode = "inline_think_preseeded"
)

type Options struct {
	BaseURL             string
	APIKeyMode          APIKeyMode
	APIKey              string
	Timeout             time.Duration
	ConnectTimeout      time.Duration
	MaxRetries          int
	MaxIdleConnsPerHost int
	ReasoningMode       ReasoningMode

	// OnUpstreamError fires once per failed call attempt, classified
	// reason only (see (*Error).Reason): the numeric HTTP status, or one
	// of the six transport classes ClassifyTransport can produce. It
	// fires whether or not the attempt goes on to be retried, so a
	// caller counting by reason sees real call volume rather than only
	// the attempts this package decided were worth retrying.
	OnUpstreamError func(reason string)

	// OnUnknownTransportError fires when a call fails with a transport
	// error ClassifyTransport could not place in one of its five named
	// classes (a canceled or expired context, a truncated stream, an
	// incomplete non-streaming body, an oversized streamed frame) and
	// fell through to its fail-open default instead. That default is
	// deliberately kept retryable — a
	// dial error, a DNS failure or a TLS handshake failure are all
	// harmless to retry, since nothing was delivered — but without this
	// hook the fallthrough is silent, so an ordinary dial error and a
	// genuinely unanticipated error shape are indistinguishable from
	// outside the package. A condition this package names and classifies
	// explicitly, like the two sentinels above, never reaches this
	// callback at all: it gets its own bounded reason instead, so this
	// signal stays reserved for shapes the package genuinely does not
	// model, the same distinction internal/obs's own unknown_* counters
	// draw between modelled and unmodelled input. Name and shape mirror
	// internal/translate's OnUnknownRole and OnUnknownItem: this package
	// reports what happened, the caller owns the metric.
	OnUnknownTransportError func(err error)

	// OnLatency fires exactly once per call, success or failure. For the
	// non-streaming path (streaming false), that is a single defer around
	// the whole of Complete, covering every retry and backoff wait it
	// took. For the streaming path (streaming true), it is Stream itself
	// when a call never establishes a connection (there is no *Stream left
	// to report through afterward); otherwise it is the returned *Stream,
	// the moment it is exhausted — the done marker arrived, or Next
	// classified a terminal failure — covering the stream's full lifetime
	// without waiting on whenever the caller gets around to calling Close.
	// Close still fires it, as a fallback, for a stream the caller
	// abandons before it was ever exhausted. Either way, a caller keeps
	// one latency observation per call, split by shape.
	OnLatency func(streaming bool, d time.Duration)

	// OnTTFT fires once for a stream that ever delivers a frame, the
	// moment the stream is exhausted (or, for one abandoned before that,
	// when Close runs instead — the same fallback OnLatency uses),
	// carrying the time from the call starting to that first frame
	// arriving. It never fires for a stream that failed before
	// establishing a connection (there is no *Stream yet to report
	// through) or one that ends having received nothing (there is no
	// first byte to time). Unlike OnLatency, which every call shape
	// reports, this exists only for the streaming path: a non-streaming
	// call's own latency already reports the time to its one and only
	// byte.
	OnTTFT func(d time.Duration)
}

type Client struct {
	httpClient *http.Client
	opts       Options
	endpoint   string
}

func New(opts Options) (*Client, error) {
	if opts.BaseURL == "" {
		return nil, errors.New("upstream: base url is required")
	}
	if opts.MaxIdleConnsPerHost <= 0 {
		opts.MaxIdleConnsPerHost = 128
	}
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 5 * time.Second
	}

	endpoint := strings.TrimRight(opts.BaseURL, "/") + "/chat/completions"
	// The same construction newRequest makes on every call, run once here
	// instead of discovering it is broken on the first real request: a
	// malformed BaseURL is a constant, deployment-wide misconfiguration,
	// not a transient failure, so every single request would fail the
	// identical way forever, silently, with nothing to alert on (this
	// package's own counters only fire from a call that was attempted at
	// all). A startup failure is impossible to miss; a per-request one
	// that never varies is easy to.
	if _, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint, nil); err != nil {
		return nil, fmt.Errorf("upstream: invalid endpoint: %w", err)
	}

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   opts.ConnectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          opts.MaxIdleConnsPerHost * 4,
		MaxIdleConnsPerHost:   opts.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
	}

	return &Client{
		// No client-level Timeout: it would cut a long stream mid-flight. The
		// per-request context carries the deadline instead.
		//
		// otelhttp wraps the transport rather than each call site so that both
		// shapes - the buffered chat call and the streamed one - get the same
		// client span and, more importantly, the same W3C traceparent header:
		// without it a trace stops at this service's own boundary and the time
		// spent inside the model server cannot be told apart from the time
		// spent reaching it. The span it opens ends when the response body is
		// closed, so a stream's span spans the stream. With tracing disabled
		// the global provider is a no-op and this costs a nil check per call.
		httpClient: &http.Client{Transport: otelhttp.NewTransport(transport)},
		opts:       opts,
		endpoint:   endpoint,
	}, nil
}

// Endpoint is the fully qualified /v1/chat/completions url.
func (c *Client) Endpoint() string { return c.endpoint }

// HTTPClient exposes the pooled client to the request layer.
func (c *Client) HTTPClient() *http.Client { return c.httpClient }

// Options returns the effective client options.
func (c *Client) Options() Options { return c.opts }

// Authorization returns the header value to present upstream for a caller
// bearer token, and whether the header should be set at all.
func (c *Client) Authorization(callerBearer string) (string, bool) {
	switch c.opts.APIKeyMode {
	case APIKeyStatic:
		return "Bearer " + c.opts.APIKey, c.opts.APIKey != ""
	case APIKeyNone:
		return "", false
	default:
		return "Bearer " + callerBearer, callerBearer != ""
	}
}

func (c *Client) Close() {
	c.httpClient.CloseIdleConnections()
}
