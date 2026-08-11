// Package upstream talks to the single configured OpenAI-compatible
// chat.completions endpoint. It knows nothing about models, routing or billing.
package upstream

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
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
		httpClient: &http.Client{Transport: transport},
		opts:       opts,
		endpoint:   strings.TrimRight(opts.BaseURL, "/") + "/chat/completions",
	}, nil
}

// Endpoint is the fully qualified chat.completions url.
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
