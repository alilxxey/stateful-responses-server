package upstream

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
)

// codeInvalidRequest, codeInvalidAPIKey, codeNotFound, codeRateLimitExceeded
// and codeServerError duplicate internal/translate's Code* constants rather
// than importing them. internal/api imports this package for its Client
// type, so an import running the other way would cycle; internal/translate
// is the actual source of those five values (internal/api only re-exports
// them), and it never imports this package, so errors_test.go pins these
// against internal/translate's real constants instead of a shared symbol.
// A code that falls off this list can never reach a client, because the
// classification below only ever assigns one of these five.
const (
	codeInvalidRequest    = "invalid_request_error"
	codeInvalidAPIKey     = "invalid_api_key"
	codeNotFound          = "not_found"
	codeRateLimitExceeded = "rate_limit_exceeded"
	codeServerError       = "server_error"
)

// typeInvalidRequest, typeAuthentication, typeNotFound, typeRateLimit and
// typeServer duplicate the five internal/api.ErrorType* values the
// classification below ever produces (internal/api.ErrorTypePermission has
// no counterpart here: nothing in this file maps to it). The same cycle
// that rules out importing internal/translate's Code* from internal/api
// rules out importing internal/api's Type* here. Two of the five happen to
// share a literal with a Code constant above and are pinned against
// internal/translate the same way; the other three have no leaf package to
// import, so errors_test.go pins them against a literal string directly.
const (
	typeInvalidRequest = "invalid_request_error"
	typeAuthentication = "authentication_error"
	typeNotFound       = "not_found_error"
	typeRateLimit      = "rate_limit_error"
	typeServer         = "server_error"
)

// Fixed, non-body-derived messages, opaque about backend topology the same
// way internal/api's own generic messages are (compare writeInternal's "The
// server had an error while processing your request."): a client of this
// API should learn nothing about being proxied to a separate backend, so
// none of these say "upstream". The response body never reaches Message at
// all regardless of wording (see Classify); it lands on Err instead, for
// the log only.
const (
	msgAuthentication = "Incorrect API key provided."
	msgNotFound       = "The requested resource was not found."
	msgInvalidRequest = "The request could not be processed."
	msgRateLimit      = "Rate limit exceeded. Retry shortly."
	msgServerError    = "The server had an error while processing your request."
)

// The six transport classes Reason can report for a call that never
// produced a classified HTTP response. Together with the bounded HTTP
// status set, this keeps Reason's output space fixed: a caller using it as
// a metrics label cannot accidentally turn it into one series per distinct
// error string. Five of the six are checked in ClassifyTransport against a
// sentinel this package defines (ErrTruncated, ErrIncompleteBody) or one
// the standard context package defines (context.Canceled,
// context.DeadlineExceeded); reasonFrameTooLarge is the exception, checked
// against the standard library's own bufio.ErrTooLong directly, since that
// is the exact error the streaming reader's underlying scanner returns and
// this package has no reason to wrap it in a sentinel of its own.
const (
	reasonTimeout        = "timeout"
	reasonCanceled       = "canceled"
	reasonConnection     = "connection"
	reasonTruncated      = "truncated"
	reasonIncompleteBody = "incomplete_body"
	reasonFrameTooLarge  = "frame_too_large"
)

// ErrTruncated marks a stream that stopped before the upstream signalled
// completion. It is deliberately not retryable: by the time it is
// observed, chunks have already been translated and written to the client,
// so retrying would re-send output the client already received rather than
// recover anything.
var ErrTruncated = errors.New("upstream: response truncated mid-stream")

// ErrIncompleteBody is ErrTruncated's non-streaming counterpart: a
// non-streaming response body that could not be read to completion. It is
// deliberately not retryable, for a sharper reason than ErrTruncated's —
// nothing has been forwarded to a client yet, but the request already
// reached the upstream, which may already have produced (and billed) the
// full generation before the read broke, so resending it risks paying for
// the same completion twice rather than recovering anything.
var ErrIncompleteBody = errors.New("upstream: response body incomplete")

// Error is the outcome of classifying a failed upstream call, either an
// HTTP response Classify examined or a failure ClassifyTransport examined
// before any response existed. Code and Type mirror the OpenAI error
// vocabulary so a caller can hand them straight to a client-facing
// envelope without inventing its own mapping. Err carries the part that
// must never reach a client — the upstream response body, or the raw
// transport failure — kept only so a log can show it.
type Error struct {
	StatusCode int
	Code       string
	Type       string
	Message    string
	Err        error

	// reason is empty for an HTTP-status classification (Reason falls back
	// to the numeric status) and one of the five transport classes above
	// for a ClassifyTransport result, which never has a real status code.
	reason string
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("upstream: %s: %v", e.Type, e.Err)
	}
	return "upstream: " + e.Type
}

// Unwrap exposes Err so errors.Is/errors.As can see through a *Error to
// whatever produced it — a sentinel like ErrTruncated, a context error, or
// a plain transport failure.
func (e *Error) Unwrap() error { return e.Err }

// Reason names the specific bucket a caller can use as a bounded metrics
// label: the numeric HTTP status for a classified response, or one of the
// five transport classes for a call that never got one.
func (e *Error) Reason() string {
	if e.reason != "" {
		return e.reason
	}
	return strconv.Itoa(e.StatusCode)
}

// retryable decides IsRetryable's answer for this classification. A
// transport class is retryable only for reasonConnection: a dial or
// mid-request connection failure may succeed on a fresh attempt, whereas a
// canceled or expired context will not (retrying under the same deadline
// just times out again, and a canceled caller is not waiting for a
// result). ErrTruncated and ErrIncompleteBody are excluded for the reasons
// their own doc comments give; reasonFrameTooLarge is excluded for the
// same underlying reason as both, stated directly here since it names no
// sentinel of its own: by the time a frame can even be measured against
// the size limit, the response has already been established and the
// request has already reached the upstream, which may already be
// generating — and billing for — output regardless of how much, if any,
// of it has reached the client. An HTTP-status classification is
// retryable for a request timeout, a rate limit, or any 5xx: the other
// statuses this file classifies (400, 401, 403, 404, 422, 418, ...)
// describe something wrong with the request itself, which resending
// unchanged will not fix.
func (e *Error) retryable() bool {
	switch e.reason {
	case reasonConnection:
		return true
	case reasonTimeout, reasonCanceled, reasonTruncated, reasonIncompleteBody, reasonFrameTooLarge:
		return false
	}
	if e.StatusCode == http.StatusRequestTimeout || e.StatusCode == http.StatusTooManyRequests {
		return true
	}
	return e.StatusCode >= 500 && e.StatusCode < 600
}

// IsRetryable reports whether a failed upstream call is worth attempting
// again. err need not already be a *Error: anything else is run through
// ClassifyTransport first, so a caller can pass whatever the HTTP round
// trip itself returned without classifying it up front.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var uerr *Error
	if !errors.As(err, &uerr) {
		uerr = ClassifyTransport(err)
	}
	return uerr.retryable()
}

// Classify maps a non-2xx upstream HTTP response onto the closed error
// enum. body is the raw response body exactly as received; it is never
// assumed to be OpenAI-shaped JSON (see upstreamDetail), so classification
// itself does not touch it beyond logging.
//
// apiKeyMode decides whose fault a 401/403 actually is. Under
// APIKeyPassthrough (Client.Authorization's own default, including the zero
// value APIKeyMode("") - see that method's own switch) the caller's own
// bearer is what reached the upstream unchanged, so an upstream 401/403
// genuinely means the caller's own credential was rejected. Under
// APIKeyStatic or APIKeyNone this service itself holds (or withholds) the
// credential presented upstream — the caller's own bearer was already
// accepted by this server's own auth layer before this call was ever
// attempted — so a 401/403 here is this deployment's own misconfiguration,
// never the caller's. Telling the caller its own API key is wrong in that
// case is not merely imprecise, it points them at the one thing they cannot
// fix; see classifyAuthFailure's own doc comment for the resulting shape.
// The condition below is therefore an explicit allowlist of the two modes
// that actually withhold the caller's own bearer, not "anything but
// APIKeyPassthrough" - the zero value must fall through to the ordinary,
// passthrough classification exactly like Authorization's own default case
// does, not be treated as some third, unrecognised mode.
func Classify(status int, body []byte, apiKeyMode APIKeyMode) *Error {
	nonPassthrough := apiKeyMode == APIKeyStatic || apiKeyMode == APIKeyNone
	if (status == http.StatusUnauthorized || status == http.StatusForbidden) && nonPassthrough {
		return classifyAuthFailure(status, body)
	}
	code, typ, message := classifyStatus(status)
	return &Error{
		StatusCode: status,
		Code:       code,
		Type:       typ,
		Message:    message,
		Err:        detailError(status, body),
	}
}

// classifyAuthFailure renders a 401/403 this service's own credential
// caused, under a key mode where the caller's bearer never reached the
// upstream at all, as an opaque server-side failure rather than the
// caller's own authentication_error: StatusCode is remapped to 502, the
// same gateway-failure status ClassifyTransport already uses for "this
// service reached out on the caller's behalf and got nothing usable back",
// since that is exactly what happened here too — this deployment's own
// integration with its upstream is broken, not the request that triggered
// it.
func classifyAuthFailure(status int, body []byte) *Error {
	return &Error{
		StatusCode: http.StatusBadGateway,
		Code:       codeServerError,
		Type:       typeServer,
		Message:    msgServerError,
		Err:        detailError(status, body),
	}
}

func classifyStatus(status int) (code, typ, message string) {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return codeInvalidAPIKey, typeAuthentication, msgAuthentication
	case http.StatusNotFound:
		return codeNotFound, typeNotFound, msgNotFound
	case http.StatusTooManyRequests:
		return codeRateLimitExceeded, typeRateLimit, msgRateLimit
	}
	if status >= 500 {
		return codeServerError, typeServer, msgServerError
	}
	// Every other 4xx (400, 422, 418, ...) and anything else unrecognised
	// below 500 falls here: the upstream API's own error code set is not
	// something this file can enumerate exhaustively, so an unlisted 4xx
	// is treated the same as a malformed request rather than dropped.
	return codeInvalidRequest, typeInvalidRequest, msgInvalidRequest
}

const maxDetailBytes = 512

// upstreamDetail pulls error.message out of a JSON-shaped body. A gateway
// sitting in front of the upstream can just as easily answer with HTML, an
// empty body, or its own envelope that has no "error" object at all, so a
// body that fails to parse as JSON, or parses but carries no message, is
// truncated instead of dropped: whoever reads the log still gets to see
// what actually came back, capped so one oversized body cannot dominate a
// log line.
func upstreamDetail(body []byte) string {
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Error.Message != "" {
		return envelope.Error.Message
	}
	if len(body) > maxDetailBytes {
		return string(body[:maxDetailBytes])
	}
	return string(body)
}

func detailError(status int, body []byte) error {
	detail := upstreamDetail(body)
	if detail == "" {
		return fmt.Errorf("upstream: status %d", status)
	}
	return fmt.Errorf("upstream: status %d: %s", status, detail)
}

// ClassifyTransport maps a failure this package cannot resolve into an HTTP
// status: a canceled or expired context, a dial or mid-request connection
// failure — neither of which ever produced a response to classify — a
// truncated stream (ErrTruncated), an incomplete non-streaming body
// (ErrIncompleteBody) and an oversized streamed frame (bufio.ErrTooLong) —
// the three cases here that happen after a response has already started
// (see ErrTruncated's and ErrIncompleteBody's own doc comments, and
// retryable's own comment for why the third carries the same risk). Every
// case collapses to the same opaque server-error Code and Type, mirroring
// the choice internal/api's own writeInternal makes for handler-side
// failures: none of these describe something the caller did wrong that
// resending differently would fix, so there is nothing more specific to
// tell it. Reason and retryable are what actually distinguish them; the
// detail stays on Err for the log.
//
// Every case here is named explicitly rather than left to the fail-open
// default on purpose: a case reaching the default is retryable, so a
// sentinel this package itself defines and must never retry (like
// ErrIncompleteBody) needs its own named reason, or IsRetryable — the same
// predicate any future caller of this package consults — would answer
// retryable for the one failure that must never be retried.
//
// The two context cases are checked before ErrIncompleteBody and
// bufio.ErrTooLong: a caller can legitimately produce an error that wraps
// a context cause alongside either of them — an incomplete body read, or
// an oversized-frame read, that failed because its context was canceled
// or timed out mid-read, is exactly that shape. When both are present,
// reporting canceled/timeout is the more accurate and less alarming read:
// it names why the read actually stopped (an ordinary client disconnect
// or a deadline, not the upstream) rather than a bucket whose own
// reasoning describes a billing risk that does not apply to a caller that
// simply walked away. The relative order among these four cases — the two
// context ones, ErrIncompleteBody's and bufio.ErrTooLong's — never changes
// IsRetryable's answer, since all four are non-retryable regardless of
// which one wins the label; only which label a reader sees in
// upstream_errors_total depends on it.
func ClassifyTransport(err error) *Error {
	if err == nil {
		return nil
	}

	reason := reasonConnection
	switch {
	case errors.Is(err, ErrTruncated):
		reason = reasonTruncated
	case errors.Is(err, context.Canceled):
		reason = reasonCanceled
	case errors.Is(err, context.DeadlineExceeded):
		reason = reasonTimeout
	case errors.Is(err, ErrIncompleteBody):
		reason = reasonIncompleteBody
	case errors.Is(err, bufio.ErrTooLong):
		reason = reasonFrameTooLarge
	}

	return &Error{
		Code:    codeServerError,
		Type:    typeServer,
		Message: msgServerError,
		Err:     err,
		reason:  reason,
	}
}
