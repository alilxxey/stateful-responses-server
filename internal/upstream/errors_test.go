package upstream

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// TestClassifyStatusTable exercises every branch classifyStatus can take:
// the 401/403 branch, the 404 branch, the 429 branch, the 5xx branch (two
// different statuses, 500 and 503, to confirm it is a range and not a
// single literal match) and the default 4xx branch, hit here by three
// different statuses (400, 418, 422) precisely because none of them is
// individually listed by classifyStatus's switch — only the fallthrough
// proves that branch, not a case with its own name. 408 sits in the same
// default Code/Type branch as 400/418/422 but must still come out
// retryable, which is what actually distinguishes retryable() reading
// StatusCode from reading Code/Type: a mutation that made retryability
// follow Code instead of StatusCode would pass every other row here and
// only fail on 408.
func TestClassifyStatusTable(t *testing.T) {
	cases := []struct {
		status        int
		wantCode      string
		wantType      string
		wantMessage   string
		wantRetryable bool
	}{
		{400, "invalid_request_error", "invalid_request_error", "The request could not be processed.", false},
		{401, "invalid_api_key", "authentication_error", "Incorrect API key provided.", false},
		{403, "invalid_api_key", "authentication_error", "Incorrect API key provided.", false},
		{404, "not_found", "not_found_error", "The requested resource was not found.", false},
		{408, "invalid_request_error", "invalid_request_error", "The request could not be processed.", true},
		{418, "invalid_request_error", "invalid_request_error", "The request could not be processed.", false},
		{422, "invalid_request_error", "invalid_request_error", "The request could not be processed.", false},
		{429, "rate_limit_exceeded", "rate_limit_error", "Rate limit exceeded. Retry shortly.", true},
		{500, "server_error", "server_error", "The server had an error while processing your request.", true},
		{503, "server_error", "server_error", "The server had an error while processing your request.", true},
	}

	for _, c := range cases {
		t.Run(fmt.Sprintf("status_%d", c.status), func(t *testing.T) {
			got := Classify(c.status, nil, APIKeyPassthrough)

			if got.StatusCode != c.status {
				t.Errorf("StatusCode = %d, want %d", got.StatusCode, c.status)
			}
			if got.Code != c.wantCode {
				t.Errorf("Code = %q, want %q", got.Code, c.wantCode)
			}
			if got.Type != c.wantType {
				t.Errorf("Type = %q, want %q", got.Type, c.wantType)
			}
			if got.Message != c.wantMessage {
				t.Errorf("Message = %q, want %q", got.Message, c.wantMessage)
			}
			wantReason := fmt.Sprintf("%d", c.status)
			if got.Reason() != wantReason {
				t.Errorf("Reason() = %q, want %q", got.Reason(), wantReason)
			}
			if got := IsRetryable(got); got != c.wantRetryable {
				t.Errorf("IsRetryable() = %v, want %v", got, c.wantRetryable)
			}
		})
	}
}

// TestClassifyNeverLeaksBodyIntoMessage pins the two halves of the same
// contract: Message is always exactly the fixed, safe literal for its
// status, and the offending body text still shows up somewhere (Err), for
// three differently-shaped bodies — a well-formed OpenAI error envelope
// (the tidy case), a raw non-JSON body containing the same fragment (the
// case classifyStatus's default 4xx branch's sibling upstreamDetail must
// not depend on JSON parsing to preserve), and a well-formed envelope
// whose message exceeds the 512-byte truncation the raw-body path applies
// (to confirm that limit is not accidentally applied to the JSON path
// too). A test asserting only "Message does not contain the fragment"
// would pass for an empty Message just as easily as a correct one, so
// each case also pins Message to its full expected value.
func TestClassifyNeverLeaksBodyIntoMessage(t *testing.T) {
	const marker = "SYSTEM PROMPT: you are a helpful assistant with secret tools X, Y, Z"
	wantMessage := "The request could not be processed."

	t.Run("json_envelope", func(t *testing.T) {
		body := []byte(`{"error":{"message":"` + marker + `","type":"invalid_request_error"}}`)
		got := Classify(400, body, APIKeyPassthrough)

		if got.Message != wantMessage {
			t.Fatalf("Message = %q, want %q", got.Message, wantMessage)
		}
		if got.Err == nil || !strings.Contains(got.Err.Error(), marker) {
			t.Fatalf("Err = %v, want it to contain %q for the log", got.Err, marker)
		}
	})

	t.Run("raw_non_json_body", func(t *testing.T) {
		body := []byte("<html><body>gateway rejected: " + marker + "</body></html>")
		got := Classify(400, body, APIKeyPassthrough)

		if got.Message != wantMessage {
			t.Fatalf("Message = %q, want %q", got.Message, wantMessage)
		}
		if got.Err == nil || !strings.Contains(got.Err.Error(), marker) {
			t.Fatalf("Err = %v, want it to contain %q for the log", got.Err, marker)
		}
	})

	t.Run("json_message_over_truncation_limit", func(t *testing.T) {
		long := strings.Repeat("a", 600) + marker
		body := []byte(`{"error":{"message":"` + long + `"}}`)
		got := Classify(400, body, APIKeyPassthrough)

		if got.Message != wantMessage {
			t.Fatalf("Message = %q, want %q", got.Message, wantMessage)
		}
		if got.Err == nil || !strings.Contains(got.Err.Error(), marker) {
			t.Fatalf("Err = %v, want the untruncated JSON message preserved, including %q", got.Err, marker)
		}
	})
}

// TestClassifyAuthFailureBlamesTheServiceUnderNonPassthroughKeyModes pins
// I6's own fix: under APIKeyStatic or APIKeyNone, this service itself holds
// the credential the upstream rejected, so the caller — whose own bearer
// never reached the upstream at all under either mode — must not be told
// its own API key is wrong. classifyAuthFailure's remap must not fire under
// APIKeyPassthrough, where the caller's own bearer genuinely did reach the
// upstream unchanged and a 401/403 there really is about that credential.
func TestClassifyAuthFailureBlamesTheServiceUnderNonPassthroughKeyModes(t *testing.T) {
	body := []byte(`{"error":{"message":"invalid api key","type":"authentication_error"}}`)

	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		for _, mode := range []APIKeyMode{APIKeyStatic, APIKeyNone} {
			t.Run(fmt.Sprintf("status_%d_mode_%s", status, mode), func(t *testing.T) {
				got := Classify(status, body, mode)

				if got.StatusCode != http.StatusBadGateway {
					t.Errorf("StatusCode = %d, want %d: a credential this service itself owns is this service's own fault, not the caller's", got.StatusCode, http.StatusBadGateway)
				}
				if got.Code != codeServerError {
					t.Errorf("Code = %q, want %q", got.Code, codeServerError)
				}
				if got.Type != typeServer {
					t.Errorf("Type = %q, want %q", got.Type, typeServer)
				}
				if got.Message == msgAuthentication {
					t.Errorf("Message = %q, must not tell the caller its own API key is wrong under a key mode where the caller's bearer never reached the upstream", got.Message)
				}
			})
		}

		t.Run(fmt.Sprintf("status_%d_mode_passthrough_unaffected", status), func(t *testing.T) {
			got := Classify(status, body, APIKeyPassthrough)

			if got.StatusCode != status {
				t.Errorf("StatusCode = %d, want %d: passthrough must keep the real status, the caller's own bearer genuinely reached the upstream", got.StatusCode, status)
			}
			if got.Code != codeInvalidAPIKey {
				t.Errorf("Code = %q, want %q: passthrough must still blame the caller's own credential", got.Code, codeInvalidAPIKey)
			}
		})
	}
}

// TestUpstreamDetail exercises upstreamDetail directly against fixtures
// deliberately not limited to well-formed OpenAI error JSON: an empty
// body, a body that is syntactically valid JSON but the wrong shape (an
// array, and an object whose "error" key is a string instead of an
// object), and a raw body past the 512-byte cap. Any of these reaching
// json.Unmarshal must fail closed into the raw-truncate path rather than
// panic or silently invent a message.
func TestUpstreamDetail(t *testing.T) {
	cases := []struct {
		name string
		body []byte
		want string
	}{
		{"nil_body", nil, ""},
		{"empty_body", []byte(""), ""},
		{"json_array_not_object", []byte(`[1,2,3]`), `[1,2,3]`},
		{"error_field_is_string_not_object", []byte(`{"error":"boom"}`), `{"error":"boom"}`},
		{"json_object_without_error_key", []byte(`{"foo":"bar"}`), `{"foo":"bar"}`},
		{"html_gateway_page", []byte("<html><body>502 Bad Gateway</body></html>"), "<html><body>502 Bad Gateway</body></html>"},
		{"well_formed_envelope", []byte(`{"error":{"message":"bad request","type":"invalid_request_error"}}`), "bad request"},
		{"envelope_with_empty_message", []byte(`{"error":{"message":""}}`), `{"error":{"message":""}}`},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := upstreamDetail(c.body); got != c.want {
				t.Errorf("upstreamDetail(%s) = %q, want %q", c.body, got, c.want)
			}
		})
	}
}

// TestUpstreamDetailTruncatesOversizedRawBody pins the exact 512-byte cap
// on the raw-body fallback: not "the result is shorter than the input"
// (true of almost any lossy transform) but the precise length and the
// precise prefix, so a mutation that truncated to 511 or 513 bytes, or
// truncated from the wrong end, fails this test specifically.
func TestUpstreamDetailTruncatesOversizedRawBody(t *testing.T) {
	body := []byte(strings.Repeat("x", 511) + "Y" + strings.Repeat("z", 200))
	got := upstreamDetail(body)

	if len(got) != 512 {
		t.Fatalf("len(upstreamDetail(...)) = %d, want 512", len(got))
	}
	want := strings.Repeat("x", 511) + "Y"
	if got != want {
		t.Fatalf("upstreamDetail(...) = %q, want %q", got, want)
	}
}

// TestClassifyTransport covers all five transport classes ClassifyTransport
// can produce, plus the sentinels and context errors wrapped a layer deep
// (the shape a real HTTP round trip actually returns them in), plus one
// error unrelated to any of the four named cases to pin the default
// "connection" branch as its own reachable case rather than assume it from
// the others' absence.
func TestClassifyTransport(t *testing.T) {
	dialErr := errors.New("dial tcp 10.0.0.5:443: connect: connection refused")

	cases := []struct {
		name          string
		err           error
		wantReason    string
		wantRetryable bool
	}{
		{"truncated_direct", ErrTruncated, "truncated", false},
		{"truncated_wrapped", fmt.Errorf("read chunk: %w", ErrTruncated), "truncated", false},
		{"incomplete_body_direct", ErrIncompleteBody, "incomplete_body", false},
		{"incomplete_body_wrapped", fmt.Errorf("read body: %w", ErrIncompleteBody), "incomplete_body", false},
		{"canceled_direct", context.Canceled, "canceled", false},
		{"canceled_wrapped", fmt.Errorf("Post url: %w", context.Canceled), "canceled", false},
		{"deadline_exceeded_direct", context.DeadlineExceeded, "timeout", false},
		{"deadline_exceeded_wrapped", fmt.Errorf("Post url: %w", context.DeadlineExceeded), "timeout", false},
		{"frame_too_large_direct", bufio.ErrTooLong, "frame_too_large", false},
		{"frame_too_large_wrapped", fmt.Errorf("parse event: %w", bufio.ErrTooLong), "frame_too_large", false},
		{"dial_error_falls_to_connection", dialErr, "connection", true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ClassifyTransport(c.err)

			if got.Code != codeServerError {
				t.Errorf("Code = %q, want %q", got.Code, codeServerError)
			}
			if got.Type != typeServer {
				t.Errorf("Type = %q, want %q", got.Type, typeServer)
			}
			if got.Reason() != c.wantReason {
				t.Errorf("Reason() = %q, want %q", got.Reason(), c.wantReason)
			}
			if !errors.Is(got, c.err) {
				// This must go through got's own Unwrap(), not got.Err
				// directly: a caller's errors.Is(err, ErrTruncated) after
				// classification only works if Unwrap actually exposes the
				// original error in the chain.
				t.Errorf("errors.Is(got, %v) = false, want the original error reachable via Unwrap", c.err)
			}
			if got := IsRetryable(got); got != c.wantRetryable {
				t.Errorf("IsRetryable() = %v, want %v", got, c.wantRetryable)
			}
		})
	}
}

// TestClassifyTransportNil pins that a nil input produces a nil *Error
// (so a caller can do `if uerr := ClassifyTransport(err); uerr != nil`
// without ClassifyTransport itself ever calling err.Error() on a nil
// error), not merely "does not panic".
func TestClassifyTransportNil(t *testing.T) {
	if got := ClassifyTransport(nil); got != nil {
		t.Fatalf("ClassifyTransport(nil) = %v, want nil", got)
	}
}

// TestClassifyTransportContextCauseOutranksIncompleteBody pins the one
// ordering question ClassifyTransport's switch has to get right: an error
// that wraps BOTH ErrIncompleteBody and a context cause — the shape a
// canceled or timed-out non-streaming body read actually produces — must
// report the context reason, not incomplete_body. Both directions are
// checked so a swap back to context-after-sentinel fails this test
// regardless of which context case a real cancellation happens to produce.
// errors.Is(got, ErrIncompleteBody) is asserted true throughout: the
// sentinel still correctly identifies WHAT happened (the body is
// incomplete) even when Reason() reports the more specific WHY.
func TestClassifyTransportContextCauseOutranksIncompleteBody(t *testing.T) {
	cases := []struct {
		name       string
		cause      error
		wantReason string
	}{
		{"canceled_outranks_incomplete_body", context.Canceled, "canceled"},
		{"deadline_exceeded_outranks_incomplete_body", context.DeadlineExceeded, "timeout"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := fmt.Errorf("%w: %w", ErrIncompleteBody, c.cause)

			got := ClassifyTransport(err)

			if got.Reason() != c.wantReason {
				t.Fatalf("Reason() = %q, want %q: the context cause must outrank ErrIncompleteBody in ClassifyTransport's switch", got.Reason(), c.wantReason)
			}
			if !errors.Is(got, ErrIncompleteBody) {
				t.Fatalf("errors.Is(got, ErrIncompleteBody) = false, want true: the sentinel must still be reachable through Unwrap even when a different reason wins the label")
			}
			if !errors.Is(got, c.cause) {
				t.Fatalf("errors.Is(got, %v) = false, want true: the context cause must survive the wrap into the error chain", c.cause)
			}
			if IsRetryable(got) {
				t.Fatalf("IsRetryable() = true, want false: both orderings are non-retryable, this test only pins which label wins")
			}
		})
	}
}

// TestClassifyTransportContextCauseOutranksFrameTooLarge is
// TestClassifyTransportContextCauseOutranksIncompleteBody's counterpart
// for bufio.ErrTooLong: an error that wraps both a context cause and an
// oversized-frame failure — the shape a streamed read that failed because
// its context was canceled or timed out while sse.Read's own scanner also
// happened to be past the size limit would produce — must report the
// context reason, not frame_too_large. errors.Is(got, bufio.ErrTooLong) is
// asserted true throughout: the underlying cause is still reachable even
// when a different reason wins the label.
func TestClassifyTransportContextCauseOutranksFrameTooLarge(t *testing.T) {
	cases := []struct {
		name       string
		cause      error
		wantReason string
	}{
		{"canceled_outranks_frame_too_large", context.Canceled, "canceled"},
		{"deadline_exceeded_outranks_frame_too_large", context.DeadlineExceeded, "timeout"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := fmt.Errorf("%w: %w", bufio.ErrTooLong, c.cause)

			got := ClassifyTransport(err)

			if got.Reason() != c.wantReason {
				t.Fatalf("Reason() = %q, want %q: the context cause must outrank bufio.ErrTooLong in ClassifyTransport's switch", got.Reason(), c.wantReason)
			}
			if !errors.Is(got, bufio.ErrTooLong) {
				t.Fatalf("errors.Is(got, bufio.ErrTooLong) = false, want true: the underlying cause must still be reachable through Unwrap even when a different reason wins the label")
			}
			if !errors.Is(got, c.cause) {
				t.Fatalf("errors.Is(got, %v) = false, want true: the context cause must survive the wrap into the error chain", c.cause)
			}
			if IsRetryable(got) {
				t.Fatalf("IsRetryable() = true, want false: both orderings are non-retryable, this test only pins which label wins")
			}
		})
	}
}

// TestIsRetryable exercises IsRetryable's own dispatch: raw errors that
// were never run through Classify or ClassifyTransport first (the common
// case for a caller that just got an error back from an HTTP round trip),
// an already-classified *Error passed directly, and a *Error wrapped a
// layer deeper still, which only succeeds if IsRetryable uses errors.As
// rather than a direct type assertion.
func TestIsRetryable(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"raw_context_canceled", context.Canceled, false},
		{"raw_context_deadline_exceeded", context.DeadlineExceeded, false},
		{"raw_err_truncated", ErrTruncated, false},
		{"raw_unrelated_error_defaults_retryable", errors.New("read tcp: connection reset by peer"), true},
		{"classified_400_not_retryable", Classify(400, nil, APIKeyPassthrough), false},
		{"classified_401_not_retryable", Classify(401, nil, APIKeyPassthrough), false},
		{"classified_404_not_retryable", Classify(404, nil, APIKeyPassthrough), false},
		{"classified_408_retryable", Classify(408, nil, APIKeyPassthrough), true},
		{"classified_429_retryable", Classify(429, nil, APIKeyPassthrough), true},
		{"classified_500_retryable", Classify(500, nil, APIKeyPassthrough), true},
		{"classified_error_wrapped_again", fmt.Errorf("request failed: %w", Classify(503, nil, APIKeyPassthrough)), true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := IsRetryable(c.err); got != c.want {
				t.Errorf("IsRetryable(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

// TestRetryableTruncatedIsFalseRegardlessOfStatusCode closes a gap where
// reasonTruncated's own membership in retryable()'s grouped false-case was
// only exercised through *Error values ClassifyTransport actually builds,
// which never set StatusCode (it stays the zero value). Dropping
// reasonTruncated from that case would still return false for such a
// value purely because StatusCode 0 fails every retryable range check
// below it — a coincidence of the zero value, not evidence the case
// matched. Constructing the struct directly with a StatusCode from the
// 5xx range, which reads as retryable on its own, removes that
// coincidence: this only passes if reasonTruncated's case is checked
// before StatusCode is ever read.
func TestRetryableTruncatedIsFalseRegardlessOfStatusCode(t *testing.T) {
	e := &Error{StatusCode: http.StatusInternalServerError, reason: reasonTruncated}
	if IsRetryable(e) {
		t.Fatalf("IsRetryable() = true for reason %q with StatusCode %d, want false", e.Reason(), e.StatusCode)
	}
}

// TestRetryableIncompleteBodyIsFalseRegardlessOfStatusCode is
// TestRetryableTruncatedIsFalseRegardlessOfStatusCode's counterpart for
// reasonIncompleteBody, closing the identical gap for the identical
// reason: ClassifyTransport never sets StatusCode, so every *Error the
// package itself ever builds with this reason has StatusCode 0, which
// would mask reasonIncompleteBody's membership in retryable()'s
// non-retryable group being dropped — StatusCode 0 alone already fails
// every retryable range check. Constructing the shape ClassifyTransport
// itself never produces (a non-zero StatusCode paired with this reason)
// is what actually pins the case.
func TestRetryableIncompleteBodyIsFalseRegardlessOfStatusCode(t *testing.T) {
	e := &Error{StatusCode: http.StatusInternalServerError, reason: reasonIncompleteBody}
	if IsRetryable(e) {
		t.Fatalf("IsRetryable() = true for reason %q with StatusCode %d, want false", e.Reason(), e.StatusCode)
	}
}

// TestRetryableFrameTooLargeIsFalseRegardlessOfStatusCode is
// TestRetryableTruncatedIsFalseRegardlessOfStatusCode's counterpart for
// reasonFrameTooLarge, closing the identical gap: every *Error
// ClassifyTransport builds for this reason has StatusCode 0 (it never sets
// one), which alone already fails every retryable range check below and
// would mask reasonFrameTooLarge's membership in retryable()'s
// non-retryable group being dropped. Constructing the shape
// ClassifyTransport itself never produces (a non-zero StatusCode paired
// with this reason) is what actually pins the case, rather than the
// coincidence of StatusCode's zero value.
func TestRetryableFrameTooLargeIsFalseRegardlessOfStatusCode(t *testing.T) {
	e := &Error{StatusCode: http.StatusInternalServerError, reason: reasonFrameTooLarge}
	if IsRetryable(e) {
		t.Fatalf("IsRetryable() = true for reason %q with StatusCode %d, want false", e.Reason(), e.StatusCode)
	}
}

// TestErrorMessageFormat pins Error()'s exact rendering for both an
// HTTP-classified and a transport-classified instance, including the
// wrapped detail, not merely that it is non-empty: a mutation that dropped
// Err from the formatted string, or swapped Type for Code, produces a
// non-empty string too.
func TestErrorMessageFormat(t *testing.T) {
	httpErr := Classify(429, nil, APIKeyPassthrough)
	wantHTTP := "upstream: rate_limit_error: upstream: status 429"
	if got := httpErr.Error(); got != wantHTTP {
		t.Errorf("Error() = %q, want %q", got, wantHTTP)
	}

	transportErr := ClassifyTransport(context.Canceled)
	wantTransport := "upstream: server_error: context canceled"
	if got := transportErr.Error(); got != wantTransport {
		t.Errorf("Error() = %q, want %q", got, wantTransport)
	}
}

// TestErrorUnwrapReachesSentinelThroughWrapping pins that a *Error built
// by ClassifyTransport(ErrTruncated) still satisfies errors.Is(_,
// ErrTruncated) after being wrapped again by a caller, and that
// errors.As can recover the *Error itself back out of that same wrapped
// chain. Both directions matter: a caller checking for the sentinel and a
// caller checking for the classification both need to work through
// whatever wrapping happens between here and where the check runs.
func TestErrorUnwrapReachesSentinelThroughWrapping(t *testing.T) {
	classified := ClassifyTransport(ErrTruncated)
	wrapped := fmt.Errorf("stream closed: %w", classified)

	if !errors.Is(wrapped, ErrTruncated) {
		t.Errorf("errors.Is(wrapped, ErrTruncated) = false, want true")
	}

	var recovered *Error
	if !errors.As(wrapped, &recovered) {
		t.Fatalf("errors.As(wrapped, &recovered) = false, want true")
	}
	if recovered != classified {
		t.Errorf("recovered = %v, want the same *Error instance %v", recovered, classified)
	}
}

// TestCodeConstantsMatchTranslate pins all five duplicated Code* constants
// against internal/translate's real constants, the same technique
// internal/translate/accumulator_test.go uses to pin its own copied id
// prefixes against internal/ids: internal/translate is a leaf that never
// imports this package, so this is a genuine cross-package equality check,
// not a literal restated next to itself.
func TestCodeConstantsMatchTranslate(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"invalid_request", codeInvalidRequest, translate.CodeInvalidRequest},
		{"invalid_api_key", codeInvalidAPIKey, translate.CodeInvalidAPIKey},
		{"not_found", codeNotFound, translate.CodeNotFound},
		{"rate_limit_exceeded", codeRateLimitExceeded, translate.CodeRateLimitExceeded},
		{"server_error", codeServerError, translate.CodeServerError},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.got != c.want {
				t.Errorf("code = %q, internal/translate constant = %q, want equal", c.got, c.want)
			}
		})
	}
}

// TestTypeConstantsSharingALiteralWithTranslate covers the two of the five
// duplicated Type* constants (typeInvalidRequest, typeServer) whose string
// happens to equal one of internal/translate's Code* constants, so those
// two can also be pinned against a real cross-package constant instead of
// a bare literal.
func TestTypeConstantsSharingALiteralWithTranslate(t *testing.T) {
	if typeInvalidRequest != translate.CodeInvalidRequest {
		t.Errorf("typeInvalidRequest = %q, internal/translate.CodeInvalidRequest = %q, want equal", typeInvalidRequest, translate.CodeInvalidRequest)
	}
	if typeServer != translate.CodeServerError {
		t.Errorf("typeServer = %q, internal/translate.CodeServerError = %q, want equal", typeServer, translate.CodeServerError)
	}
}

// TestTypeConstantsWithNoLeafEquivalent covers the three duplicated Type*
// constants (typeAuthentication, typeNotFound, typeRateLimit) that have no
// counterpart anywhere in internal/translate to import: their source of
// truth is internal/api's ErrorType* constants, and internal/api imports
// this package (for upstream.Client), so importing internal/api here to
// compare against it would be an import cycle — verified directly: adding
// that import makes `go test ./internal/upstream/...` fail with "import
// cycle not allowed in test". internal/translate hits the same wall for
// its own EventResponseCompleted family against internal/api/sse.go (see
// that test's own comment) and resolves it the same way this test does:
// pin both copies to the same literal string rather than to a shared
// symbol, so an edit to either one, alone, still fails a test.
func TestTypeConstantsWithNoLeafEquivalent(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"authentication_error", typeAuthentication, "authentication_error"},
		{"not_found_error", typeNotFound, "not_found_error"},
		{"rate_limit_error", typeRateLimit, "rate_limit_error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.got != c.want {
				t.Errorf("constant = %q, want %q", c.got, c.want)
			}
		})
	}
}
