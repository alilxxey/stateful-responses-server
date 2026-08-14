package api

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// TestErrorTypeConstantsMatchLiteralStrings and
// TestCodeConstantsMatchLiteralStrings pin every exported ErrorType* and
// Code* constant against a string written directly in this file, not
// against the symbol that produced it and not against each other.
// CodeInvalidRequest, for instance, is itself defined as
// internal/translate.CodeInvalidRequest; comparing it back to that same
// symbol would still pass even if internal/translate's value drifted,
// because both sides of the comparison move together. internal/upstream
// duplicates this same closed vocabulary as unexported constants (it
// cannot import this package: this package imports it, for upstream.Client)
// and pins its copies the same way, against an independent literal rather
// than a shared symbol, for the same reason.
func TestErrorTypeConstantsMatchLiteralStrings(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"invalid_request", ErrorTypeInvalidRequest, "invalid_request_error"},
		{"authentication", ErrorTypeAuthentication, "authentication_error"},
		{"permission", ErrorTypePermission, "permission_error"},
		{"not_found", ErrorTypeNotFound, "not_found_error"},
		{"rate_limit", ErrorTypeRateLimit, "rate_limit_error"},
		{"server", ErrorTypeServer, "server_error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.got != c.want {
				t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
			}
		})
	}
}

func TestCodeConstantsMatchLiteralStrings(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"invalid_request", CodeInvalidRequest, "invalid_request_error"},
		{"invalid_api_key", CodeInvalidAPIKey, "invalid_api_key"},
		{"not_found", CodeNotFound, "not_found"},
		{"rate_limit_exceeded", CodeRateLimitExceeded, "rate_limit_exceeded"},
		{"server_error", CodeServerError, "server_error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.got != c.want {
				t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
			}
		})
	}
}

// --- writeShuttingDown vs errServiceUnavailable (I19/M19) ---

// TestWriteShuttingDownDoesNotDiscloseLifecycleStateOnTheWire proves the
// pre-auth shutdown refusal no longer hands an unauthenticated caller a
// message it can use as a free readiness oracle: shutdownGate runs ahead
// of ownerFor on purpose (see that function's own doc comment), so
// whatever this writes reaches a caller this server has not authenticated
// at all. The body must therefore stay as opaque as writeInternal's own
// precedent, never naming the specific pod-lifecycle condition ("shutting
// down", "draining", ...) that would let a caller distinguish this refusal
// from any other opaque 503 without a credential.
func TestWriteShuttingDownDoesNotDiscloseLifecycleStateOnTheWire(t *testing.T) {
	rec := httptest.NewRecorder()
	writeShuttingDown(rec)

	var env ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope: %v (body=%s)", err, rec.Body.String())
	}
	lower := strings.ToLower(env.Error.Message)
	for _, word := range []string{"shut", "exit", "drain", "terminat", "lifecycle"} {
		if strings.Contains(lower, word) {
			t.Fatalf("error.message = %q contains %q: an unauthenticated caller must not be able to read this pod's lifecycle state off the wire", env.Error.Message, word)
		}
	}
}

// TestWriteShuttingDownAndErrServiceUnavailableAreDistinguishableToAnOperator
// proves the shutdown refusal and the degraded-start 503 - "this pod is
// draining" and "this pod's database has not connected yet", two opposite
// facts an operator watching a 503 spike needs to tell apart - stay
// distinguishable even though their wire bodies are now deliberately
// near-identical (both opaque, both server_error/server_error, both 503).
// ShutdownRefusalsTotal moves for one and not the other, and Connection:
// close is set for one and not the other: neither signal is something an
// unauthenticated caller reading only the JSON body would notice, but both
// are real, machine-readable facts an operator's own dashboard or access
// log can key on.
func TestWriteShuttingDownAndErrServiceUnavailableAreDistinguishableToAnOperator(t *testing.T) {
	before := obstest.CounterValue(t, "shutdown_refusals_total", nil)

	shutdownRec := httptest.NewRecorder()
	writeShuttingDown(shutdownRec)

	degradedRec := writeAPIError(t, errServiceUnavailable())

	after := obstest.CounterValue(t, "shutdown_refusals_total", nil)
	if after != before+1 {
		t.Fatalf("shutdown_refusals_total = %v, want %v: only the shutdown refusal may move this counter", after, before+1)
	}

	if got := shutdownRec.Header().Get("Connection"); got != "close" {
		t.Fatalf("shutdown refusal Connection header = %q, want %q", got, "close")
	}
	if got := degradedRec.Header().Get("Connection"); got != "" {
		t.Fatalf("degraded-start Connection header = %q, want unset: only the shutdown refusal may set it", got)
	}

	if shutdownRec.Code != degradedRec.Code {
		t.Fatalf("status codes differ: shutdown=%d degraded=%d, want both 503 - the closed vocabulary and the HTTP status are deliberately shared", shutdownRec.Code, degradedRec.Code)
	}
	var shutdownEnv, degradedEnv ErrorEnvelope
	if err := json.Unmarshal(shutdownRec.Body.Bytes(), &shutdownEnv); err != nil {
		t.Fatalf("decode shutdown envelope: %v", err)
	}
	if err := json.Unmarshal(degradedRec.Body.Bytes(), &degradedEnv); err != nil {
		t.Fatalf("decode degraded envelope: %v", err)
	}
	if shutdownEnv.Error.Type != degradedEnv.Error.Type {
		t.Fatalf("error.type differs: shutdown=%q degraded=%q, want both drawn from the same shared closed-vocabulary member", shutdownEnv.Error.Type, degradedEnv.Error.Type)
	}
	if shutdownEnv.Error.Code == nil || degradedEnv.Error.Code == nil || *shutdownEnv.Error.Code != *degradedEnv.Error.Code {
		t.Fatalf("error.code differs: shutdown=%v degraded=%v, want both drawn from the same shared closed-vocabulary member", shutdownEnv.Error.Code, degradedEnv.Error.Code)
	}
}
