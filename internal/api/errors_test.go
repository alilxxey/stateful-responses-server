package api

import "testing"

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
