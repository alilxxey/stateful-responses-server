package upstream

import "testing"

// TestNewRejectsMalformedBaseURL pins the real contract a caller of the
// public constructor gets: a malformed BaseURL is a startup failure, not a
// per-request one that fails identically and invisibly forever. New builds
// the exact endpoint newRequest will later build (BaseURL trimmed, joined
// with the fixed /v1/chat/completions suffix) and runs it through the same
// http.NewRequestWithContext check, so this is the same validation, run
// once instead of on every call.
func TestNewRejectsMalformedBaseURL(t *testing.T) {
	_, err := New(Options{BaseURL: "http://example.invalid/v1\x00bad"})
	if err == nil {
		t.Fatal("New: got nil error, want a malformed endpoint rejected at construction")
	}
}

// TestNewAcceptsWellFormedBaseURL is the control for
// TestNewRejectsMalformedBaseURL: confirms the new validation only rejects
// what is actually malformed, not every BaseURL.
func TestNewAcceptsWellFormedBaseURL(t *testing.T) {
	c, err := New(Options{BaseURL: "http://example.invalid/v1"})
	if err != nil {
		t.Fatalf("New: %v, want a well-formed endpoint accepted", err)
	}
	if c == nil {
		t.Fatal("New: client is nil, want a constructed *Client")
	}
	if got, want := c.Endpoint(), "http://example.invalid/v1/chat/completions"; got != want {
		t.Fatalf("Endpoint() = %q, want %q", got, want)
	}
}

// TestNewRejectsEmptyBaseURL pins the pre-existing check this round's
// validation sits next to, so both of New's rejections are covered by a
// test in this package rather than only one of them.
func TestNewRejectsEmptyBaseURL(t *testing.T) {
	_, err := New(Options{})
	if err == nil {
		t.Fatal("New: got nil error, want an empty BaseURL rejected")
	}
}
