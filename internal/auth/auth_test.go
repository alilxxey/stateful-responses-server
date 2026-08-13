package auth

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestNewDispatchesNone(t *testing.T) {
	a, err := New(Options{Mode: ModeNone, AnonymousOwnerID: "tenant-x"})
	if err != nil {
		t.Fatalf("New(none) = %v, want nil error", err)
	}
	if a.Mode() != ModeNone {
		t.Fatalf("Mode() = %q, want %q", a.Mode(), ModeNone)
	}
	ownerID, err := a.Authenticate(context.Background(), "")
	if err != nil || ownerID != "tenant-x" {
		t.Fatalf("Authenticate(...) = (%q, %v), want (%q, nil)", ownerID, err, "tenant-x")
	}
}

func TestNewDispatchesStatic(t *testing.T) {
	a, err := New(Options{Mode: ModeStatic, StaticTokens: map[string]string{"tok-1": "owner-a"}})
	if err != nil {
		t.Fatalf("New(static) = %v, want nil error", err)
	}
	if a.Mode() != ModeStatic {
		t.Fatalf("Mode() = %q, want %q", a.Mode(), ModeStatic)
	}
	ownerID, err := a.Authenticate(context.Background(), "tok-1")
	if err != nil || ownerID != "owner-a" {
		t.Fatalf("Authenticate(...) = (%q, %v), want (%q, nil)", ownerID, err, "owner-a")
	}
}

// TestNewDispatchesStaticRejectsEmptyTable proves New propagates NewStatic's
// own construction error rather than swallowing it and handing back an
// authenticator that would reject every request with no way for an
// operator to tell why: SRS_AUTH_MODE=static with no tokens configured must
// fail at startup, not at the first request.
func TestNewDispatchesStaticRejectsEmptyTable(t *testing.T) {
	a, err := New(Options{Mode: ModeStatic})
	if err == nil {
		t.Fatal("New(static, no tokens) = nil error, want NewStatic's own rejection")
	}
	if a != nil {
		t.Fatalf("New(static, no tokens) authenticator = %v, want nil alongside the error", a)
	}
}

func TestNewDispatchesPassthrough(t *testing.T) {
	a, err := New(Options{Mode: ModePassthrough})
	if err != nil {
		t.Fatalf("New(passthrough) = %v, want nil error", err)
	}
	if a.Mode() != ModePassthrough {
		t.Fatalf("Mode() = %q, want %q", a.Mode(), ModePassthrough)
	}
	ownerID, err := a.Authenticate(context.Background(), "some-bearer")
	if err != nil {
		t.Fatalf("Authenticate(...) = (%q, %v), want nil error", ownerID, err)
	}
	if ownerID == "" {
		t.Fatal("Authenticate(...) ownerID = \"\", want a derived non-empty owner")
	}
}

func TestNewDispatchesUpstreamIntrospect(t *testing.T) {
	a, err := New(Options{Mode: ModeUpstreamIntrospect})
	if err != nil {
		t.Fatalf("New(upstream-introspect) = %v, want nil error", err)
	}
	if a.Mode() != ModeUpstreamIntrospect {
		t.Fatalf("Mode() = %q, want %q", a.Mode(), ModeUpstreamIntrospect)
	}
	if _, err := a.Authenticate(context.Background(), "any"); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Authenticate(...) err = %v, want it to wrap %v", err, ErrNotConfigured)
	}
}

func TestNewDispatchesOIDC(t *testing.T) {
	a, err := New(Options{Mode: ModeOIDC})
	if err != nil {
		t.Fatalf("New(oidc) = %v, want nil error", err)
	}
	if a.Mode() != ModeOIDC {
		t.Fatalf("Mode() = %q, want %q", a.Mode(), ModeOIDC)
	}
	if _, err := a.Authenticate(context.Background(), "any"); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Authenticate(...) err = %v, want it to wrap %v", err, ErrNotConfigured)
	}
}

func TestNewRejectsUnknownMode(t *testing.T) {
	a, err := New(Options{Mode: "not-a-real-mode"})
	if err == nil {
		t.Fatal("New(unknown mode) = nil error, want rejection")
	}
	if a != nil {
		t.Fatalf("New(unknown mode) authenticator = %v, want nil alongside the error", a)
	}
	if !strings.Contains(err.Error(), "not-a-real-mode") {
		t.Fatalf("New(unknown mode) error = %q, want it to name the offending mode", err.Error())
	}
}

func TestBearerFromHeader(t *testing.T) {
	cases := []struct {
		name   string
		header string
		want   string
	}{
		{"well_formed", "Bearer abc123", "abc123"},
		{"case_insensitive_scheme", "bearer abc123", "abc123"},
		{"mixed_case_scheme", "BeArEr abc123", "abc123"},
		{"trims_surrounding_space_in_token", "Bearer   abc123  ", "abc123"},
		{"empty_header", "", ""},
		{"wrong_scheme", "Basic abc123", ""},
		{"scheme_only_no_space", "Bearerabc123", ""},
		{"scheme_with_space_no_token", "Bearer ", ""},
		{"scheme_exact_length_no_token", "Bearer", ""},
		{"token_is_itself_the_word_bearer", "Bearer Bearer", "Bearer"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := BearerFromHeader(c.header); got != c.want {
				t.Fatalf("BearerFromHeader(%q) = %q, want %q", c.header, got, c.want)
			}
		})
	}
}
