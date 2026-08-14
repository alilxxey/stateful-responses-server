package auth

import (
	"context"
	"errors"
	"testing"
)

func TestNewStaticRejectsNilTokenMap(t *testing.T) {
	if _, err := NewStatic(nil); err == nil {
		t.Fatal("NewStatic(nil) = nil error, want rejection of an empty token table")
	}
}

func TestNewStaticRejectsEmptyTokenMap(t *testing.T) {
	if _, err := NewStatic(map[string]string{}); err == nil {
		t.Fatal("NewStatic({}) = nil error, want rejection of an empty token table")
	}
}

func TestNewStaticRejectsEmptyToken(t *testing.T) {
	if _, err := NewStatic(map[string]string{"": "owner-1"}); err == nil {
		t.Fatal("NewStatic({\"\":...}) = nil error, want rejection of an empty token")
	}
}

// TestNewStaticRejectsEmptyOwner pins the last line of defence against a
// token that would otherwise authenticate as no tenant at all: an empty
// owner_id passed straight to NewStatic, bypassing config's own loader
// entirely, must still be rejected here. config.loader.str always falls
// back to its own default for a variable an operator sets to the empty
// string, so an explicitly-empty SRS_AUTH_STATIC_OWNER_ID can never reach
// this map either - but nothing about that loader-level behaviour is
// something a caller of NewStatic itself, such as a future entry point
// that does not go through config.Load at all, can rely on.
func TestNewStaticRejectsEmptyOwner(t *testing.T) {
	if _, err := NewStatic(map[string]string{"tok-1": ""}); err == nil {
		t.Fatal("NewStatic({\"tok-1\":\"\"}) = nil error, want rejection of an empty owner_id")
	}
}

func TestNewStaticAcceptsWellFormedTable(t *testing.T) {
	s, err := NewStatic(map[string]string{"tok-1": "owner-a", "tok-2": "owner-b"})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	if s == nil {
		t.Fatal("NewStatic(...) = nil, want a usable *Static")
	}
}

func TestStaticAuthenticateRejectsEmptyBearer(t *testing.T) {
	s, err := NewStatic(map[string]string{"tok-1": "owner-a"})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	ownerID, err := s.Authenticate(context.Background(), "")
	if ownerID != "" {
		t.Fatalf("Authenticate(\"\") ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Authenticate(\"\") err = %v, want %v", err, ErrUnauthenticated)
	}
}

func TestStaticAuthenticateRejectsUnknownBearer(t *testing.T) {
	s, err := NewStatic(map[string]string{"tok-1": "owner-a"})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	ownerID, err := s.Authenticate(context.Background(), "not-in-the-table")
	if ownerID != "" {
		t.Fatalf("Authenticate(unknown) ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Authenticate(unknown) err = %v, want %v", err, ErrUnauthenticated)
	}
}

// TestStaticAuthenticateRejectsPrefixOfARealToken guards against a
// truncation-tolerant comparison: a caller presenting only the first few
// bytes of a real token must be rejected exactly like any other unknown
// credential, never accepted as a short match.
func TestStaticAuthenticateRejectsPrefixOfARealToken(t *testing.T) {
	const real = "sk-live-9f3a2b1c4d5e"
	s, err := NewStatic(map[string]string{real: "owner-a"})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	prefix := real[:8]
	ownerID, err := s.Authenticate(context.Background(), prefix)
	if ownerID != "" {
		t.Fatalf("Authenticate(prefix) ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Authenticate(prefix) err = %v, want %v", err, ErrUnauthenticated)
	}
}

// TestStaticAuthenticateResolvesEachTokenToItsOwnOwnerIndependently pins
// the map's actual VALUES, not merely that Authenticate succeeds: a
// mutation that always returns the first table entry's owner, or that
// stops comparing after finding any match, would still pass a test that
// only ever probes one token. This probes both, in both directions, and
// requires the ownerID returned to be the one bound to the presented
// token specifically.
func TestStaticAuthenticateResolvesEachTokenToItsOwnOwnerIndependently(t *testing.T) {
	s, err := NewStatic(map[string]string{
		"tok-a": "owner-a",
		"tok-b": "owner-b",
		"tok-c": "owner-c",
	})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	want := map[string]string{"tok-a": "owner-a", "tok-b": "owner-b", "tok-c": "owner-c"}
	for token, wantOwner := range want {
		ownerID, err := s.Authenticate(context.Background(), token)
		if err != nil {
			t.Fatalf("Authenticate(%q) = (%q, %v), want nil error", token, ownerID, err)
		}
		if ownerID != wantOwner {
			t.Fatalf("Authenticate(%q) ownerID = %q, want %q", token, ownerID, wantOwner)
		}
	}
}

func TestStaticMode(t *testing.T) {
	s, err := NewStatic(map[string]string{"tok-1": "owner-a"})
	if err != nil {
		t.Fatalf("NewStatic(...) = %v, want nil error", err)
	}
	if got := s.Mode(); got != ModeStatic {
		t.Fatalf("Mode() = %q, want %q", got, ModeStatic)
	}
	if ModeStatic != "static" {
		t.Fatalf("ModeStatic = %q, want %q", ModeStatic, "static")
	}
}
