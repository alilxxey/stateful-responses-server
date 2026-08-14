package auth

import (
	"context"
	"testing"
)

func TestNewNoneDefaultsOwnerToAnonymous(t *testing.T) {
	n := NewNone("")
	ownerID, err := n.Authenticate(context.Background(), "whatever-the-caller-sent")
	if err != nil {
		t.Fatalf("Authenticate(...) = (%q, %v), want nil error", ownerID, err)
	}
	if ownerID != "anonymous" {
		t.Fatalf("Authenticate(...) ownerID = %q, want %q", ownerID, "anonymous")
	}
}

func TestNewNoneUsesConfiguredOwner(t *testing.T) {
	n := NewNone("single-tenant")
	ownerID, err := n.Authenticate(context.Background(), "irrelevant")
	if err != nil {
		t.Fatalf("Authenticate(...) = (%q, %v), want nil error", ownerID, err)
	}
	if ownerID != "single-tenant" {
		t.Fatalf("Authenticate(...) ownerID = %q, want %q", ownerID, "single-tenant")
	}
}

// TestNewNoneIgnoresBearerEntirely proves None does not merely tolerate a
// missing credential - it never inspects the credential at all, empty or
// not. A version that only skipped validation for an empty bearer would
// still pass a test that only ever sends one; this sends three different,
// non-empty values (plus empty) and requires the identical owner back from
// every one of them.
func TestNewNoneIgnoresBearerEntirely(t *testing.T) {
	n := NewNone("fixed-owner")
	for _, bearer := range []string{"", "a", "totally-different-value", "fixed-owner"} {
		ownerID, err := n.Authenticate(context.Background(), bearer)
		if err != nil {
			t.Fatalf("Authenticate(%q) = (%q, %v), want nil error", bearer, ownerID, err)
		}
		if ownerID != "fixed-owner" {
			t.Fatalf("Authenticate(%q) ownerID = %q, want %q", bearer, ownerID, "fixed-owner")
		}
	}
}

func TestNoneMode(t *testing.T) {
	n := NewNone("x")
	if got := n.Mode(); got != ModeNone {
		t.Fatalf("Mode() = %q, want %q", got, ModeNone)
	}
	if ModeNone != "none" {
		t.Fatalf("ModeNone = %q, want %q", ModeNone, "none")
	}
}
