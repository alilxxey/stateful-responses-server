package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
)

func TestPassthroughRejectsEmptyBearer(t *testing.T) {
	p := &Passthrough{}
	ownerID, err := p.Authenticate(context.Background(), "")
	if ownerID != "" {
		t.Fatalf("Authenticate(\"\") ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Authenticate(\"\") err = %v, want %v", err, ErrUnauthenticated)
	}
}

func TestPassthroughAcceptsAnyNonEmptyBearer(t *testing.T) {
	p := &Passthrough{}
	for _, bearer := range []string{"a", "sk-live-9f3a2b1c", "tenantA:sk-live-9f3a"} {
		ownerID, err := p.Authenticate(context.Background(), bearer)
		if err != nil {
			t.Fatalf("Authenticate(%q) = (%q, %v), want nil error", bearer, ownerID, err)
		}
		if ownerID == "" {
			t.Fatalf("Authenticate(%q) ownerID = \"\", want a non-empty derived owner", bearer)
		}
	}
}

// TestPassthroughOwnerIDIsStableForTheSameBearer proves the derivation is
// deterministic: two calls presenting the identical credential must
// resolve to the identical owner_id, since owner_id is what every later
// request from the same caller is isolated by.
func TestPassthroughOwnerIDIsStableForTheSameBearer(t *testing.T) {
	p := &Passthrough{}
	first, err := p.Authenticate(context.Background(), "same-caller-token")
	if err != nil {
		t.Fatalf("Authenticate(...) = %v, want nil error", err)
	}
	second, err := p.Authenticate(context.Background(), "same-caller-token")
	if err != nil {
		t.Fatalf("Authenticate(...) = %v, want nil error", err)
	}
	if first != second {
		t.Fatalf("Authenticate(same token) = %q then %q, want the identical owner_id both times", first, second)
	}
}

// TestPassthroughOwnerIDDiffersAcrossDistinctBearers guards against a
// derivation that collapses every caller onto one shared owner - a
// mutation that returns a fixed string, or hashes something other than
// the bearer itself, would still pass a test that only checks
// non-emptiness or determinism alone.
func TestPassthroughOwnerIDDiffersAcrossDistinctBearers(t *testing.T) {
	p := &Passthrough{}
	a, err := p.Authenticate(context.Background(), "caller-a-token")
	if err != nil {
		t.Fatalf("Authenticate(...) = %v, want nil error", err)
	}
	b, err := p.Authenticate(context.Background(), "caller-b-token")
	if err != nil {
		t.Fatalf("Authenticate(...) = %v, want nil error", err)
	}
	if a == b {
		t.Fatalf("Authenticate(...) returned the same owner_id %q for two different bearers", a)
	}
}

// TestPassthroughOwnerIDIsNotTheRawBearer proves the credential is
// actually transformed, not merely echoed back as owner_id: a lazy
// "return bearer, nil" implementation would satisfy every determinism and
// non-collision assertion above while still leaking the raw secret into a
// persisted, indexed, logged owner_id column. The exact SHA-256 digest is
// pinned rather than only checked for a "pt_" prefix, so a mutation that
// hashes the wrong input (an empty string, a constant, the bearer's own
// length) still fails even though it would also produce a "pt_"-prefixed,
// bearer-shaped, deterministic value.
func TestPassthroughOwnerIDIsNotTheRawBearer(t *testing.T) {
	p := &Passthrough{}
	const bearer = "sk-live-9f3a2b1c4d5e"
	ownerID, err := p.Authenticate(context.Background(), bearer)
	if err != nil {
		t.Fatalf("Authenticate(...) = %v, want nil error", err)
	}
	if ownerID == bearer {
		t.Fatal("Authenticate(...) returned the raw bearer as owner_id, want a derived value")
	}
	digest := sha256.Sum256([]byte(bearer))
	want := "pt_" + hex.EncodeToString(digest[:])
	if ownerID != want {
		t.Fatalf("Authenticate(%q) ownerID = %q, want %q (sha256 of the bearer, hex-encoded, \"pt_\"-prefixed)", bearer, ownerID, want)
	}
}

func TestPassthroughMode(t *testing.T) {
	p := &Passthrough{}
	if got := p.Mode(); got != ModePassthrough {
		t.Fatalf("Mode() = %q, want %q", got, ModePassthrough)
	}
	if ModePassthrough != "passthrough" {
		t.Fatalf("ModePassthrough = %q, want %q", ModePassthrough, "passthrough")
	}
}

// TestUpstreamIntrospectAuthenticateAlwaysFails pins the stub's exact
// failure shape: config's own validate is what keeps this mode from
// reaching a running process (see internal/config), so a caller that
// builds one directly - this test, or a future implementation replacing
// this file - must still see a typed, wrapped ErrNotConfigured rather
// than a bare error or, worse, a silent success.
func TestUpstreamIntrospectAuthenticateAlwaysFails(t *testing.T) {
	u := &UpstreamIntrospect{}
	ownerID, err := u.Authenticate(context.Background(), "any-bearer")
	if ownerID != "" {
		t.Fatalf("Authenticate(...) ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Authenticate(...) err = %v, want it to wrap %v", err, ErrNotConfigured)
	}
}

func TestUpstreamIntrospectMode(t *testing.T) {
	u := &UpstreamIntrospect{}
	if got := u.Mode(); got != ModeUpstreamIntrospect {
		t.Fatalf("Mode() = %q, want %q", got, ModeUpstreamIntrospect)
	}
	if ModeUpstreamIntrospect != "upstream-introspect" {
		t.Fatalf("ModeUpstreamIntrospect = %q, want %q", ModeUpstreamIntrospect, "upstream-introspect")
	}
}

// TestOIDCAuthenticateAlwaysFails mirrors
// TestUpstreamIntrospectAuthenticateAlwaysFails for the other unimplemented
// plugin.
func TestOIDCAuthenticateAlwaysFails(t *testing.T) {
	o := &OIDC{}
	ownerID, err := o.Authenticate(context.Background(), "any-bearer")
	if ownerID != "" {
		t.Fatalf("Authenticate(...) ownerID = %q, want \"\"", ownerID)
	}
	if !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("Authenticate(...) err = %v, want it to wrap %v", err, ErrNotConfigured)
	}
}

func TestOIDCMode(t *testing.T) {
	o := &OIDC{}
	if got := o.Mode(); got != ModeOIDC {
		t.Fatalf("Mode() = %q, want %q", got, ModeOIDC)
	}
	if ModeOIDC != "oidc" {
		t.Fatalf("ModeOIDC = %q, want %q", ModeOIDC, "oidc")
	}
}
