package sealed

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func testKeys(t *testing.T) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		"k1": []byte("0123456789abcdef0123456789abcdef"),
		"k2": []byte("fedcba9876543210fedcba9876543210"),
	}
}

func TestRoundTrip(t *testing.T) {
	s, err := NewSealer(testKeys(t), "k1")
	if err != nil {
		t.Fatalf("NewSealer: %v", err)
	}
	aad := AAD("resp_x", "rs_y")
	tok, err := s.Seal(aad, []byte("the model was thinking"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !strings.HasPrefix(tok, "k1.") {
		t.Fatalf("token %q must carry its key id so rotation stays readable", tok)
	}
	got, err := s.Open(aad, tok)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if string(got) != "the model was thinking" {
		t.Fatalf("Open = %q", got)
	}
}

func TestRotationKeepsOldTokensReadable(t *testing.T) {
	old, _ := NewSealer(testKeys(t), "k1")
	tok, _ := old.Seal(AAD("resp_x", "rs_y"), []byte("older turn"))

	rotated, err := NewSealer(testKeys(t), "k2")
	if err != nil {
		t.Fatalf("NewSealer: %v", err)
	}
	got, err := rotated.Open(AAD("resp_x", "rs_y"), tok)
	if err != nil {
		t.Fatalf("a token minted before rotation must still open: %v", err)
	}
	if string(got) != "older turn" {
		t.Fatalf("Open = %q", got)
	}
}

func TestWrongAADIsUnsealable(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	tok, _ := s.Seal(AAD("resp_x", "rs_y"), []byte("secret"))
	if _, err := s.Open(AAD("resp_OTHER", "rs_y"), tok); !errors.Is(err, ErrUnsealable) {
		t.Fatalf("replaying a blob under another response must fail with ErrUnsealable, got %v", err)
	}
}

func TestGarbageAndUnknownKeyAreUnsealable(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	for name, tok := range map[string]string{
		"garbage":     "not-a-token",
		"unknown key": "k9.AAAA",
		"empty":       "",
	} {
		if _, err := s.Open(AAD("resp_x", "rs_y"), tok); !errors.Is(err, ErrUnsealable) {
			t.Fatalf("%s: want ErrUnsealable, got %v", name, err)
		}
	}
}

// --- adversarial cases beyond the ones above: a truncated blob, a
// bit-flipped blob, a blob from another owner, a blob sealed under a key
// this Sealer never had, an oversized blob, and proof that none of them
// ever hands back so much as a partial plaintext. ---

// TestOpenNeverLeaksPlaintextOnFailure is the negative-assertion discipline
// this package's own doc comment for Open promises: not merely "it failed",
// but the specific sentinel AND a nil result, for every one of the hostile
// shapes above, so a future change that swapped in a "return the raw bytes
// anyway" fallback on any one path would fail here even though the error
// returned still looked right.
func TestOpenNeverLeaksPlaintextOnFailure(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	aad := AAD("owner_1", "rs_1")
	tok, _ := s.Seal(aad, []byte("do not leak this"))

	cases := map[string]string{
		"garbage":           "not-a-token",
		"unknown key":       "k9." + strings.TrimPrefix(tok, "k1."),
		"empty":             "",
		"wrong aad":         tok, // opened below under a different aad
		"bit-flipped body":  flipOneBit(t, tok),
		"truncated body":    truncateBody(t, tok, 8),
		"oversized garbage": strings.Repeat("A", maxTokenLen+1),
	}

	for name, badTok := range cases {
		t.Run(name, func(t *testing.T) {
			useAAD := aad
			if name == "wrong aad" {
				useAAD = AAD("owner_2", "rs_1")
			}
			got, err := s.Open(useAAD, badTok)
			if !errors.Is(err, ErrUnsealable) {
				t.Fatalf("Open(%s) error = %v, want ErrUnsealable", name, err)
			}
			if got != nil {
				t.Fatalf("Open(%s) returned %d bytes of plaintext on a failed open, want nil", name, len(got))
			}
		})
	}
}

// TestSealedForOneOwnerFailsForAnother is the cross-tenant case in its own
// right, distinct from TestWrongAADIsUnsealable's generic AAD mismatch: the
// item id is held fixed and only the owner half of AAD changes, proving the
// binding holds on the specific axis a multi-tenant deployment actually
// depends on, not merely on "the two strings differ somehow".
func TestSealedForOneOwnerFailsForAnother(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	const itemID = "rs_shared_item_id"
	tok, err := s.Seal(AAD("owner_a", itemID), []byte("owner a's reasoning"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	got, err := s.Open(AAD("owner_b", itemID), tok)
	if !errors.Is(err, ErrUnsealable) {
		t.Fatalf("a token sealed for owner_a opened for owner_b: err = %v, want ErrUnsealable", err)
	}
	if got != nil {
		t.Fatalf("cross-owner Open returned %d bytes of plaintext, want nil", len(got))
	}

	// The same token still opens for the owner it was actually sealed for,
	// proving the rejection above is about owner_b specifically and not a
	// broken token or a broken Sealer.
	got, err = s.Open(AAD("owner_a", itemID), tok)
	if err != nil {
		t.Fatalf("Open by the true owner: %v", err)
	}
	if string(got) != "owner a's reasoning" {
		t.Fatalf("Open = %q", got)
	}
}

// TestOpenRejectsTokenSealedUnderAKeyThisSealerNeverHad proves the "unknown
// key" path against a genuinely independent key, not merely a fabricated
// id-shaped string: a second Sealer holds a real, valid AES-256 key under
// id "k3" and successfully seals with it, but the Sealer under test was
// never configured with "k3" at all.
func TestOpenRejectsTokenSealedUnderAKeyThisSealerNeverHad(t *testing.T) {
	foreignKeys := map[string][]byte{"k3": []byte("00112233445566778899aabbccddeeff")}
	foreign, err := NewSealer(foreignKeys, "k3")
	if err != nil {
		t.Fatalf("NewSealer(foreign): %v", err)
	}
	tok, err := foreign.Seal(AAD("owner_1", "rs_1"), []byte("sealed elsewhere"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	s, _ := NewSealer(testKeys(t), "k1")
	if _, err := s.Open(AAD("owner_1", "rs_1"), tok); !errors.Is(err, ErrUnsealable) {
		t.Fatalf("Open of a token sealed under an unconfigured key: err = %v, want ErrUnsealable", err)
	}
}

// TestOpenRejectsAValidTokenThatExceedsTheSizeBound is what actually proves
// the size bound in Open does real work, as opposed to merely being
// unreachable dead code that never changes an observable outcome: both
// tokens below are genuinely, correctly sealed under the real key and the
// real AAD, differing only in plaintext length, so a garbage-shaped or
// auth-failure explanation cannot account for the oversized one being
// refused. Mutating away the length check would make this specific case
// start succeeding — returning the correct plaintext instead of
// ErrUnsealable — which is the one observable difference a size-bound
// removal actually produces.
func TestOpenRejectsAValidTokenThatExceedsTheSizeBound(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	aad := AAD("owner_1", "rs_1")

	within := strings.Repeat("a", plaintextLenForTokenLen(maxTokenLen)-4096)
	tok, err := s.Seal(aad, []byte(within))
	if err != nil {
		t.Fatalf("Seal(within): %v", err)
	}
	if len(tok) > maxTokenLen {
		t.Fatalf("test setup: within-bound token is %d bytes, want <= %d", len(tok), maxTokenLen)
	}
	if _, err := s.Open(aad, tok); err != nil {
		t.Fatalf("Open(within-bound, genuinely valid token): %v, want success", err)
	}

	over := strings.Repeat("b", plaintextLenForTokenLen(maxTokenLen)+4096)
	bigTok, err := s.Seal(aad, []byte(over))
	if err != nil {
		t.Fatalf("Seal(over): %v", err)
	}
	if len(bigTok) <= maxTokenLen {
		t.Fatalf("test setup: over-bound token is %d bytes, want > %d", len(bigTok), maxTokenLen)
	}

	got, err := s.Open(aad, bigTok)
	if !errors.Is(err, ErrUnsealable) {
		t.Fatalf("Open of a valid but oversized token: err = %v, want ErrUnsealable", err)
	}
	if got != nil {
		t.Fatalf("Open of an oversized token returned %d bytes of plaintext, want nil", len(got))
	}
}

// TestSealNeverRepeatsANonce seals the same plaintext under the same AAD
// twice and requires the two tokens to differ: GCM with a repeated nonce
// under one key is the catastrophic case (it leaks the XOR of the two
// plaintexts and lets an attacker forge a valid tag), so two identical
// inputs producing an identical token would be the one observable symptom
// of a fixed, counter-less or otherwise broken nonce source.
func TestSealNeverRepeatsANonce(t *testing.T) {
	s, _ := NewSealer(testKeys(t), "k1")
	aad := AAD("owner_1", "rs_1")

	tok1, err := s.Seal(aad, []byte("identical plaintext"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	tok2, err := s.Seal(aad, []byte("identical plaintext"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if tok1 == tok2 {
		t.Fatalf("two Seal calls on identical plaintext and AAD produced identical tokens: %q, want distinct nonces", tok1)
	}
	// Both must still open correctly: distinct tokens for the same content
	// is not itself proof the earlier one still works.
	for _, tok := range []string{tok1, tok2} {
		got, err := s.Open(aad, tok)
		if err != nil {
			t.Fatalf("Open(%q): %v", tok, err)
		}
		if string(got) != "identical plaintext" {
			t.Fatalf("Open(%q) = %q", tok, got)
		}
	}
}

// TestSealNonceSourceIsIndependentAcrossSealerInstances pins the SOURCE of
// the nonce, not merely uniqueness within one already-running Sealer.
// TestSealNeverRepeatsANonce above only proves two calls on the SAME
// instance never collide, a property a per-instance counter satisfies
// exactly as well as crypto/rand does. What a counter does not survive is a
// process restart: in a multi-replica deployment every pod constructs its
// own Sealer independently, and a counter reset at construction would have
// every pod's own FIRST seal reuse the identical starting value under the
// same key — immediate (key, nonce) reuse across replicas the moment more
// than one of them seals anything, which discloses the XOR of both
// plaintexts and lets an attacker forge a valid tag. This test simulates
// exactly that: many independently constructed Sealers, each performing
// only its own first Seal call, and requires every one of those first
// nonces to differ from every other.
func TestSealNonceSourceIsIndependentAcrossSealerInstances(t *testing.T) {
	const instances = 8
	aad := AAD("owner_1", "rs_1")

	seen := make(map[string]int, instances)
	for i := 0; i < instances; i++ {
		s, err := NewSealer(testKeys(t), "k1")
		if err != nil {
			t.Fatalf("NewSealer[%d]: %v", i, err)
		}
		tok, err := s.Seal(aad, []byte("first seal on a fresh instance"))
		if err != nil {
			t.Fatalf("Seal[%d]: %v", i, err)
		}
		seen[nonceFromToken(t, tok)]++
	}

	if len(seen) != instances {
		t.Fatalf("got %d distinct nonces across %d independently constructed Sealer instances' own first Seal call, want %d distinct: a nonce source reproducible per instance (a counter reset at construction, say) collides here instead of only ever showing up under real multi-replica load",
			len(seen), instances, instances)
	}
}

// nonceFromToken decodes tok's own base64 body and returns its leading
// nonceSize bytes as a comparable string, the same slicing Open itself
// performs before ever touching gcm.Open.
func nonceFromToken(t *testing.T, tok string) string {
	t.Helper()
	_, body, ok := strings.Cut(tok, ".")
	if !ok {
		t.Fatalf("nonceFromToken: %q has no key id prefix", tok)
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		t.Fatalf("nonceFromToken: decode: %v", err)
	}
	const nonceSize = 12 // AES-GCM's standard nonce length (gcm.NonceSize())
	if len(raw) < nonceSize {
		t.Fatalf("nonceFromToken: %q decodes to %d bytes, shorter than one nonce", tok, len(raw))
	}
	return string(raw[:nonceSize])
}

// --- NewSealer's own validation: a key that is absent, wrong length, or
// otherwise unusable must be rejected at construction, never discovered
// later at Open/Seal time, and never by placing the key's own bytes in the
// error it fails with. ---

func TestNewSealerRejectsNoKeys(t *testing.T) {
	if _, err := NewSealer(nil, "k1"); err == nil {
		t.Fatal("NewSealer(nil, ...) = nil error, want a failure")
	}
	if _, err := NewSealer(map[string][]byte{}, "k1"); err == nil {
		t.Fatal("NewSealer(empty map, ...) = nil error, want a failure")
	}
}

func TestNewSealerRejectsActiveKeyNotConfigured(t *testing.T) {
	if _, err := NewSealer(testKeys(t), "does-not-exist"); err == nil {
		t.Fatal("NewSealer with an active id absent from keys = nil error, want a failure")
	}
}

// TestNewSealerRejectsWrongLengthKeyWithoutLoggingIt proves both halves of
// the key-handling requirement at once: a 16-byte (AES-128-shaped) key is
// refused rather than silently accepted under a different cipher strength,
// and the resulting error names the key's id and its wrong length while
// never containing the key's own bytes, in either raw or common encoded
// forms.
func TestNewSealerRejectsWrongLengthKeyWithoutLoggingIt(t *testing.T) {
	shortKey := []byte("0123456789abcdef") // 16 bytes, AES-128-shaped, not the accepted 32
	_, err := NewSealer(map[string][]byte{"k1": shortKey}, "k1")
	if err == nil {
		t.Fatal("NewSealer with a 16-byte key = nil error, want a failure")
	}
	msg := err.Error()
	if !strings.Contains(msg, "k1") {
		t.Fatalf("error %q does not name the offending key id", msg)
	}
	if strings.Contains(msg, string(shortKey)) {
		t.Fatalf("error %q contains the key's own raw bytes", msg)
	}
	if strings.Contains(msg, base64.StdEncoding.EncodeToString(shortKey)) {
		t.Fatalf("error %q contains the key's own base64 encoding", msg)
	}
}

func TestNewSealerRejectsKeyIDContainingTheTokenSeparator(t *testing.T) {
	keys := map[string][]byte{"k.1": []byte("0123456789abcdef0123456789abcdef")}
	if _, err := NewSealer(keys, "k.1"); err == nil {
		t.Fatal("NewSealer with a dotted key id = nil error, want a failure")
	}
}

// --- helpers ---

// flipOneBit decodes tok's own base64 body, flips the low bit of its first
// byte, and re-encodes under the same key id prefix — a minimal, realistic
// tamper an attacker flipping one bit in transit or in storage would
// produce, as opposed to wholesale garbage.
func flipOneBit(t *testing.T, tok string) string {
	t.Helper()
	id, body, ok := strings.Cut(tok, ".")
	if !ok {
		t.Fatalf("flipOneBit: %q has no key id prefix", tok)
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		t.Fatalf("flipOneBit: decode: %v", err)
	}
	raw[0] ^= 0x01
	return id + "." + base64.RawURLEncoding.EncodeToString(raw)
}

// truncateBody drops the last n bytes of tok's own base64 body, simulating
// a blob cut short in transit.
func truncateBody(t *testing.T, tok string, n int) string {
	t.Helper()
	id, body, ok := strings.Cut(tok, ".")
	if !ok {
		t.Fatalf("truncateBody: %q has no key id prefix", tok)
	}
	if len(body) <= n {
		t.Fatalf("truncateBody: body %q too short to drop %d bytes", body, n)
	}
	return id + "." + body[:len(body)-n]
}

// plaintextLenForTokenLen estimates the plaintext length whose sealed token
// lands close to targetTokenLen bytes, accounting for the "k1." prefix, the
// 12-byte nonce, the 16-byte GCM tag, and base64's 4-bytes-per-3-bytes
// expansion. It only needs to be close: callers pad the result with a
// margin in either direction rather than relying on exact arithmetic.
func plaintextLenForTokenLen(targetTokenLen int) int {
	const prefixLen = len("k1.")
	base64Len := targetTokenLen - prefixLen
	rawLen := base64Len * 6 / 8
	return rawLen - 12 - 16
}
