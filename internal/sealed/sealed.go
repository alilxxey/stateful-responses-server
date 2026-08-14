// Package sealed turns reasoning text into an opaque token a client that
// asked for nothing to be stored can still hold and echo back, without ever
// being able to read, tamper with, or replay it under a different owner or
// item. It is the only package in this module that touches cryptography, so
// it stays small and does exactly one thing: authenticated encryption of a
// short blob under a rotatable, operator-supplied key.
package sealed

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

// KeyLen is the one key size this package accepts: 32 raw bytes, AES-256.
// A shorter key is not merely weaker, it is a different, unintended cipher
// selection (AES-128 or AES-192) that crypto/aes would silently accept;
// requiring exactly 32 bytes here means a misconfigured key length is a
// startup error naming the key id, never a quietly weaker deployment.
// Exported so a caller that validates configuration ahead of NewSealer
// (internal/config's own loader) can pin its own copy of this number
// against the real one instead of trusting the two to stay equal by
// inspection.
const KeyLen = 32

// maxTokenLen bounds the base64 text Open ever reads, checked before any
// decoding touches it. A client controls both the size and the content of
// what it echoes back on a store:false turn, so a length this generous —
// far beyond any base64 encoding of real reasoning text a model could
// plausibly produce in one turn — still keeps the worst case a single
// caller can force to a small, fixed multiple of this constant rather than
// however many bytes it feels like sending.
const maxTokenLen = 1 << 20 // 1 MiB of base64 text, ~768 KiB of reasoning

// ErrUnsealable covers every reason a token did not open: a wrong or
// rotated-away key, a tampered or truncated token, a blob replayed against
// the wrong owner or item, one that is simply too large to be real. Callers
// must not, and cannot, distinguish these from one another: telling an
// attacker which check failed would hand it a probe for the others.
// Failing to open is never fatal to the turn it arrived on — the caller
// drops that one item and continues, since a client that echoed a token in
// good faith did nothing wrong by having it stop working.
var ErrUnsealable = errors.New("sealed: token cannot be opened")

// Sealer seals with one active key and opens with any configured key. That
// asymmetry is what lets a key rotate: an operator adds a new key id,
// points ActiveSealKey at it, and every token already in a client's hands
// under the old id keeps opening for as long as that old key stays in the
// map, while every new token is minted under the new one.
//
// A token this type produces carries no expiry of its own: neither the
// plaintext nor the authenticated data includes an issue time or a
// lifetime, so a sealed blob stays replayable for as long as its key id
// remains configured. This is a deliberate scope decision, not an
// oversight — key rotation (dropping an old id from the map an operator
// configures) is this feature's one, coarse-grained revocation mechanism,
// and there is no narrower one today. A caller that later needs per-token
// expiry can add a timestamp to AAD's own inputs without changing this
// type's construction.
type Sealer struct {
	aeads    map[string]cipher.AEAD
	activeID string
}

// NewSealer builds a Sealer from keys (key id to raw key bytes) and
// activeID (which id new tokens are minted under). It fails on anything
// that would make the feature silently wrong rather than cleanly absent:
// no keys at all, an active id that names no configured key, a key id
// containing the token's own field separator, or a key that is not exactly
// 32 raw bytes. No error message here, or anywhere else in this package,
// ever contains a key's own bytes — only the id that names it and, for a
// length mismatch, the length it actually had.
func NewSealer(keys map[string][]byte, activeID string) (*Sealer, error) {
	if len(keys) == 0 {
		return nil, errors.New("sealed: no keys configured")
	}
	if _, ok := keys[activeID]; !ok {
		return nil, fmt.Errorf("sealed: active key %q is not among the configured keys", activeID)
	}

	aeads := make(map[string]cipher.AEAD, len(keys))
	for id, key := range keys {
		if strings.Contains(id, ".") {
			return nil, fmt.Errorf("sealed: key id %q must not contain %q, it is the token's own separator", id, ".")
		}
		if len(key) != KeyLen {
			return nil, fmt.Errorf("sealed: key %q is %d bytes, want %d (AES-256-GCM)", id, len(key), KeyLen)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("sealed: key %q: %w", id, err)
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("sealed: key %q: %w", id, err)
		}
		aeads[id] = gcm
	}
	return &Sealer{aeads: aeads, activeID: activeID}, nil
}

// AAD binds a token to the exact owner and item it was minted for: a blob
// lifted from one tenant's response, or spliced onto a different item id,
// authenticates against different bytes than the ones it was sealed under
// and fails to open — enforced by AES-GCM's own tag, not by a comparison a
// caller could forget to run. The two arguments are deliberately whatever
// stays available to BOTH the turn that mints a token and the later,
// unrelated turn that must open it: a store:false client has no
// previous_response_id to carry a token's own originating response id
// forward (that is the entire reason it must echo an opaque token in the
// first place), so the response id can never be part of this — only the
// caller's own authenticated owner id and the item id the client echoes
// back unchanged are guaranteed to still be known at open time.
func AAD(ownerID, itemID string) []byte {
	return []byte(ownerID + "\x00" + itemID)
}

// Seal encrypts plaintext under the active key, authenticating aad but
// never encrypting it, and returns a token carrying its own key id as a
// plain-text prefix so a later Open — possibly against a Sealer built after
// a rotation — knows which key to try without guessing across every key it
// holds.
//
// The nonce is 12 fresh random bytes from crypto/rand on every call,
// independent of plaintext, aad, key id or any counter this package keeps:
// standard 96-bit random-nonce AES-GCM, the construction crypto/cipher's
// own GCM implementation is built for. Reuse is what makes GCM catastrophic
// (two ciphertexts under the same key and nonce leak the XOR of their
// plaintexts and let an attacker forge an authentic tag for anything), and
// a 96-bit space drawn independently each call makes an accidental repeat
// astronomically unlikely long before it makes it operationally relevant:
// the birthday bound puts a one-in-a-billion collision chance at roughly
// 2^33 tokens sealed under one key id, a volume no deployment of this
// feature is expected to reach before rotating to a new key id — rotation
// itself, not a fixed message counter, is this package's own backstop
// against ever approaching that bound.
func (s *Sealer) Seal(aad, plaintext []byte) (string, error) {
	gcm := s.aeads[s.activeID]
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("sealed: nonce: %w", err)
	}
	ciphertext := gcm.Seal(nonce, nonce, plaintext, aad)
	return s.activeID + "." + base64.RawURLEncoding.EncodeToString(ciphertext), nil
}

// Open authenticates and decrypts token against aad, which must be the
// exact bytes AAD produced when the token was sealed. Every failure —
// oversized input, a malformed token, an unknown or rotated-away key id, a
// tag that does not verify against aad — returns exactly (nil,
// ErrUnsealable): no partial or unauthenticated plaintext is ever returned,
// including on a tag mismatch, since gcm.Open itself only returns bytes
// once the tag has already verified.
//
// The length check runs first, against the raw token text and before any
// base64 decoding or key lookup touches it, so a caller cannot force this
// package to allocate a decode or decrypt buffer sized to an
// attacker-chosen length before a single byte of it has been authenticated
// — the one case this whole function exists to make impossible is spending
// unbounded work on a blob that turns out to be forged.
func (s *Sealer) Open(aad []byte, token string) ([]byte, error) {
	if len(token) == 0 || len(token) > maxTokenLen {
		return nil, ErrUnsealable
	}

	id, body, ok := strings.Cut(token, ".")
	if !ok {
		return nil, ErrUnsealable
	}
	gcm, ok := s.aeads[id]
	if !ok {
		return nil, ErrUnsealable
	}

	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return nil, ErrUnsealable
	}
	if len(raw) < gcm.NonceSize() {
		return nil, ErrUnsealable
	}
	nonce, ciphertext := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]

	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, ErrUnsealable
	}
	return plaintext, nil
}
