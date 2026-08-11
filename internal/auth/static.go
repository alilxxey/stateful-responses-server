package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
)

// Static authenticates against a fixed token table supplied by configuration.
// Tokens are kept as SHA-256 digests and compared in constant time so neither a
// heap dump nor a timing signal reveals them.
type Static struct {
	byDigest map[[sha256.Size]byte]string
	digests  [][sha256.Size]byte
	owners   []string
}

func NewStatic(tokens map[string]string) (*Static, error) {
	if len(tokens) == 0 {
		return nil, errors.New("auth: static mode requires at least one token")
	}
	s := &Static{byDigest: make(map[[sha256.Size]byte]string, len(tokens))}
	for token, owner := range tokens {
		if token == "" {
			return nil, errors.New("auth: static mode rejects an empty token")
		}
		if owner == "" {
			return nil, errors.New("auth: static mode requires an owner_id per token")
		}
		digest := sha256.Sum256([]byte(token))
		s.byDigest[digest] = owner
		s.digests = append(s.digests, digest)
		s.owners = append(s.owners, owner)
	}
	return s, nil
}

func (s *Static) Authenticate(_ context.Context, bearer string) (string, error) {
	if bearer == "" {
		return "", ErrUnauthenticated
	}
	got := sha256.Sum256([]byte(bearer))

	// Every entry is compared so the loop cost does not depend on which token
	// was presented.
	ownerID := ""
	for i, want := range s.digests {
		if subtle.ConstantTimeCompare(got[:], want[:]) == 1 {
			ownerID = s.owners[i]
		}
	}
	if ownerID == "" {
		return "", ErrUnauthenticated
	}
	return ownerID, nil
}

func (s *Static) Mode() string { return ModeStatic }
