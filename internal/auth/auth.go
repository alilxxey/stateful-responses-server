// Package auth resolves a caller bearer token to an owner_id. The server never
// issues, stores or bills credentials: it only needs a stable tenant key to
// isolate rows by.
package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrUnauthenticated means the credential was absent, malformed or rejected.
	ErrUnauthenticated = errors.New("auth: unauthenticated")
	// ErrNotConfigured means the selected mode exists but has no implementation
	// wired in this build.
	ErrNotConfigured = errors.New("auth: mode not configured")
)

// Authenticator is the plugin contract. Implementations must be safe for
// concurrent use and must not block longer than the request context allows.
type Authenticator interface {
	// Authenticate maps a bearer credential to an owner_id.
	Authenticate(ctx context.Context, bearer string) (ownerID string, err error)
	// Mode names the plugin for logs and errors.
	Mode() string
}

type Options struct {
	Mode string
	// StaticTokens maps bearer token to owner_id for the static mode.
	StaticTokens map[string]string
	// AnonymousOwnerID is the owner_id handed out by the none mode.
	AnonymousOwnerID string
	// OwnerClaim names the claim carrying owner_id for token-inspecting modes.
	OwnerClaim string
	// IntrospectURL is the upstream endpoint for the upstream-introspect mode.
	IntrospectURL string
	// OIDC discovery inputs.
	Issuer   string
	Audience string
	JWKSURL  string
}

const (
	ModePassthrough        = "passthrough"
	ModeUpstreamIntrospect = "upstream-introspect"
	ModeOIDC               = "oidc"
	ModeStatic             = "static"
	ModeNone               = "none"
)

// New builds the authenticator for the configured mode.
func New(opts Options) (Authenticator, error) {
	switch opts.Mode {
	case ModeNone:
		return NewNone(opts.AnonymousOwnerID), nil
	case ModeStatic:
		// Forwarding NewStatic's return values directly would, on failure,
		// hand back an Authenticator holding a typed nil *Static rather
		// than a nil interface value: every other branch below returns a
		// bare nil alongside its error, and a caller that (against the
		// err != nil, stop-here convention every other caller in this
		// module follows) still touched the authenticator would get a
		// value that looks non-nil right up until its first method call
		// panics.
		s, err := NewStatic(opts.StaticTokens)
		if err != nil {
			return nil, err
		}
		return s, nil
	case ModePassthrough:
		return &Passthrough{opts: opts}, nil
	case ModeUpstreamIntrospect:
		return &UpstreamIntrospect{opts: opts}, nil
	case ModeOIDC:
		return &OIDC{opts: opts}, nil
	default:
		return nil, fmt.Errorf("auth: unknown mode %q", opts.Mode)
	}
}

// BearerFromHeader extracts the credential from an Authorization header value.
// It returns an empty string when the header is missing or not a bearer.
func BearerFromHeader(header string) string {
	const prefix = "bearer "
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}
