package auth

import (
	"context"
	"fmt"
)

// Passthrough derives owner_id from the caller credential itself and forwards
// that credential to the upstream unchanged.
type Passthrough struct {
	opts Options
}

func (p *Passthrough) Authenticate(_ context.Context, _ string) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrNotConfigured, ModePassthrough)
}

func (p *Passthrough) Mode() string { return ModePassthrough }

// UpstreamIntrospect validates the credential against the upstream that owns
// it and caches the verdict for the configured TTL.
type UpstreamIntrospect struct {
	opts Options
}

func (u *UpstreamIntrospect) Authenticate(_ context.Context, _ string) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrNotConfigured, ModeUpstreamIntrospect)
}

func (u *UpstreamIntrospect) Mode() string { return ModeUpstreamIntrospect }

// OIDC verifies a JWT against the issuer JWKS and reads owner_id from the
// configured claim.
type OIDC struct {
	opts Options
}

func (o *OIDC) Authenticate(_ context.Context, _ string) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrNotConfigured, ModeOIDC)
}

func (o *OIDC) Mode() string { return ModeOIDC }
