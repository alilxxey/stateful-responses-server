package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Passthrough derives owner_id from the caller credential itself and takes
// no view on whether that credential is genuine: whatever sits in front of
// this server - a gateway, a service mesh sidecar, an internal load
// balancer - is trusted to have already turned away a caller with no
// legitimate credential at all, matching this package's own doc comment
// ("the server never issues, stores or bills credentials; it only needs a
// stable tenant key to isolate rows by"). Hashing the credential rather
// than using it as owner_id verbatim keeps the raw bearer out of a
// persisted, indexed, logged column while still giving every distinct
// credential its own stable, non-colliding tenant key. Forwarding the same
// credential upstream unchanged is a separate concern this type does not
// own: upstream.Client.Authorization already does that under
// SRS_UPSTREAM_API_KEY_MODE=passthrough, independently of how owner_id is
// derived here.
type Passthrough struct {
	opts Options
}

func (p *Passthrough) Authenticate(_ context.Context, bearer string) (string, error) {
	if bearer == "" {
		return "", ErrUnauthenticated
	}
	digest := sha256.Sum256([]byte(bearer))
	return "pt_" + hex.EncodeToString(digest[:]), nil
}

func (p *Passthrough) Mode() string { return ModePassthrough }

// UpstreamIntrospect validates the credential against the upstream that owns
// it and caches the verdict for the configured TTL. Authenticate stays a
// stub - config's own validate rejects SRS_AUTH_MODE=upstream-introspect at
// startup rather than let a build carrying only this stub answer every
// request the same unconfigured way - so a caller that builds one directly
// still gets a loud, typed failure instead of a silent, wrong success.
type UpstreamIntrospect struct {
	opts Options
}

func (u *UpstreamIntrospect) Authenticate(_ context.Context, _ string) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrNotConfigured, ModeUpstreamIntrospect)
}

func (u *UpstreamIntrospect) Mode() string { return ModeUpstreamIntrospect }

// OIDC verifies a JWT against the issuer JWKS and reads owner_id from the
// configured claim. See UpstreamIntrospect's own comment for why this stays
// a stub and why that is safe: config's own validate never lets
// SRS_AUTH_MODE=oidc reach a running process.
type OIDC struct {
	opts Options
}

func (o *OIDC) Authenticate(_ context.Context, _ string) (string, error) {
	return "", fmt.Errorf("%w: %s", ErrNotConfigured, ModeOIDC)
}

func (o *OIDC) Mode() string { return ModeOIDC }
