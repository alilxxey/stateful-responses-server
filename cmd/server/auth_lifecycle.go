package main

import (
	"context"
	"errors"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// registerAuthReadinessCheck adds the "auth" readiness probe: proof that
// authenticator actually resolves a request rather than merely proof that
// one was constructed. A mode string on Config and a non-nil Authenticator
// both say the same thing whether the plugin behind them works or not, so
// neither is what this checks - it calls Authenticate itself, with no
// credential at all, exactly as an unauthenticated caller would present.
// Every implementation this module ships answers that call one of two ways:
// auth.None accepts it (that mode never inspects the credential), or
// auth.Static and auth.Passthrough reject it with auth.ErrUnauthenticated
// (an absent credential is exactly what that error means). Any other error
// - auth.ErrNotConfigured, or anything else a future plugin might return -
// means the plugin itself is broken, not the caller, and a pod in that
// state must never tell an orchestrator it can serve a request.
func registerAuthReadinessCheck(readiness *obs.Readiness, authenticator auth.Authenticator) {
	readiness.AddCheck("auth", func(ctx context.Context) error {
		_, err := authenticator.Authenticate(ctx, "")
		if err == nil || errors.Is(err, auth.ErrUnauthenticated) {
			return nil
		}
		return err
	})
}
