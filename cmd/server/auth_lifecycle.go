package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// buildAuthenticator wires up everything about authentication a run of
// this server needs: it constructs the configured Authenticator, registers
// its readiness check, and logs the one operational assumption passthrough
// mode places on its caller - all three in the same call, so run() has
// exactly one line to make and no way to obtain a working authenticator
// without also getting the other two. Splitting these across independent
// call sites is exactly what let the readiness registration go silently
// unwired before: TestBuildAuthenticatorRegistersAuthReadinessCheck and
// TestBuildAuthenticatorLogsPassthroughTrustAssumption both call this exact
// function and inspect its real side effects, not a hand copy of what it
// is supposed to do.
func buildAuthenticator(cfg config.Auth, readiness *obs.Readiness, log *slog.Logger) (auth.Authenticator, error) {
	authenticator, err := auth.New(auth.Options{
		Mode:             string(cfg.Mode),
		StaticTokens:     cfg.StaticTokens,
		AnonymousOwnerID: cfg.AnonymousOwnerID,
		OwnerClaim:       cfg.OwnerClaim,
		IntrospectURL:    cfg.IntrospectURL,
		Issuer:           cfg.OIDCIssuer,
		Audience:         cfg.OIDCAudience,
		JWKSURL:          cfg.OIDCJWKSURL,
	})
	if err != nil {
		return nil, err
	}
	registerAuthReadinessCheck(readiness, authenticator)
	logPassthroughTrustAssumption(log, cfg.Mode)
	return authenticator, nil
}

// logPassthroughTrustAssumption logs, once at startup, the one assumption
// passthrough auth places on whatever a request's own path passed through
// before reaching this pod. It is a no-op for every other mode: only
// passthrough turns a bearer into a tenant key without verifying it names
// a real, currently-valid credential, and it is the chart's own zero-
// config default, so the operator most likely to run it unmodified is the
// one least likely to already know that a validating perimeter - a
// gateway, a service mesh sidecar, a load balancer with its own auth - is
// what this mode is relying on being there.
func logPassthroughTrustAssumption(log *slog.Logger, mode config.AuthMode) {
	if mode != config.AuthPassthrough {
		return
	}
	log.Warn("passthrough auth mode trusts whatever sits in front of this pod to turn away a caller with no legitimate credential; this build performs no verification of its own, and any non-empty bearer it receives becomes a new, isolated tenant")
}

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
