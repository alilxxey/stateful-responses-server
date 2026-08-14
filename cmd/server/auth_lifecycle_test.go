package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// TestLogPassthroughTrustAssumptionWarnsOnlyForPassthrough proves the log
// line fires for exactly the one mode it documents an assumption about,
// not for every mode indiscriminately and not silently for none.
func TestLogPassthroughTrustAssumptionWarnsOnlyForPassthrough(t *testing.T) {
	for _, mode := range []config.AuthMode{config.AuthNone, config.AuthStatic, config.AuthUpstreamIntrospect, config.AuthOIDC} {
		t.Run(string(mode), func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, nil))
			logPassthroughTrustAssumption(log, mode)
			if buf.Len() != 0 {
				t.Fatalf("logPassthroughTrustAssumption(%s) wrote %q, want nothing", mode, buf.String())
			}
		})
	}

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	logPassthroughTrustAssumption(log, config.AuthPassthrough)
	if !strings.Contains(buf.String(), "passthrough") || !strings.Contains(buf.String(), "no legitimate credential") {
		t.Fatalf("logPassthroughTrustAssumption(passthrough) wrote %q, want a warning naming the trust assumption", buf.String())
	}
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Fatalf("logPassthroughTrustAssumption(passthrough) wrote %q, want it logged at WARN level", buf.String())
	}
}

// TestBuildAuthenticatorRegistersAuthReadinessCheck calls the exact
// function run() calls at its one production call site, not a hand copy
// of what that call site is supposed to do, and inspects the readiness
// object afterward through HasCheck rather than through whether /readyz
// happens to answer healthy - with no other check registered (the shape
// every environment without a configured store takes), an absent "auth"
// check and a present, passing one are observationally identical on
// /readyz alone, so that alone cannot prove the check was ever wired.
func TestBuildAuthenticatorRegistersAuthReadinessCheck(t *testing.T) {
	readiness := obs.NewReadiness()
	if readiness.HasCheck("auth") {
		t.Fatal("HasCheck(\"auth\") = true before buildAuthenticator ran, want false")
	}

	authenticator, err := buildAuthenticator(config.Auth{Mode: config.AuthPassthrough}, readiness, discardLog())
	if err != nil {
		t.Fatalf("buildAuthenticator(...) = %v, want nil error", err)
	}
	if authenticator == nil {
		t.Fatal("buildAuthenticator(...) authenticator = nil, want a usable Authenticator")
	}
	if !readiness.HasCheck("auth") {
		t.Fatal("buildAuthenticator(...) did not register the \"auth\" readiness check")
	}
}

// TestBuildAuthenticatorLogsPassthroughTrustAssumption mirrors the
// readiness-check test above for the second side effect the same call
// site is relied on for: calling buildAuthenticator itself, with a real
// logger backed by a buffer this test can inspect, rather than calling
// logPassthroughTrustAssumption directly, which would only prove that
// function's own logic and say nothing about whether run()'s one call to
// buildAuthenticator still reaches it.
func TestBuildAuthenticatorLogsPassthroughTrustAssumption(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))

	if _, err := buildAuthenticator(config.Auth{Mode: config.AuthPassthrough}, obs.NewReadiness(), log); err != nil {
		t.Fatalf("buildAuthenticator(...) = %v, want nil error", err)
	}
	if !strings.Contains(buf.String(), "no legitimate credential") {
		t.Fatalf("buildAuthenticator(passthrough) log output = %q, want the trust-assumption warning", buf.String())
	}
}

// TestBuildAuthenticatorPropagatesConstructionError proves the error path
// is not swallowed on the way to the readiness registration: a mode
// auth.New itself rejects must still fail buildAuthenticator, and must not
// register a check for an authenticator that was never actually built.
func TestBuildAuthenticatorPropagatesConstructionError(t *testing.T) {
	readiness := obs.NewReadiness()

	authenticator, err := buildAuthenticator(config.Auth{Mode: config.AuthStatic}, readiness, discardLog())
	if err == nil {
		t.Fatal("buildAuthenticator(static, no tokens) = nil error, want auth.NewStatic's own rejection")
	}
	if authenticator != nil {
		t.Fatalf("buildAuthenticator(...) authenticator = %v, want nil alongside the error", authenticator)
	}
	if readiness.HasCheck("auth") {
		t.Fatal("buildAuthenticator(...) registered \"auth\" despite failing to construct an authenticator")
	}
}

// readyzBody mirrors readyzCode but also returns the response body, for a
// test that needs to see which named check failed, not merely that the
// overall status flipped.
func readyzBody(readiness *obs.Readiness) (int, string) {
	rec := httptest.NewRecorder()
	obs.AdminHandler(readiness, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rec.Code, rec.Body.String()
}

func TestRegisterAuthReadinessCheckPassesForNone(t *testing.T) {
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, auth.NewNone(""))

	assertReadyz(t, readiness, http.StatusOK)
}

func TestRegisterAuthReadinessCheckPassesForStatic(t *testing.T) {
	a, err := auth.NewStatic(map[string]string{"tok": "owner"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, a)

	assertReadyz(t, readiness, http.StatusOK)
}

func TestRegisterAuthReadinessCheckPassesForPassthrough(t *testing.T) {
	a, err := auth.New(auth.Options{Mode: auth.ModePassthrough})
	if err != nil {
		t.Fatalf("auth.New(passthrough): %v", err)
	}
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, a)

	assertReadyz(t, readiness, http.StatusOK)
}

// TestRegisterAuthReadinessCheckFailsForUnimplementedPlugin proves the
// check actually calls Authenticate rather than merely checking that a
// non-nil Authenticator was wired: auth.OIDC is a real plugin in this
// module whose Authenticate always fails with auth.ErrNotConfigured, and a
// readiness check that only looked at presence would report this pod
// ready anyway. The body assertion pins that the failing check is named
// "auth" specifically, not merely that /readyz turned unhealthy for some
// reason.
func TestRegisterAuthReadinessCheckFailsForUnimplementedPlugin(t *testing.T) {
	a, err := auth.New(auth.Options{Mode: auth.ModeOIDC})
	if err != nil {
		t.Fatalf("auth.New(oidc): %v", err)
	}
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, a)

	code, body := readyzBody(readiness)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz status = %d, want %d (body=%q)", code, http.StatusServiceUnavailable, body)
	}
	if !strings.Contains(body, "auth:") {
		t.Fatalf("/readyz body = %q, want it to name the failing check (\"auth:\")", body)
	}
	if !strings.Contains(body, auth.ErrNotConfigured.Error()) {
		t.Fatalf("/readyz body = %q, want it to contain the underlying error %q", body, auth.ErrNotConfigured.Error())
	}
}

// fakeAuthenticator lets a test choose exactly what Authenticate returns,
// for proving the check treats ANY error other than auth.ErrUnauthenticated
// as unhealthy, not only the one concrete sentinel the shipped stub plugins
// happen to return today.
type fakeAuthenticator struct {
	err error
}

func (f fakeAuthenticator) Authenticate(context.Context, string) (string, error) {
	return "", f.err
}

func (f fakeAuthenticator) Mode() string { return "fake" }

func TestRegisterAuthReadinessCheckFailsForArbitraryPluginError(t *testing.T) {
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, fakeAuthenticator{err: errors.New("introspection endpoint unreachable")})

	assertReadyz(t, readiness, http.StatusServiceUnavailable)
}

// TestRegisterAuthReadinessCheckPassesWhenPluginAcceptsEmptyCredential
// covers the shape auth.None takes without depending on that concrete
// type: a plugin whose Authenticate never errors at all, for any input,
// must not be reported unready just because it never returns
// auth.ErrUnauthenticated either.
func TestRegisterAuthReadinessCheckPassesWhenPluginAcceptsEmptyCredential(t *testing.T) {
	readiness := obs.NewReadiness()
	readiness.Set(true)
	registerAuthReadinessCheck(readiness, fakeAuthenticator{err: nil})

	assertReadyz(t, readiness, http.StatusOK)
}

// TestRegisterAuthReadinessCheckPassesForWrappedUnauthenticated pins that
// the check recognises auth.ErrUnauthenticated wrapped inside another
// error, not only the bare sentinel every plugin shipped in this module
// happens to return today: a future plugin adding its own context (a
// wrapped "no bearer presented: %w") must not be misclassified as the
// plugin itself being broken.
func TestRegisterAuthReadinessCheckPassesForWrappedUnauthenticated(t *testing.T) {
	readiness := obs.NewReadiness()
	readiness.Set(true)
	wrapped := fmt.Errorf("no bearer presented: %w", auth.ErrUnauthenticated)
	registerAuthReadinessCheck(readiness, fakeAuthenticator{err: wrapped})

	assertReadyz(t, readiness, http.StatusOK)
}
