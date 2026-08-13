package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// readyzBody mirrors readyzCode but also returns the response body, for a
// test that needs to see which named check failed, not merely that the
// overall status flipped.
func readyzBody(readiness *obs.Readiness) (int, string) {
	rec := httptest.NewRecorder()
	obs.AdminHandler(readiness).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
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
