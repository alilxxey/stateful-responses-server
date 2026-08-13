package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
)

// TestDefaultConfigAnswersRequestsInsteadOfOpaque500 replays run()'s own
// construction sequence - config.Load, then auth.New from the loaded
// Auth.Mode, then api.New - against the minimal environment the chart's own
// defaults produce: only SRS_UPSTREAM_BASE_URL set, SRS_AUTH_MODE left at
// its default. A pod started this way must reach past authentication and
// into request validation, the same as any other correctly configured
// deployment; landing on errInternal's opaque 500 here would mean every
// caller of a freshly deployed, otherwise untouched pod fails the same way
// regardless of what they send.
func TestDefaultConfigAnswersRequestsInsteadOfOpaque500(t *testing.T) {
	lookup := func(key string) (string, bool) {
		if key == "SRS_UPSTREAM_BASE_URL" {
			return "http://upstream.invalid:8000/v1", true
		}
		return "", false
	}

	cfg, err := config.Load(lookup)
	if err != nil {
		t.Fatalf("config.Load(default env) = %v, want nil error", err)
	}
	if cfg.Auth.Mode != config.AuthPassthrough {
		t.Fatalf("cfg.Auth.Mode = %q, want %q (the chart's own default)", cfg.Auth.Mode, config.AuthPassthrough)
	}

	authenticator, err := auth.New(auth.Options{
		Mode:             string(cfg.Auth.Mode),
		StaticTokens:     cfg.Auth.StaticTokens,
		AnonymousOwnerID: cfg.Auth.AnonymousOwnerID,
	})
	if err != nil {
		t.Fatalf("auth.New(default env) = %v, want nil error", err)
	}

	server := api.New(api.Deps{Auth: authenticator, MaxRequestBytes: cfg.MaxRequestBytes})

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer any-nonempty-caller-supplied-credential")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("POST /v1/responses status = %d, want %d (body=%s): authentication must succeed under the default mode, leaving decodeCreate's own \"missing model\" check as the reason this particular request fails", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	const wantMessage = `"message":"Missing required parameter: 'model'."`
	if !strings.Contains(rec.Body.String(), wantMessage) {
		t.Fatalf("POST /v1/responses body = %s, want it to contain %q", rec.Body.String(), wantMessage)
	}
}
