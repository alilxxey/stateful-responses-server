package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestAttachStoreNoDSNServesWithoutStore(t *testing.T) {
	readiness := obs.NewReadiness()

	persistence, closeStore, err := attachStore(context.Background(), discardLog(), readiness, config.Postgres{})
	if err != nil {
		t.Fatalf("attachStore(no dsn) = %v, want nil error", err)
	}
	if persistence == nil {
		t.Fatal("attachStore(no dsn) handle = nil, want a live (but empty) *api.StoreHandle: the caller must always get something to poll, never a nil it has to special-case")
	}
	if got := persistence.Get(); got != nil {
		t.Fatalf("attachStore(no dsn) handle.Get() = %v, want nil", got)
	}
	closeStore()
}

// A malformed DSN never resolves itself, so it is the one case this policy
// still treats as fatal: attachStore must reject it synchronously, before
// run() reaches readiness.Set(true) or opens either listener.
func TestAttachStoreMalformedDSNFailsBeforeReadiness(t *testing.T) {
	readiness := obs.NewReadiness()

	_, closeStore, err := attachStore(context.Background(), discardLog(), readiness, config.Postgres{
		DSN: "not a valid dsn ::",
	})
	if err == nil {
		t.Fatal("attachStore(malformed dsn) = nil error, want a parse failure")
	}
	if errors.Is(err, store.ErrUnreachable) {
		t.Fatalf("attachStore(malformed dsn) = %v, want an error that does not classify as a retryable outage", err)
	}
	if readiness.Ready() {
		t.Fatal("attachStore(malformed dsn) left readiness marked ready")
	}
	// run() defers closeStore unconditionally before checking the error, so
	// this must be safe to call even though nothing ever connected.
	closeStore()
}

// retryStoreConnection must give up the instant its context is cancelled -
// the same signal SIGTERM produces in run() via signal.NotifyContext - rather
// than keep retrying past the point shutdown began.
func TestRetryStoreConnectionStopsOnContextCancel(t *testing.T) {
	restore := setRetryInterval(t, 10*time.Millisecond)
	defer restore()

	ctx, cancel := context.WithCancel(context.Background())
	handle := &api.StoreHandle{}

	// Nothing listens on port 1, so every attempt fails and the loop keeps
	// retrying until cancellation, never until success.
	cfg := config.Postgres{DSN: "postgres://user:pass@127.0.0.1:1/db?sslmode=disable"}

	done := make(chan struct{})
	go func() {
		retryStoreConnection(ctx, discardLog(), cfg, handle)
		close(done)
	}()

	time.Sleep(35 * time.Millisecond) // let a few retries happen
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("retryStoreConnection did not stop within 2s of context cancellation")
	}
	if handle.Get() != nil {
		t.Fatal("retryStoreConnection connected to an address nothing was listening on")
	}
}

// setRetryInterval and assertReadyz/readyzCode live in this untagged file,
// not the integration-tagged one, because callers outside this file need
// them too - auth_lifecycle_test.go asserts readyz transitions without ever
// touching a store, and this file's own context-cancellation test above
// needs a fast retry interval without a database. Splitting a real-Postgres
// test into its own build-tagged file must not drag its non-database
// siblings' shared helpers along with it.
func setRetryInterval(t *testing.T, d time.Duration) func() {
	t.Helper()
	old := postgresRetryInterval
	postgresRetryInterval = d
	return func() { postgresRetryInterval = old }
}

func assertReadyz(t *testing.T, readiness *obs.Readiness, want int) {
	t.Helper()
	if got := readyzCode(readiness); got != want {
		t.Fatalf("/readyz = %d, want %d", got, want)
	}
}

func readyzCode(readiness *obs.Readiness) int {
	rec := httptest.NewRecorder()
	obs.AdminHandler(readiness, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rec.Code
}
