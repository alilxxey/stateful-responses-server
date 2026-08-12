package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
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

// An unreachable but well-formed DSN is an outage, not a mistake: attachStore
// must start the server anyway, leave the store unset, and report the
// postgres check as failing so no store:true traffic is ever routed to it.
func TestAttachStoreUnreachableStartsDegradedAndNotReady(t *testing.T) {
	db := testpg.Open(t)
	relay := newToggleRelay(t, hostOf(t, db.DSN))
	relay.down() // the default, made explicit for readability at the call site

	readiness := obs.NewReadiness()
	readiness.Set(true) // simulate run() past listener setup

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	persistence, closeStore, err := attachStore(ctx, discardLog(), readiness, config.Postgres{
		DSN: withHost(t, db.DSN, relay.addr()),
	})
	t.Cleanup(closeStore)
	if err != nil {
		t.Fatalf("attachStore(unreachable) = %v, want nil error (degrade, not fail)", err)
	}
	if got := persistence.Get(); got != nil {
		t.Fatalf("attachStore(unreachable) handle.Get() = %v, want nil before any connection ever succeeded", got)
	}

	assertReadyz(t, readiness, http.StatusServiceUnavailable)
}

// This is the point of the whole change: once the outage that made the DSN
// unreachable ends, readiness must flip to ready on its own, without the
// process restarting and without a second attachStore call. It is not
// enough for readyz alone to flip: persistence (the exact *api.StoreHandle
// api.Deps.Store would hold) must also start returning the recovered store,
// or a pod could pass its own readiness probe while every stateful request
// still hit errStoreUnavailable forever - readiness and the request path
// agreeing was the entire reason attachStore hands back one shared handle
// instead of a private copy.
func TestAttachStoreRecoversWithoutRestart(t *testing.T) {
	db := testpg.Open(t)

	restore := setRetryInterval(t, 50*time.Millisecond)
	defer restore()

	relay := newToggleRelay(t, hostOf(t, db.DSN))
	relay.down()

	readiness := obs.NewReadiness()
	readiness.Set(true)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	persistence, closeStore, err := attachStore(ctx, discardLog(), readiness, config.Postgres{
		DSN: withHost(t, db.DSN, relay.addr()),
	})
	t.Cleanup(closeStore)
	if err != nil {
		t.Fatalf("attachStore(unreachable) = %v, want nil error", err)
	}
	assertReadyz(t, readiness, http.StatusServiceUnavailable)
	if got := persistence.Get(); got != nil {
		t.Fatalf("persistence.Get() = %v, want nil before the outage ends", got)
	}

	relay.up() // the outage ends; nothing about the running process changes

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if readyzCode(readiness) == http.StatusOK {
			if got := persistence.Get(); got == nil {
				t.Fatal("readyz reports ready but persistence.Get() is still nil: the API layer would keep answering errStoreUnavailable forever despite a healthy probe")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("readyz never reported ready after the database became reachable")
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
	obs.AdminHandler(readiness).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rec.Code
}

func hostOf(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("hostOf: parse dsn: %v", err)
	}
	return u.Host
}

func withHost(t *testing.T, dsn, host string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("withHost: parse dsn: %v", err)
	}
	u.Host = host
	return u.String()
}

// toggleRelay is a local TCP relay a test flips between dropping every
// connection (simulating an outage) and forwarding to a real Postgres
// (simulating recovery), all without the DSN under test ever changing -
// which is exactly what distinguishes "the database came back" from "we
// pointed somewhere new."
type toggleRelay struct {
	ln     net.Listener
	target string

	mu   sync.Mutex
	open bool
}

func newToggleRelay(t *testing.T, target string) *toggleRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("toggleRelay: listen: %v", err)
	}
	r := &toggleRelay{ln: ln, target: target}
	go r.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return r
}

func (r *toggleRelay) serve() {
	for {
		conn, err := r.ln.Accept()
		if err != nil {
			return
		}
		go r.handle(conn)
	}
}

func (r *toggleRelay) handle(conn net.Conn) {
	defer conn.Close()

	r.mu.Lock()
	open := r.open
	r.mu.Unlock()
	if !open {
		return
	}

	upstream, err := net.Dial("tcp", r.target)
	if err != nil {
		return
	}
	defer upstream.Close()

	done := make(chan struct{}, 2)
	go func() { io.Copy(upstream, conn); done <- struct{}{} }()
	go func() { io.Copy(conn, upstream); done <- struct{}{} }()
	<-done
}

func (r *toggleRelay) up() {
	r.mu.Lock()
	r.open = true
	r.mu.Unlock()
}

func (r *toggleRelay) down() {
	r.mu.Lock()
	r.open = false
	r.mu.Unlock()
}

func (r *toggleRelay) addr() string { return r.ln.Addr().String() }
