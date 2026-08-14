//go:build integration

// These two tests are the only ones in this package that need a real
// Postgres: they prove attachStore's degraded-start and reconnect-without-
// restart guarantees against an actual outage, not a stubbed one. Every
// other test in store_lifecycle_test.go exercises attachStore or
// retryStoreConnection without ever dialling a database, so it stays in
// the untagged file and keeps running in a CI job that has no Postgres
// service at all. Tagging only this half is what makes the fast job's own
// "ok" mean something: it can no longer silently skip a guarantee it never
// had the infrastructure to exercise.
package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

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

	// Captured, not discarded: a failure below must be able to show WHY
	// readyz never flipped, and "the retry loop stopped trying" and "the
	// retry loop kept trying but Postgres kept refusing the connection" are
	// two different defects that print an identical bare timeout otherwise.
	// The second one is a real, reproduced condition under local connection
	// slot contention, not test noise - a failure message that cannot tell
	// them apart sends the next person who hits it chasing the wrong bug.
	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, nil))

	persistence, closeStore, err := attachStore(ctx, log, readiness, config.Postgres{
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
				t.Fatalf("readyz reports ready but persistence.Get() is still nil: the API layer would keep answering errStoreUnavailable forever despite a healthy probe; reconnect log:\n%s", logBuf.String())
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("readyz never reported ready within the deadline after the outage ended; reconnect log below - if it names a real Postgres error rather than silence, the deadline was too short for the load this run was under, not a regression:\n%s", logBuf.String())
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
