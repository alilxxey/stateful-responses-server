package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// postgresRetryInterval paces the background reconnect loop. It is a var
// rather than a const so a test can shorten it and observe a real recovery
// without waiting out a production-sized interval.
var postgresRetryInterval = 5 * time.Second

// errPostgresNotConnected is what the readiness check reports while a
// configured database has not been reached yet, whether that is the first
// attempt or a background retry still in flight.
var errPostgresNotConnected = errors.New("postgres: not yet connected")

// attachStore resolves the store for this run and returns the handle to hand
// the API layer at construction time, a close function safe to defer
// unconditionally, and an error that is fatal only for a misconfiguration a
// retry could never fix.
//
// The returned *api.StoreHandle is the SAME object the readiness check and
// (once a background retry succeeds) the retry loop both publish into: a
// prior version of this function handed the API layer a bare store.Store
// captured once at startup, so a database that came back after a startup
// outage never actually reached request handlers even though /readyz
// correctly flipped healthy again - the retry loop's own success updated a
// handle nothing else ever read. Every outcome below hands back a live
// handle rather than nil precisely so that gap cannot reopen: a caller
// checks readiness through persistence.Get(), never through whether the
// variable itself is nil.
//
// Three outcomes: no DSN configured, or no backend linked in this build,
// both leave the handle empty and the store:false path serving in full. A
// DSN that fails to parse or build a pool is a misconfiguration and returns
// an error, which the caller must treat as fatal - starting degraded would
// hide a mistake a human needs to act on. A DSN that parses but cannot be
// reached is an outage: this starts the server without a store, marks
// readiness false for the postgres check, and keeps retrying in the
// background so the pod recovers with the database rather than staying down
// for a Kubernetes crash backoff that has nothing to do with how long the
// outage actually lasted.
func attachStore(ctx context.Context, log *slog.Logger, readiness *obs.Readiness, cfg config.Postgres) (*api.StoreHandle, func(), error) {
	noop := func() {}
	handle := &api.StoreHandle{}

	switch {
	case !cfg.Configured():
		log.Warn("no postgres dsn configured, stateful request paths are unavailable")
		return handle, noop, nil
	case openStore == nil:
		log.Warn("postgres dsn configured but no persistence backend is linked in this build")
		return handle, noop, nil
	}

	s, err := openStore(ctx, cfg)
	if err == nil {
		handle.Set(s)
		readiness.AddCheck("postgres", s.Ping)
		return handle, s.Close, nil
	}
	if !errors.Is(err, store.ErrUnreachable) {
		return nil, noop, err
	}

	log.Error("postgres unreachable at startup, serving store:false while retrying",
		slog.Any("error", err))

	readiness.AddCheck("postgres", func(ctx context.Context) error {
		s := handle.Get()
		if s == nil {
			return errPostgresNotConnected
		}
		return s.Ping(ctx)
	})

	// retryCtx is owned by closeStore, not by the caller's ctx: run() defers
	// closeStore before it defers the signal-context's own stop(), so on an
	// early failure elsewhere in startup closeStore can run while the outer
	// ctx is still live. Deriving a child here means closeStore can always
	// stop the retry loop itself instead of depending on cancellation that
	// may not have happened yet.
	retryCtx, cancelRetry := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		retryStoreConnection(retryCtx, log, cfg, handle)
	}()

	closeStore := func() {
		cancelRetry()
		// Waiting here guarantees the loop is not mid-attempt when we decide
		// what to close below, and it runs after the drain has already
		// completed - closeStore is only reached via the deferred call at
		// the end of run() - so it adds latency to shutdown teardown, never
		// to draining the streams already in flight.
		wg.Wait()
		if s := handle.Get(); s != nil {
			s.Close()
		}
	}
	return handle, closeStore, nil
}

// retryStoreConnection keeps trying to reach a database that was configured
// but not reachable yet, so readiness flips true within one retry interval of
// the outage ending instead of staying down until an operator restarts the
// pod. It stops the moment ctx is cancelled - which closeStore guarantees
// happens exactly once, however run() ends - so it can never outlive the
// process or contend with anything else during shutdown. Publishing into
// handle here is what actually lets a recovered database reach request
// handlers: handle is the exact object api.Deps.Store holds, not a private
// copy, so this Set call and every handler's own Store.Get() agree the
// instant this line runs.
func retryStoreConnection(ctx context.Context, log *slog.Logger, cfg config.Postgres, handle *api.StoreHandle) {
	ticker := time.NewTicker(postgresRetryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		s, err := openStore(ctx, cfg)
		if err != nil {
			log.Warn("postgres still unreachable, retrying", slog.Any("error", err))
			continue
		}

		handle.Set(s)
		log.Info("postgres connection established")
		return
	}
}
