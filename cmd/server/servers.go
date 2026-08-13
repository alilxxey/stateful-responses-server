package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
)

// newPublicServer builds the internet-facing http.Server. ReadTimeout is the
// one deadline standing between an unauthenticated connection and pinning a
// goroutine and a socket forever: net/http drains an announced-but-unsent
// request body on the same read path a slow-trickling body uses, so without
// it neither case is bounded by anything at all, credential or not.
// WriteTimeout is deliberately absent - it covers the whole response and
// would cut every SSE stream that outlives it; per-frame deadlines are set
// by the emitter instead.
func newPublicServer(cfg *config.Config, handler http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           handler,
		ReadTimeout:       cfg.RequestTimeout,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return context.Background() },
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}

// newAdminServer builds the internal-only listener carrying /metrics,
// /healthz and /readyz. Unlike the public server, both directions of a
// request here are cheap and bounded by nothing external, so a plain
// WriteTimeout is enough.
func newAdminServer(cfg *config.Config, handler http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Addr:              cfg.AdminAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
}
