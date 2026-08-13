// Command stateful-responses-server serves the stateful OpenAI Responses API on
// top of a single OpenAI-compatible chat.completions upstream.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/api"
	"github.com/stateful-responses/stateful-responses-server/internal/cache"
	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/jobs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/sealed"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

var (
	version  = "dev"
	revision = "unknown"
)

// openStore is supplied by the build that links a concrete persistence backend.
// While it is nil the server still serves the store:false path in full, which is
// the same degradation attachStore applies when a configured Postgres exists
// but cannot be reached: only a DSN that cannot be parsed is treated as fatal.
var openStore func(ctx context.Context, opts config.Postgres) (store.Store, error)

func main() {
	if err := dispatch(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

func dispatch(args []string) error {
	if len(args) > 0 && args[0] == "migrate" {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		return runMigrate(ctx, args[1:])
	}
	return run()
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("configuration:\n%w", err)
	}

	log := obs.NewLogger(os.Stdout, cfg.LogLevel, cfg.LogFormat,
		slog.String("service", cfg.ServiceName),
		slog.String("version", version),
	)
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := obs.SetupTracing(ctx, obs.TracingOptions{
		Enabled:     cfg.Tracing.Enabled,
		Endpoint:    cfg.Tracing.Endpoint,
		SampleRatio: cfg.Tracing.SampleRatio,
		ServiceName: cfg.ServiceName,
		Version:     version,
	})
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		if err := shutdownTracing(context.Background()); err != nil {
			log.Warn("tracing shutdown failed", slog.Any("error", err))
		}
	}()

	readiness := obs.NewReadiness()

	persistence, closeStore, err := attachStore(ctx, log, readiness, cfg.Postgres)
	if err != nil {
		return err
	}
	defer closeStore()

	// jobRunner reads persistence through the same swappable *api.StoreHandle
	// the request path uses, so a store that connects (or reconnects) after
	// startup is picked up here too. Run is started unconditionally: a
	// disabled runner (cfg.Jobs.Enabled=false) returns from Run immediately
	// on its own, which keeps "is background maintenance on" a single
	// decision made inside internal/jobs rather than duplicated here.
	jobRunner := jobs.New(persistence, log, jobs.Options{
		Enabled:       cfg.Jobs.Enabled,
		PollInterval:  cfg.Jobs.PollInterval,
		ReaperTimeout: cfg.Jobs.ReaperTimeout,
		RetentionDays: cfg.Store.RetentionDays,
	})
	var jobsWG sync.WaitGroup
	jobsWG.Add(1)
	go func() {
		defer jobsWG.Done()
		jobRunner.Run(ctx)
	}()

	var hot *cache.Cache
	if cfg.Redis.Configured() {
		hot, err = cache.Open(ctx, cache.Options{
			URL:            cfg.Redis.URL,
			EventBufferTTL: cfg.Redis.EventBufferTTL,
			DialTimeout:    5 * time.Second,
		})
		if err != nil {
			// Redis is optional by design: losing it costs stream resumption
			// and the key-validation cache, so a bad connection must not keep
			// the pod from starting.
			log.Error("redis unavailable, continuing without cache", slog.Any("error", err))
		}
	}
	defer func() {
		if err := hot.Close(); err != nil {
			log.Warn("cache close failed", slog.Any("error", err))
		}
	}()

	upstreamClient, err := upstream.New(newUpstreamOptions(cfg.Upstream, log))
	if err != nil {
		return fmt.Errorf("upstream: %w", err)
	}
	defer upstreamClient.Close()

	authenticator, err := buildAuthenticator(cfg.Auth, readiness, log)
	if err != nil {
		return fmt.Errorf("auth: %w", err)
	}

	// A wrong-length or absent-while-referenced key already failed cfg's
	// own validation before this point (config.go's Load), so the only way
	// NewSealer itself still fails here is a config/sealed drift this
	// deployment must not start up silently missing — hence a fatal error
	// rather than continuing with the feature quietly off.
	var reasoningSealer *sealed.Sealer
	if cfg.Reasoning.Configured() {
		reasoningSealer, err = sealed.NewSealer(cfg.Reasoning.SealKeys, cfg.Reasoning.ActiveSealKey)
		if err != nil {
			return fmt.Errorf("reasoning seal keys: %w", err)
		}
	}

	streams := api.NewStreamGate(cfg.MaxConcurrentStreams)
	server := api.New(api.Deps{
		Logger:           log,
		Auth:             authenticator,
		Store:            persistence,
		Cache:            hot,
		Upstream:         upstreamClient,
		Streams:          streams,
		Readiness:        readiness,
		Sealer:           reasoningSealer,
		MaxRequestBytes:  cfg.MaxRequestBytes,
		SnapshotInterval: cfg.Store.SnapshotInterval,
		MaxChainDepth:    cfg.Store.MaxChainDepth,
		MaxHistoryItems:  cfg.Store.MaxHistoryItems,
		PrefixWalkDepth:  cfg.Store.PrefixWalkDepth,
	})

	public := &http.Server{
		Addr:    cfg.APIAddr,
		Handler: server.Handler(),
		// No WriteTimeout: it applies to the whole response and would cut every
		// stream that outlives it. Per-frame deadlines are set by the emitter.
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return context.Background() },
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	admin := &http.Server{
		Addr:              cfg.AdminAddr,
		Handler:           server.AdminHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}

	var listenConfig net.ListenConfig
	publicListener, err := listenConfig.Listen(ctx, "tcp", public.Addr)
	if err != nil {
		return fmt.Errorf("listen api %s: %w", public.Addr, err)
	}
	adminListener, err := listenConfig.Listen(ctx, "tcp", admin.Addr)
	if err != nil {
		_ = publicListener.Close()
		return fmt.Errorf("listen admin %s: %w", admin.Addr, err)
	}

	serveErr := make(chan error, 2)
	go func() { serveErr <- serve(public, publicListener) }()
	go func() { serveErr <- serve(admin, adminListener) }()

	readiness.Set(true)
	log.Info("server started",
		slog.String("api_addr", publicListener.Addr().String()),
		slog.String("admin_addr", adminListener.Addr().String()),
		slog.String("upstream", upstreamClient.Endpoint()),
		slog.String("auth_mode", authenticator.Mode()),
		slog.Bool("store", persistence.Get() != nil),
		slog.Bool("cache", hot.Enabled()),
		slog.Bool("jobs", cfg.Jobs.Enabled),
		slog.Int("max_concurrent_streams", cfg.MaxConcurrentStreams),
		slog.String("revision", revision),
	)

	select {
	case err := <-serveErr:
		readiness.Set(false)
		return err
	case <-ctx.Done():
	}

	// Readiness drops and new requests are refused before anything else, so
	// the load balancer stops adding work and any request that slips through
	// anyway is turned away cleanly, while the streams already in flight run
	// to their terminating event.
	server.BeginShutdown()
	stop()
	log.Info("shutdown started",
		slog.Int64("active_streams", streams.Active()),
		slog.Int64("active_persist_goroutines", server.ActivePersistence()),
		slog.Duration("drain_timeout", cfg.DrainTimeout),
	)

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), cfg.DrainTimeout)
	defer cancelDrain()

	// Streams and detached persistence goroutines are drained concurrently,
	// each against the full drainCtx budget rather than splitting it: they
	// bound two different things (an open SSE connection versus a turn's own
	// store write already running in the background after its handler
	// returned) and neither should be shortchanged by however long the other
	// happens to take.
	var abandonedStreams, abandonedPersist int64
	var drainWG sync.WaitGroup
	drainWG.Add(2)
	go func() { defer drainWG.Done(); abandonedStreams = streams.Drain(drainCtx) }()
	go func() { defer drainWG.Done(); abandonedPersist = server.DrainPersistence(drainCtx) }()
	drainWG.Wait()

	reportAbandonedWork(log, abandonedStreams, abandonedPersist)

	// jobRunner is not folded into drainWG above: a maintenance tick already
	// in flight (a partition sweep, a retention delete) runs on its own
	// detached context bounded well past cfg.DrainTimeout (see
	// internal/jobs' own tickExecutionTimeout), specifically so shutdown
	// never cuts a destructive statement off mid-way the way a
	// drainCtx-bounded wait would risk doing. This still returns promptly in
	// the ordinary case - jobRunner.Run stopped scheduling new ticks the
	// moment ctx was cancelled above - and the log line below gives an
	// operator visibility into the rare case where it does not.
	if n := jobRunner.ActiveJobs(); n > 0 {
		log.Warn("maintenance jobs still in flight past the drain window", slog.Int64("active_jobs", n))
	}
	jobsWG.Wait()

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelClose()

	if err := public.Shutdown(closeCtx); err != nil {
		log.Warn("api server shutdown forced", slog.Any("error", err))
		_ = public.Close()
	}
	// The admin listener goes last so a scrape can still collect the shutdown
	// counters recorded above.
	if err := admin.Shutdown(closeCtx); err != nil {
		_ = admin.Close()
	}

	log.Info("shutdown complete")
	return nil
}

func serve(srv *http.Server, listener net.Listener) error {
	if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve %s: %w", srv.Addr, err)
	}
	return nil
}
