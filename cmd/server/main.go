// Command stateful-responses-server serves the stateful OpenAI Responses API on
// top of a single OpenAI-compatible /v1/chat/completions upstream.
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
	// decision made inside internal/jobs rather than duplicated here. Not
	// tracked by a WaitGroup here: shutdown bounds its wait through
	// jobRunner.Drain instead (see below), never by joining on this
	// goroutine unconditionally.
	jobRunner := jobs.New(persistence, log, jobs.Options{
		Enabled:       cfg.Jobs.Enabled,
		PollInterval:  cfg.Jobs.PollInterval,
		ReaperTimeout: cfg.Jobs.ReaperTimeout,
		RetentionDays: cfg.Store.RetentionDays,
	})
	go jobRunner.Run(ctx)

	// Redis has no consumer in this build (see internal/cache's own doc
	// comment): the dial below exists only so a misconfigured
	// SRS_REDIS_URL fails loudly in the log at startup, the same courtesy
	// this deployment gets for every other dependency it can name but does
	// not strictly require. It deliberately does not gate readiness - see
	// obs.Readiness.AddCheck's own doc comment on why an optional
	// dependency does not belong there - and its handle is not threaded
	// into api.Deps, because nothing in internal/api has a use for it yet.
	var hot *cache.Cache
	if cfg.Redis.Configured() {
		hot, err = cache.Open(ctx, cache.Options{URL: cfg.Redis.URL, DialTimeout: 5 * time.Second})
		if err != nil {
			log.Error("redis unavailable at startup", slog.Any("error", err))
		}
	}
	defer func() {
		if err := hot.Close(); err != nil {
			log.Warn("redis close failed", slog.Any("error", err))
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
		Upstream:         upstreamClient,
		Streams:          streams,
		Readiness:        readiness,
		Sealer:           reasoningSealer,
		MaxRequestBytes:  cfg.MaxRequestBytes,
		SnapshotInterval: cfg.Store.SnapshotInterval,
		MaxChainDepth:    cfg.Store.MaxChainDepth,
		MaxHistoryItems:  cfg.Store.MaxHistoryItems,
		PrefixWalkDepth:  cfg.Store.PrefixWalkDepth,
		Compress:         cfg.Store.Compression != config.CompressionNone,
	})

	public := newPublicServer(cfg, server.Handler(), log)
	admin := newAdminServer(cfg, server.AdminHandler(), log)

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
		slog.Bool("redis_connected", hot.Enabled()),
		slog.Bool("jobs", cfg.Jobs.Enabled),
		slog.Int("max_concurrent_streams", cfg.MaxConcurrentStreams),
		// Where spans are actually posted, not what was configured: the two
		// differ whenever the configured endpoint names no path, and a
		// pipeline that delivers nowhere is otherwise indistinguishable from
		// one nobody has sent a span through yet.
		slog.String("tracing", tracingTarget(cfg.Tracing)),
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

	// Streams and detached persistence are drained in that ORDER, on one
	// goroutine, not as two independent siblings: a stream is a PRODUCER of
	// persistence work, not an unrelated concern that happens to share a
	// deadline with it. terminate() calls schedulePersist (or, for a
	// replayable outcome, persistTurnOutcomeSync directly) while the stream
	// still holds its own gate slot, so nothing has necessarily been
	// scheduled yet at the instant shutdown begins - only once streams.Drain
	// has actually returned (every stream finished, or drainCtx gave up on
	// the ones that had not) has every persistence goroutine a draining
	// stream might still schedule actually been launched. Running the two
	// concurrently, as siblings on the same WaitGroup, let DrainPersistence
	// take its first sample - active <= 0 - before any of that scheduling
	// had happened, so it would report "0 abandoned" for work that had not
	// been scheduled yet, not work that had genuinely finished; the
	// persistence half of the story never gets a second sample after that
	// once shutdown proceeds past this block, so a persist_abandoned_total
	// of 0 asserted nothing at all. Composing them sequentially here, both
	// still bounded by the one drainCtx budget (DrainPersistence gets
	// whatever remains of it once streams.Drain returns, never a fresh
	// window of its own), is what makes DrainPersistence's own first sample
	// mean "nothing left to wait for" rather than "nothing has been
	// scheduled yet".
	//
	// jobRunner has no such relationship to either: a maintenance tick is
	// never scheduled BY a request or a stream, so its own drain stays a
	// true sibling, run concurrently with the streams-then-persistence pair
	// rather than folded into their sequence.
	var abandonedStreams, abandonedPersist, abandonedJobs int64
	var drainWG sync.WaitGroup
	drainWG.Add(2)
	go func() {
		defer drainWG.Done()
		abandonedStreams = streams.Drain(drainCtx)
		abandonedPersist = server.DrainPersistence(drainCtx)
	}()
	go func() { defer drainWG.Done(); abandonedJobs = jobRunner.Drain(drainCtx) }()
	drainWG.Wait()

	reportAbandonedWork(log, abandonedStreams, abandonedPersist, abandonedJobs)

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

// tracingTarget renders the tracing pipeline's destination for the startup
// log: "off" when disabled, otherwise the endpoint spans are really posted
// to, after the same normalisation the exporter is built with.
func tracingTarget(cfg config.Tracing) string {
	if !cfg.Enabled {
		return "off"
	}
	if cfg.Endpoint == "" {
		return "enabled (exporter default endpoint)"
	}
	return obs.NormalizeOTLPEndpoint(cfg.Endpoint)
}
