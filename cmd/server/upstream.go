package main

import (
	"log/slog"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// newUpstreamOptions builds the upstream.Options this process runs with,
// including the three observability callbacks internal/upstream cannot
// wire itself (it must not import internal/obs). Split out of run() so the
// wiring is a unit under test on its own rather than only reachable by
// standing up the whole server.
func newUpstreamOptions(cfg config.Upstream, log *slog.Logger) upstream.Options {
	return upstream.Options{
		BaseURL:             cfg.BaseURL,
		APIKeyMode:          upstream.APIKeyMode(cfg.APIKeyMode),
		APIKey:              cfg.APIKey,
		Timeout:             cfg.Timeout,
		ConnectTimeout:      cfg.ConnectTimeout,
		MaxRetries:          cfg.MaxRetries,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost,
		ReasoningMode:       upstream.ReasoningMode(cfg.ReasoningMode),

		OnUpstreamError: func(reason string) {
			obs.UpstreamErrorsTotal.WithLabelValues(reason).Inc()
		},

		// No obs counter for this one: the reason label set upstream.Error
		// exposes is deliberately bounded to the status/transport classes
		// it names (see internal/upstream/errors.go's own Reason comment),
		// and this callback exists exactly for the failures that fall
		// outside that closed set, so folding it into the same counter
		// would either reuse a label that means something else or grow an
		// unbounded one. A log line carries the actual error for
		// whoever is watching, the same way an unexpected outage already
		// surfaces through this logger elsewhere in run().
		OnUnknownTransportError: func(err error) {
			log.Warn("unrecognised upstream transport failure", slog.Any("error", err))
		},

		OnLatency: func(streaming bool, d time.Duration) {
			obs.UpstreamLatencySeconds.WithLabelValues(obs.BoolLabel(streaming)).Observe(d.Seconds())
		},

		OnTTFT: func(d time.Duration) {
			obs.UpstreamTTFTSeconds.Observe(d.Seconds())
		},
	}
}
