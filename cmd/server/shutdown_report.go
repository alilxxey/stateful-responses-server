package main

import (
	"log/slog"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// reportAbandonedWork records the one signal an operator has for a rollout
// that quietly lost in-flight work: a stream or a persistence goroutine
// still running once the drain deadline in run() gives up on it. Kept as
// its own pure function, taking the two counts rather than reading streams
// or server directly, so it can be driven and checked against the real
// Prometheus registry without booting a listener or sending a signal - the
// two things that make run() itself unable to be exercised as a unit. Each
// branch is independent of the other on purpose: a rollout can abandon
// streams without abandoning any persistence goroutine, or the reverse, and
// this must report exactly what actually happened, not "something was
// abandoned somewhere."
func reportAbandonedWork(log *slog.Logger, abandonedStreams, abandonedPersist int64) {
	if abandonedStreams > 0 {
		// Every stream still open at the deadline is one the client never saw
		// terminated, which is exactly what the alert on non-terminated streams
		// is looking for.
		obs.StreamsUnterminatedTotal.Add(float64(abandonedStreams))
		obs.StreamTerminationsTotal.WithLabelValues(obs.TerminationShutdownDeadline).Add(float64(abandonedStreams))
		log.Error("drain deadline expired with streams still open",
			slog.Int64("abandoned_streams", abandonedStreams),
		)
	}
	if abandonedPersist > 0 {
		// Every goroutine still running at the deadline is a turn whose
		// client already read "completed" but whose store write had not
		// landed yet; the reaper will retire it as failed once it goes stale.
		obs.PersistAbandonedTotal.Add(float64(abandonedPersist))
		log.Error("drain deadline expired with persistence writes still in flight",
			slog.Int64("abandoned_persist_goroutines", abandonedPersist),
		)
	}
}
