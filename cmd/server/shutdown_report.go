package main

import (
	"log/slog"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// reportAbandonedWork records the one signal an operator has for a rollout
// that quietly lost in-flight work: a stream, a persistence goroutine, or a
// maintenance tick still running once the drain deadline in run() gives up
// on it. Kept as its own pure function, taking the three counts rather than
// reading streams, server or the job runner directly, so it can be driven
// and checked against the real Prometheus registry without booting a
// listener or sending a signal - the two things that make run() itself
// unable to be exercised as a unit. Each branch is independent of the
// others on purpose: a rollout can abandon any one of the three without the
// others, and this must report exactly what actually happened, not
// "something was abandoned somewhere."
func reportAbandonedWork(log *slog.Logger, abandonedStreams, abandonedPersist, abandonedJobs int64) {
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
	if abandonedJobs > 0 {
		// Every tick still running at the deadline keeps going on its own
		// detached, bounded context (internal/jobs' own tickExecutionTimeout)
		// and is safe to interrupt if it does outlive the pod - see that
		// var's own doc comment - but an operator watching this climb on
		// every rollout still needs to know a maintenance kind is routinely
		// outliving the drain window rather than finishing inside it.
		obs.JobsAbandonedTotal.Add(float64(abandonedJobs))
		log.Warn("drain deadline expired with a maintenance tick still in flight",
			slog.Int64("abandoned_jobs", abandonedJobs),
		)
	}
}
