package obs

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const Namespace = "stateful_responses"

var (
	// Registry is private to the process rather than the global default one so
	// nothing a dependency registers leaks into the exposition.
	Registry = newRegistry()
	factory  = promauto.With(Registry)
)

func newRegistry() *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return r
}

var (
	// overheadBuckets resolve sub-millisecond work: our own cost has to stay
	// visible next to upstream latencies measured in seconds.
	overheadBuckets = []float64{
		0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01,
		0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5,
	}
	latencyBuckets = []float64{
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600,
	}
	streamBuckets = []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1200, 1800}
	ratioBuckets  = []float64{0, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99, 1}
	byteBuckets   = prometheus.ExponentialBuckets(512, 4, 10)
	countBuckets  = prometheus.ExponentialBuckets(1, 2, 18)
	cpuBuckets    = []float64{1e-6, 5e-6, 1e-5, 5e-5, 1e-4, 5e-4, 1e-3, 5e-3, 1e-2, 5e-2, 0.1}
)

// Request and stream contract.
var (
	// OverheadSeconds is the headline metric: wall time by phase, split so
	// a regression points at its own code path. Every phase except emit
	// excludes upstream time. emit is the one exception, and only on the
	// streaming path: it necessarily includes the wait for each upstream
	// frame, since a stream has no single blocking call to time apart from
	// one that arrives a frame at a time (see create_stream.go's own
	// StartPhase call site for why). Reading phase="emit" as this
	// service's own cost reads a slow model as a slow server;
	// ChunkCPUSeconds is what isolates the per-chunk translation cost
	// alone, independent of that wait, and is what a "server-owned
	// latency" panel or alert should read instead.
	OverheadSeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "overhead_seconds",
		Help:      "Server-side wall time by phase. phase=\"emit\" on the streaming path includes upstream generation time; see chunk_cpu_seconds for that path's own server-only cost.",
		Buckets:   overheadBuckets,
	}, []string{"phase", "streaming"})

	RequestsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "requests_total",
		Help:      "HTTP requests by endpoint, status code and store mode.",
	}, []string{"endpoint", "code", "store"})

	TTFBSeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "ttfb_seconds",
		Help:      "Time to first byte written to the client.",
		Buckets:   latencyBuckets,
	}, []string{"endpoint", "streaming"})

	StreamDurationSeconds = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "stream_duration_seconds",
		Help:      "Wall time of an SSE stream from first event to terminator.",
		Buckets:   streamBuckets,
	})

	// StreamTerminationsTotal's "reason" values are the Termination* constants
	// in phases.go, which is this label's one enumerable source: every caller
	// that increments this counter uses one of them rather than its own
	// literal, so phases.go's own comment is the complete list, not this one.
	StreamTerminationsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "stream_terminations_total",
		Help:      "SSE streams by how they ended.",
	}, []string{"reason"})

	// StreamsUnterminatedTotal counts streams that never reached completed,
	// failed or incomplete for a reason not already explained by some
	// earlier write on that same stream having failed: a handler that
	// returned without emitting its own terminator while the connection
	// was still healthy (internal/api's Emitter.Close synthesises one and
	// counts it here), or one still open when a pod's own shutdown drain
	// deadline expires (cmd/server adds directly to this same counter). A
	// client disconnecting mid-stream also ends a stream unterminated, just
	// as certainly, but is deliberately excluded: it is the ordinary,
	// expected way the single most common stream ends, already carries its
	// own dedicated stream_terminations_total{reason=client_disconnect}
	// counter, and would otherwise swamp the "something in this server
	// itself is broken" signal this counter exists to isolate.
	StreamsUnterminatedTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "streams_unterminated_total",
		Help:      "SSE streams that ended without a terminating event.",
	})

	ActiveStreams = factory.NewGauge(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "active_streams",
		Help:      "SSE streams currently in flight on this pod.",
	})

	// PersistAbandonedTotal counts detached persistence goroutines (see
	// internal/api's persistTracker) still running when shutdown's own drain
	// deadline expired: a turn a client already read as completed, whose
	// store write had not yet landed the moment the process gave up waiting
	// for it, and that the reaper will later retire as failed.
	PersistAbandonedTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "persist_abandoned_total",
		Help:      "Detached persistence goroutines still running when the shutdown drain deadline expired.",
	})

	EventsEmittedTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "events_emitted_total",
		Help:      "Responses API events written to clients, by event type.",
	}, []string{"type"})

	ClientDisconnectMidstreamTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "client_disconnect_midstream_total",
		Help:      "Clients that went away before the terminating event.",
	})

	// ShutdownRefusalsTotal is the one signal that separates the shutdown
	// refusal from the degraded-start 503 (internal/api's errServiceUnavailable):
	// on the wire the two are deliberately near-identical opaque 503s, since
	// an unauthenticated caller reaching either must not be able to
	// fingerprint which pod-lifecycle condition produced it, but an operator
	// watching a 503 spike still needs to tell "this pod is draining" from
	// "this pod's database has not connected yet" apart. This counter only
	// ever moves for the former.
	ShutdownRefusalsTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "shutdown_refusals_total",
		Help:      "Requests refused because this pod has begun shutting down.",
	})

	// LateRequestStateWriteTotal's "field" values are the RequestStateField*
	// constants in phases.go. A write here means some goroutine tried to set
	// a per-request field after accessLog had already sealed and read that
	// request's own state back for its metric labels — most plausibly a
	// background goroutine the handler spawned and did not wait for before
	// returning, still holding a context whose value lookups reach the same
	// state. The write is refused rather than applied, since the read it
	// would have raced against has already happened; this counter is how an
	// operator learns that happened instead of it vanishing silently.
	LateRequestStateWriteTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "late_request_state_write_total",
		Help:      "Marker calls that arrived after the request state had already been sealed.",
	}, []string{"field"})
)

// init pre-creates every RequestStateField* child of
// LateRequestStateWriteTotal at 0. Its vocabulary is small and closed (see
// that var's own doc comment), and it exists to let an operator, or a test
// reading the same scrape an operator would, confirm this server has never
// hit the bug it signals - a claim that needs the series to actually be on
// the wire to check. A *Vec collector with no child yet observed
// contributes nothing at all to a Gather pass, so without this, "never
// happened" and "not wired up" are the same invisible absence; touching
// each child once here with Add(0), rather than waiting for a real late
// write to create it, is what keeps them apart.
func init() {
	LateRequestStateWriteTotal.WithLabelValues(RequestStateFieldOwner).Add(0)
	LateRequestStateWriteTotal.WithLabelValues(RequestStateFieldStore).Add(0)
	LateRequestStateWriteTotal.WithLabelValues(RequestStateFieldStreaming).Add(0)
}

// terminationReasons lists every Termination* constant once, for the
// pre-creation loop below - the same reason jobKinds exists for the jobs_*
// family further down this file.
var terminationReasons = []string{
	TerminationCompleted, TerminationFailed, TerminationIncomplete, TerminationUnknown,
	TerminationRejectedOverLimit, TerminationShutdownDeadline, TerminationClientDisconnect,
	TerminationUpstreamError, TerminationTimeout,
}

// init pre-creates every Termination* child of StreamTerminationsTotal at 0,
// for the same reason the LateRequestStateWriteTotal init above does: a
// *Vec with no child yet observed is entirely absent from a Gather pass, so
// "this reason has never fired" and "nothing reads this metric any more"
// would otherwise be the same invisible absence to a caller checking one
// reason in isolation. TerminationCompleted fires on essentially every real
// workload and would end up on the wire on its own regardless, but that is
// exactly the trap: a *Vec family kept alive by ONE sibling reads as
// "present" to a check that only looks at the family, which is what let
// the acceptance gate's own reason-scoped zero-checks pass identically
// whether TerminationFailed/TerminationIncomplete/TerminationClientDisconnect's
// own increment sites existed or had been deleted. Pre-creating every
// reason here, not only the three the gate happens to check today, is what
// makes that distinguishable for any reason this vocabulary ever gains.
func init() {
	for _, reason := range terminationReasons {
		StreamTerminationsTotal.WithLabelValues(reason).Add(0)
	}
}

// Conversations, history and prefix reuse.
var (
	HistoryDepth = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "history_depth",
		Help:      "Replayed history size, in items or tokens.",
		Buckets:   countBuckets,
	}, []string{"unit"})

	HistoryRebuildSeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "history_rebuild_seconds",
		Help:      "Time to rebuild history, by rebuild mode.",
		Buckets:   overheadBuckets,
	}, []string{"mode"})

	PrefixReuseRatio = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "prefix_reuse_ratio",
		Help:      "Share of the rendered prompt reused from a stored prefix.",
		Buckets:   ratioBuckets,
	})

	// PromptHashMismatchTotal is strictly zero in a healthy system. It does
	// not compare against a fresh rebuild from items - rebuildFromPrefix
	// never calls that path at all - it compares the prefix chain's own
	// reconstructed bytes (snapshot plus every delta, decompressed and
	// concatenated) against the hash the chain's OWN head blob recorded at
	// write time. A non-zero rate means that specific comparison disagreed:
	// a lost or corrupted delta, or a wrong parent in the chain, not a
	// claim that history reconstruction is non-deterministic.
	PromptHashMismatchTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "prompt_hash_mismatch_total",
		Help:      "Reconstructed prefix chain disagreeing with the hash its own head blob recorded.",
	})
)

// Upstream.
var (
	UpstreamLatencySeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "upstream_latency_seconds",
		Help:      "Upstream /v1/chat/completions call duration.",
		Buckets:   latencyBuckets,
	}, []string{"streaming"})

	UpstreamTTFTSeconds = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "upstream_ttft_seconds",
		Help:      "Upstream time to first token.",
		Buckets:   latencyBuckets,
	})

	UpstreamErrorsTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "upstream_errors_total",
		Help:      "Failed upstream calls by reason.",
	}, []string{"reason"})

	ChunkCPUSeconds = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "chunk_cpu_seconds",
		Help:      "CPU time spent translating a single upstream chunk.",
		Buckets:   cpuBuckets,
	})

	CachedTokensRatio = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "cached_tokens_ratio",
		Help:      "Share of input tokens reported as prefix-cache hits.",
		Buckets:   ratioBuckets,
	})
)

// Storage.
var (
	DBQuerySeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "db_query_seconds",
		Help:      "Postgres query duration by logical operation.",
		Buckets:   overheadBuckets,
	}, []string{"operation"})

	DBPoolConnections = factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "db_pool_connections",
		Help:      "Pooled Postgres connections by state.",
	}, []string{"state"})

	DBPoolMaxConnections = factory.NewGauge(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "db_pool_max_connections",
		Help:      "Configured ceiling of the Postgres connection pool.",
	})

	BlobBytes = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "blob_bytes",
		Help:      "Stored prefix blob size in bytes, by blob kind.",
		Buckets:   byteBuckets,
	}, []string{"kind"})

	BlobCompressionRatio = factory.NewHistogram(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "blob_compression_ratio",
		Help:      "Compressed over raw prefix blob size.",
		Buckets:   ratioBuckets,
	})

	RetentionDeletedRows = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "retention_deleted_rows_total",
		Help:      "Rows removed by retention, by table.",
	}, []string{"table"})
)

// Background jobs. "kind" is one of the JobKind* constants in phases.go: the
// reaper, partition maintenance, and retention runs internal/jobs.Runner
// schedules. Each is a periodic sweep over the whole table, not a queue of
// discrete claimable work items, so JobsQueueDepth reads the count of rows a
// kind's last run actually acted on (reaped, created, deleted) rather than a
// backlog awaiting a future claim - the closest honest proxy this shape of
// job has for "how much work is there".
var (
	JobsQueueDepth = factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "jobs_queue_depth",
		Help:      "Rows a maintenance kind's last run acted on, by kind.",
	}, []string{"kind"})

	JobsWaitSeconds = factory.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: Namespace,
		Name:      "jobs_wait_seconds",
		Help:      "Delay between a maintenance kind's tick becoming due and starting, by kind.",
		Buckets:   latencyBuckets,
	}, []string{"kind"})

	JobsRunning = factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "jobs_running",
		Help:      "Maintenance kinds currently executing on this pod, by kind.",
	}, []string{"kind"})

	JobsFailedTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "jobs_failed_total",
		Help:      "Maintenance runs that failed, by kind and reason.",
	}, []string{"kind", "reason"})

	// JobsLastSuccessUnixSeconds is the signal that a kind has stopped
	// running at all, as opposed to having run and found nothing to do: a
	// tick that completes without error advances this to the current time
	// regardless of how much work it found, so a value that stops moving
	// (time() minus this, growing without bound) means the kind's own
	// ticker died, its lock is permanently lost, or every recent run has
	// errored - not that the system is simply healthy and idle.
	JobsLastSuccessUnixSeconds = factory.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: Namespace,
		Name:      "jobs_last_success_unix_seconds",
		Help:      "Unix time a maintenance kind last completed without error, by kind.",
	}, []string{"kind"})

	// JobsAbandonedTotal mirrors PersistAbandonedTotal/StreamsUnterminatedTotal
	// for the third thing shutdown drains: a maintenance tick still running
	// when the drain deadline expired. Unlike the other two, this is not a
	// lost guarantee by itself - every tick runs inside one atomic
	// transaction (see tickExecutionTimeout's own doc comment in
	// internal/jobs), so an abandoned tick is only delayed, not corrupted -
	// but an operator watching this climb on every rollout still needs to
	// know a kind is routinely outliving the drain window.
	JobsAbandonedTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "jobs_abandoned_total",
		Help:      "Maintenance ticks still running when the shutdown drain deadline expired.",
	})
)

// jobKinds lists every JobKind* constant once, for the pre-creation loop
// below - the one place a fourth maintenance kind would need to be added
// for its metrics to start existing at process start rather than on first
// use.
var jobKinds = []string{JobKindReaper, JobKindPartitions, JobKindRetention}

// The jobs_* family and retention_deleted_rows_total's "conversations" child
// are pre-created at zero for the same reason LateRequestStateWriteTotal is
// above: an operator - or a test reading the same scrape an operator would -
// needs "this kind has never run" and "this kind ran and found nothing to
// do" to be genuinely distinguishable series, not a family that is simply
// absent from the scrape until the first tick.
func init() {
	for _, kind := range jobKinds {
		JobsQueueDepth.WithLabelValues(kind).Set(0)
		JobsRunning.WithLabelValues(kind).Set(0)
		JobsWaitSeconds.WithLabelValues(kind)
		// Zero, not the process start time: a pod that has never completed
		// a run must not read as recently healthy just because it recently
		// booted.
		JobsLastSuccessUnixSeconds.WithLabelValues(kind).Set(0)
		for _, reason := range []string{JobFailureTimeout, JobFailureStore} {
			JobsFailedTotal.WithLabelValues(kind, reason).Add(0)
		}
	}
	RetentionDeletedRows.WithLabelValues("conversations").Add(0)
}

// Specification drift. The unknown_* counters are the early warning that
// OpenAI shipped a type or role we do not model yet.
var (
	ItemsWrittenTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "items_written_total",
		Help:      "Items persisted, by item type.",
	}, []string{"type"})

	UnknownItemTypeTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "unknown_item_type_total",
		Help:      "Accepted input items of an unmodelled type.",
	}, []string{"type"})

	UnknownRoleTotal = factory.NewCounterVec(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "unknown_role_total",
		Help:      "Input messages carrying a role the prompt template ignores.",
	}, []string{"role"})

	// UnknownCallIDTotal carries no label, unlike its two siblings above:
	// a call id is a client- or model-minted identifier with no bounded
	// vocabulary, so labelling by its value the way role and item type are
	// would turn this series into unbounded cardinality instead of a
	// vocabulary drift signal. The count alone is still the fact worth
	// alerting on - a positional-replay contract (see internal/translate's
	// RenderMessages) silently dropping a ghost tool result.
	UnknownCallIDTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "unknown_call_id_total",
		Help:      "function_call_output items dropped because their call id was never open.",
	})

	// ReasoningUnsealFailedTotal counts an echoed reasoning item whose
	// encrypted_content token failed to open: a wrong owner, a tampered or
	// truncated blob, a key this deployment has rotated away from, or no
	// sealer configured at all for a token that arrived anyway. The turn
	// still completes; the dropped item's reasoning is simply absent from
	// the prompt this counter is the only trace of, never a client-visible
	// error (see internal/translate's UnsealReasoning and internal/sealed).
	ReasoningUnsealFailedTotal = factory.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace,
		Name:      "reasoning_unseal_failed_total",
		Help:      "Echoed reasoning items whose sealed content could not be opened.",
	})
)

// BoolLabel renders a boolean as a stable metric label value.
func BoolLabel(v bool) string {
	if v {
		return "true"
	}
	return "false"
}
