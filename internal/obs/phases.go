package obs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// Phase names for OverheadSeconds' "phase" label, in the order a request
// actually moves through them: authenticate, validate the request shape,
// replay or rebuild conversation history, reuse or render a stored prefix,
// translate the upstream response, emit it to the client, and persist the
// result afterward. Six of the seven are timed by a real StartPhase call
// site and together account for the request's own server-side cost outside
// upstream time (emit's own exception is OverheadSeconds' own doc comment,
// not this one). PhasePrefix is the seventh: no call site times it today -
// prefix assembly happens inside resolveHistory's own rebuildFromPrefix
// call, folded into PhaseHistory's own observation - so
// overhead_seconds{phase="prefix"} never appears on the wire. It stays
// named here rather than removed so a future caller that DOES split prefix
// assembly out of the history phase has a constant to time it under
// instead of inventing its own literal beside this block; a panel or query
// built against phase="prefix" today will read as absent, not zero.
const (
	PhaseAuth      = "auth"
	PhaseValidate  = "validate"
	PhaseHistory   = "history"
	PhasePrefix    = "prefix"
	PhaseTranslate = "translate"
	PhaseEmit      = "emit"
	PhasePersist   = "persist"
)

// Rebuild modes for HistoryRebuildSeconds' "mode" label: whether
// conversation history was reconstructed from a stored prefix in one step,
// or had to be replayed item by item because no usable prefix existed.
const (
	RebuildFromPrefix = "from_prefix"
	RebuildFromItems  = "from_items"
)

// Blob kinds for BlobBytes' and ObserveBlob's "kind" label: a full
// snapshot of a stored prefix, versus a delta appended to one already
// stored.
const (
	BlobKindSnapshot = "snapshot"
	BlobKindDelta    = "delta"
)

// Unset is the third value for a boolean-shaped label whose other two
// values come from BoolLabel, used wherever a request's own handler never
// determined the true/false answer before the access-log middleware's
// deferred read runs: an auth failure or a validation error ahead of the
// body-parsing that would have supplied it, a panic, or a route with no
// concept of the label to report at all. RequestsTotal's "store" label and
// TTFBSeconds' "streaming" label both use it, for the same reason on
// both: folding that state into BoolLabel's "false" would misreport a
// request nobody actually classified as one this service chose, on
// purpose, to handle the false way.
const Unset = "unset"

// Field names for LateRequestStateWriteTotal's "field" label: which
// per-request field a marker call tried to set after that request's own
// state had already been sealed and read back for its metrics.
const (
	RequestStateFieldOwner     = "owner"
	RequestStateFieldStore     = "store"
	RequestStateFieldStreaming = "streaming"
)

// Termination reasons for StreamTerminationsTotal's "reason" label. This
// block is the metric's one enumerable source: every caller that increments
// StreamTerminationsTotal uses one of these instead of its own literal, so
// reading this comment answers "what are the possible values of reason"
// without grepping the tree for every WithLabelValues call.
//
// TerminationCompleted, TerminationFailed and TerminationIncomplete report
// how the stream's own terminating SSE event described the outcome
// (internal/api's Emitter.Emit, keyed off the three EventResponse* event
// types). TerminationUnknown is that same mapping's defensive default for an
// event type outside those three; nothing in this tree ever passes one, so
// it is unreachable today, but it is named here rather than left as a bare
// literal next to the switch that returns it, so a caller adding a fourth
// terminating event type finds this block instead of inventing its own
// value beside it.
//
// TerminationRejectedOverLimit is a stream that never started at all:
// StreamGate.Middleware turned the request away before granting it a slot,
// because the concurrent-stream limit was already reached.
//
// TerminationShutdownDeadline and TerminationTimeout are easy to conflate
// but name different events: TerminationShutdownDeadline is the process-wide
// drain deadline expiring at shutdown with streams still open (every such
// stream gets this one reason, regardless of what it was individually
// doing); TerminationTimeout is a single request's own deadline expiring
// mid-stream, on an otherwise unremarkable running process. One is about the
// process ending; the other is about one request taking too long.
//
// TerminationClientDisconnect is used, by internal/api's streaming create
// handler, for a stream that ends because a write to the client itself
// failed. TerminationUpstreamError and TerminationTimeout are not yet
// called by anything in this tree: a stream failing because the UPSTREAM
// broke (a truncated body, a classified transport error) while the client
// was still there to receive it reports TerminationFailed instead, through
// the same response.failed terminator any other failed turn uses, since
// that is still a real terminating event delivered to a still-connected
// client, not the no-terminator-at-all shape the other two reasons name.
const (
	TerminationCompleted         = "completed"
	TerminationFailed            = "failed"
	TerminationIncomplete        = "incomplete"
	TerminationUnknown           = "unknown"
	TerminationRejectedOverLimit = "rejected_over_limit"
	TerminationShutdownDeadline  = "shutdown_deadline"
	TerminationClientDisconnect  = "client_disconnect"
	TerminationUpstreamError     = "upstream_error"
	TerminationTimeout           = "timeout"
)

// ObserveOverhead records d as time spent in phase, split by whether the
// request was streaming. It is the primitive both Timer and any caller
// that already measured a duration some other way record through, so
// every overhead observation lands under the same two labels regardless
// of how it was timed.
func ObserveOverhead(phase string, streaming bool, d time.Duration) {
	observeOverhead(phase, BoolLabel(streaming), d)
}

func observeOverhead(phase, streaming string, d time.Duration) {
	OverheadSeconds.WithLabelValues(phase, streaming).Observe(d.Seconds())
}

// Timer measures one phase of request handling. The phase begins the
// instant StartPhase returns and ends the instant Stop is first called:
// not when a deferred cleanup eventually runs relative to some other event,
// and not by any other proxy for "the caller got around to it" — the same
// discipline internal/upstream.Stream's finish applies to its own
// success-path latency observation, for the same reason. A handler that
// calls Stop explicitly on its happy path and also defers Stop as a safety
// net for the paths that return early must still produce exactly one
// observation, timed at whichever of those two calls actually runs first:
// every call after the first is a no-op that returns the same memoised
// duration instead of lengthening the phase or recording it a second time.
type Timer struct {
	phase     string
	streaming string
	start     time.Time

	once sync.Once
	d    time.Duration
}

// StartPhase begins timing phase now. streaming records whether the
// request being timed is a streaming one, mirroring OverheadSeconds' own
// "streaming" label.
func StartPhase(phase string, streaming bool) *Timer {
	return &Timer{phase: phase, streaming: BoolLabel(streaming), start: time.Now()}
}

// StartPhaseUnset begins timing phase now, for a phase whose caller has
// not yet learned whether the request it is timing streams: auth runs
// before the body is read at all, and validate's own job is what decides
// the answer, so both start not knowing it. Passing false here, StartPhase's
// only other option, would misreport a request nobody actually classified
// as one this service chose, on purpose, to handle the false way - the
// same reasoning Unset exists for elsewhere in this package (RequestsTotal's
// "store" label, TTFBSeconds' "streaming" label).
func StartPhaseUnset(phase string) *Timer {
	return &Timer{phase: phase, streaming: Unset, start: time.Now()}
}

// Stop ends the phase and returns its duration. Only the first call stops
// the clock and records the observation, through ObserveOverhead (see
// Timer's own doc comment for why); every later call returns that same
// duration without observing again. A nil *Timer returns 0 and records
// nothing, so a code path that skipped the work a timer would have
// measured — and so never called StartPhase at all — can still defer Stop
// on it unconditionally rather than guarding the defer with a nil check.
func (t *Timer) Stop() time.Duration {
	if t == nil {
		return 0
	}
	t.once.Do(func() {
		t.d = time.Since(t.start)
		observeOverhead(t.phase, t.streaming, t.d)
	})
	return t.d
}

// ObserveDBQuery records the latency of one logical Postgres operation, keyed by
// operation name rather than by SQL text, so a dashboard panel survives a query
// rewrite that leaves the operation's meaning unchanged.
func ObserveDBQuery(operation string, d time.Duration) {
	DBQuerySeconds.WithLabelValues(operation).Observe(d.Seconds())
}

// ObserveHistory records replayed history size under both units
// HistoryDepth exposes, items and tokens, from a single call: a caller
// that just rebuilt history has both numbers already, and recording them
// together keeps the two series describing the same rebuild rather than
// depending on two separate call sites to stay in step with each other.
func ObserveHistory(items, tokens int) {
	HistoryDepth.WithLabelValues("items").Observe(float64(items))
	HistoryDepth.WithLabelValues("tokens").Observe(float64(tokens))
}

// ObserveRebuild records how long rebuilding conversation history took, by
// mode (RebuildFromPrefix or RebuildFromItems). Splitting the two by label
// rather than folding them into one histogram is what makes a prefix-cache
// regression visible as one mode's tail growing while the other holds
// steady, instead of both blending into a single average that moves for
// either reason.
func ObserveRebuild(mode string, d time.Duration) {
	HistoryRebuildSeconds.WithLabelValues(mode).Observe(d.Seconds())
}

// ObserveCachedTokens records the share of input tokens an upstream
// reported as prefix-cache hits. inputTokens is the denominator; zero is
// skipped rather than recorded as a 0% hit rate, since a caller that has
// not learned the input token count yet is not the same thing as a cache
// that is failing, and folding the two together would drag the histogram
// toward "broken" every time that information simply is not available.
// The ratio is clamped to the histogram's [0,1] domain because some
// upstreams report more cached tokens than were actually sent as input;
// left unclamped, that would land the observation in the +Inf overflow
// bucket and make what was actually a full cache hit look like an
// unbounded outlier instead.
func ObserveCachedTokens(inputTokens, cachedTokens int) {
	if inputTokens > 0 {
		CachedTokensRatio.Observe(clampRatio(float64(cachedTokens) / float64(inputTokens)))
	}
}

// ObservePrefixReuse records the share of a rendered prompt that came from
// a stored prefix rather than being rebuilt from scratch. totalTokens is
// the denominator, skipped when zero for the same reason
// ObserveCachedTokens skips one: nothing measured yet is not the same
// claim as nothing reused. The ratio is clamped the same way, for the same
// upstream-overcounting reason.
func ObservePrefixReuse(totalTokens, reusedTokens int) {
	if totalTokens > 0 {
		PrefixReuseRatio.Observe(clampRatio(float64(reusedTokens) / float64(totalTokens)))
	}
}

// clampRatio holds a ratio inside ratioBuckets' [0,1] domain, for a
// numerator that is not guaranteed by construction to stay within its
// denominator.
func clampRatio(ratio float64) float64 {
	switch {
	case ratio < 0:
		return 0
	case ratio > 1:
		return 1
	default:
		return ratio
	}
}

// ObserveChunkCPU records the CPU time spent translating one upstream
// chunk. This is deliberately CPU time, not wall time: a chunk's
// translation can be delayed by scheduling without costing any more CPU,
// and it is the CPU cost specifically that saturates the event loop under
// load, not how long a chunk happened to wait for its turn.
func ObserveChunkCPU(d time.Duration) {
	ChunkCPUSeconds.Observe(d.Seconds())
}

// ObservePoolStats publishes the pgxpool gauges. Acquired and idle are reported
// as separate series rather than folded into one number, so a connection leak
// (total climbing while idle stays flat) is visible without arithmetic in a
// dashboard query.
func ObservePoolStats(acquired, idle, total, maxConns int32) {
	DBPoolConnections.WithLabelValues("acquired").Set(float64(acquired))
	DBPoolConnections.WithLabelValues("idle").Set(float64(idle))
	DBPoolConnections.WithLabelValues("total").Set(float64(total))
	DBPoolMaxConnections.Set(float64(maxConns))
}

// ObserveBlob records the stored size of a prefix blob, by kind, and its
// compression ratio against the uncompressed length it was rendered from. A
// zero rawLen (a caller that never set it) is skipped rather than observed as
// a divide-by-zero, since that would otherwise show up as a silent +Inf in
// the ratio histogram instead of the missing input it actually is.
func ObserveBlob(kind string, rawLen, compressedLen int) {
	BlobBytes.WithLabelValues(kind).Observe(float64(compressedLen))
	if rawLen > 0 {
		BlobCompressionRatio.Observe(float64(compressedLen) / float64(rawLen))
	}
}

// knownItemTypes, knownRoles and knownHTTPMethods are the closed
// vocabularies boundedItemType, boundedRole and BoundedHTTPMethod bound a
// raw value against before it may become a label on
// unknown_item_type_total{type}, items_written_total{type},
// unknown_role_total{role} or requests_total{endpoint}'s method half. Each
// is this service's own small, fixed set - never derived from, or extended
// by, anything a client sends - so the number of series any of those four
// metrics can ever reach is fixed at process start regardless of what a
// caller puts in a request or a raw socket: a value outside its set
// collapses to boundedOtherLabel, one shared series, instead of minting a
// new one. item type and role reuse the same values internal/translate's
// own Item/ChatRole vocabularies use, kept as literals here rather than
// imported, the same way phases.go already keeps its own copies of
// wire-facing vocabularies elsewhere in this file; HTTP method reuses
// net/http's own closed set of nine tokens.
var (
	knownItemTypes = map[string]struct{}{
		"message":              {},
		"function_call":        {},
		"function_call_output": {},
		"reasoning":            {},
		"item_reference":       {},
		"unknown":              {},
	}

	knownRoles = map[string]struct{}{
		"user":      {},
		"assistant": {},
		"system":    {},
		"developer": {},
		"tool":      {},
	}

	knownHTTPMethods = map[string]struct{}{
		http.MethodGet:     {},
		http.MethodHead:    {},
		http.MethodPost:    {},
		http.MethodPut:     {},
		http.MethodPatch:   {},
		http.MethodDelete:  {},
		http.MethodConnect: {},
		http.MethodOptions: {},
		http.MethodTrace:   {},
	}
)

// boundedOtherLabel is what a value outside knownItemTypes, knownRoles or
// knownHTTPMethods collapses to.
const boundedOtherLabel = "other"

// logOutOfVocabulary is where the raw value an out-of-vocabulary label
// would otherwise have become goes instead: a log line, not a permanent
// series. maxLogged bounds it for the same reason the label itself had to
// be bounded - the identical unbounded string a caller chose as a label
// value is just as capable of becoming an oversized log line.
func logOutOfVocabulary(kind, raw string) {
	if raw == "" {
		return
	}
	const maxLogged = 256
	if len(raw) > maxLogged {
		raw = raw[:maxLogged] + "...(truncated)"
	}
	slog.Default().Debug("metric label value outside known vocabulary", "kind", kind, "value", raw)
}

func boundedItemType(raw string) string {
	if _, ok := knownItemTypes[raw]; ok {
		return raw
	}
	logOutOfVocabulary("item_type", raw)
	return boundedOtherLabel
}

func boundedRole(raw string) string {
	if _, ok := knownRoles[raw]; ok {
		return raw
	}
	logOutOfVocabulary("role", raw)
	return boundedOtherLabel
}

// BoundedHTTPMethod bounds an HTTP request's raw method token against
// net/http's own closed vocabulary, for use in requests_total{endpoint}.
// routePattern's own path half is already collapsed by the chi pattern it
// prefers; without this, the method half stayed open to any token a raw
// socket can send, reachable before authentication ever runs.
func BoundedHTTPMethod(method string) string {
	if _, ok := knownHTTPMethods[method]; ok {
		return method
	}
	logOutOfVocabulary("http_method", method)
	return boundedOtherLabel
}

// CountItemWritten records one item persisted, by item type. Alongside
// UnknownItemTypeTotal this is the early warning that upstream traffic has
// drifted onto a type the prompt renderer does not yet model. itemType is
// bounded against knownItemTypes first: see that var's own doc comment for
// why a value outside it must never reach WithLabelValues verbatim.
func CountItemWritten(itemType string) {
	ItemsWrittenTotal.WithLabelValues(boundedItemType(itemType)).Inc()
}

// CountUnknownItemType records one accepted input item of a type the
// prompt renderer does not model yet. A rising rate here against a flat
// items_written_total is what turns an unannounced spec change into an
// alert instead of a support ticket. itemType is bounded the same way
// CountItemWritten's is.
func CountUnknownItemType(itemType string) {
	UnknownItemTypeTotal.WithLabelValues(boundedItemType(itemType)).Inc()
}

// CountUnknownRole records one input message carrying a role the prompt
// template ignores: the message-role counterpart of CountUnknownItemType.
// role is bounded against knownRoles the same way.
func CountUnknownRole(role string) {
	UnknownRoleTotal.WithLabelValues(boundedRole(role)).Inc()
}

// CountUnknownCallID records one function_call_output dropped because its
// call id was never open (see RenderMessages' own Turn boundary rules for
// what "open" means). Its signature matches CountUnknownRole and
// CountUnknownItemType so all three satisfy the same translate.RenderOptions
// callback shape, but the call id itself is discarded rather than used as a
// label; see UnknownCallIDTotal's own doc comment for why.
func CountUnknownCallID(string) {
	UnknownCallIDTotal.Inc()
}

// Maintenance kinds for the jobs_* family's "kind" label: the three periodic
// sweeps internal/jobs.Runner schedules, one per replica, mutually exclusive
// across replicas at the store layer (see runMaintenanceLocked in
// internal/store). Nothing outside internal/jobs spells one of these as a
// bare literal.
const (
	JobKindReaper     = "reaper"
	JobKindPartitions = "partitions"
	JobKindRetention  = "retention"
)

// Reasons for JobsFailedTotal's "reason" label: a bounded classification of
// why a maintenance run's underlying store call returned an error, so the
// label stays a small closed set regardless of what the store's own error
// text happens to say.
const (
	JobFailureTimeout = "timeout"
	JobFailureStore   = "store_error"
)

// ObserveJobWait records how long a maintenance kind's tick waited between
// becoming due and actually starting - ordinarily near zero, and only large
// when a previous run of the same kind overran into this one's own slot.
func ObserveJobWait(kind string, d time.Duration) {
	JobsWaitSeconds.WithLabelValues(kind).Observe(d.Seconds())
}

// RecordJobResult reports one maintenance kind's completed run. affected is
// the row or partition count JobsQueueDepth publishes as its best available
// backlog proxy (see JobsQueueDepth's own doc comment in metrics.go). A nil
// err advances the kind's last-success clock, which is the one thing that
// lets an operator tell "ran and found nothing to do" apart from "stopped
// running altogether" - the failure this whole mechanism exists to surface.
// A non-nil err is classified into a bounded reason rather than using the
// error's own free-text message as a label, and does not advance the clock.
func RecordJobResult(kind string, affected int, err error) {
	if err != nil {
		JobsFailedTotal.WithLabelValues(kind, jobFailureReason(err)).Inc()
		return
	}
	JobsQueueDepth.WithLabelValues(kind).Set(float64(affected))
	// Sub-second precision (matching client_golang's own process_start_time_
	// seconds convention), not time.Now().Unix(): two runs of a fast kind
	// inside the same wall-clock second must still be told apart by
	// whatever reads this back, whether that is an alert evaluating a rate
	// or a test proving the clock actually advanced.
	JobsLastSuccessUnixSeconds.WithLabelValues(kind).Set(float64(time.Now().UnixNano()) / float64(time.Second))
}

func jobFailureReason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return JobFailureTimeout
	}
	return JobFailureStore
}

// ObserveRetentionDeleted records n rows removed by retention from table.
// Partition-based retention (dropping a whole month) never calls this: that
// is the entire performance point of dropping a partition instead of
// deleting rows one at a time, and fabricating a row count for it would
// cost exactly the full-table scan retention exists to avoid. Only a
// row-level delete (conversations today) has a real count to report.
func ObserveRetentionDeleted(table string, n int) {
	if n <= 0 {
		return
	}
	RetentionDeletedRows.WithLabelValues(table).Add(float64(n))
}

// ObserveJobRunning marks kind as executing on this pod for the duration of
// fn. Publishing through Inc/Dec rather than reading the running count back
// and Set-ing it is deliberate: an atomic increment paired with a separate,
// unordered Set call lets two concurrent publishes interleave and settle the
// gauge on a stale non-zero value even once nothing is actually running.
// Inc/Dec makes the publish itself the atomic step, so no such window
// exists here.
func ObserveJobRunning(kind string, fn func()) {
	g := JobsRunning.WithLabelValues(kind)
	g.Inc()
	defer g.Dec()
	fn()
}
