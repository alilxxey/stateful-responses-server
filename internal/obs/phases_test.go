package obs_test

import (
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

func TestCountItemWrittenIncrementsByType(t *testing.T) {
	before := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "message"})

	obs.CountItemWritten("message")

	after := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "message"})
	if after != before+1 {
		t.Fatalf("items_written_total{type=message} = %v, want %v", after, before+1)
	}
}

func TestCountItemWrittenKeepsTypesSeparate(t *testing.T) {
	before := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "function_call"})

	obs.CountItemWritten("reasoning")

	after := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "function_call"})
	if after != before {
		t.Fatalf("items_written_total{type=function_call} = %v, want unchanged at %v after counting a different type", after, before)
	}
}

// TestCountItemWrittenBoundsUnrecognisedValues is
// TestCountUnknownItemTypeBoundsUnrecognisedValues' items_written_total
// counterpart: translate.ToStored's default branch puts a client's raw
// type string into the stored row's type column, and CountItemWritten
// reads it back unbounded from there unless it is bounded here too.
func TestCountItemWrittenBoundsUnrecognisedValues(t *testing.T) {
	rawValues := []string{"scratch_bogus_type_v2", "custom_tool_call", "mcp_call"}
	before := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "other"})

	for _, v := range rawValues {
		obs.CountItemWritten(v)
	}

	after := obstest.CounterValue(t, "items_written_total", map[string]string{"type": "other"})
	if after != before+float64(len(rawValues)) {
		t.Fatalf("items_written_total{type=other} = %v, want %v: every out-of-vocabulary value must collapse onto this one series", after, before+float64(len(rawValues)))
	}
	for _, v := range rawValues {
		if got := obstest.CounterValue(t, "items_written_total", map[string]string{"type": v}); got != 0 {
			t.Fatalf("items_written_total{type=%s} = %v, want 0: a client-chosen value must never become a label of its own", v, got)
		}
	}
}

// TestPhaseConstantsEqualLiterals pins the seven phase label values a
// dashboard or an alert rule would be written against. Each is compared to
// its own literal, not derived from the constant itself, so a rename of
// the exported symbol that silently changed the label value it produces
// would fail here.
func TestPhaseConstantsEqualLiterals(t *testing.T) {
	cases := []struct{ got, want string }{
		{obs.PhaseAuth, "auth"},
		{obs.PhaseValidate, "validate"},
		{obs.PhaseHistory, "history"},
		{obs.PhasePrefix, "prefix"},
		{obs.PhaseTranslate, "translate"},
		{obs.PhaseEmit, "emit"},
		{obs.PhasePersist, "persist"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Fatalf("phase constant = %q, want %q", c.got, c.want)
		}
	}
}

// TestUnsetConstantEqualsLiteral pins the shared third value for any
// boolean-shaped label (RequestsTotal's "store", TTFBSeconds' "streaming")
// the same way TestPhaseConstantsEqualLiterals pins the phase names:
// against its own literal, not derived from the constant itself, so a
// rename of the exported symbol that silently changed the value on the
// wire would fail here.
func TestUnsetConstantEqualsLiteral(t *testing.T) {
	if obs.Unset != "unset" {
		t.Fatalf("Unset = %q, want %q", obs.Unset, "unset")
	}
}

// TestRequestStateFieldConstantsEqualLiterals pins
// LateRequestStateWriteTotal's "field" vocabulary the same way: against its
// own literals, not derived from the constants themselves.
func TestRequestStateFieldConstantsEqualLiterals(t *testing.T) {
	cases := []struct{ got, want string }{
		{obs.RequestStateFieldOwner, "owner"},
		{obs.RequestStateFieldStore, "store"},
		{obs.RequestStateFieldStreaming, "streaming"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Fatalf("request state field constant = %q, want %q", c.got, c.want)
		}
	}
}

// TestTerminationConstantsEqualLiterals is the termination-reason
// counterpart of TestPhaseConstantsEqualLiterals, over the full nine-value
// vocabulary this package is now the one place to read: the six already
// wired to a real caller (internal/api's Emitter and StreamGate,
// cmd/server's shutdown drain) and the three not called from anywhere in
// this tree yet, named here as constants rather than left for a future
// caller to invent as bare literals beside this block.
func TestTerminationConstantsEqualLiterals(t *testing.T) {
	cases := []struct{ got, want string }{
		{obs.TerminationCompleted, "completed"},
		{obs.TerminationFailed, "failed"},
		{obs.TerminationIncomplete, "incomplete"},
		{obs.TerminationUnknown, "unknown"},
		{obs.TerminationRejectedOverLimit, "rejected_over_limit"},
		{obs.TerminationShutdownDeadline, "shutdown_deadline"},
		{obs.TerminationClientDisconnect, "client_disconnect"},
		{obs.TerminationUpstreamError, "upstream_error"},
		{obs.TerminationTimeout, "timeout"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Fatalf("termination constant = %q, want %q", c.got, c.want)
		}
	}
}

// TestTerminationConstantsAreDistinctStreamTerminationReasons proves the
// nine constants are not just correct strings in isolation but each selects
// its own, separate series on the real StreamTerminationsTotal counter.
func TestTerminationConstantsAreDistinctStreamTerminationReasons(t *testing.T) {
	reasons := []string{
		obs.TerminationCompleted,
		obs.TerminationFailed,
		obs.TerminationIncomplete,
		obs.TerminationUnknown,
		obs.TerminationRejectedOverLimit,
		obs.TerminationShutdownDeadline,
		obs.TerminationClientDisconnect,
		obs.TerminationUpstreamError,
		obs.TerminationTimeout,
	}
	before := make([]float64, len(reasons))
	for i, r := range reasons {
		before[i] = obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": r})
	}

	for _, r := range reasons {
		obs.StreamTerminationsTotal.WithLabelValues(r).Inc()
	}

	for i, r := range reasons {
		after := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": r})
		if after != before[i]+1 {
			t.Fatalf("stream_terminations_total{reason=%s} = %v, want %v", r, after, before[i]+1)
		}
	}
}

// TestTimerStopMemoizesFirstDuration is the core Timer contract: the
// duration it reports and records is fixed at the first Stop call, a real
// delay later must not change it, and it must reach the metric under
// exactly one observation whose sum equals the value Stop actually
// returned to its caller — the public accessor and the private write must
// agree, not merely both exist.
func TestTimerStopMemoizesFirstDuration(t *testing.T) {
	labels := map[string]string{"phase": "auth", "streaming": "false"}
	countBefore := obstest.HistogramCount(t, "overhead_seconds", labels)
	sumBefore := obstest.HistogramSum(t, "overhead_seconds", labels)

	timer := obs.StartPhase(obs.PhaseAuth, false)
	time.Sleep(20 * time.Millisecond)
	d1 := timer.Stop()
	if d1 < 20*time.Millisecond {
		t.Fatalf("first Stop() = %v, want >= the 20ms delay it measured", d1)
	}

	time.Sleep(20 * time.Millisecond)
	d2 := timer.Stop()
	if d2 != d1 {
		t.Fatalf("second Stop() = %v, want exactly the memoised %v from the first call: a later Stop must not lengthen the phase", d2, d1)
	}

	countAfter := obstest.HistogramCount(t, "overhead_seconds", labels)
	if countAfter != countBefore+1 {
		t.Fatalf("overhead_seconds{phase=auth,streaming=false} count = %d, want exactly %d: two Stop calls must record exactly one observation", countAfter, countBefore+1)
	}
	sumAfter := obstest.HistogramSum(t, "overhead_seconds", labels)
	if sumAfter != sumBefore+d1.Seconds() {
		t.Fatalf("overhead_seconds{phase=auth,streaming=false} sum grew by %v, want exactly %v: the recorded sample must equal the duration Stop returned", sumAfter-sumBefore, d1.Seconds())
	}
}

// TestTimerStopIsSafeForConcurrentCallers exercises the same memoisation
// guarantee under real concurrency, where sync.Once actually matters:
// every goroutine's Stop must return the identical value and the metric
// must still gain exactly one sample, not one per goroutine.
func TestTimerStopIsSafeForConcurrentCallers(t *testing.T) {
	labels := map[string]string{"phase": "emit", "streaming": "true"}
	countBefore := obstest.HistogramCount(t, "overhead_seconds", labels)

	timer := obs.StartPhase(obs.PhaseEmit, true)

	const n = 20
	results := make([]time.Duration, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range results {
		go func(i int) {
			defer wg.Done()
			results[i] = timer.Stop()
		}(i)
	}
	wg.Wait()

	for i, d := range results {
		if d != results[0] {
			t.Fatalf("goroutine %d's Stop() = %v, want the same memoised value as goroutine 0's %v", i, d, results[0])
		}
	}

	countAfter := obstest.HistogramCount(t, "overhead_seconds", labels)
	if countAfter != countBefore+1 {
		t.Fatalf("overhead_seconds{phase=emit,streaming=true} count = %d, want exactly %d: %d concurrent Stop calls must still record exactly one observation", countAfter, countBefore+1, n)
	}
}

// TestNilTimerStopReturnsZeroWithoutRecording proves a nil *Timer is
// unconditionally safe to defer Stop on: it must both return the pinned
// zero value, not just "no panic", and it must add nothing to any of the
// seven phase x two streaming series this package defines, not merely the
// one combo a careless test might happen to check.
func TestNilTimerStopReturnsZeroWithoutRecording(t *testing.T) {
	phases := []string{obs.PhaseAuth, obs.PhaseValidate, obs.PhaseHistory, obs.PhasePrefix, obs.PhaseTranslate, obs.PhaseEmit, obs.PhasePersist}
	streamingValues := []string{"true", "false"}

	type combo struct{ phase, streaming string }
	var combos []combo
	var before []uint64
	for _, p := range phases {
		for _, s := range streamingValues {
			combos = append(combos, combo{p, s})
			before = append(before, obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": p, "streaming": s}))
		}
	}

	var timer *obs.Timer
	if d := timer.Stop(); d != 0 {
		t.Fatalf("nil Timer.Stop() = %v, want exactly 0", d)
	}
	if d := timer.Stop(); d != 0 {
		t.Fatalf("second nil Timer.Stop() = %v, want exactly 0", d)
	}

	for i, c := range combos {
		after := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": c.phase, "streaming": c.streaming})
		if after != before[i] {
			t.Fatalf("overhead_seconds{phase=%s,streaming=%s} count changed from %d to %d after stopping a nil Timer, want unchanged", c.phase, c.streaming, before[i], after)
		}
	}
}

func TestObserveHistoryRecordsItemsAndTokens(t *testing.T) {
	itemsBefore := obstest.HistogramCount(t, "history_depth", map[string]string{"unit": "items"})
	itemsSumBefore := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "items"})
	tokensBefore := obstest.HistogramCount(t, "history_depth", map[string]string{"unit": "tokens"})
	tokensSumBefore := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "tokens"})

	obs.ObserveHistory(7, 340)

	if got := obstest.HistogramCount(t, "history_depth", map[string]string{"unit": "items"}); got != itemsBefore+1 {
		t.Fatalf("history_depth{unit=items} count = %d, want %d", got, itemsBefore+1)
	}
	if got := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "items"}); got != itemsSumBefore+7 {
		t.Fatalf("history_depth{unit=items} sum grew by %v, want exactly 7", got-itemsSumBefore)
	}
	if got := obstest.HistogramCount(t, "history_depth", map[string]string{"unit": "tokens"}); got != tokensBefore+1 {
		t.Fatalf("history_depth{unit=tokens} count = %d, want %d", got, tokensBefore+1)
	}
	if got := obstest.HistogramSum(t, "history_depth", map[string]string{"unit": "tokens"}); got != tokensSumBefore+340 {
		t.Fatalf("history_depth{unit=tokens} sum grew by %v, want exactly 340", got-tokensSumBefore)
	}
}

func TestObserveRebuildRecordsByMode(t *testing.T) {
	if obs.RebuildFromPrefix != "from_prefix" {
		t.Fatalf("RebuildFromPrefix = %q, want %q", obs.RebuildFromPrefix, "from_prefix")
	}
	if obs.RebuildFromItems != "from_items" {
		t.Fatalf("RebuildFromItems = %q, want %q", obs.RebuildFromItems, "from_items")
	}

	prefixLabels := map[string]string{"mode": "from_prefix"}
	itemsLabels := map[string]string{"mode": "from_items"}
	prefixCountBefore := obstest.HistogramCount(t, "history_rebuild_seconds", prefixLabels)
	prefixSumBefore := obstest.HistogramSum(t, "history_rebuild_seconds", prefixLabels)
	itemsCountBefore := obstest.HistogramCount(t, "history_rebuild_seconds", itemsLabels)
	itemsSumBefore := obstest.HistogramSum(t, "history_rebuild_seconds", itemsLabels)

	const dPrefix = 42 * time.Millisecond
	const dItems = 91 * time.Millisecond
	obs.ObserveRebuild(obs.RebuildFromPrefix, dPrefix)

	if got := obstest.HistogramCount(t, "history_rebuild_seconds", prefixLabels); got != prefixCountBefore+1 {
		t.Fatalf("history_rebuild_seconds{mode=from_prefix} count = %d, want %d", got, prefixCountBefore+1)
	}
	if got := obstest.HistogramSum(t, "history_rebuild_seconds", prefixLabels); got != prefixSumBefore+dPrefix.Seconds() {
		t.Fatalf("history_rebuild_seconds{mode=from_prefix} sum grew by %v, want exactly %v", got-prefixSumBefore, dPrefix.Seconds())
	}
	if got := obstest.HistogramCount(t, "history_rebuild_seconds", itemsLabels); got != itemsCountBefore {
		t.Fatalf("history_rebuild_seconds{mode=from_items} count = %d, want unchanged at %d: recording from_prefix must not touch the sibling mode", got, itemsCountBefore)
	}

	obs.ObserveRebuild(obs.RebuildFromItems, dItems)

	if got := obstest.HistogramCount(t, "history_rebuild_seconds", itemsLabels); got != itemsCountBefore+1 {
		t.Fatalf("history_rebuild_seconds{mode=from_items} count = %d, want %d", got, itemsCountBefore+1)
	}
	if got := obstest.HistogramSum(t, "history_rebuild_seconds", itemsLabels); got != itemsSumBefore+dItems.Seconds() {
		t.Fatalf("history_rebuild_seconds{mode=from_items} sum grew by %v, want exactly %v", got-itemsSumBefore, dItems.Seconds())
	}
	if got := obstest.HistogramCount(t, "history_rebuild_seconds", prefixLabels); got != prefixCountBefore+1 {
		t.Fatalf("history_rebuild_seconds{mode=from_prefix} count = %d, want unchanged at %d: recording from_items must not touch the sibling mode", got, prefixCountBefore+1)
	}
}

func TestObserveCachedTokensSkipsZeroDenominator(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "cached_tokens_ratio", nil)

	obs.ObserveCachedTokens(0, 0)

	if got := obstest.HistogramCount(t, "cached_tokens_ratio", nil); got != countBefore {
		t.Fatalf("cached_tokens_ratio count changed from %d to %d after ObserveCachedTokens(0, 0), want unchanged: a zero denominator must not be recorded", countBefore, got)
	}
}

func TestObserveCachedTokensClampsOverflowToOne(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "cached_tokens_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "cached_tokens_ratio", nil)

	obs.ObserveCachedTokens(100, 250)

	if got := obstest.HistogramCount(t, "cached_tokens_ratio", nil); got != countBefore+1 {
		t.Fatalf("cached_tokens_ratio count = %d, want %d", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "cached_tokens_ratio", nil); got != sumBefore+1 {
		t.Fatalf("cached_tokens_ratio sum grew by %v, want exactly 1: 250 cached tokens against 100 input tokens must clamp to a ratio of 1, not 2.5", got-sumBefore)
	}
}

func TestObserveCachedTokensRecordsOrdinaryRatio(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "cached_tokens_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "cached_tokens_ratio", nil)

	obs.ObserveCachedTokens(400, 100)

	if got := obstest.HistogramCount(t, "cached_tokens_ratio", nil); got != countBefore+1 {
		t.Fatalf("cached_tokens_ratio count = %d, want %d", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "cached_tokens_ratio", nil); got != sumBefore+0.25 {
		t.Fatalf("cached_tokens_ratio sum grew by %v, want exactly 0.25 (100/400, unclamped)", got-sumBefore)
	}
}

// TestObserveCachedTokensRecordsZeroWhenNothingCached distinguishes a real
// zero-cache-hit measurement, which must be recorded, from an unmeasured
// denominator, which must not: the guard belongs on inputTokens, not on
// cachedTokens, and only a case with a positive denominator and a zero
// numerator can tell the two apart.
func TestObserveCachedTokensRecordsZeroWhenNothingCached(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "cached_tokens_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "cached_tokens_ratio", nil)

	obs.ObserveCachedTokens(150, 0)

	if got := obstest.HistogramCount(t, "cached_tokens_ratio", nil); got != countBefore+1 {
		t.Fatalf("cached_tokens_ratio count = %d, want %d: a positive input count with zero cached tokens is a real 0%% hit rate, not an unmeasured denominator", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "cached_tokens_ratio", nil); got != sumBefore {
		t.Fatalf("cached_tokens_ratio sum grew by %v, want exactly 0", got-sumBefore)
	}
}

func TestObservePrefixReuseSkipsZeroDenominator(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)

	obs.ObservePrefixReuse(0, 0)

	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != countBefore {
		t.Fatalf("prefix_reuse_ratio count changed from %d to %d after ObservePrefixReuse(0, 0), want unchanged: a zero denominator must not be recorded", countBefore, got)
	}
}

func TestObservePrefixReuseClampsOverflowToOne(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "prefix_reuse_ratio", nil)

	obs.ObservePrefixReuse(50, 80)

	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != countBefore+1 {
		t.Fatalf("prefix_reuse_ratio count = %d, want %d", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "prefix_reuse_ratio", nil); got != sumBefore+1 {
		t.Fatalf("prefix_reuse_ratio sum grew by %v, want exactly 1: 80 reused tokens against a 50-token prompt must clamp to a ratio of 1, not 1.6", got-sumBefore)
	}
}

func TestObservePrefixReuseRecordsOrdinaryRatio(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "prefix_reuse_ratio", nil)

	obs.ObservePrefixReuse(200, 150)

	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != countBefore+1 {
		t.Fatalf("prefix_reuse_ratio count = %d, want %d", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "prefix_reuse_ratio", nil); got != sumBefore+0.75 {
		t.Fatalf("prefix_reuse_ratio sum grew by %v, want exactly 0.75 (150/200, unclamped)", got-sumBefore)
	}
}

// TestObservePrefixReuseRecordsZeroWhenNothingReused is
// TestObserveCachedTokensRecordsZeroWhenNothingCached's counterpart.
func TestObservePrefixReuseRecordsZeroWhenNothingReused(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)
	sumBefore := obstest.HistogramSum(t, "prefix_reuse_ratio", nil)

	obs.ObservePrefixReuse(300, 0)

	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != countBefore+1 {
		t.Fatalf("prefix_reuse_ratio count = %d, want %d: a positive prompt size with zero tokens reused is a real 0%% reuse rate, not an unmeasured denominator", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "prefix_reuse_ratio", nil); got != sumBefore {
		t.Fatalf("prefix_reuse_ratio sum grew by %v, want exactly 0", got-sumBefore)
	}
}

func TestObserveChunkCPURecordsDuration(t *testing.T) {
	countBefore := obstest.HistogramCount(t, "chunk_cpu_seconds", nil)
	sumBefore := obstest.HistogramSum(t, "chunk_cpu_seconds", nil)

	const d = 173 * time.Microsecond
	obs.ObserveChunkCPU(d)

	if got := obstest.HistogramCount(t, "chunk_cpu_seconds", nil); got != countBefore+1 {
		t.Fatalf("chunk_cpu_seconds count = %d, want %d", got, countBefore+1)
	}
	if got := obstest.HistogramSum(t, "chunk_cpu_seconds", nil); got != sumBefore+d.Seconds() {
		t.Fatalf("chunk_cpu_seconds sum grew by %v, want exactly %v", got-sumBefore, d.Seconds())
	}
}

func TestObservePoolStatsSetsGaugesByState(t *testing.T) {
	obs.ObservePoolStats(3, 2, 5, 10)

	if got := obstest.GaugeValue(t, "db_pool_connections", map[string]string{"state": "acquired"}); got != 3 {
		t.Fatalf("db_pool_connections{state=acquired} = %v, want 3", got)
	}
	if got := obstest.GaugeValue(t, "db_pool_connections", map[string]string{"state": "idle"}); got != 2 {
		t.Fatalf("db_pool_connections{state=idle} = %v, want 2", got)
	}
	if got := obstest.GaugeValue(t, "db_pool_connections", map[string]string{"state": "total"}); got != 5 {
		t.Fatalf("db_pool_connections{state=total} = %v, want 5", got)
	}
	if got := obstest.GaugeValue(t, "db_pool_max_connections", nil); got != 10 {
		t.Fatalf("db_pool_max_connections = %v, want 10", got)
	}
}

func TestObserveBlobRecordsSizeAndRatio(t *testing.T) {
	if obs.BlobKindSnapshot != "snapshot" {
		t.Fatalf("BlobKindSnapshot = %q, want %q", obs.BlobKindSnapshot, "snapshot")
	}
	if obs.BlobKindDelta != "delta" {
		t.Fatalf("BlobKindDelta = %q, want %q", obs.BlobKindDelta, "delta")
	}

	bytesLabels := map[string]string{"kind": "snapshot"}
	bytesCountBefore := obstest.HistogramCount(t, "blob_bytes", bytesLabels)
	bytesSumBefore := obstest.HistogramSum(t, "blob_bytes", bytesLabels)
	ratioCountBefore := obstest.HistogramCount(t, "blob_compression_ratio", nil)
	ratioSumBefore := obstest.HistogramSum(t, "blob_compression_ratio", nil)

	obs.ObserveBlob(obs.BlobKindSnapshot, 1000, 250)

	if got := obstest.HistogramCount(t, "blob_bytes", bytesLabels); got != bytesCountBefore+1 {
		t.Fatalf("blob_bytes{kind=snapshot} count = %d, want %d", got, bytesCountBefore+1)
	}
	if got := obstest.HistogramSum(t, "blob_bytes", bytesLabels); got != bytesSumBefore+250 {
		t.Fatalf("blob_bytes{kind=snapshot} sum grew by %v, want exactly 250", got-bytesSumBefore)
	}
	if got := obstest.HistogramCount(t, "blob_compression_ratio", nil); got != ratioCountBefore+1 {
		t.Fatalf("blob_compression_ratio count = %d, want %d", got, ratioCountBefore+1)
	}
	if got := obstest.HistogramSum(t, "blob_compression_ratio", nil); got != ratioSumBefore+0.25 {
		t.Fatalf("blob_compression_ratio sum grew by %v, want exactly 0.25 (250/1000)", got-ratioSumBefore)
	}
}

func TestObserveBlobSkipsRatioOnZeroRawLen(t *testing.T) {
	bytesLabels := map[string]string{"kind": "delta"}
	bytesCountBefore := obstest.HistogramCount(t, "blob_bytes", bytesLabels)
	ratioCountBefore := obstest.HistogramCount(t, "blob_compression_ratio", nil)

	obs.ObserveBlob(obs.BlobKindDelta, 0, 500)

	if got := obstest.HistogramCount(t, "blob_bytes", bytesLabels); got != bytesCountBefore+1 {
		t.Fatalf("blob_bytes{kind=delta} count = %d, want %d: size must still be recorded even with an unknown raw length", got, bytesCountBefore+1)
	}
	if got := obstest.HistogramCount(t, "blob_compression_ratio", nil); got != ratioCountBefore {
		t.Fatalf("blob_compression_ratio count changed from %d to %d after a zero rawLen, want unchanged", ratioCountBefore, got)
	}
}

// TestCountUnknownItemTypeKnownTypePassesThroughUnbounded proves a value in
// the closed vocabulary keeps its own literal label rather than collapsing
// to "other": bounding must not blind an operator to a real, modelled type
// briefly reaching this counter (item_reference is exactly this case - see
// render.go's own unknownItemLabel).
func TestCountUnknownItemTypeKnownTypePassesThroughUnbounded(t *testing.T) {
	before := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "item_reference"})

	obs.CountUnknownItemType("item_reference")

	after := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "item_reference"})
	if after != before+1 {
		t.Fatalf("unknown_item_type_total{type=item_reference} = %v, want %v", after, before+1)
	}
}

// TestCountUnknownItemTypeBoundsUnrecognisedValues proves a client choosing
// the label string cannot also choose the number of series this counter
// can reach. Three distinct, never-before-seen values all land on the one
// bounded series, and none of the three raw values ever creates a series
// of its own - which a test asserting only "moved" could not distinguish
// from a fully unbounded counter.
func TestCountUnknownItemTypeBoundsUnrecognisedValues(t *testing.T) {
	rawValues := []string{"scratch_bogus_type_v1", "attacker_type_9001", "future_tool_result_v9"}
	before := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "other"})

	for _, v := range rawValues {
		obs.CountUnknownItemType(v)
	}

	after := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "other"})
	if after != before+float64(len(rawValues)) {
		t.Fatalf("unknown_item_type_total{type=other} = %v, want %v: every out-of-vocabulary value must collapse onto this one series", after, before+float64(len(rawValues)))
	}
	for _, v := range rawValues {
		if got := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": v}); got != 0 {
			t.Fatalf("unknown_item_type_total{type=%s} = %v, want 0: a client-chosen value must never become a label of its own", v, got)
		}
	}
}

// TestCountUnknownRoleKnownRolePassesThroughUnbounded is
// TestCountUnknownItemTypeKnownTypePassesThroughUnbounded's role
// counterpart: "tool" is a real ChatRole value the render template does
// not branch on (see renderedRole), so it reaches this counter on a
// healthy input and must keep its own literal label.
func TestCountUnknownRoleKnownRolePassesThroughUnbounded(t *testing.T) {
	before := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": "tool"})

	obs.CountUnknownRole("tool")

	after := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": "tool"})
	if after != before+1 {
		t.Fatalf("unknown_role_total{role=tool} = %v, want %v", after, before+1)
	}
}

// TestCountUnknownRoleBoundsUnrecognisedValues is
// TestCountUnknownItemTypeBoundsUnrecognisedValues' role counterpart.
func TestCountUnknownRoleBoundsUnrecognisedValues(t *testing.T) {
	rawValues := []string{"moderator", "observer", "future_role_v9"}
	before := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": "other"})

	for _, v := range rawValues {
		obs.CountUnknownRole(v)
	}

	after := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": "other"})
	if after != before+float64(len(rawValues)) {
		t.Fatalf("unknown_role_total{role=other} = %v, want %v: every out-of-vocabulary value must collapse onto this one series", after, before+float64(len(rawValues)))
	}
	for _, v := range rawValues {
		if got := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": v}); got != 0 {
			t.Fatalf("unknown_role_total{role=%s} = %v, want 0: a client-chosen value must never become a label of its own", v, got)
		}
	}
}

// TestCountUnknownCallIDIncrementsWithoutALabel pins the one way
// UnknownCallIDTotal deliberately differs from its two siblings above: two
// distinct call ids must both land on the SAME series, since the value
// itself is never a label (see UnknownCallIDTotal's own doc comment on
// cardinality). Passing nil selects the lone unlabelled series rather than
// a specific label combination.
func TestCountUnknownCallIDIncrementsWithoutALabel(t *testing.T) {
	before := obstest.CounterValue(t, "unknown_call_id_total", nil)

	obs.CountUnknownCallID("call_abc123")
	obs.CountUnknownCallID("call_xyz789")

	after := obstest.CounterValue(t, "unknown_call_id_total", nil)
	if after != before+2 {
		t.Fatalf("unknown_call_id_total = %v, want %v: two distinct call ids must both count against the same unlabelled series", after, before+2)
	}
}

// TestStartPhaseUnsetRecordsTheUnsetStreamingLabel proves StartPhaseUnset
// actually produces obs.Unset on the wire, not merely that it compiles:
// the whole reason it exists is that auth and validate genuinely do not
// know a request's streaming-ness yet, and a caller reading
// overhead_seconds{streaming="unset"} needs that value to be real.
func TestStartPhaseUnsetRecordsTheUnsetStreamingLabel(t *testing.T) {
	labels := map[string]string{"phase": "auth", "streaming": obs.Unset}
	before := obstest.HistogramCount(t, "overhead_seconds", labels)

	obs.StartPhaseUnset(obs.PhaseAuth).Stop()

	after := obstest.HistogramCount(t, "overhead_seconds", labels)
	if after != before+1 {
		t.Fatalf("overhead_seconds{phase=auth,streaming=unset} count = %d, want %d", after, before+1)
	}
}

// TestStartPhaseUnsetDoesNotTouchTrueOrFalse proves the unset observation
// lands only on its own series, not additionally on "true" or "false" -
// the failure mode a StartPhaseUnset that fell back to BoolLabel(false)
// internally would produce.
func TestStartPhaseUnsetDoesNotTouchTrueOrFalse(t *testing.T) {
	trueLabels := map[string]string{"phase": "validate", "streaming": "true"}
	falseLabels := map[string]string{"phase": "validate", "streaming": "false"}
	trueBefore := obstest.HistogramCount(t, "overhead_seconds", trueLabels)
	falseBefore := obstest.HistogramCount(t, "overhead_seconds", falseLabels)

	obs.StartPhaseUnset(obs.PhaseValidate).Stop()

	if got := obstest.HistogramCount(t, "overhead_seconds", trueLabels); got != trueBefore {
		t.Fatalf("overhead_seconds{phase=validate,streaming=true} count changed from %d to %d, want unchanged", trueBefore, got)
	}
	if got := obstest.HistogramCount(t, "overhead_seconds", falseLabels); got != falseBefore {
		t.Fatalf("overhead_seconds{phase=validate,streaming=false} count changed from %d to %d, want unchanged", falseBefore, got)
	}
}

// TestBoundedHTTPMethodKnownMethodPassesThroughUnbounded proves a real
// HTTP verb keeps its own literal label.
func TestBoundedHTTPMethodKnownMethodPassesThroughUnbounded(t *testing.T) {
	for _, method := range []string{"GET", "POST", "DELETE", "PUT", "PATCH", "HEAD", "OPTIONS"} {
		if got := obs.BoundedHTTPMethod(method); got != method {
			t.Fatalf("BoundedHTTPMethod(%q) = %q, want %q unchanged", method, got, method)
		}
	}
}

// TestBoundedHTTPMethodBoundsUnrecognisedValues proves any token a raw
// socket can send as an HTTP method line collapses to the one bounded
// value, never minting a label of its own.
func TestBoundedHTTPMethodBoundsUnrecognisedValues(t *testing.T) {
	rawValues := []string{"RAWVERB0", "RAWVERB1", "SCRATCHVERB25", "not-a-real-verb"}
	for _, v := range rawValues {
		if got := obs.BoundedHTTPMethod(v); got != "other" {
			t.Fatalf("BoundedHTTPMethod(%q) = %q, want \"other\"", v, got)
		}
	}
}

// TestStreamTerminationsTotalReasonsArePreCreated proves the pre-creation
// loop actually populated every reason child: the acceptance gate's own
// family-presence helper is satisfied by ANY child of a *Vec family, so a
// reason nobody ever pre-created and nobody in this run happened to
// increment reads identically to one whose increment site was deleted
// outright. Reading the family straight off a real Gather (the same call
// promhttp.Handler makes) rather than trusting a documented invariant is
// what proves the pre-creation loop actually ran, not merely that it
// compiles. This checks presence only, not value: TerminationCompleted is
// reachable by other tests running concurrently in this same process (the
// registry is process-global), so asserting its value here would be
// exactly the vacuous-under-shuffle mistake this package's own tests are
// required to avoid.
func TestStreamTerminationsTotalReasonsArePreCreated(t *testing.T) {
	families, err := obs.Registry.Gather()
	if err != nil {
		t.Fatalf("Registry.Gather(): %v", err)
	}
	var family *dto.MetricFamily
	for _, f := range families {
		if f.GetName() == obs.Namespace+"_stream_terminations_total" {
			family = f
			break
		}
	}
	if family == nil {
		t.Fatal("stream_terminations_total family is absent from the scrape")
	}
	seen := make(map[string]bool, len(family.GetMetric()))
	for _, m := range family.GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() == "reason" {
				seen[l.GetValue()] = true
			}
		}
	}
	for _, reason := range []string{
		obs.TerminationCompleted, obs.TerminationFailed, obs.TerminationIncomplete, obs.TerminationUnknown,
		obs.TerminationRejectedOverLimit, obs.TerminationShutdownDeadline, obs.TerminationClientDisconnect,
		obs.TerminationUpstreamError, obs.TerminationTimeout,
	} {
		if !seen[reason] {
			t.Errorf("stream_terminations_total{reason=%s} is absent from the scrape, want pre-created at process start", reason)
		}
	}
}
