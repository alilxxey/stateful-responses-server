package obstest_test

import (
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// TestCounterValueReflectsIncrement proves CounterValue reads the live
// counter rather than a cached or zero-valued stand-in: it moves by exactly
// one after exactly one Inc on the exact label combination requested. The
// metric name and label keys are spelled out as literals rather than taken
// from obs.RequestsTotal's own descriptor, so this test cannot pass merely
// because the helper and the metric agree with each other about what
// "requests_total" means; it has to agree with the string that would
// appear on the wire.
func TestCounterValueReflectsIncrement(t *testing.T) {
	const (
		name     = "requests_total"
		endpoint = "obstest_counter_delta"
		code     = "200"
		store    = "memory"
	)
	labels := map[string]string{"endpoint": endpoint, "code": code, "store": store}

	before := obstest.CounterValue(t, name, labels)
	obs.RequestsTotal.WithLabelValues(endpoint, code, store).Inc()
	after := obstest.CounterValue(t, name, labels)

	if after != before+1 {
		t.Fatalf("CounterValue(%q, %v) = %v after one Inc, want %v", name, labels, after, before+1)
	}
}

// TestCounterValueAbsentLabelComboReadsZero proves that asking for a label
// combination nobody has ever recorded reads back as a plain 0 rather than
// an error, even though the requests_total family itself is populated by
// other tests in this file: a before/after delta needs a starting value
// for a series that does not exist yet, and 0 is that value.
func TestCounterValueAbsentLabelComboReadsZero(t *testing.T) {
	got := obstest.CounterValue(t, "requests_total", map[string]string{
		"endpoint": "obstest_counter_absent_combo",
		"code":     "200",
		"store":    "memory",
	})
	if got != 0 {
		t.Fatalf("CounterValue for a combination never recorded = %v, want 0", got)
	}
}

// TestCounterValueUnobservedVecFamilyReadsZero covers the other shape of
// "never happened": obs.UnknownRoleTotal is registered at package init but
// this file never calls WithLabelValues on it, so a CounterVec with no
// child ever created contributes nothing to a Gather call and its family
// is simply absent from the output, not present with a zero sample. That
// has to read the same as an absent label combination on a populated
// family: 0, not a failure.
func TestCounterValueUnobservedVecFamilyReadsZero(t *testing.T) {
	got := obstest.CounterValue(t, "unknown_role_total", map[string]string{"role": "system"})
	if got != 0 {
		t.Fatalf("CounterValue for a family with no observed child = %v, want 0", got)
	}
}

// TestCounterValueUnobservedScalarReadsZero exercises the opposite
// registration shape: a bare Counter (no labels) is a single collector
// that is always present in Gather output, at value 0, from the moment the
// package initializes it. obs.PromptHashMismatchTotal is never touched
// anywhere in this file, so this proves the 0 comes from actually reading
// the wire value of a real, populated family, not from the "family
// missing" path the previous test exercises.
func TestCounterValueUnobservedScalarReadsZero(t *testing.T) {
	got := obstest.CounterValue(t, "prompt_hash_mismatch_total", nil)
	if got != 0 {
		t.Fatalf("CounterValue for an untouched scalar counter = %v, want 0", got)
	}
}

// TestCounterValueNameMustMatchFamilyExactly guards the family match
// against loosening into a prefix or substring test: obs.RequestsTotal
// definitely has recorded traffic by the time this runs, so a match on
// "requests" (missing "_total") or "requests_total_extra" would only be
// possible through something looser than equality against the full,
// namespaced family name.
func TestCounterValueNameMustMatchFamilyExactly(t *testing.T) {
	const endpoint = "obstest_counter_name_probe"
	obs.RequestsTotal.WithLabelValues(endpoint, "200", "memory").Inc()

	labels := map[string]string{"endpoint": endpoint, "code": "200", "store": "memory"}
	for _, badName := range []string{"requests", "requests_total_extra", "Requests_Total"} {
		if got := obstest.CounterValue(t, badName, labels); got != 0 {
			t.Errorf("CounterValue(%q, ...) = %v, want 0 for a name that is not an exact family match", badName, got)
		}
	}
}

// TestCounterValueMatchesLabelSubset proves a caller can select a series by
// only the labels it cares about: the metric's own label set is a superset
// of what was asked for. The endpoint value is unique to this test so the
// subset query matches exactly one child regardless of what order Gather
// happens to enumerate the family's other children in.
func TestCounterValueMatchesLabelSubset(t *testing.T) {
	const endpoint = "obstest_counter_subset_probe"
	obs.RequestsTotal.WithLabelValues(endpoint, "204", "redis").Inc()

	full := obstest.CounterValue(t, "requests_total", map[string]string{
		"endpoint": endpoint, "code": "204", "store": "redis",
	})
	subset := obstest.CounterValue(t, "requests_total", map[string]string{"endpoint": endpoint})

	if subset != full {
		t.Fatalf("CounterValue with a label subset = %v, want it to match the full label query %v", subset, full)
	}
	if full == 0 {
		t.Fatal("setup failed: full label query read 0 after an Inc, test proves nothing")
	}
}

// TestHistogramVisibleOnlyUnderExactLabelSet is the histogram-side proof
// that a helper reading label state cannot mistake "some phase happened"
// for "this exact phase happened": two label combinations differ only in
// phase, one is observed once, and the other must stay at its true 0
// forever, not borrow the observed one's count or sum.
func TestHistogramVisibleOnlyUnderExactLabelSet(t *testing.T) {
	const streaming = "false"
	const observedPhase = "obstest_hist_probe_observed"
	const untouchedPhase = "obstest_hist_probe_untouched"
	const value = 0.25

	observedLabels := map[string]string{"phase": observedPhase, "streaming": streaming}
	untouchedLabels := map[string]string{"phase": untouchedPhase, "streaming": streaming}

	countBefore := obstest.HistogramCount(t, "overhead_seconds", observedLabels)
	sumBefore := obstest.HistogramSum(t, "overhead_seconds", observedLabels)

	obs.OverheadSeconds.WithLabelValues(observedPhase, streaming).Observe(value)

	countAfter := obstest.HistogramCount(t, "overhead_seconds", observedLabels)
	sumAfter := obstest.HistogramSum(t, "overhead_seconds", observedLabels)

	if countAfter != countBefore+1 {
		t.Fatalf("HistogramCount(observed) = %d after one Observe, want %d", countAfter, countBefore+1)
	}
	if sumAfter != sumBefore+value {
		t.Fatalf("HistogramSum(observed) = %v after one Observe(%v), want %v", sumAfter, value, sumBefore+value)
	}

	if got := obstest.HistogramCount(t, "overhead_seconds", untouchedLabels); got != 0 {
		t.Fatalf("HistogramCount(untouched phase) = %d, want 0: the observed phase's count leaked across labels", got)
	}
	if got := obstest.HistogramSum(t, "overhead_seconds", untouchedLabels); got != 0 {
		t.Fatalf("HistogramSum(untouched phase) = %v, want 0: the observed phase's sum leaked across labels", got)
	}
}

// TestHistogramUnobservedScalarReadsZero mirrors the counter package's
// registered-but-never-observed case for a labelless histogram:
// obs.ChunkCPUSeconds is never observed anywhere in this file, so both its
// count and sum must read back as the real, populated-family zero rather
// than error.
func TestHistogramUnobservedScalarReadsZero(t *testing.T) {
	if got := obstest.HistogramCount(t, "chunk_cpu_seconds", nil); got != 0 {
		t.Fatalf("HistogramCount for an untouched histogram = %d, want 0", got)
	}
	if got := obstest.HistogramSum(t, "chunk_cpu_seconds", nil); got != 0 {
		t.Fatalf("HistogramSum for an untouched histogram = %v, want 0", got)
	}
}

// TestGaugeValueReflectsLatestSet proves GaugeValue reads a Set, not an
// accumulation of every Set ever made on the series: the second, different
// value must fully replace the first.
func TestGaugeValueReflectsLatestSet(t *testing.T) {
	const cache = "obstest_gauge_probe"
	labels := map[string]string{"cache": cache}

	obs.RedisHitRatio.WithLabelValues(cache).Set(0.25)
	if got := obstest.GaugeValue(t, "redis_hit_ratio", labels); got != 0.25 {
		t.Fatalf("GaugeValue after Set(0.25) = %v, want 0.25", got)
	}

	obs.RedisHitRatio.WithLabelValues(cache).Set(0.75)
	if got := obstest.GaugeValue(t, "redis_hit_ratio", labels); got != 0.75 {
		t.Fatalf("GaugeValue after Set(0.75) = %v, want 0.75 (a second Set must replace, not add to, the first)", got)
	}
}

// TestGaugeValueAbsentLabelReadsZero is the gauge counterpart of
// TestCounterValueAbsentLabelComboReadsZero: redis_hit_ratio is populated
// by other tests in this file, but a cache name nobody ever Set must still
// read 0.
func TestGaugeValueAbsentLabelReadsZero(t *testing.T) {
	got := obstest.GaugeValue(t, "redis_hit_ratio", map[string]string{"cache": "obstest_gauge_absent_probe"})
	if got != 0 {
		t.Fatalf("GaugeValue for a cache label never Set = %v, want 0", got)
	}
}

// TestGaugeValueUnobservedVecFamilyReadsZero is the gauge counterpart of
// TestCounterValueUnobservedVecFamilyReadsZero: obs.JobsQueueDepth is
// never touched anywhere in this file, so its family is entirely absent
// from Gather output.
func TestGaugeValueUnobservedVecFamilyReadsZero(t *testing.T) {
	got := obstest.GaugeValue(t, "jobs_queue_depth", map[string]string{"kind": "ingest"})
	if got != 0 {
		t.Fatalf("GaugeValue for a family with no observed child = %v, want 0", got)
	}
}

// TestValueHelperOnWrongMetricKindReadsZero pins the cross-type read as a
// deliberate, safe 0 rather than a panic or a stale value borrowed from the
// wrong oneof field: every helper here shares one lookup that returns the
// matched wire metric regardless of which of counter, gauge or histogram it
// actually is, and only the caller's own accessor call picks a shape out of
// it. Each case seeds a real, populated child of one kind and reads it back
// through a different kind's helper, so a regression that made the wrong
// accessor panic, or made it return the right kind's value instead of 0,
// would show up here rather than being indistinguishable from the
// never-observed case every other test in this file exercises.
func TestValueHelperOnWrongMetricKindReadsZero(t *testing.T) {
	const probe = "obstest_kind_mismatch_probe"
	obs.RequestsTotal.WithLabelValues(probe, "200", "memory").Inc()
	obs.RedisHitRatio.WithLabelValues(probe).Set(0.5)
	obs.OverheadSeconds.WithLabelValues(probe, "false").Observe(0.25)

	if got := obstest.GaugeValue(t, "requests_total", map[string]string{"endpoint": probe, "code": "200", "store": "memory"}); got != 0 {
		t.Errorf("GaugeValue on a counter series = %v, want 0", got)
	}
	if got := obstest.CounterValue(t, "redis_hit_ratio", map[string]string{"cache": probe}); got != 0 {
		t.Errorf("CounterValue on a gauge series = %v, want 0", got)
	}
	if got := obstest.HistogramCount(t, "redis_hit_ratio", map[string]string{"cache": probe}); got != 0 {
		t.Errorf("HistogramCount on a gauge series = %v, want 0", got)
	}
	if got := obstest.GaugeValue(t, "overhead_seconds", map[string]string{"phase": probe, "streaming": "false"}); got != 0 {
		t.Errorf("GaugeValue on a histogram series = %v, want 0", got)
	}
}
