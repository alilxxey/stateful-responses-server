package obstest_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// recordingTB lets a test observe that a helper called Fatalf without that
// call reaching the real *testing.T and aborting the test doing the
// observing. Embedding testing.TB, rather than declaring a standalone
// struct, is what makes this compile at all: TB carries an unexported
// method only a value that already implements TB can provide, and the
// enclosing test's own *testing.T is exactly such a value. Overriding only
// Fatalf leaves every other method (Helper, Name, ...) forwarded to the
// real *testing.T untouched.
type recordingTB struct {
	testing.TB
	fatalMessages []string
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatalMessages = append(r.fatalMessages, fmt.Sprintf(format, args...))
}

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

// scratchCounterVec registers a *prometheus.CounterVec under a name unique
// to the calling test directly into obs.Registry, and unregisters it on
// cleanup. Reusing a real obs.* production metric to prove "registered but
// never observed reads 0" would make that proof depend on nothing else in
// this test binary ever touching that specific metric — true today, but an
// assumption a later test file added to this same package could silently
// violate. A scratch collector scoped to one test function's stack frame
// cannot be reached by any other test, so there is nothing to violate.
func scratchCounterVec(t *testing.T, name string, labelNames ...string) *prometheus.CounterVec {
	t.Helper()
	c := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: obs.Namespace,
		Name:      name,
		Help:      "obstest scratch metric, registered and unregistered within one test.",
	}, labelNames)
	obs.Registry.MustRegister(c)
	t.Cleanup(func() { obs.Registry.Unregister(c) })
	return c
}

func scratchCounter(t *testing.T, name string) prometheus.Counter {
	t.Helper()
	c := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: obs.Namespace,
		Name:      name,
		Help:      "obstest scratch metric, registered and unregistered within one test.",
	})
	obs.Registry.MustRegister(c)
	t.Cleanup(func() { obs.Registry.Unregister(c) })
	return c
}

func scratchHistogram(t *testing.T, name string) prometheus.Histogram {
	t.Helper()
	h := prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: obs.Namespace,
		Name:      name,
		Help:      "obstest scratch metric, registered and unregistered within one test.",
		Buckets:   prometheus.DefBuckets,
	})
	obs.Registry.MustRegister(h)
	t.Cleanup(func() { obs.Registry.Unregister(h) })
	return h
}

func scratchGaugeVec(t *testing.T, name string, labelNames ...string) *prometheus.GaugeVec {
	t.Helper()
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: obs.Namespace,
		Name:      name,
		Help:      "obstest scratch metric, registered and unregistered within one test.",
	}, labelNames)
	obs.Registry.MustRegister(g)
	t.Cleanup(func() { obs.Registry.Unregister(g) })
	return g
}

// TestCounterValueUnobservedVecFamilyReadsZero covers one shape of "never
// happened": a CounterVec with no child ever created contributes nothing to
// a Gather call, so its family is simply absent from the output, not
// present with a zero sample. That has to read the same as an absent label
// combination on a populated family: 0, not a failure. The scratch vec is
// registered and never touched, so the family really is absent, not merely
// absent of the specific role requested.
func TestCounterValueUnobservedVecFamilyReadsZero(t *testing.T) {
	scratchCounterVec(t, "obstest_scratch_unobserved_counter_vec", "role")

	got := obstest.CounterValue(t, "obstest_scratch_unobserved_counter_vec", map[string]string{"role": "system"})
	if got != 0 {
		t.Fatalf("CounterValue for a family with no observed child = %v, want 0", got)
	}
}

// TestCounterValueUnobservedScalarReadsZero exercises the opposite
// registration shape: a bare Counter (no labels) is a single collector
// that is always present in Gather output, at value 0, from the moment it
// is registered. This proves the 0 comes from actually reading the wire
// value of a real, populated family, not from the "family missing" path
// the previous test exercises.
func TestCounterValueUnobservedScalarReadsZero(t *testing.T) {
	scratchCounter(t, "obstest_scratch_unobserved_counter")

	got := obstest.CounterValue(t, "obstest_scratch_unobserved_counter", nil)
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
// subset query matches exactly one child; the case where a subset query
// matches more than one child is TestCounterValueMultiMatchFailsLoudly.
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

// TestCounterValueMultiMatchFailsLoudly proves an ambiguous subset query
// fails the test rather than silently returning one of several candidates.
// Three children share one label (endpoint) and differ in the other two;
// querying by the shared label alone cannot pick a single series, and
// Prometheus's own Gather sorts a family's metrics deterministically by
// label value, so a "just return the first one" implementation would pass
// this test's setup every single time it ran while still being wrong: it
// would always resolve to the same lexicographically-smallest series
// regardless of which one the caller meant, and that choice would only
// ever change when an unrelated test added or removed a sibling series.
func TestCounterValueMultiMatchFailsLoudly(t *testing.T) {
	const endpoint = "obstest_multi_match_probe"
	obs.RequestsTotal.WithLabelValues(endpoint, "200", "memory").Inc()
	obs.RequestsTotal.WithLabelValues(endpoint, "404", "postgres").Inc()
	obs.RequestsTotal.WithLabelValues(endpoint, "500", "redis").Inc()

	stub := &recordingTB{TB: t}
	got := obstest.CounterValue(stub, "requests_total", map[string]string{"endpoint": endpoint})

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	msg := stub.fatalMessages[0]
	if !strings.Contains(msg, "3 series match") {
		t.Errorf("failure message %q does not report the ambiguous match count", msg)
	}
	if !strings.Contains(msg, endpoint) {
		t.Errorf("failure message %q does not name the ambiguous query", msg)
	}
	if got != 0 {
		t.Errorf("CounterValue returned %v after an ambiguous match, want the unreachable-on-a-real-*testing.T placeholder 0", got)
	}
}

// TestHistogramVisibleOnlyUnderExactLabelSet is the histogram-side proof
// that a helper reading label state cannot mistake "some phase happened"
// for "this exact phase happened": two label combinations differ only in
// phase, one is observed once, and the other must stay at its true 0
// forever, not borrow the observed one's count or sum. Both queries name
// every label the metric carries, so this exercises the unambiguous path,
// not the multi-match one.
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

// TestHistogramUnobservedScalarReadsZero mirrors
// TestCounterValueUnobservedScalarReadsZero for a labelless histogram: a
// scratch histogram is registered and never observed, so both its count and
// sum must read back as the real, populated-family zero rather than error.
func TestHistogramUnobservedScalarReadsZero(t *testing.T) {
	scratchHistogram(t, "obstest_scratch_unobserved_histogram")

	if got := obstest.HistogramCount(t, "obstest_scratch_unobserved_histogram", nil); got != 0 {
		t.Fatalf("HistogramCount for an untouched histogram = %d, want 0", got)
	}
	if got := obstest.HistogramSum(t, "obstest_scratch_unobserved_histogram", nil); got != 0 {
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
// TestCounterValueUnobservedVecFamilyReadsZero: a scratch GaugeVec is
// registered and never touched, so its family is entirely absent from
// Gather output.
func TestGaugeValueUnobservedVecFamilyReadsZero(t *testing.T) {
	scratchGaugeVec(t, "obstest_scratch_unobserved_gauge_vec", "kind")

	got := obstest.GaugeValue(t, "obstest_scratch_unobserved_gauge_vec", map[string]string{"kind": "ingest"})
	if got != 0 {
		t.Fatalf("GaugeValue for a family with no observed child = %v, want 0", got)
	}
}

// TestValueHelperOnWrongMetricKindFailsLoudly proves a helper asked for the
// wrong Prometheus type on a real, populated series fails the test rather
// than returning a number that looks plausible: every helper here shares
// one lookup that finds the matched wire metric regardless of which of
// counter, gauge or histogram it actually is, and only the caller's own
// accessor picks a shape out of it, so this is what stops a wrongly typed
// read from being indistinguishable from an absent series. Each case seeds
// a real, populated child of one kind and reads it back through a
// different kind's helper via a recordingTB, so the assertion is on the
// Fatalf call itself (message names the metric and both kinds involved),
// not merely on the still-executing return value.
func TestValueHelperOnWrongMetricKindFailsLoudly(t *testing.T) {
	const probe = "obstest_kind_mismatch_probe"
	obs.RequestsTotal.WithLabelValues(probe, "200", "memory").Inc()
	obs.RedisHitRatio.WithLabelValues(probe).Set(0.5)
	obs.OverheadSeconds.WithLabelValues(probe, "false").Observe(0.25)

	cases := []struct {
		name        string
		call        func(tb testing.TB) float64
		wantMessage string
	}{
		{"gauge helper on a counter", func(tb testing.TB) float64 {
			return obstest.GaugeValue(tb, "requests_total", map[string]string{"endpoint": probe, "code": "200", "store": "memory"})
		}, "not a gauge"},
		{"counter helper on a gauge", func(tb testing.TB) float64 {
			return obstest.CounterValue(tb, "redis_hit_ratio", map[string]string{"cache": probe})
		}, "not a counter"},
		{"histogram count helper on a gauge", func(tb testing.TB) float64 {
			return float64(obstest.HistogramCount(tb, "redis_hit_ratio", map[string]string{"cache": probe}))
		}, "not a histogram"},
		{"gauge helper on a histogram", func(tb testing.TB) float64 {
			return obstest.GaugeValue(tb, "overhead_seconds", map[string]string{"phase": probe, "streaming": "false"})
		}, "not a gauge"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &recordingTB{TB: t}
			got := tc.call(stub)

			if len(stub.fatalMessages) != 1 {
				t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
			}
			msg := stub.fatalMessages[0]
			if !strings.Contains(msg, probe) {
				t.Errorf("failure message %q does not name the queried metric's own label value %q", msg, probe)
			}
			if !strings.Contains(msg, tc.wantMessage) {
				t.Errorf("failure message %q does not contain %q", msg, tc.wantMessage)
			}
			if got != 0 {
				t.Errorf("helper returned %v after a kind mismatch, want the unreachable-on-a-real-*testing.T placeholder 0", got)
			}
		})
	}
}
