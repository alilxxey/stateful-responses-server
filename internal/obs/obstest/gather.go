// Package obstest reads metric state back out of internal/obs's Prometheus
// registry the same way an operator does: off the wire, by family name and
// label set, never by reaching into a *prometheus.CounterVec and asking it
// what it thinks it holds. Every test in this codebase that asserts on a
// metric goes through here rather than writing its own Gather loop, because
// a second implementation of "what does this label combination hold right
// now" is exactly how two tests come to disagree about what a metric means
// while both keep passing.
package obstest

import (
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// CounterValue returns the value of the stateful_responses_<name> counter
// whose labels are a superset of labels, or 0 if no such series has ever
// been observed. Zero, not an error, is the right read for a series that
// does not exist yet: a before/after delta over a counter that has never
// fired has to be able to start from nothing. Naming a real family under
// its non-counter accessor (GaugeValue, HistogramCount, HistogramSum) reads
// 0 the same way, since a caller in this codebase always knows which of
// the four shapes the metric it is asserting on was declared as.
func CounterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	return find(t, name, labels).GetCounter().GetValue()
}

// GaugeValue returns the value of the stateful_responses_<name> gauge whose
// labels are a superset of labels, or 0 if no such series has ever been set.
func GaugeValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	return find(t, name, labels).GetGauge().GetValue()
}

// HistogramCount returns the cumulative sample count of the
// stateful_responses_<name> histogram whose labels are a superset of
// labels, or 0 if that label set has never been observed. A count, not a
// presence check, is what tells a second observation on an already-existing
// series apart from a first one.
func HistogramCount(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	return find(t, name, labels).GetHistogram().GetSampleCount()
}

// HistogramSum returns the cumulative sum of observed values for the
// stateful_responses_<name> histogram whose labels are a superset of
// labels, or 0 if that label set has never been observed.
func HistogramSum(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	return find(t, name, labels).GetHistogram().GetSampleSum()
}

// find gathers obs.Registry and returns the first metric in the family
// obs.Namespace + "_" + name whose own labels are a superset of labels, or
// nil if no family or no matching metric exists. Two different reasons for
// "not found" collapse into the same nil here on purpose: a metric family
// that has never had any label combination observed is simply absent from
// Gather's output (a *Vec collector with no child yet contributes nothing
// to a collect pass), and a family that exists but lacks this particular
// combination just never matches the inner loop. Both mean the same thing
// to a caller asking "has this happened yet".
func find(t *testing.T, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	families, err := obs.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	want := obs.Namespace + "_" + name
	for _, family := range families {
		if family.GetName() != want {
			continue
		}
		for _, metric := range family.GetMetric() {
			if supersetOf(metric.GetLabel(), labels) {
				return metric
			}
		}
	}
	return nil
}

// supersetOf reports whether have carries every key/value pair in want.
// Labels present on have but not mentioned in want are ignored, so a
// caller can select a series by only the labels it cares about instead of
// spelling out a metric's full label set.
func supersetOf(have []*dto.LabelPair, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	index := make(map[string]string, len(have))
	for _, pair := range have {
		index[pair.GetName()] = pair.GetValue()
	}
	for k, v := range want {
		if index[k] != v {
			return false
		}
	}
	return true
}
