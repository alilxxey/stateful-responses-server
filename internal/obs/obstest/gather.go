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
	"fmt"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// CounterValue returns the value of the stateful_responses_<name> counter
// whose labels are a superset of labels, or 0 if no such series has ever
// been observed. Zero, not an error, is the right read for a series that
// does not exist yet: a before/after delta over a counter that has never
// fired has to be able to start from nothing.
//
// labels may name only some of the metric's own label keys, to select a
// series by the ones a caller cares about. If that leaves more than one
// series matching, or if the one series found is not actually a counter
// (the same name registered as a gauge or histogram), the call fails the
// test loudly instead of returning a number that only looks plausible: an
// ambiguous or wrongly-typed read is a caller error, not an absent series,
// and must never be silently indistinguishable from one. Pass enough
// labels to pin down exactly one series to avoid the former.
func CounterValue(t testing.TB, name string, labels map[string]string) float64 {
	t.Helper()
	metric := find(t, name, labels)
	if metric == nil {
		return 0
	}
	if metric.GetCounter() == nil {
		t.Fatalf("metric %q matching %v is a %s, not a counter", name, labels, kindOf(metric))
		return 0
	}
	return metric.GetCounter().GetValue()
}

// GaugeValue is the gauge counterpart of CounterValue: same absent-reads-0,
// ambiguous-match-fails, wrong-kind-fails rules, against the stateful_responses_<name>
// gauge whose labels are a superset of labels.
func GaugeValue(t testing.TB, name string, labels map[string]string) float64 {
	t.Helper()
	metric := find(t, name, labels)
	if metric == nil {
		return 0
	}
	if metric.GetGauge() == nil {
		t.Fatalf("metric %q matching %v is a %s, not a gauge", name, labels, kindOf(metric))
		return 0
	}
	return metric.GetGauge().GetValue()
}

// HistogramCount is the histogram sample-count counterpart of CounterValue:
// same absent-reads-0, ambiguous-match-fails, wrong-kind-fails rules,
// against the stateful_responses_<name> histogram whose labels are a
// superset of labels. A count, not a presence check, is what tells a
// second observation on an already-existing series apart from a first one.
func HistogramCount(t testing.TB, name string, labels map[string]string) uint64 {
	t.Helper()
	metric := find(t, name, labels)
	if metric == nil {
		return 0
	}
	if metric.GetHistogram() == nil {
		t.Fatalf("metric %q matching %v is a %s, not a histogram", name, labels, kindOf(metric))
		return 0
	}
	return metric.GetHistogram().GetSampleCount()
}

// HistogramSum is the histogram sample-sum counterpart of CounterValue: same
// absent-reads-0, ambiguous-match-fails, wrong-kind-fails rules, against the
// stateful_responses_<name> histogram whose labels are a superset of labels.
func HistogramSum(t testing.TB, name string, labels map[string]string) float64 {
	t.Helper()
	metric := find(t, name, labels)
	if metric == nil {
		return 0
	}
	if metric.GetHistogram() == nil {
		t.Fatalf("metric %q matching %v is a %s, not a histogram", name, labels, kindOf(metric))
		return 0
	}
	return metric.GetHistogram().GetSampleSum()
}

// find gathers obs.Registry and returns the metric in the family
// obs.Namespace + "_" + name whose own labels are a superset of labels, or
// nil if the family does not exist or none of its metrics match. A metric
// family that has never had any label combination observed is simply
// absent from Gather's output (a *Vec collector with no child yet
// contributes nothing to a collect pass), and a family that exists but
// lacks this particular combination just never matches inside matchOne.
// Both collapse to the same nil here on purpose: both mean the same thing
// to a caller asking "has this happened yet". A family that matches but
// contains more than one metric satisfying labels does not collapse to
// anything — see matchOne.
func find(t testing.TB, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	families, err := obs.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
		return nil
	}

	want := obs.Namespace + "_" + name
	for _, family := range families {
		if family.GetName() != want {
			continue
		}
		return matchOne(t, name, labels, family.GetMetric())
	}
	return nil
}

// matchOne picks the single metric among candidates whose labels are a
// superset of labels. Prometheus's own Gather sorts a family's metrics
// deterministically (by label value, in label-name order), so "return the
// first match" would not fail flakily under -race or -count when more than
// one candidate matches — it would silently and permanently return
// whichever series happens to sort first, changing only when an unrelated
// test adds or removes a sibling label combination, invisibly to the call
// site that starts reading the wrong series. An ambiguous query is a test
// authoring error, not a value to guess at, so it fails loudly here instead.
func matchOne(t testing.TB, name string, labels map[string]string, candidates []*dto.Metric) *dto.Metric {
	t.Helper()
	var matches []*dto.Metric
	for _, metric := range candidates {
		if supersetOf(metric.GetLabel(), labels) {
			matches = append(matches, metric)
		}
	}
	switch len(matches) {
	case 0:
		return nil
	case 1:
		return matches[0]
	default:
		t.Fatalf("metric %q matching %v is ambiguous: %d series match, including %s and %s; pass enough labels to select exactly one series",
			name, labels, len(matches), describeLabels(matches[0]), describeLabels(matches[1]))
		return nil
	}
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

// kindOf names which oneof field a wire metric actually carries, for
// failure messages that tell a caller what it got instead of what it asked
// for.
func kindOf(m *dto.Metric) string {
	switch {
	case m.GetCounter() != nil:
		return "counter"
	case m.GetGauge() != nil:
		return "gauge"
	case m.GetHistogram() != nil:
		return "histogram"
	case m.GetSummary() != nil:
		return "summary"
	default:
		return "untyped"
	}
}

// describeLabels renders a wire metric's own label set for failure
// messages, e.g. {code="200", endpoint="probe", store="memory"}.
func describeLabels(m *dto.Metric) string {
	pairs := m.GetLabel()
	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, fmt.Sprintf("%s=%q", p.GetName(), p.GetValue()))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}
