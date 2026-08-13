//go:build acceptance

// This file drives the compiled binary through a full client workload and
// then reads back what internal/obs actually recorded for it, rather than
// only checking that a metric with the right name exists on the wire. A
// series nobody ever incremented reads identically to one that just hasn't
// fired yet, which is exactly the gap a dashboard reader cannot see from
// the outside - the only way to close it from a test is to run real
// traffic and check the value a series holds afterward, not merely its
// presence.
package acceptance

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// coreStreamEventTypes are the response-lifecycle events any streamed turn
// emits regardless of whether it reasons about anything: the response
// opening, an output item opening and closing, the text delta/done pair a
// message streams its own content through, and the terminal snapshot.
// Kept as its own list, separate from the two reasoning-family lists below,
// so a regression confined to one reasoning family is named as that family
// failing rather than folded into one large event-type loop that cannot
// say which kind of event actually went missing.
//
// Every value here is a literal string, not a translate package constant:
// a rename in that package's own event vocabulary must show up here as a
// mismatch between what actually appears on the wire and what this list
// still expects, not silently follow the rename to wherever some
// dashboard's own query is still pinned to the old name.
var coreStreamEventTypes = []string{
	"response.created",
	"response.output_item.added",
	"response.output_item.done",
	"response.output_text.delta",
	"response.output_text.done",
	"response.completed",
}

// reasoningSummaryEventTypes are the summary family's own events: the one
// a client renders thinking from, and the one M1 treats as mandatory.
var reasoningSummaryEventTypes = []string{
	"response.reasoning_summary_part.added",
	"response.reasoning_summary_part.done",
	"response.reasoning_summary_text.delta",
	"response.reasoning_summary_text.done",
}

// reasoningTextEventTypes are the text family's own events: what a
// stricter client reads instead of the summary family.
var reasoningTextEventTypes = []string{
	"response.reasoning_text.delta",
	"response.reasoning_text.done",
}

// overheadPhases are the phases this workload's own request mix actually
// drives a Timer through. The prefix phase phases.go itself declares is
// deliberately absent from this list: nothing this workload sends reaches
// a call that times it.
var overheadPhases = []string{"auth", "validate", "history", "translate", "emit", "persist"}

// minTranslatedChunks is the floor chunk_cpu_seconds' own sample count
// must clear before its mean means anything: fewer samples than this and
// an average is noise, not a measurement - the exact shape a pipeline
// that stopped translating one chunk at a time (folding several frames
// into a single observation, say) would still produce, since the series
// would stay non-empty even then. The python SDK suite's two streaming
// turns each replay a fixed, scripted sequence of upstream frames through
// the translation pipeline, with no network chunking or timing involved,
// so this counts a deterministic total rather than guessing at one.
const minTranslatedChunks = 9

// chunkCPUBudgetEnv names the escape hatch that lets a developer or CI
// tighten or loosen the mean chunk_cpu_seconds this gate accepts,
// independent of editing this file.
const chunkCPUBudgetEnv = "SRS_ACCEPTANCE_CHUNK_CPU_BUDGET"

// defaultChunkCPUBudget is the mean CPU seconds one upstream chunk may
// cost to translate before this gate treats the pipeline as degraded.
const defaultChunkCPUBudget = 0.0005

// chunkCPUBudget resolves the budget the chunk cpu subtest checks
// against: the pinned default, or an override read from
// chunkCPUBudgetEnv when the caller set one. A value that fails to parse
// fails the test loudly by name rather than silently falling back to the
// default, since that would let a typo in the override quietly test
// nothing but the pinned budget it was meant to replace.
func chunkCPUBudget(t testing.TB) float64 {
	t.Helper()
	raw := os.Getenv(chunkCPUBudgetEnv)
	if raw == "" {
		return defaultChunkCPUBudget
	}
	budget, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		t.Fatalf("%s=%q does not parse as a float: %v", chunkCPUBudgetEnv, raw, err)
		return 0
	}
	return budget
}

// describeMatch renders labels for a failure message, empty for a
// label-less series so the message reads as a bare metric name rather
// than a trailing "{}" nobody asked for.
func describeMatch(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	parts := make([]string, 0, len(labels))
	for k, v := range labels {
		parts = append(parts, fmt.Sprintf("%s=%q", k, v))
	}
	sort.Strings(parts)
	return "{" + strings.Join(parts, ",") + "}"
}

// requireCounterMoved fails t unless the counter or gauge series matching
// name and labels carries a strictly positive value. The value itself is
// what is checked, not whether a series with this name and these labels
// merely exists: a family that has never had a matching child contributes
// nothing to a Gather pass, so an unincremented counter and one that was
// never even touched by this build both read back as 0 either way, and
// only a real positive value tells them apart from a counter that
// actually fired. That same absent-reads-0 collapse is exactly why a
// positive check like this one never needs a separate presence proof the
// way an exact-zero check does (see requireCounterPresentAndZero): a
// family deleted outright reads 0 here too, which already fails a ">0"
// bar on its own.
func requireCounterMoved(t testing.TB, families map[string]*dto.MetricFamily, name string, labels map[string]string) {
	t.Helper()
	if got := familyValue(families, name, labels); got <= 0 {
		t.Errorf("%s%s = %v, want > 0: this workload should have moved it", name, describeMatch(labels), got)
	}
}

// familyPresent reports whether name's own family appears at all among
// families, the map one scrape returns. A bare (non-vector) metric is
// always in that map once it is registered, Add(0) or not; a *Vec
// collector contributes nothing to a Gather pass until at least one of its
// label combinations has actually been touched, so this reads false both
// for a Vec none of whose children this run happened to touch and for a
// metric whose whole declaration is gone from the running binary. Distinguishing
// those two is exactly what requireCounterPresentAndZero needs this for.
func familyPresent(families map[string]*dto.MetricFamily, name string) bool {
	_, ok := families[obs.Namespace+"_"+name]
	return ok
}

// requireCounterPresentAndZero fails t unless name's own family actually
// appears in the scrape AND the series matching labels reads exactly 0.
// A value-only check is not enough for an exact-zero assertion the way it
// is for requireCounterMoved above: familyValue reads a family that was
// never registered at all and one that is registered, wired up correctly,
// and simply has nothing to report as the identical number, so a bare
// "== 0" would pass just as happily against a counter whose declaration
// and every call site had been deleted from the binary as it does against
// one working exactly as intended. Proving the family is actually on the
// wire first is what tells those two apart, which is the entire point of
// a metric whose only job is to read 0 when nothing has gone wrong.
func requireCounterPresentAndZero(t testing.TB, families map[string]*dto.MetricFamily, name string, labels map[string]string) {
	t.Helper()
	if !familyPresent(families, name) {
		t.Errorf("%s%s: metric family is entirely absent from the scrape, not merely reading 0 - a healthy run and a deleted metric must not look the same here", name, describeMatch(labels))
		return
	}
	if got := familyValue(families, name, labels); got != 0 {
		t.Errorf("%s%s = %v, want exactly 0", name, describeMatch(labels), got)
	}
}

// requireHistogramHasSamples fails t unless the histogram matching name
// and labels has gathered at least one observation - a sample count, not
// a bare existence check, so a family that exists but whose one caller
// was accidentally routed around this run cannot pass as if it had
// actually measured something.
func requireHistogramHasSamples(t testing.TB, families map[string]*dto.MetricFamily, name string, labels map[string]string) {
	t.Helper()
	if got := familySampleCount(families, name, labels); got == 0 {
		t.Errorf("%s%s has 0 samples, want at least 1", name, describeMatch(labels))
	}
}

// requireHistogramMeanInRange fails t unless the histogram matching name
// and labels has at least one sample and its mean - sum divided by count -
// falls in (min, max]. A sample-count-only check cannot catch a duration
// recorded in the wrong unit: a timer that measures seconds correctly and
// one that records the same span in milliseconds both leave a nonempty,
// growing histogram behind, and only the VALUE tells those two apart. The
// bounds this is called with are deliberately loose - wide enough to
// absorb ordinary scheduler jitter on a slow machine - because the
// regression this exists to catch is an orders-of-magnitude unit mistake,
// not a modest latency change.
func requireHistogramMeanInRange(t testing.TB, families map[string]*dto.MetricFamily, name string, labels map[string]string, min, max float64) {
	t.Helper()
	count := familySampleCount(families, name, labels)
	if count == 0 {
		t.Errorf("%s%s has 0 samples, want at least 1", name, describeMatch(labels))
		return
	}
	mean := familySampleSum(families, name, labels) / float64(count)
	if mean <= min || mean > max {
		t.Errorf("%s%s mean = %v over %d samples, want in (%v,%v]: a value this far outside a plausible seconds-scale range usually means a unit mismatch, not a real latency change", name, describeMatch(labels), mean, count, min, max)
	}
}

// latencySanityCeiling bounds a request-scoped latency histogram's own
// mean, in seconds, for a workload that talks only to an in-process fake
// upstream and a local database: high enough that no plausible run of it
// should ever approach it, low enough that a duration mistakenly recorded
// in milliseconds instead of seconds - a three-orders-of-magnitude error
// for any call actually taking more than a couple of milliseconds, which
// every one of these calls does - lands well past it instead of blending
// into ordinary jitter.
const latencySanityCeiling = 2.0

// TestMetricsGate drives the real OpenAI Python SDK acceptance suite
// against the compiled binary end to end, then reads internal/obs's own
// metrics registry back off the wire exactly once that traffic has
// finished, and checks what it actually recorded. Every series here
// starts this run at zero - a freshly booted binary owns a fresh, private
// registry (see internal/obs.Registry's own doc comment) - so the single
// scrape below already is the before/after delta a counter's own movement
// needs to be provable at all, without a second scrape to diff against.
func TestMetricsGate(t *testing.T) {
	python := pythonEnv(t)
	h := startHarness(t)

	suiteDir := filepath.Join(moduleRoot(t), "test", "acceptance", "python")
	h.runSuite(t, "openai-python-sdk", suiteDir, python, "responses_suite.py")

	families := h.scrape(t)

	t.Run("request contract", func(t *testing.T) {
		// The store label is read straight off the request body, not
		// inferred from anything else about the call; a zero on either
		// side here means that read stopped happening for turns actually
		// making that choice.
		requireCounterMoved(t, families, "requests_total", map[string]string{"code": "200", "store": "true"})
		requireCounterMoved(t, families, "requests_total", map[string]string{"code": "200", "store": "false"})
		requireHistogramMeanInRange(t, families, "ttfb_seconds", map[string]string{"streaming": "true"}, 0, latencySanityCeiling)
		requireHistogramMeanInRange(t, families, "ttfb_seconds", map[string]string{"streaming": "false"}, 0, latencySanityCeiling)
	})

	t.Run("stream contract", func(t *testing.T) {
		t.Run("core events", func(t *testing.T) {
			for _, eventType := range coreStreamEventTypes {
				requireCounterMoved(t, families, "events_emitted_total", map[string]string{"type": eventType})
			}
		})
		t.Run("reasoning summary family", func(t *testing.T) {
			for _, eventType := range reasoningSummaryEventTypes {
				requireCounterMoved(t, families, "events_emitted_total", map[string]string{"type": eventType})
			}
		})
		t.Run("reasoning text family", func(t *testing.T) {
			for _, eventType := range reasoningTextEventTypes {
				requireCounterMoved(t, families, "events_emitted_total", map[string]string{"type": eventType})
			}
		})

		requireCounterMoved(t, families, "stream_terminations_total", map[string]string{"reason": "completed"})
		// The single most important line in this file: a nonzero reading
		// here means a stream ended without ever writing one of its own
		// terminating events while the connection was still healthy - a
		// handler defect, not ordinary client behaviour - so it is pinned
		// to exactly 0, proven to be a real 0 rather than an absent
		// series reading the same as one, rather than merely checked as
		// present.
		requireCounterPresentAndZero(t, families, "streams_unterminated_total", nil)
		// The three reasons below are real, reachable outcomes this exact
		// workload never triggers - not TerminationUnknown or the two
		// reasons nothing in this tree calls yet, which would read 0
		// unconditionally regardless of whether anything actually works.
		requireCounterPresentAndZero(t, families, "stream_terminations_total", map[string]string{"reason": "failed"})
		requireCounterPresentAndZero(t, families, "stream_terminations_total", map[string]string{"reason": "incomplete"})
		requireCounterPresentAndZero(t, families, "stream_terminations_total", map[string]string{"reason": "client_disconnect"})
	})

	t.Run("overhead by phase", func(t *testing.T) {
		for _, phase := range overheadPhases {
			requireHistogramHasSamples(t, families, "overhead_seconds", map[string]string{"phase": phase})
		}
	})

	t.Run("history and prefix", func(t *testing.T) {
		requireHistogramHasSamples(t, families, "history_depth", map[string]string{"unit": "items"})
		requireHistogramHasSamples(t, families, "history_rebuild_seconds", nil)
		requireHistogramHasSamples(t, families, "prefix_reuse_ratio", nil)
		requireHistogramHasSamples(t, families, "blob_bytes", nil)
		// A mismatch here means prompt rendering disagreed with itself
		// between the two runs that are supposed to produce byte-identical
		// output, so it must read as a proven, real 0, not merely as
		// present.
		requireCounterPresentAndZero(t, families, "prompt_hash_mismatch_total", nil)
	})

	t.Run("upstream and storage", func(t *testing.T) {
		requireHistogramMeanInRange(t, families, "upstream_ttft_seconds", nil, 0, latencySanityCeiling)
		requireHistogramMeanInRange(t, families, "upstream_latency_seconds", map[string]string{"streaming": "true"}, 0, latencySanityCeiling)
		requireHistogramHasSamples(t, families, "cached_tokens_ratio", nil)
	})

	t.Run("late request state writes", func(t *testing.T) {
		// A nonzero reading means some goroutine tried to set a
		// per-request field after that request's own state had already
		// been sealed and read back for its metric labels - see
		// LateRequestStateWriteTotal's own doc comment. Its three field
		// values are pre-registered at 0 from process start (see
		// internal/obs's own init), specifically so this can prove a real
		// 0 rather than read an absent series as one.
		requireCounterPresentAndZero(t, families, "late_request_state_write_total", nil)
	})

	t.Run("db query seconds", func(t *testing.T) {
		// Kept as its own subtest, not folded into "upstream and storage"
		// above: a Skip here must never also swallow whatever those other,
		// unconditional assertions already found.
		if os.Getenv("TEST_DATABASE_URL") == "" {
			t.Skip("TEST_DATABASE_URL is not set: this run never touched a store, so db_query_seconds has nothing to have recorded")
		}
		requireHistogramHasSamples(t, families, "db_query_seconds", nil)
	})

	t.Run("spec drift", func(t *testing.T) {
		requireCounterMoved(t, families, "unknown_item_type_total", map[string]string{"type": "custom_tool_call"})
		requireCounterMoved(t, families, "items_written_total", map[string]string{"type": "message"})
	})

	t.Run("chunk cpu budget", func(t *testing.T) {
		count := familySampleCount(families, "chunk_cpu_seconds", nil)
		if count < minTranslatedChunks {
			t.Fatalf("chunk_cpu_seconds sample count = %d, want at least %d: too few samples for a mean to mean anything", count, minTranslatedChunks)
		}
		mean := familySampleSum(families, "chunk_cpu_seconds", nil) / float64(count)
		budget := chunkCPUBudget(t)
		// Logged unconditionally, ahead of the assertion below, so this
		// number is always on record even on a run that fails: the whole
		// point of watching it is to see the day it moves by an order of
		// magnitude, not only the day it first crosses the budget line.
		t.Logf("chunk_cpu_seconds average = %v seconds over %d samples (budget %v)", mean, count, budget)
		if mean >= budget {
			t.Fatalf("chunk_cpu_seconds average = %v, want under %v (override with %s)", mean, budget, chunkCPUBudgetEnv)
		}
	})
}
