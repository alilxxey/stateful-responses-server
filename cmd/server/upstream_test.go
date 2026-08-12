package main

import (
	"bytes"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// TestNewUpstreamOptionsWiresErrorCallbackToMetric proves, rather than
// merely inspects, that OnUpstreamError reaches the real
// obs.UpstreamErrorsTotal counter under the exact reason label it was
// given. Read before and after and compare the delta rather than the raw
// value, since obs.UpstreamErrorsTotal is a process-wide global another
// test in this package could in principle also touch.
func TestNewUpstreamOptionsWiresErrorCallbackToMetric(t *testing.T) {
	opts := newUpstreamOptions(config.Upstream{}, discardLog())
	if opts.OnUpstreamError == nil {
		t.Fatal("OnUpstreamError is nil, want it wired")
	}

	const reason = "429"
	before := testutil.ToFloat64(obs.UpstreamErrorsTotal.WithLabelValues(reason))
	opts.OnUpstreamError(reason)
	after := testutil.ToFloat64(obs.UpstreamErrorsTotal.WithLabelValues(reason))

	if after != before+1 {
		t.Fatalf("upstream_errors_total{reason=%q} = %v after one call, want %v", reason, after, before+1)
	}
}

// histogramSampleCount reads a single histogram child's own cumulative
// observation count directly off its wire representation. CollectAndCount
// (used for the counter test above) counts distinct exposed time series,
// not observations within one already-created series — it would report
// the same value before and after a second observation lands on a label
// combination that already exists, which is exactly the steady-state case
// this test needs to detect. Read via -count=2 during development: that
// exact false-negative reproduced against a first CollectAndCount attempt.
func histogramSampleCount(t *testing.T, o prometheus.Observer) uint64 {
	t.Helper()
	metric, ok := o.(prometheus.Metric)
	if !ok {
		t.Fatalf("%T does not implement prometheus.Metric", o)
	}
	var m dto.Metric
	if err := metric.Write(&m); err != nil {
		t.Fatalf("Write: %v", err)
	}
	return m.GetHistogram().GetSampleCount()
}

// TestNewUpstreamOptionsWiresLatencyCallbackToMetric proves OnLatency
// reaches obs.UpstreamLatencySeconds under the streaming label BoolLabel
// produces, checking the histogram child's own sample count (not merely
// that calling it does not panic) so a wiring that silently drops the
// observation would fail this.
func TestNewUpstreamOptionsWiresLatencyCallbackToMetric(t *testing.T) {
	opts := newUpstreamOptions(config.Upstream{}, discardLog())
	if opts.OnLatency == nil {
		t.Fatal("OnLatency is nil, want it wired")
	}

	observer := obs.UpstreamLatencySeconds.WithLabelValues(obs.BoolLabel(false))
	before := histogramSampleCount(t, observer)
	opts.OnLatency(false, 250*time.Millisecond)
	after := histogramSampleCount(t, observer)

	if after != before+1 {
		t.Fatalf("upstream_latency_seconds{streaming=\"false\"} sample count = %d after one call, want %d", after, before+1)
	}
}

// TestNewUpstreamOptionsWiresUnknownTransportCallbackToLog proves
// OnUnknownTransportError reaches the logger it was given, carrying the
// actual error: internal/obs's bounded reason label set has no slot for
// "unrecognised", so this callback is deliberately wired to a log line
// rather than a metric (see newUpstreamOptions' own comment) — pinned here
// against the log line itself, not against inspection of the wiring code.
func TestNewUpstreamOptionsWiresUnknownTransportCallbackToLog(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))

	opts := newUpstreamOptions(config.Upstream{}, log)
	if opts.OnUnknownTransportError == nil {
		t.Fatal("OnUnknownTransportError is nil, want it wired")
	}

	opts.OnUnknownTransportError(errors.New("dial tcp: connection refused"))

	got := buf.String()
	if !bytes.Contains(buf.Bytes(), []byte("connection refused")) {
		t.Fatalf("log output = %q, want it to contain the actual error", got)
	}
	if !bytes.Contains(buf.Bytes(), []byte("WARN")) {
		t.Fatalf("log output = %q, want a warning-level line", got)
	}
}
