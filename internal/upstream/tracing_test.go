package upstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// withRecordedTracing installs a real provider and the W3C propagator for one
// test, restoring the globals afterwards.
func withRecordedTracing(t *testing.T) func() []sdktrace.ReadOnlySpan {
	t.Helper()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)

	prevProvider := otel.GetTracerProvider()
	prevPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevProvider)
		otel.SetTextMapPropagator(prevPropagator)
		_ = provider.Shutdown(context.Background())
	})

	return func() []sdktrace.ReadOnlySpan { return exporter.GetSpans().Snapshots() }
}

// TestCompleteSendsTraceparentUpstream is the whole point of instrumenting
// the transport rather than the handler: without a traceparent on the wire a
// trace stops at this service's own boundary, and the time a request spends
// inside the model server cannot be separated from the time spent reaching
// it. Asserting the header merely exists would pass on a malformed or
// unrelated value, so the trace id carried upstream is compared against the
// id of the span the call was made under.
func TestCompleteSendsTraceparentUpstream(t *testing.T) {
	spans := withRecordedTracing(t)

	var gotTraceparent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent = r.Header.Get("traceparent")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"chatcmpl-x","choices":[]}`))
	}))
	defer server.Close()

	ctx, parent := otel.Tracer("test").Start(context.Background(), "caller")
	c := newTestClient(t, server.URL+"/v1", nil)
	if _, err := c.Complete(ctx, ChatOptions{Bearer: "b", Body: []byte(`{"model":"m"}`)}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	parent.End()

	if gotTraceparent == "" {
		t.Fatal("upstream received no traceparent header: the trace ends at this service and the model server's own time is invisible")
	}

	wantTraceID := parent.SpanContext().TraceID().String()
	if !strings.Contains(gotTraceparent, wantTraceID) {
		t.Fatalf("traceparent = %q, want it to carry trace id %s: the upstream call joined a different trace than its caller", gotTraceparent, wantTraceID)
	}

	// The client span must also exist locally, and belong to the same trace,
	// or the upstream leg is invisible on this side of the wire.
	var client sdktrace.ReadOnlySpan
	for _, s := range spans() {
		if s.SpanKind() == oteltrace.SpanKindClient {
			client = s
			break
		}
	}
	if client == nil {
		t.Fatalf("no client span was recorded for the upstream call; recorded %d spans", len(spans()))
	}
	if client.SpanContext().TraceID() != parent.SpanContext().TraceID() {
		t.Fatalf("client span trace id = %s, want %s", client.SpanContext().TraceID(), parent.SpanContext().TraceID())
	}
}

// TestStreamSendsTraceparentUpstream covers the other call shape. The two
// paths build their requests separately, so a fix applied to one of them
// only would leave every streamed call - the majority of real traffic -
// untraced, and this file's other test would not notice.
func TestStreamSendsTraceparentUpstream(t *testing.T) {
	withRecordedTracing(t)

	var gotTraceparent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent = r.Header.Get("traceparent")
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer server.Close()

	ctx, parent := otel.Tracer("test").Start(context.Background(), "caller")
	c := newTestClient(t, server.URL+"/v1", nil)
	stream, err := c.Stream(ctx, ChatOptions{Bearer: "b", Body: []byte(`{"model":"m","stream":true}`)})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for stream.Next() {
	}
	_ = stream.Close()
	parent.End()

	if gotTraceparent == "" {
		t.Fatal("upstream received no traceparent header on the streaming path")
	}
	if want := parent.SpanContext().TraceID().String(); !strings.Contains(gotTraceparent, want) {
		t.Fatalf("traceparent = %q, want it to carry trace id %s", gotTraceparent, want)
	}
}
