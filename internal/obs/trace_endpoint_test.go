package obs

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	oteltrace "go.opentelemetry.io/otel/trace"
)

func TestNormalizeOTLPEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{"host only gains the signal path", "http://collector:4318", "http://collector:4318/v1/traces"},
		{"bare slash gains it too", "http://collector:4318/", "http://collector:4318/v1/traces"},
		{"an explicit path is left alone", "http://collector:4318/otlp/v1/traces", "http://collector:4318/otlp/v1/traces"},
		{"already correct stays put", "http://collector:4318/v1/traces", "http://collector:4318/v1/traces"},
		{"https is preserved", "https://collector:4318", "https://collector:4318/v1/traces"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeOTLPEndpoint(tc.in); got != tc.want {
				t.Fatalf("NormalizeOTLPEndpoint(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestSetupTracingDeliversToTheSignalPath is the test that would have caught
// the original defect, and the string comparisons above would not have: it
// asserts on where spans actually land, through a real exporter, rather than
// on what this package computes before handing the value over. The exporter
// treats a path-less endpoint URL as a request for "/", a collector answers
// 404 there, and the SDK reports that through the global error handler
// instead of the service's own logger - so the failure is completely silent
// from the outside, and only the delivered path distinguishes a working
// pipeline from a dead one.
func TestSetupTracingDeliversToTheSignalPath(t *testing.T) {
	paths := make(chan string, 4)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	prevProvider := otel.GetTracerProvider()
	prevPropagator := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevProvider)
		otel.SetTextMapPropagator(prevPropagator)
	})

	// Deliberately the shape an operator writes: scheme, host, port, no path.
	shutdown, err := SetupTracing(context.Background(), TracingOptions{
		Enabled:     true,
		Endpoint:    collector.URL,
		SampleRatio: 1,
		ServiceName: "test",
		Version:     "test",
	})
	if err != nil {
		t.Fatalf("SetupTracing: %v", err)
	}

	_, span := Tracer().Start(context.Background(), "probe", oteltrace.WithSpanKind(oteltrace.SpanKindServer))
	span.End()

	// Shutdown flushes the batcher, so the span is delivered before the
	// assertion rather than at whatever moment the batch timer next fires.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Fatalf("tracing shutdown: %v", err)
	}

	select {
	case got := <-paths:
		if got != "/v1/traces" {
			t.Fatalf("spans were delivered to %q, want \"/v1/traces\": a collector answers 404 anywhere else and the whole pipeline goes silent", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the collector received no export at all")
	}
}
