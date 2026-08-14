package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// recordSpans installs a real recording provider for one test and returns
// the spans it captured. The global provider is restored afterwards so tests
// that assume the default no-op provider keep seeing one.
func recordSpans(t *testing.T) func() []sdktrace.ReadOnlySpan {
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

	// GetSpans snapshots the exporter at the moment it is called, so the
	// snapshot has to be taken inside the closure. Returning
	// exporter.GetSpans().Snapshots directly binds a method value to the
	// empty snapshot taken here and hands every caller an eternally empty
	// list - which no positive assertion in this file would survive, but a
	// "no spans were recorded" one would pass vacuously.
	return func() []sdktrace.ReadOnlySpan { return exporter.GetSpans().Snapshots() }
}

// routerFor mounts handler on the same route shape the real router uses, so
// chi fills in a RoutePattern and the middleware under test sees what it
// would see in production. Building the pattern by hand instead would test
// the test's own idea of the route rather than the one chi resolves.
func routerFor(t *testing.T, pattern string, handler http.HandlerFunc) http.Handler {
	t.Helper()

	r := chi.NewRouter()
	r.Use(accessLog(slog.New(slog.NewTextHandler(io.Discard, nil))))
	r.Use(tracing)
	r.Get(pattern, handler)
	return r
}

func attrOf(t *testing.T, span sdktrace.ReadOnlySpan, key string) attribute.Value {
	t.Helper()

	for _, kv := range span.Attributes() {
		if string(kv.Key) == key {
			return kv.Value
		}
	}
	t.Fatalf("span %q carries no %q attribute; it has %v", span.Name(), key, span.Attributes())
	return attribute.Value{}
}

// TestTracingNamesSpanByRouteNotByPath is the cardinality guard. A span named
// from the raw path mints one operation name per response id, which turns a
// trace backend's operation list into an unusable stream of one-offs and
// makes "how slow is retrieve" unanswerable. The assertion is deliberately
// two-sided: the name must be the route, AND must not be the concrete path,
// so an implementation that happened to produce a string containing both
// still fails.
func TestTracingNamesSpanByRouteNotByPath(t *testing.T) {
	spans := recordSpans(t)

	handler := routerFor(t, "/v1/responses/{response_id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	const concretePath = "/v1/responses/resp_01ABCDEF0123456789"
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, concretePath, nil))

	got := spans()
	if len(got) != 1 {
		t.Fatalf("recorded %d spans, want exactly 1: one request must produce one server span", len(got))
	}

	const wantName = "GET /v1/responses/{response_id}"
	if got[0].Name() != wantName {
		t.Fatalf("span name = %q, want %q: the name must come from the bounded route pattern", got[0].Name(), wantName)
	}
	if route := attrOf(t, got[0], "http.route").AsString(); route != wantName {
		t.Fatalf("http.route = %q, want %q", route, wantName)
	}
	if got[0].SpanKind() != oteltrace.SpanKindServer {
		t.Fatalf("span kind = %v, want server", got[0].SpanKind())
	}
}

// TestTracingRecordsStatusAndMarksOnlyServerErrors pins the colouring rule.
// A 4xx is this service correctly refusing a bad call; marking it failed
// buries the 5xx that actually need looking at. Both halves are asserted
// from the same table so a change that reddens everything, or nothing,
// fails here rather than only being noticed on a dashboard.
func TestTracingRecordsStatusAndMarksOnlyServerErrors(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		wantError bool
	}{
		{"ok", http.StatusOK, false},
		{"client error stays unmarked", http.StatusBadRequest, false},
		{"not found stays unmarked", http.StatusNotFound, false},
		{"server error is marked", http.StatusInternalServerError, true},
		{"bad gateway is marked", http.StatusBadGateway, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spans := recordSpans(t)

			handler := routerFor(t, "/v1/responses", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			})
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/responses", nil))

			got := spans()
			if len(got) != 1 {
				t.Fatalf("recorded %d spans, want 1", len(got))
			}

			if code := attrOf(t, got[0], "http.response.status_code").AsInt64(); code != int64(tc.status) {
				t.Fatalf("http.response.status_code = %d, want %d", code, tc.status)
			}

			isError := got[0].Status().Code == codes.Error
			if isError != tc.wantError {
				t.Fatalf("span status error = %v, want %v (status %d)", isError, tc.wantError, tc.status)
			}
		})
	}
}

// TestTracingJoinsIncomingTraceContext proves the span is a continuation of
// the caller's trace rather than a new root. Without this a gateway shows up
// as an orphan in every distributed trace that passes through it, which is
// the one thing a gateway's traces exist to prevent.
func TestTracingJoinsIncomingTraceContext(t *testing.T) {
	spans := recordSpans(t)

	traceID, err := oteltrace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("building the fixture trace id: %v", err)
	}
	parentID, err := oteltrace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("building the fixture span id: %v", err)
	}

	handler := routerFor(t, "/v1/responses", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	req.Header.Set("traceparent", "00-"+traceID.String()+"-"+parentID.String()+"-01")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	got := spans()
	if len(got) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(got))
	}
	if got[0].SpanContext().TraceID() != traceID {
		t.Fatalf("trace id = %s, want %s: the incoming traceparent must be continued, not replaced", got[0].SpanContext().TraceID(), traceID)
	}
	if got[0].Parent().SpanID() != parentID {
		t.Fatalf("parent span id = %s, want %s", got[0].Parent().SpanID(), parentID)
	}
}

// TestTracingPutsSpanInHandlerContext is what makes every downstream span -
// the upstream call above all - a child rather than a sibling. A middleware
// that opened a span but forgot to pass its context on would satisfy every
// other test in this file and still produce flat, unconnected traces.
func TestTracingPutsSpanInHandlerContext(t *testing.T) {
	spans := recordSpans(t)

	var handlerSpan oteltrace.SpanContext
	handler := routerFor(t, "/v1/responses", func(w http.ResponseWriter, r *http.Request) {
		handlerSpan = oteltrace.SpanContextFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/responses", nil))

	if !handlerSpan.IsValid() {
		t.Fatal("the handler saw no span in its context: downstream spans would all be roots")
	}

	got := spans()
	if len(got) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(got))
	}
	if got[0].SpanContext().SpanID() != handlerSpan.SpanID() {
		t.Fatalf("handler context carries span %s, but the recorded span is %s", handlerSpan.SpanID(), got[0].SpanContext().SpanID())
	}
}

// TestTracingSpanOutlivesStreamingBody guards the streaming path: a span
// that ended when the handler first wrote would report a stream's duration
// as its time-to-first-event and hide everything after it. The handler here
// writes early and keeps writing, exactly as the SSE path does.
func TestTracingSpanOutlivesStreamingBody(t *testing.T) {
	spans := recordSpans(t)

	writes := 0
	handler := routerFor(t, "/v1/responses", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		for range 3 {
			if _, err := w.Write([]byte("event: chunk\n\n")); err != nil {
				return
			}
			writes++
			if len(spans()) != 0 {
				return
			}
		}
	})
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/responses", nil))

	if writes != 3 {
		t.Fatalf("handler wrote %d chunks, want 3: the span ended mid-stream, so the loop stopped early", writes)
	}
	if got := spans(); len(got) != 1 {
		t.Fatalf("recorded %d spans after the handler returned, want 1", len(got))
	}
}

// TestTracingIsInertWithoutAProvider covers the default deployment, where
// tracing is off and the global provider is the no-op one. The middleware
// must still serve the request untouched: an operator who never enabled
// tracing should not be able to tell it is compiled in.
func TestTracingIsInertWithoutAProvider(t *testing.T) {
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tracenoop.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	handler := routerFor(t, "/v1/responses", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/responses", nil))

	if rec.Code != http.StatusTeapot {
		t.Fatalf("status = %d, want %d: the middleware altered a response while tracing was disabled", rec.Code, http.StatusTeapot)
	}
}
