package api

import (
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// tracing opens one server span per request and closes it when the handler
// returns - which, on the streaming path, is when the last event has been
// written, not when the first one has, so a stream's span covers the whole
// stream rather than its opening.
//
// It sits between accessLog and recoverer on purpose. Outside accessLog it
// could not read the status, since accessLog is what wraps the writer in the
// recorder that records one; outside recoverer it would see a panicking
// handler unwind past it and would have to reconstruct what recoverer already
// decided to send. Between the two, a panic is turned into its 500 by
// recoverer first, and this span records that 500 like any other.
//
// The span is started before routing resolves, so its name is fixed up in the
// deferred func from the same bounded route pattern the metrics use. A span
// named from the raw path would carry a response id per name and turn every
// trace into its own operation in the backend's list.
func tracing(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := otel.GetTextMapPropagator().Extract(
			r.Context(),
			propagation.HeaderCarrier(r.Header),
		)

		// The method alone is the placeholder: the route is not known until
		// chi has matched it, and SetName below replaces this.
		ctx, span := obs.Tracer().Start(ctx, obs.BoundedHTTPMethod(r.Method),
			trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		r = r.WithContext(ctx)

		defer func() {
			if !span.IsRecording() {
				return
			}

			endpoint := routePattern(r)
			span.SetName(endpoint)

			status := http.StatusOK
			if rec, ok := w.(*responseRecorder); ok {
				status = rec.statusOr(http.StatusOK)
			}

			span.SetAttributes(
				attribute.String("http.request.method", obs.BoundedHTTPMethod(r.Method)),
				attribute.String("http.route", endpoint),
				attribute.Int("http.response.status_code", status),
				attribute.String("srs.request_id", RequestIDFrom(r.Context())),
				attribute.String("srs.store", storeLabel(r)),
			)

			// Only the server's own failures mark the span failed. A 4xx is
			// this service answering a malformed or unauthorised call
			// correctly, and a backend that colours those red buries the
			// failures worth looking at.
			if status >= http.StatusInternalServerError {
				span.SetStatus(codes.Error, http.StatusText(status))
			}
		}()

		next.ServeHTTP(w, r)
	})
}
