package obs

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/stateful-responses/stateful-responses-server"

type TracingOptions struct {
	Enabled     bool
	Endpoint    string
	SampleRatio float64
	ServiceName string
	Version     string
}

// ShutdownFunc flushes and releases telemetry pipelines.
type ShutdownFunc func(context.Context) error

// SetupTracing installs the global propagators always and a real exporter only
// when tracing is enabled, so an unconfigured deployment pays nothing.
func SetupTracing(ctx context.Context, opts TracingOptions) (ShutdownFunc, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if !opts.Enabled {
		return func(context.Context) error { return nil }, nil
	}

	exporterOpts := []otlptracehttp.Option{}
	if opts.Endpoint != "" {
		exporterOpts = append(exporterOpts, otlptracehttp.WithEndpointURL(NormalizeOTLPEndpoint(opts.Endpoint)))
	}

	exporter, err := otlptracehttp.New(ctx, exporterOpts...)
	if err != nil {
		return nil, fmt.Errorf("otlp trace exporter: %w", err)
	}

	// NewSchemaless avoids a schema-url merge conflict with whatever semantic
	// convention version the collector expects.
	res := resource.NewSchemaless(
		attribute.String("service.name", opts.ServiceName),
		attribute.String("service.version", opts.Version),
	)

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(opts.SampleRatio))),
	)
	otel.SetTracerProvider(provider)

	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return provider.Shutdown(ctx)
	}, nil
}

// otlpTracesPath is where an OTLP/HTTP collector listens for spans.
const otlpTracesPath = "/v1/traces"

// NormalizeOTLPEndpoint fills in the signal path when the configured
// endpoint carries only a host.
//
// WithEndpointURL takes the URL apart and uses its path verbatim; a URL
// written the way a collector's address is usually written - scheme, host
// and port, no path - therefore leaves the path empty and the exporter
// POSTs spans to "/". A collector answers 404 there, and the SDK reports
// that failure through the global error handler rather than the service's
// own logger, so the whole pipeline goes quiet: configuration looks right,
// the collector is reachable, nothing is logged, and no span ever arrives.
// Appending the default path here makes the natural way to write the
// endpoint the working one, and leaves an endpoint that already names a
// path alone for collectors mounted somewhere else.
func NormalizeOTLPEndpoint(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		// Not this function's error to report: the exporter parses the same
		// string moments later and fails there, with its own message.
		return endpoint
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = otlpTracesPath
	}
	return u.String()
}

// Tracer returns the process tracer.
func Tracer() trace.Tracer { return otel.Tracer(tracerName) }
