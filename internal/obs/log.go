// Package obs owns metrics, traces, logs and the admin listener that carries
// them alongside the health probes.
package obs

import (
	"context"
	"io"
	"log/slog"
)

const (
	LogFormatJSON = "json"
	LogFormatText = "text"
)

// NewLogger builds the process logger. Structured JSON is the default because
// the log is consumed by a collector, not by a human tailing a terminal.
func NewLogger(w io.Writer, level slog.Level, format string, attrs ...slog.Attr) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}

	var handler slog.Handler
	if format == LogFormatText {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = slog.NewJSONHandler(w, opts)
	}
	if len(attrs) > 0 {
		handler = handler.WithAttrs(attrs)
	}
	return slog.New(handler)
}

type loggerKey struct{}

// WithLogger stores a request-scoped logger on the context.
func WithLogger(ctx context.Context, log *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, log)
}

// LoggerFrom returns the request-scoped logger, falling back to the default one.
func LoggerFrom(ctx context.Context) *slog.Logger {
	if log, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && log != nil {
		return log
	}
	return slog.Default()
}
