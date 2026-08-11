package api

import (
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

const requestIDHeader = "X-Request-Id"

type requestIDKey struct{}

// RequestIDFrom returns the id assigned to the request.
func RequestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(requestIDHeader)
		if id == "" || len(id) > 128 {
			id = "req_" + ulid.Make().String()
		}
		w.Header().Set(requestIDHeader, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

// recoverer converts a panic into a generic 500. It never echoes the panic
// value: those routinely carry request payload fragments.
func recoverer(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}

				log.LogAttrs(r.Context(), slog.LevelError, "panic recovered",
					slog.String("request_id", RequestIDFrom(r.Context())),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Any("panic", rec),
					slog.String("stack", string(debug.Stack())),
				)

				if rw, ok := w.(*responseRecorder); ok && rw.wrote {
					// The response already started, most likely mid-stream.
					// Cutting the connection is the only honest signal left.
					panic(http.ErrAbortHandler)
				}
				writeInternal(w)
			}()

			next.ServeHTTP(w, r)
		})
	}
}

// responseRecorder captures status and size. Unwrap keeps
// http.NewResponseController able to reach the real writer, without which SSE
// flushing silently stops working.
type responseRecorder struct {
	http.ResponseWriter
	status    int
	bytes     int64
	wrote     bool
	firstByte time.Time
}

func (w *responseRecorder) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.status = status
	w.wrote = true
	w.firstByte = time.Now()
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseRecorder) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += int64(n)
	return n, err
}

func (w *responseRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *responseRecorder) statusOr(def int) int {
	if w.status == 0 {
		return def
	}
	return w.status
}

func accessLog(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &responseRecorder{ResponseWriter: w}

			reqLog := log.With(slog.String("request_id", RequestIDFrom(r.Context())))
			r = r.WithContext(obs.WithLogger(r.Context(), reqLog))

			defer func() {
				status := rec.statusOr(http.StatusOK)
				endpoint := routePattern(r)
				elapsed := time.Since(start)

				obs.RequestsTotal.WithLabelValues(endpoint, strconv.Itoa(status), storeLabel(r)).Inc()
				if !rec.firstByte.IsZero() {
					obs.TTFBSeconds.WithLabelValues(endpoint, obs.BoolLabel(isStreamingRequest(r))).
						Observe(rec.firstByte.Sub(start).Seconds())
				}

				level := slog.LevelInfo
				switch {
				case status >= 500:
					level = slog.LevelError
				case status >= 400:
					level = slog.LevelWarn
				}

				reqLog.LogAttrs(r.Context(), level, "request",
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.String("endpoint", endpoint),
					slog.Int("status", status),
					slog.Int64("bytes", rec.bytes),
					slog.Float64("duration_ms", float64(elapsed.Microseconds())/1000),
				)
			}()

			next.ServeHTTP(rec, r)
		})
	}
}

// routePattern prefers the chi pattern so path parameters do not explode the
// metric label cardinality.
func routePattern(r *http.Request) string {
	if rctx := chi.RouteContext(r.Context()); rctx != nil {
		if pattern := rctx.RoutePattern(); pattern != "" {
			return r.Method + " " + pattern
		}
	}
	return r.Method + " other"
}

// storeLabel reports whether the caller asked for a stateful turn. It is read
// from the query string only; the body is the handler's to parse.
func storeLabel(r *http.Request) string {
	switch r.URL.Query().Get("store") {
	case "false":
		return "false"
	case "true":
		return "true"
	default:
		return "unset"
	}
}

func isStreamingRequest(r *http.Request) bool {
	return r.URL.Query().Get("stream") == "true"
}
