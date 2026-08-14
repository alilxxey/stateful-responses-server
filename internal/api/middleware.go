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
				// rec is recover()'s own `any`, not an error: net/http panics
				// with this exact sentinel value, so a plain comparison is
				// what actually matches it, and errors.Is is not even
				// type-applicable to an any.
				if rec == http.ErrAbortHandler { //nolint:errorlint // any, not error; see comment above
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
			state := &requestState{}
			r = r.WithContext(withRequestState(obs.WithLogger(r.Context(), reqLog), state))

			defer func() {
				// Sealing first, before anything else in this func, keeps the
				// window in which a marker call from some other goroutine could
				// still land in state as small as the deferred func's own first
				// line: everything below reads a state that cannot change again.
				state.seal()

				status := rec.statusOr(http.StatusOK)
				endpoint := routePattern(r)
				elapsed := time.Since(start)

				obs.RequestsTotal.WithLabelValues(endpoint, strconv.Itoa(status), storeLabel(r)).Inc()
				if !rec.firstByte.IsZero() {
					obs.TTFBSeconds.WithLabelValues(endpoint, streamingLabel(r)).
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
// metric label cardinality. The method half is bounded the same way,
// through obs.BoundedHTTPMethod: this middleware runs before authentication,
// so an arbitrary token on a raw socket must not be able to mint a series
// of its own here either.
func routePattern(r *http.Request) string {
	method := obs.BoundedHTTPMethod(r.Method)
	if rctx := chi.RouteContext(r.Context()); rctx != nil {
		if pattern := rctx.RoutePattern(); pattern != "" {
			return method + " " + pattern
		}
	}
	return method + " other"
}

// storeLabel reports whether the caller asked for a stateful turn. It
// trusts the request state a handler filled in while parsing the body
// over anything this middleware could read for itself, since the body is
// the handler's alone to consume. The query string is a fallback only for
// GET routes: those carry no body at all, so the query is the only place
// such a route could ever have put the answer, unlike a POST route, where
// a stray "?store=" on the URL is not the same claim as the body actually
// making it and must not override an unset state with a guess.
func storeLabel(r *http.Request) string {
	if st := requestStateFrom(r.Context()); st != nil {
		if store, ok := st.storeSnapshot(); ok {
			return obs.BoolLabel(store)
		}
	}
	if r.Method != http.MethodGet {
		return obs.Unset
	}
	switch r.URL.Query().Get("store") {
	case "true":
		return obs.BoolLabel(true)
	case "false":
		return obs.BoolLabel(false)
	default:
		return obs.Unset
	}
}

// streamingLabel reports whether the handler served this request as an SSE
// stream, mirroring storeLabel's three-state shape: "true"/"false" once a
// handler has determined it, "unset" for a request whose handler never got
// that far — an authentication failure or a validation error ahead of the
// body field that would have supplied the answer, for instance — and the
// query string only as a fallback for a request whose context never
// carried a state at all, for example a handler exercised outside the full
// middleware chain.
func streamingLabel(r *http.Request) string {
	if st := requestStateFrom(r.Context()); st != nil {
		if streaming, ok := st.streamingSnapshot(); ok {
			return obs.BoolLabel(streaming)
		}
		return obs.Unset
	}
	return obs.BoolLabel(r.URL.Query().Get("stream") == "true")
}
