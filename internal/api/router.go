// Package api is the HTTP layer: routing, validation and the SSE emitter. It is
// the only package that knows the wire format.
package api

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/cache"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

type Deps struct {
	Logger *slog.Logger
	Auth   auth.Authenticator
	// Store is nil when no database is configured. Only the store:false path
	// works in that case, which is deliberate: losing Postgres must not take the
	// stateless path down with it.
	Store store.Store
	// Cache is nil when Redis is not configured.
	Cache    *cache.Cache
	Upstream *upstream.Client
	Streams  *StreamGate

	MaxRequestBytes int64
	// SnapshotInterval is the number of turns between full prefix snapshots.
	SnapshotInterval int
	// MaxChainDepth bounds how far previous_response_id is followed so a
	// branch or a cycle costs a bounded number of queries.
	MaxChainDepth int
	// MaxHistoryItems bounds how many items a from-items history rebuild is
	// allowed to collect, so a conversation with an unbounded number of
	// turns costs a bounded number of rows instead of however many the
	// whole chain actually has.
	MaxHistoryItems int
	// PrefixWalkDepth bounds how many hops a prefix-chain walk follows
	// looking for the nearest snapshot before giving up on the fast path
	// and falling back to a from-items rebuild.
	PrefixWalkDepth int
}

type Server struct {
	deps Deps
	log  *slog.Logger
}

func New(deps Deps) *Server {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.Streams == nil {
		deps.Streams = NewStreamGate(0)
	}
	return &Server{deps: deps, log: deps.Logger}
}

// Handler builds the public router. Health and metrics live on the admin
// listener instead, so nothing that reveals internals is reachable from the
// same port as the API.
func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()

	r.Use(requestID)
	// accessLog wraps the writer, so it has to sit outside the recoverer: the
	// recoverer needs that wrapper to tell "panicked before the response
	// started" from "panicked mid-stream", and the two cases end differently.
	r.Use(accessLog(s.log))
	r.Use(recoverer(s.log))

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) { writeNotFound(w) })
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) { writeMethodNotAllowed(w) })

	r.Route("/v1", func(r chi.Router) {
		r.Route("/responses", func(r chi.Router) {
			// Creation and resumption are the two routes that can hold a stream
			// open, so they are the two the concurrency limiter guards.
			r.With(s.deps.Streams.Middleware).Post("/", s.createResponse)
			r.With(s.deps.Streams.Middleware).Get("/{response_id}", s.getResponse)
			r.Delete("/{response_id}", s.deleteResponse)
			r.Get("/{response_id}/input_items", s.listInputItems)
			r.Post("/{response_id}/cancel", s.cancelResponse)
		})

		r.Route("/conversations", func(r chi.Router) {
			r.Post("/", s.createConversation)
			r.Get("/{conversation_id}", s.getConversation)
			// The contract updates a conversation with POST, not PATCH.
			r.Post("/{conversation_id}", s.updateConversation)
			r.Delete("/{conversation_id}", s.deleteConversation)

			r.Get("/{conversation_id}/items", s.listConversationItems)
			r.Post("/{conversation_id}/items", s.createConversationItems)
			r.Get("/{conversation_id}/items/{item_id}", s.getConversationItem)
			r.Delete("/{conversation_id}/items/{item_id}", s.deleteConversationItem)
		})
	})

	return r
}

// Streams exposes the concurrency gate so shutdown can drain live streams.
func (s *Server) Streams() *StreamGate { return s.deps.Streams }

// NewEmitterFor prepares an SSE emitter bound to this request.
func (s *Server) NewEmitterFor(w http.ResponseWriter, writeTimeout time.Duration) *Emitter {
	e := NewEmitter(w, s.log)
	if writeTimeout > 0 {
		e.WriteTimeout = writeTimeout
	}
	return e
}
