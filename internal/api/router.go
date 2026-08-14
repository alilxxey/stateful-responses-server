// Package api is the HTTP layer: routing, validation and the SSE emitter. It is
// the only package that knows the wire format.
package api

import (
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/sealed"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// StoreHandle is a store.Store that can be swapped in after construction.
// cmd/server's own startup keeps trying a configured-but-unreachable
// Postgres in the background; the moment that retry succeeds it publishes
// the new store here, through the same handle the readiness probe already
// reads, so a recovered database reaches every request handler without a
// pod restart and readiness never reports healthy while the API layer is
// still store-less. A bare store.Store field could not do either: nothing
// could safely replace it after Deps was built, and it would leave the
// readiness probe and the request path each trusting their own copy of
// "is it up yet" instead of one shared answer.
//
// Get is the only way any code may learn the current store; (*Server).store
// is the one place in this package that calls it. A *StoreHandle carries no
// store.Store methods of its own, so a caller cannot accidentally treat
// Deps.Store as a store.Store and skip that check - the type itself refuses
// to compile that mistake, which is as close to structural enforcement as a
// field callers outside this package must still be able to set can get.
type StoreHandle struct {
	mu sync.RWMutex
	s  store.Store
}

// Get returns the current store, or nil if none has been published yet: no
// database was ever configured, or one was configured but has not finished
// connecting. A nil *StoreHandle (a Deps built without setting Store at
// all) also returns nil rather than panicking, so a caller that never
// wired persistence at all still gets a truthful "not available" instead
// of a crash.
func (h *StoreHandle) Get() store.Store {
	if h == nil {
		return nil
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.s
}

// Set publishes s as the current store, replacing whatever this handle held
// before. Called once from the synchronous startup path when the first
// connection attempt succeeds, or once by the background retry loop on
// whichever attempt finally does.
func (h *StoreHandle) Set(s store.Store) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.s = s
}

type Deps struct {
	Logger *slog.Logger
	Auth   auth.Authenticator
	// Store is nil when no database is configured at all. Only the
	// store:false path works in that case, which is deliberate: losing
	// Postgres must not take the stateless path down with it. When a
	// database IS configured, Store is never nil, but Store.Get() can
	// still return nil while the initial connection or a background
	// reconnect is still in flight; see StoreHandle's own doc comment.
	Store    *StoreHandle
	Upstream *upstream.Client
	Streams  *StreamGate
	// Readiness is what AdminHandler serves at /readyz and what BeginShutdown
	// flips unhealthy. Left nil, New builds a private one: every existing
	// caller that never wires this - every test in this package included -
	// keeps working exactly as before, since nothing about request handling
	// depends on it, only BeginShutdown and AdminHandler do. cmd/server
	// supplies its own, built before Postgres connects, so a background
	// store's own check (attachStore's own doc comment) publishes into the
	// same object AdminHandler answers from - not a second one this package
	// would otherwise have to build independently and keep in step.
	Readiness *obs.Readiness
	// Sealer is nil when no reasoning seal key is configured, which turns
	// sealed reasoning off end to end: include: ["reasoning.encrypted_content"]
	// is still accepted, it simply never produces an encrypted_content
	// field, and an echoed token never opens (see internal/sealed).
	Sealer *sealed.Sealer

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
	// Compress selects whether a prefix blob is written zstd-compressed.
	// DecompressBlob reads either shape regardless of this setting, so
	// flipping it on a running deployment is safe: only new writes change.
	Compress bool
}

type Server struct {
	deps Deps
	log  *slog.Logger
	// persist tracks detached persistence goroutines (see persist_tracker.go)
	// so shutdown can wait for them; a plain zero value is already usable,
	// there is nothing for New to default.
	persist *persistTracker
	// shuttingDown gates createResponse (see shutdown.go): false, its zero
	// value, is what every existing construction of a *Server - production
	// and every test alike - must start as, since that is the only state in
	// which this server has ever been able to accept a request. Only
	// BeginShutdown ever sets it, and only ever to true, permanently, for
	// the rest of this Server's life.
	shuttingDown atomic.Bool
}

// defaultMaxChainDepth, defaultMaxHistoryItems and defaultPrefixWalkDepth
// mirror internal/config's own production defaults. cmd/server always
// supplies a real value from Config, so these only ever matter to a caller
// that builds a Server directly - a test, or a future embedder - and exist
// so a Deps left at its zero value degrades to a generous, working bound
// instead of a walk depth that hard-fails every prefix lookup or an item
// ceiling that rejects every non-empty history.
const (
	defaultMaxChainDepth   = 256
	defaultMaxHistoryItems = 4096
	defaultPrefixWalkDepth = 10
)

func New(deps Deps) *Server {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.Streams == nil {
		deps.Streams = NewStreamGate(0)
	}
	if deps.MaxChainDepth <= 0 {
		deps.MaxChainDepth = defaultMaxChainDepth
	}
	if deps.MaxHistoryItems <= 0 {
		deps.MaxHistoryItems = defaultMaxHistoryItems
	}
	if deps.PrefixWalkDepth <= 0 {
		deps.PrefixWalkDepth = defaultPrefixWalkDepth
	}
	if deps.Readiness == nil {
		deps.Readiness = obs.NewReadiness()
	}
	return &Server{deps: deps, log: deps.Logger, persist: &persistTracker{}}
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
	// tracing needs accessLog's response recorder to read a status, and needs
	// to stay outside recoverer so a recovered panic's 500 lands on the span;
	// see its own doc comment.
	r.Use(tracing)
	r.Use(recoverer(s.log))

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) { writeNotFound(w) })
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) { writeMethodNotAllowed(w) })

	r.Route("/v1", func(r chi.Router) {
		r.Route("/responses", func(r chi.Router) {
			// Neither route is wrapped in s.deps.Streams.Middleware: both serve a
			// mix of streaming and non-streaming traffic, and whether a given
			// call streams is only known after its own body is decoded (create)
			// or its own query is read (a future resume on GET) - a route-level
			// middleware runs before either exists, so it cannot tell which
			// shape it is guarding and ends up gating the wrong one. The gate is
			// acquired inside each handler instead, on exactly the branch that
			// actually opens a stream: see createResponse's own streaming
			// branch. GET does not acquire at all yet, since it only ever
			// answers 501 today; it must start acquiring, conditionally, the
			// moment retrieve gains a real resume body.
			r.Post("/", s.createResponse)
			r.Get("/{response_id}", s.getResponse)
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
