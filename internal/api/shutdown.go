package api

import (
	"net/http"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// BeginShutdown marks this server as no longer accepting new work. Every
// later call into createResponse is refused immediately by shutdownGate
// below, and Deps.Readiness flips unhealthy so a load balancer stops
// routing here. Neither effect waits on anything: a stream already in
// flight when this runs is untouched by it and keeps running exactly as it
// would otherwise - draining those, and bounding how long that drain waits,
// is StreamGate.Drain and DrainPersistence's own job, called separately by
// whoever orchestrates shutdown (cmd/server's own run). Calling this more
// than once is safe; only the first call changes anything.
func (s *Server) BeginShutdown() {
	s.shuttingDown.Store(true)
	s.deps.Readiness.Set(false)
}

// AdminHandler serves this server's own health, readiness and metrics
// endpoints - the same drain-aware /readyz a real deployment's admin
// listener answers, reading the exact Deps.Readiness BeginShutdown flips -
// so a caller driving a *Server directly, rather than through cmd/server's
// own main, can still reach it. Metrics scrapes refresh the connection-pool
// gauges first, through publishPoolStats, so they read the pool's live
// state rather than whatever it happened to be at the last touch.
func (s *Server) AdminHandler() http.Handler {
	return obs.AdminHandler(s.deps.Readiness, s.publishPoolStats)
}

// poolStatsPublisher is implemented by any store.Store backend that can
// report its own connection-pool gauges; *store.Postgres is the only one
// today; a store:false-only deployment, or one still mid-(re)connect, has
// no store.Store at all (Deps.Store.Get() returns nil) and nothing to
// publish. An interface local to this package, rather than a method added
// to store.Store itself, is deliberate: pool statistics are a Postgres
// concept, not something every backend that interface could ever hold
// (a test double among them) need carry a stub implementation of.
type poolStatsPublisher interface {
	PublishPoolStats()
}

// publishPoolStats refreshes db_pool_connections and db_pool_max_connections
// from whichever store is live right now - obs.AdminHandler's own prePublish
// hook calls this immediately before every /metrics scrape is served, which
// is what PublishPoolStats' own doc comment on internal/store.Postgres
// already promises ("pull-based and cheap, meant to be called on every
// metrics scrape") but nothing in this tree actually did until this call
// site existed.
func (s *Server) publishPoolStats() {
	st := s.deps.Store.Get()
	if st == nil {
		return
	}
	if p, ok := st.(poolStatsPublisher); ok {
		p.PublishPoolStats()
	}
}

// shutdownGate refuses a request that arrives once BeginShutdown has run,
// with one clean, well-formed error, rather than admitting it into a stream
// or a detached persistence write this process no longer promises to
// finish. Admitting it anyway would only move the failure later: either it
// finishes before the drain deadline, in which case refusing it up front
// cost the caller nothing it would not have paid some other way, or it does
// not, in which case it becomes exactly the abandoned, silently-truncated
// work this whole mechanism exists to prevent. It is checked first in
// createResponse, ahead of authentication and body decoding, since none of
// that work should run at all for a request this pod is about to refuse.
func (s *Server) shutdownGate(w http.ResponseWriter) bool {
	if !s.shuttingDown.Load() {
		return true
	}
	writeShuttingDown(w)
	return false
}
