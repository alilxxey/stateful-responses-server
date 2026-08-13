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
// own main, can still reach it.
func (s *Server) AdminHandler() http.Handler {
	return obs.AdminHandler(s.deps.Readiness)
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
