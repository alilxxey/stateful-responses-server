package obs

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Check reports whether a dependency is usable right now.
type Check func(context.Context) error

// Readiness gates /readyz. The flag flips to false the instant a shutdown
// starts, before any connection is refused, so the load balancer stops sending
// new work while in-flight streams finish.
type Readiness struct {
	ready   atomic.Bool
	timeout time.Duration

	mu     sync.RWMutex
	checks map[string]Check
	order  []string
}

func NewReadiness() *Readiness {
	return &Readiness{
		timeout: 2 * time.Second,
		checks:  map[string]Check{},
	}
}

func (r *Readiness) Set(ready bool) { r.ready.Store(ready) }

func (r *Readiness) Ready() bool { return r.ready.Load() }

// AddCheck registers a dependency probe. Only dependencies whose loss makes the
// pod useless belong here: the optional cache does not.
func (r *Readiness) AddCheck(name string, check Check) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.checks[name]; !exists {
		r.order = append(r.order, name)
		sort.Strings(r.order)
	}
	r.checks[name] = check
}

// HasCheck reports whether a dependency probe named name is currently
// registered. It exists for a test that needs to prove a specific check
// was actually wired at its real construction call site, a fact calling
// the check's own function directly cannot establish: a function that
// behaves correctly whenever it runs says nothing about whether the one
// line that runs it is still there.
func (r *Readiness) HasCheck(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.checks[name]
	return ok
}

func (r *Readiness) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")

	if !r.ready.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintln(w, "not ready")
		return
	}

	ctx, cancel := context.WithTimeout(req.Context(), r.timeout)
	defer cancel()

	r.mu.RLock()
	names := append([]string(nil), r.order...)
	checks := make([]Check, 0, len(names))
	for _, name := range names {
		checks = append(checks, r.checks[name])
	}
	r.mu.RUnlock()

	for i, check := range checks {
		if err := check(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, "not ready: %s: %v\n", names[i], err)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintln(w, "ready")
}

// AdminHandler serves metrics and probes on their own listener. prePublish,
// when non-nil, runs immediately before every /metrics scrape is served:
// the hook a caller whose own gauges are pull-based snapshots of live state
// - a connection pool's current stats, say - needs to refresh them right
// before Gather reads the registry, rather than only whenever some other
// event happened to touch them last. A nil prePublish is a caller with
// nothing that needs refreshing this way; it costs nothing beyond one nil
// check per scrape.
func AdminHandler(ready *Readiness, prePublish func()) http.Handler {
	mux := http.NewServeMux()

	metricsHandler := promhttp.HandlerFor(Registry, promhttp.HandlerOpts{
		Registry:          Registry,
		ErrorHandling:     promhttp.ContinueOnError,
		EnableOpenMetrics: true,
	})
	mux.Handle("GET /metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if prePublish != nil {
			prePublish()
		}
		metricsHandler.ServeHTTP(w, r)
	}))

	// Liveness answers as long as the process can schedule a goroutine.
	// Dependency state belongs to readiness, never here.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})

	mux.Handle("GET /readyz", ready)

	return mux
}
