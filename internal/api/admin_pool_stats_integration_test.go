//go:build integration

// This file proves obs.AdminHandler's own prePublish hook, wired at
// (*Server).AdminHandler, actually reaches a real Postgres pool: the
// mechanism that turns PublishPoolStats' own "meant to be called on every
// metrics scrape" doc comment into something a running deployment's
// /metrics endpoint really does. internal/store's own
// TestPublishPoolStatsUpdatesGauges already proves PublishPoolStats itself
// sets the gauges correctly from a pool's Stat(); what only a test built on
// a real *Server's real AdminHandler route can prove is that anything in
// this binary still calls it.
package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// TestAdminHandlerPublishesPoolStatsOnScrape drives a real GET /metrics
// through (*Server).AdminHandler against a real Postgres pool and reads the
// registry back afterward, rather than parsing the HTTP response body: the
// gauges PublishPoolStats sets are stateful, so whatever the scrape's own
// prePublish hook just wrote is exactly what a direct Gather immediately
// after still reads.
func TestAdminHandlerPublishesPoolStatsOnScrape(t *testing.T) {
	db := testpg.Open(t)
	s := newIntegrationServer(t, db.Store, nil)

	// Real traffic through the pool first, so this is not merely proving
	// the gauges exist but that they reflect a pool that has actually done
	// something.
	if err := db.Store.Ping(context.Background()); err != nil {
		t.Fatalf("warm the pool: %v", err)
	}

	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want %d", rec.Code, http.StatusOK)
	}

	families, err := obs.Registry.Gather()
	if err != nil {
		t.Fatalf("Registry.Gather(): %v", err)
	}
	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, f := range families {
		byName[f.GetName()] = f
	}

	connFamily := byName[obs.Namespace+"_db_pool_connections"]
	if connFamily == nil || len(connFamily.GetMetric()) == 0 {
		t.Fatal("db_pool_connections is absent from the scrape, want it published by the /metrics handler's own prePublish hook")
	}

	maxFamily := byName[obs.Namespace+"_db_pool_max_connections"]
	if maxFamily == nil || len(maxFamily.GetMetric()) == 0 {
		t.Fatal("db_pool_max_connections is absent from the scrape")
	}
	gotMax := maxFamily.GetMetric()[0].GetGauge().GetValue()
	wantMax := float64(db.Store.Pool().Config().MaxConns)
	if gotMax != wantMax {
		t.Fatalf("db_pool_max_connections = %v, want %v (the pool's own configured ceiling, not a stale or false 0)", gotMax, wantMax)
	}
}

// TestAdminHandlerSkipsPoolStatsWithoutAStore proves the prePublish hook is
// safe, not merely present, when no store was ever configured: a
// store:false-only deployment's Deps.Store.Get() returns nil, and a hook
// that dereferenced it unconditionally would panic every scrape rather than
// just leaving the pool gauges unpublished.
func TestAdminHandlerSkipsPoolStatsWithoutAStore(t *testing.T) {
	s := newIntegrationServer(t, nil, nil)

	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want %d", rec.Code, http.StatusOK)
	}
}
