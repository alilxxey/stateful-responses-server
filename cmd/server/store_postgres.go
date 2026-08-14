package main

import (
	"context"

	"github.com/alilxxey/stateful-responses-server/internal/config"
	"github.com/alilxxey/stateful-responses-server/internal/store"
)

// The backend is linked here rather than in main so the store package never
// imports the configuration loader: a test opens a database with just a DSN.
func init() {
	openStore = func(ctx context.Context, opts config.Postgres) (store.Store, error) {
		return store.OpenPostgres(ctx, store.PostgresOptions{
			DSN: opts.DSN, MaxConns: opts.MaxConns,
			MinConns: opts.MinConns, StatementTimeout: opts.StatementTimeout,
		})
	}
}
