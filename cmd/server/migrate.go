package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
	"github.com/stateful-responses/stateful-responses-server/migrations"
)

// migrateUsage lists the subcommands the chart's migration hook may pass as args.
const migrateUsage = "usage: stateful-responses-server migrate {up|up-by-one|down|status|version}"

// runMigrate applies the embedded schema. It deliberately avoids config.Load:
// the migration Job has no upstream to talk to, so requiring a valid upstream
// URL here would fail a deployment for a reason unrelated to the schema.
func runMigrate(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(migrateUsage)
	}
	switch args[0] {
	case "up", "up-by-one", "down", "status", "version":
	default:
		return fmt.Errorf("unknown migrate subcommand %q: %s", args[0], migrateUsage)
	}

	dsn := os.Getenv(config.EnvPrefix + "POSTGRES_DSN")
	if dsn == "" {
		return fmt.Errorf("%sPOSTGRES_DSN is required to run migrations", config.EnvPrefix)
	}

	goose.SetBaseFS(migrations.FS)
	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("postgres"); err != nil {
		return fmt.Errorf("goose dialect: %w", err)
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	// A migration Job starts at the same moment as the database it targets may
	// still be accepting its first connections, so a short retry beats a
	// CrashLoopBackOff that an operator has to watch.
	if err := waitForDatabase(ctx, db, 60*time.Second); err != nil {
		return err
	}

	switch args[0] {
	case "up":
		err = goose.UpContext(ctx, db, migrations.Dir)
	case "up-by-one":
		err = goose.UpByOneContext(ctx, db, migrations.Dir)
	case "down":
		err = goose.DownContext(ctx, db, migrations.Dir)
	case "status":
		goose.SetLogger(stdLogger{})
		err = goose.StatusContext(ctx, db, migrations.Dir)
	case "version":
		var version int64
		if version, err = goose.GetDBVersionContext(ctx, db); err == nil {
			fmt.Fprintf(os.Stdout, "%d\n", version)
		}
	}
	if err != nil {
		return fmt.Errorf("migrate %s: %w", args[0], err)
	}

	if args[0] != "status" && args[0] != "version" {
		version, verr := goose.GetDBVersionContext(ctx, db)
		if verr != nil {
			return fmt.Errorf("read schema version: %w", verr)
		}
		slog.Info("migrations applied", slog.String("command", args[0]), slog.Int64("version", version))
	}
	return nil
}

func waitForDatabase(ctx context.Context, db *sql.DB, budget time.Duration) error {
	deadline := time.Now().Add(budget)
	var last error
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		last = db.PingContext(pingCtx)
		cancel()
		if last == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("database unreachable after %s: %w", budget, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// stdLogger routes goose's own output to stdout, which is what makes
// "migrate status" readable in a Job log.
type stdLogger struct{}

func (stdLogger) Printf(format string, v ...any) { fmt.Fprintf(os.Stdout, format, v...) }

func (stdLogger) Fatalf(format string, v ...any) {
	fmt.Fprintf(os.Stderr, format, v...)
	os.Exit(1)
}
