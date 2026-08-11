package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

func TestObserveMapsNoRowsToNotFound(t *testing.T) {
	err := observe("op", time.Now(), pgx.ErrNoRows)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("observe(pgx.ErrNoRows) = %v, want ErrNotFound", err)
	}
}

func TestObservePassesThroughOtherErrors(t *testing.T) {
	sentinel := errors.New("boom")
	err := observe("op", time.Now(), sentinel)
	if !errors.Is(err, sentinel) {
		t.Fatalf("observe(sentinel) = %v, want sentinel passed through", err)
	}
}

func TestObserveNilErrorReturnsNil(t *testing.T) {
	if err := observe("op", time.Now(), nil); err != nil {
		t.Fatalf("observe(nil) = %v, want nil", err)
	}
}

func TestAffectedZeroRowsReturnsNotFound(t *testing.T) {
	err := affected("op", time.Now(), 0, nil)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("affected(0 rows) = %v, want ErrNotFound", err)
	}
}

func TestAffectedNonZeroRowsReturnsNil(t *testing.T) {
	if err := affected("op", time.Now(), 1, nil); err != nil {
		t.Fatalf("affected(1 row) = %v, want nil", err)
	}
}

func TestAffectedPropagatesQueryErrorRegardlessOfRows(t *testing.T) {
	sentinel := errors.New("boom")
	err := affected("op", time.Now(), 5, sentinel)
	if !errors.Is(err, sentinel) {
		t.Fatalf("affected(err) = %v, want sentinel regardless of a nonzero row count", err)
	}
}

func TestAffectedMapsNoRowsErrorToNotFoundEvenWithRows(t *testing.T) {
	// A driver never reports both rows and pgx.ErrNoRows in practice, but the
	// error check must still win over the row count.
	err := affected("op", time.Now(), 1, pgx.ErrNoRows)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("affected(pgx.ErrNoRows) = %v, want ErrNotFound", err)
	}
}

func TestDefaultObjectNormalizesNil(t *testing.T) {
	got := defaultObject(nil)
	if string(got) != "{}" {
		t.Fatalf("defaultObject(nil) = %q, want {}", got)
	}
}

func TestDefaultObjectNormalizesEmpty(t *testing.T) {
	got := defaultObject(json.RawMessage{})
	if string(got) != "{}" {
		t.Fatalf("defaultObject(empty) = %q, want {}", got)
	}
}

func TestDefaultObjectPassesThroughNonEmpty(t *testing.T) {
	raw := json.RawMessage(`{"a":1}`)
	got := defaultObject(raw)
	if string(got) != `{"a":1}` {
		t.Fatalf("defaultObject(non-empty) = %q, want passthrough", got)
	}
}

func TestTimePtrZeroIsNil(t *testing.T) {
	if got := timePtr(time.Time{}); got != nil {
		t.Fatalf("timePtr(zero) = %v, want nil", got)
	}
}

func TestTimePtrNonZeroRoundTrips(t *testing.T) {
	want := time.Date(2026, 8, 11, 12, 0, 0, 0, time.UTC)
	got := timePtr(want)
	if got == nil || !got.Equal(want) {
		t.Fatalf("timePtr(%v) = %v, want a pointer to the same instant", want, got)
	}
}

func TestResponseFromRowDefaultsOnlyMetadata(t *testing.T) {
	convID := "conv_1"
	row := sqlcgen.Response{
		ID:                 "resp_1",
		OwnerID:            "owner_1",
		ConversationID:     &convID,
		PreviousResponseID: nil,
		Model:              "gpt",
		Status:             "queued",
		Background:         true,
		Usage:              nil,
		Error:              nil,
		IncompleteDetails:  nil,
		Metadata:           nil,
		ToolsRaw:           []byte(`[]`),
		RequestRaw:         []byte(`{}`),
		CreatedAt:          time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC),
		CompletedAt:        nil,
	}

	got := responseFromRow(row)

	if got.ID != row.ID || got.OwnerID != row.OwnerID || got.Model != row.Model {
		t.Fatalf("responseFromRow identity fields mismatch: %+v", got)
	}
	if got.ConversationID != row.ConversationID {
		t.Fatalf("responseFromRow(ConversationID) = %v, want pointer passthrough %v", got.ConversationID, row.ConversationID)
	}
	if got.Status != StatusQueued {
		t.Fatalf("responseFromRow(Status) = %v, want %v", got.Status, StatusQueued)
	}
	if !got.Background {
		t.Fatalf("responseFromRow(Background) = false, want true")
	}
	// metadata is the only jsonb column normalized: usage, error and
	// incomplete_details keep their nil-ness because it distinguishes "not yet
	// set" from an empty object, and only metadata's schema guarantees NOT NULL.
	if string(got.Metadata) != "{}" {
		t.Fatalf("responseFromRow(Metadata) = %q, want {}", got.Metadata)
	}
	if got.Usage != nil {
		t.Fatalf("responseFromRow(Usage) = %q, want nil passthrough", got.Usage)
	}
	if got.Error != nil {
		t.Fatalf("responseFromRow(Error) = %q, want nil passthrough", got.Error)
	}
	if got.IncompleteDetails != nil {
		t.Fatalf("responseFromRow(IncompleteDetails) = %q, want nil passthrough", got.IncompleteDetails)
	}
	if !got.CreatedAt.Equal(row.CreatedAt) {
		t.Fatalf("responseFromRow(CreatedAt) = %v, want %v", got.CreatedAt, row.CreatedAt)
	}
	if got.CompletedAt != nil {
		t.Fatalf("responseFromRow(CompletedAt) = %v, want nil", got.CompletedAt)
	}
}

func TestWalkResponseChainRejectsNonPositiveMaxDepth(t *testing.T) {
	// maxDepth is checked before the pool is touched, so a zero-value Postgres
	// (nil pool, nil q) must not panic here.
	p := &Postgres{}

	for _, maxDepth := range []int{0, -1, -100} {
		if _, err := p.WalkResponseChain(context.Background(), "owner", "resp_1", maxDepth); err == nil {
			t.Errorf("WalkResponseChain(maxDepth=%d) = nil error, want a rejection", maxDepth)
		}
	}
}

func TestOpenPostgresRejectsInvalidDSN(t *testing.T) {
	_, err := OpenPostgres(context.Background(), PostgresOptions{DSN: "not a valid dsn ::"})
	if err == nil {
		t.Fatal("OpenPostgres(invalid dsn) = nil error, want a parse failure")
	}
}

func TestOpenPostgresFailsOnUnreachableHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Port 1 on loopback has nothing listening, so the connection is refused
	// immediately: this exercises the ping-and-close failure path without a
	// real Postgres instance.
	_, err := OpenPostgres(ctx, PostgresOptions{
		DSN:              "postgres://user:pass@127.0.0.1:1/db?sslmode=disable",
		MaxConns:         5,
		MinConns:         1,
		StatementTimeout: time.Second,
	})
	if err == nil {
		t.Fatal("OpenPostgres(unreachable host) = nil error, want a ping failure")
	}
}

func TestPostgresCloseIsIdempotent(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	p := &Postgres{pool: pool, q: sqlcgen.New(pool)}

	// The chaos test closes the pool deliberately and cleanup closes it again;
	// neither call may panic on a pool already released.
	p.Close()
	p.Close()
}

func TestPublishPoolStatsUpdatesGauges(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	cfg.MaxConns = 7
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	defer pool.Close()
	p := &Postgres{pool: pool, q: sqlcgen.New(pool)}

	p.PublishPoolStats()

	if got := testutil.ToFloat64(obs.DBPoolMaxConnections); got != 7 {
		t.Fatalf("DBPoolMaxConnections = %v, want 7", got)
	}
	if got := testutil.ToFloat64(obs.DBPoolConnections.WithLabelValues("total")); got != 0 {
		t.Fatalf("DBPoolConnections{total} = %v, want 0 on a pool that never connected", got)
	}
}

func TestPostgresPoolReturnsUnderlyingPool(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	defer pool.Close()
	p := &Postgres{pool: pool, q: sqlcgen.New(pool)}

	if p.Pool() != pool {
		t.Fatal("Pool() did not return the underlying pgxpool.Pool")
	}
}
