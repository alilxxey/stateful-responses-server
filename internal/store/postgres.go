package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

// PostgresOptions configures the pool. It is declared here rather than taken
// from internal/config so the persistence layer is importable from a test with
// nothing but a DSN.
type PostgresOptions struct {
	DSN              string
	MaxConns         int
	MinConns         int
	StatementTimeout time.Duration
}

// Postgres is the pgx-backed implementation of Store.
type Postgres struct {
	pool      *pgxpool.Pool
	q         *sqlcgen.Queries
	closeOnce sync.Once
}

var _ Store = (*Postgres)(nil)

// OpenPostgres builds the pool and confirms it is reachable before returning,
// so a caller learns about a bad database at startup rather than on the first
// request. A ping failure is wrapped in ErrUnreachable so the caller can tell
// an outage on an otherwise well-formed target apart from a DSN or pool
// configuration that will never resolve itself; what to do about each is the
// caller's policy, not this function's.
func OpenPostgres(ctx context.Context, opts PostgresOptions) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(opts.DSN)
	if err != nil {
		return nil, fmt.Errorf("store: parse dsn: %w", err)
	}

	if opts.MaxConns > 0 {
		cfg.MaxConns = ClampInt32(opts.MaxConns)
	}
	if opts.MinConns > 0 {
		cfg.MinConns = ClampInt32(opts.MinConns)
	}
	if opts.StatementTimeout > 0 {
		cfg.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(opts.StatementTimeout.Milliseconds(), 10)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: open pool: %w", err)
	}

	p := &Postgres{pool: pool, q: sqlcgen.New(pool)}
	if err := p.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("%w: %w", ErrUnreachable, err)
	}
	return p, nil
}

// Pool exposes the underlying connection pool to callers that must bypass the
// Store interface, such as the real-Postgres test harness.
func (p *Postgres) Pool() *pgxpool.Pool { return p.pool }

func (p *Postgres) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

// Close releases pooled connections. It runs through closeOnce because both a
// deliberate shutdown path and test cleanup may call it on the same handle.
func (p *Postgres) Close() {
	p.closeOnce.Do(func() {
		p.pool.Close()
	})
}

// PublishPoolStats reads a snapshot of the pool and feeds it to the gauges. It
// is pull-based and cheap, meant to be called on every metrics scrape.
func (p *Postgres) PublishPoolStats() {
	stat := p.pool.Stat()
	obs.ObservePoolStats(stat.AcquiredConns(), stat.IdleConns(), stat.TotalConns(), stat.MaxConns())
}

// sqlStateUniqueViolation is Postgres error code 23505. Named locally rather
// than pulled from a constants package, since this is the only SQLSTATE the
// store layer needs to recognise.
const sqlStateUniqueViolation = "23505"

// observe records one logical operation and maps driver errors onto the store
// sentinels the HTTP layer knows how to render. pgx.ErrNoRows becomes
// ErrNotFound: the row is not visible to this owner. A unique violation
// becomes ErrConflict: the write collided with an identifier that already
// exists, most often a retried request replaying its own id. Every other
// error, including a foreign key violation, propagates unchanged.
func observe(operation string, start time.Time, err error) error {
	obs.ObserveDBQuery(operation, time.Since(start))
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == sqlStateUniqueViolation {
		return ErrConflict
	}
	return err
}

// affected turns "matched no row for this owner" into ErrNotFound rather than
// reporting success on zero rows.
func affected(operation string, start time.Time, rows int64, err error) error {
	if err := observe(operation, start, err); err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

// defaultObject normalises a possibly-absent jsonb column to an empty object.
// Only metadata carries this treatment: its NOT NULL DEFAULT '{}' column means
// a nil value here is a defensive fallback, never a meaningful "unset" signal
// the way a nil usage or error is.
func defaultObject(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("{}")
	}
	return raw
}

// ClampInt32 bounds a config or request value to what pgxpool and the wire
// protocol can carry, so a value larger than int32 caps rather than wraps
// negative.
func ClampInt32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < math.MinInt32 {
		return math.MinInt32
	}
	return int32(n)
}

// timePtr turns the zero time into nil, so a NewResponse.CreatedAt the caller
// never set reaches the query as sqlc.narg and the database clock supplies
// created_at instead of a Go zero value.
func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func responseFromRow(r sqlcgen.Response) Response {
	return Response{
		ID:                 r.ID,
		OwnerID:            r.OwnerID,
		ConversationID:     r.ConversationID,
		PreviousResponseID: r.PreviousResponseID,
		Model:              r.Model,
		Status:             Status(r.Status),
		Background:         r.Background,
		Instructions:       r.Instructions,
		Usage:              r.Usage,
		Error:              r.Error,
		IncompleteDetails:  r.IncompleteDetails,
		Metadata:           defaultObject(r.Metadata),
		ToolsRaw:           r.ToolsRaw,
		RequestRaw:         r.RequestRaw,
		CreatedAt:          r.CreatedAt,
		CompletedAt:        r.CompletedAt,
	}
}

// insertResponseParams builds the query parameters for CreateResponse.
// Metadata is the one column with a NOT NULL constraint
// (migrations/00001_core_schema.sql), so a nil NewResponse.Metadata must
// become an empty object here, on the write path, or the insert raises
// SQLSTATE 23502 for the ordinary case of a caller that never set metadata at
// all. Usage, error and incomplete_details are out of scope for this
// function: those columns are nullable and are not part of NewResponse in
// the first place.
func insertResponseParams(in NewResponse) sqlcgen.InsertResponseParams {
	return sqlcgen.InsertResponseParams{
		ID:                 in.ID,
		OwnerID:            in.OwnerID,
		ConversationID:     in.ConversationID,
		PreviousResponseID: in.PreviousResponseID,
		Model:              in.Model,
		Status:             string(in.Status),
		Background:         in.Background,
		Instructions:       in.Instructions,
		Metadata:           defaultObject(in.Metadata),
		ToolsRaw:           in.ToolsRaw,
		RequestRaw:         in.RequestRaw,
		CreatedAt:          timePtr(in.CreatedAt),
	}
}

func (p *Postgres) CreateResponse(ctx context.Context, in NewResponse) (Response, error) {
	start := time.Now()
	row, err := p.q.InsertResponse(ctx, insertResponseParams(in))
	// A conversation_id that does not resolve to one of this owner's
	// conversations reaches here as zero rows, not as a foreign key error: the
	// query itself refuses to attempt the insert (see queries/responses.sql),
	// so this is the same pgx.ErrNoRows -> ErrNotFound path GetResponse uses.
	if err := observe("create_response", start, err); err != nil {
		return Response{}, err
	}
	return responseFromRow(row), nil
}

func (p *Postgres) GetResponse(ctx context.Context, ownerID, id string) (Response, error) {
	start := time.Now()
	row, err := p.q.GetResponse(ctx, sqlcgen.GetResponseParams{ID: id, OwnerID: ownerID})
	if err := observe("get_response", start, err); err != nil {
		return Response{}, err
	}
	return responseFromRow(row), nil
}

func (p *Postgres) SetResponseStatus(ctx context.Context, ownerID, id string, upd StatusUpdate) error {
	start := time.Now()
	rows, err := p.q.UpdateResponseStatus(ctx, sqlcgen.UpdateResponseStatusParams{
		Status:            string(upd.Status),
		Error:             upd.Error,
		IncompleteDetails: upd.IncompleteDetails,
		CompletedAt:       upd.CompletedAt,
		Model:             upd.Model,
		ID:                id,
		OwnerID:           ownerID,
	})
	return affected("set_response_status", start, rows, err)
}

func (p *Postgres) SetResponseUsage(ctx context.Context, ownerID, id string, usage json.RawMessage) error {
	start := time.Now()
	rows, err := p.q.UpdateResponseUsage(ctx, sqlcgen.UpdateResponseUsageParams{
		Usage:   usage,
		ID:      id,
		OwnerID: ownerID,
	})
	return affected("set_response_usage", start, rows, err)
}

func (p *Postgres) CancelResponse(ctx context.Context, ownerID, id string) error {
	start := time.Now()
	rows, err := p.q.CancelResponse(ctx, sqlcgen.CancelResponseParams{ID: id, OwnerID: ownerID})
	return affected("cancel_response", start, rows, err)
}

// DeleteResponse removes id's own row together with everything only that row
// made reachable: its item rows and its prefix blobs. Both used to survive a
// delete on purpose ("removed by retention rather than by this call" was this
// method's own contract), on the reasoning that retention already owns
// cleanup and a deleted response's own audit trail might still be worth
// keeping - but ListItemsForResponses, ListResponseItems, ListInputItems and
// WalkPrefixChain all reach items and prefix_blobs by response_id alone,
// never through a join back to the responses row itself, so leaving either
// behind does not merely waste space: a later turn naming a SURVIVING
// descendant of the deleted response as its own previous_response_id still
// walks straight through the gap, and internal/api's own chainBroken is what
// turns that gap into a loud, refused request rather than a silent one - but
// only for the response CHAIN. The items and blobs orphaned by a delete that
// leaves them behind serve nothing once the chain that would have reached
// them is refused, and reachable-by-nobody data that outlives the thing that
// could reach it is exactly what a delete must not leave.
//
// All three deletes run in one transaction, and the item/blob deletes never
// run at all unless the response delete itself actually matched a row for
// this owner: a caller that names an id it does not own must see zero
// effect on every table, not items and blobs gone while the (owner-mismatched,
// therefore untouched) response row survives.
func (p *Postgres) DeleteResponse(ctx context.Context, ownerID, id string) error {
	start := time.Now()
	rows, err := p.deleteResponseCascade(ctx, ownerID, id)
	return affected("delete_response", start, rows, err)
}

func (p *Postgres) deleteResponseCascade(ctx context.Context, ownerID, id string) (int64, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: delete response: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := sqlcgen.New(tx)

	rows, err := q.DeleteResponse(ctx, sqlcgen.DeleteResponseParams{ID: id, OwnerID: ownerID})
	if err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}

	if _, err := q.DeleteItemsForResponse(ctx, sqlcgen.DeleteItemsForResponseParams{ResponseID: id, OwnerID: ownerID}); err != nil {
		return 0, fmt.Errorf("store: delete response: delete items: %w", err)
	}
	if _, err := q.DeletePrefixBlobsForResponse(ctx, id); err != nil {
		return 0, fmt.Errorf("store: delete response: delete prefix blobs: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: delete response: commit: %w", err)
	}
	return rows, nil
}

// WalkResponseChain follows previous_response_id upward, owner-filtered at
// every hop. The query already orders by depth ascending, so the head (depth 1,
// the response the caller asked for) comes first and the root comes last; the
// caller reverses this slice to replay history oldest first.
//
// previous_response_id carries no foreign key, so nothing at the schema level
// stops a cycle or a self-reference from existing. The SQL itself now breaks
// cycles and resolves every hop to exactly one row (see the comment on
// WalkResponseChain in queries/responses.sql); chainEntriesFromRows is a second,
// independent line of defence that caps the slice and drops any identifier
// already seen, so a defect in either layer cannot alone corrupt the replayed
// history or allocate without bound.
func (p *Postgres) WalkResponseChain(ctx context.Context, ownerID, id string, maxDepth int) ([]ChainEntry, error) {
	if maxDepth <= 0 {
		return nil, fmt.Errorf("store: max depth must be positive, got %d", maxDepth)
	}

	start := time.Now()
	rows, err := p.q.WalkResponseChain(ctx, sqlcgen.WalkResponseChainParams{
		ResponseID: id,
		OwnerID:    ownerID,
		MaxDepth:   ClampInt32(maxDepth),
	})
	if err := observe("walk_response_chain", start, err); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	return chainEntriesFromRows(rows, maxDepth), nil
}

// chainEntriesFromRows caps rows at maxDepth before allocating the result, so
// a pathological table cannot force an unbounded allocation here even if the
// query's own bound were ever defeated, and drops any row whose id repeats an
// earlier one so a cycle in previous_response_id cannot replay as duplicated
// history. The first occurrence of an id wins, preserving the head-first order
// the caller depends on.
func chainEntriesFromRows(rows []sqlcgen.WalkResponseChainRow, maxDepth int) []ChainEntry {
	if len(rows) > maxDepth {
		rows = rows[:maxDepth]
	}

	out := make([]ChainEntry, 0, len(rows))
	seen := make(map[string]bool, len(rows))
	for _, r := range rows {
		if seen[r.ID] {
			continue
		}
		seen[r.ID] = true
		out = append(out, ChainEntry{
			ID:                 r.ID,
			OwnerID:            r.OwnerID,
			ConversationID:     r.ConversationID,
			PreviousResponseID: r.PreviousResponseID,
			Model:              r.Model,
			Status:             Status(r.Status),
			Instructions:       r.Instructions,
			CreatedAt:          r.CreatedAt,
			Depth:              int(r.Depth),
		})
	}
	return out
}

// FailStaleResponses runs under runMaintenanceLocked rather than directly on
// p.q: it is a whole-table sweep with an UPDATE over an age predicate, the
// exact shape most likely to exceed the pool-wide statement_timeout sized for
// request-path queries, and it needs the same cross-replica exclusion the
// other maintenance operations get from the same helper.
func (p *Postgres) FailStaleResponses(ctx context.Context, olderThan time.Duration, cause json.RawMessage) ([]StaleResponse, error) {
	start := time.Now()
	rows, err := runMaintenanceLocked(ctx, p.pool, lockKeyReaper, func(ctx context.Context, tx pgx.Tx) ([]sqlcgen.FailStaleResponsesRow, error) {
		return sqlcgen.New(tx).FailStaleResponses(ctx, sqlcgen.FailStaleResponsesParams{
			Error:             cause,
			StaleAfterSeconds: olderThan.Seconds(),
		})
	})
	if err := observe("fail_stale_responses", start, err); err != nil {
		return nil, err
	}

	out := make([]StaleResponse, len(rows))
	for i, r := range rows {
		out[i] = StaleResponse{ID: r.ID, OwnerID: r.OwnerID, CreatedAt: r.CreatedAt}
	}
	return out, nil
}
