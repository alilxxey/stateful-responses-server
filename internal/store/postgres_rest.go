package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

// --- Conversations ---

func conversationFromRow(r sqlcgen.Conversation) Conversation {
	return Conversation{
		ID:        r.ID,
		OwnerID:   r.OwnerID,
		Metadata:  defaultObject(r.Metadata),
		CreatedAt: r.CreatedAt,
	}
}

func (p *Postgres) CreateConversation(ctx context.Context, in NewConversation) (Conversation, error) {
	start := time.Now()
	row, err := p.q.InsertConversation(ctx, sqlcgen.InsertConversationParams{
		ID:        in.ID,
		OwnerID:   in.OwnerID,
		Metadata:  defaultObject(in.Metadata),
		CreatedAt: timePtr(in.CreatedAt),
	})
	if err := observe("create_conversation", start, err); err != nil {
		return Conversation{}, err
	}
	return conversationFromRow(row), nil
}

func (p *Postgres) GetConversation(ctx context.Context, ownerID, id string) (Conversation, error) {
	start := time.Now()
	row, err := p.q.GetConversation(ctx, sqlcgen.GetConversationParams{ID: id, OwnerID: ownerID})
	if err := observe("get_conversation", start, err); err != nil {
		return Conversation{}, err
	}
	return conversationFromRow(row), nil
}

func (p *Postgres) SetConversationMetadata(ctx context.Context, ownerID, id string, metadata json.RawMessage) (Conversation, error) {
	start := time.Now()
	row, err := p.q.UpdateConversationMetadata(ctx, sqlcgen.UpdateConversationMetadataParams{
		Metadata: defaultObject(metadata),
		ID:       id,
		OwnerID:  ownerID,
	})
	if err := observe("set_conversation_metadata", start, err); err != nil {
		return Conversation{}, err
	}
	return conversationFromRow(row), nil
}

func (p *Postgres) DeleteConversation(ctx context.Context, ownerID, id string) error {
	start := time.Now()
	rows, err := p.deleteConversationCascade(ctx, ownerID, id)
	return affected("delete_conversation", start, rows, err)
}

// deleteConversationCascade mirrors deleteResponseCascade's own transaction
// shape (postgres.go), but in the opposite order: conversations -> responses
// is an ON DELETE CASCADE foreign key (migrations/00001_core_schema.sql), so
// items and prefix_blobs - reachable only through a join to responses, since
// neither carries a per-owner column DeleteItemsForConversations/
// DeletePrefixBlobsForConversations can filter on directly (the same two
// statements DeleteExpiredConversations already uses for retention, reused
// here unchanged) - would find nothing left to join against once the
// conversation's own delete has already cascaded those responses away.
// Removing them first, while the responses they belong to still exist, is
// what deleteResponseCascade does not have to worry about, because a single
// response's own items and prefix blobs are addressed by response_id and
// owner_id directly, with no join in the way at all.
//
// DeleteItemsForConversations/DeletePrefixBlobsForConversations take no
// owner_id of their own to filter by, so what actually keeps a request
// naming a foreign or missing conversation id from touching another
// tenant's items and prefix blobs is that nothing this transaction writes
// is visible to any other session, and never becomes so, unless it commits
// - and it commits only once the owner-scoped GetConversation read below has
// confirmed id genuinely belongs to ownerID. A foreign or missing id returns
// before Commit is ever reached, so the deferred Rollback discards
// everything the cascade wrote in the same breath it discards the attempted
// delete of the conversation row itself. Confirming ownership up front,
// before spending two full-table cascade statements on a request already
// known to be answered with "not found", is an efficiency choice on top of
// that guarantee, not the guarantee's own source.
func (p *Postgres) deleteConversationCascade(ctx context.Context, ownerID, id string) (int64, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: delete conversation: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := sqlcgen.New(tx)

	if _, err := q.GetConversation(ctx, sqlcgen.GetConversationParams{ID: id, OwnerID: ownerID}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("store: delete conversation: check ownership: %w", err)
	}

	ids := []string{id}
	if _, err := q.DeleteItemsForConversations(ctx, ids); err != nil {
		return 0, fmt.Errorf("store: delete conversation: delete items: %w", err)
	}
	if _, err := q.DeletePrefixBlobsForConversations(ctx, ids); err != nil {
		return 0, fmt.Errorf("store: delete conversation: delete prefix blobs: %w", err)
	}

	rows, err := q.DeleteConversation(ctx, sqlcgen.DeleteConversationParams{ID: id, OwnerID: ownerID})
	if err != nil {
		return 0, fmt.Errorf("store: delete conversation: delete conversation: %w", err)
	}
	if rows == 0 {
		return 0, nil
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: delete conversation: commit: %w", err)
	}
	return rows, nil
}

// --- Jobs ---

func claimedJobFromRow(r sqlcgen.ClaimJobRow) ClaimedJob {
	return ClaimedJob{
		Job: Job{
			ResponseID: r.ResponseID,
			State:      JobState(r.State),
			LockedBy:   r.LockedBy,
			LockedAt:   r.LockedAt,
			Attempts:   r.Attempts,
			RunAfter:   r.RunAfter,
			CreatedAt:  r.CreatedAt,
		},
		OwnerID:            r.OwnerID,
		Model:              r.Model,
		ConversationID:     r.ConversationID,
		PreviousResponseID: r.PreviousResponseID,
	}
}

func (p *Postgres) EnqueueJob(ctx context.Context, responseID string, runAfter time.Time) error {
	start := time.Now()
	err := p.q.EnqueueJob(ctx, sqlcgen.EnqueueJobParams{
		ResponseID: responseID,
		RunAfter:   timePtr(runAfter),
	})
	return observe("enqueue_job", start, err)
}

// ClaimJob translates the "nothing due" outcome from ErrNotFound, which
// observe() maps pgx.ErrNoRows to, into ErrNoJob: an idle queue is the
// ordinary state a polling worker sees most of the time, not a missing owned
// row, and callers must not log or alert on it the way they would ErrNotFound.
func (p *Postgres) ClaimJob(ctx context.Context, workerID string) (ClaimedJob, error) {
	start := time.Now()
	row, err := p.q.ClaimJob(ctx, &workerID)
	if err := observe("claim_job", start, err); err != nil {
		if errors.Is(err, ErrNotFound) {
			return ClaimedJob{}, ErrNoJob
		}
		return ClaimedJob{}, err
	}
	return claimedJobFromRow(row), nil
}

func (p *Postgres) FinishJob(ctx context.Context, responseID string, state JobState) error {
	start := time.Now()
	rows, err := p.q.FinishJob(ctx, sqlcgen.FinishJobParams{State: string(state), ResponseID: responseID})
	return affected("finish_job", start, rows, err)
}

func (p *Postgres) RescheduleJob(ctx context.Context, responseID string, runAfter time.Time) error {
	start := time.Now()
	rows, err := p.q.RescheduleJob(ctx, sqlcgen.RescheduleJobParams{RunAfter: runAfter, ResponseID: responseID})
	return affected("reschedule_job", start, rows, err)
}

func (p *Postgres) ReapStaleJobs(ctx context.Context, olderThan time.Duration) ([]StaleJob, error) {
	start := time.Now()
	rows, err := p.q.ReapStaleJobs(ctx, olderThan.Seconds())
	if err := observe("reap_stale_jobs", start, err); err != nil {
		return nil, err
	}
	out := make([]StaleJob, len(rows))
	for i, r := range rows {
		out[i] = StaleJob{ResponseID: r.ResponseID, Attempts: r.Attempts}
	}
	return out, nil
}

func (p *Postgres) JobCounts(ctx context.Context) (map[JobState]int64, error) {
	start := time.Now()
	rows, err := p.q.CountJobsByState(ctx)
	if err := observe("job_counts", start, err); err != nil {
		return nil, err
	}
	out := make(map[JobState]int64, len(rows))
	for _, r := range rows {
		out[JobState(r.State)] = r.JobCount
	}
	return out, nil
}

func (p *Postgres) OldestQueuedJobAge(ctx context.Context) (time.Duration, error) {
	start := time.Now()
	seconds, err := p.q.OldestQueuedJobAge(ctx)
	if err := observe("oldest_queued_job_age", start, err); err != nil {
		return 0, err
	}
	return time.Duration(seconds * float64(time.Second)), nil
}

// --- Maintenance ---

// maintenanceStatementTimeout bounds partition DDL, the reaper sweep and the
// retention sweep on the one connection that runs them, in place of the
// pool-wide statement_timeout OpenPostgres sets (postgres.go), which is sized
// for request-path queries and would abort these. A var, not a const, so a
// test can shrink it and prove the timeout genuinely applies, without waiting
// out a production-sized interval - the same technique cmd/server's own
// postgresRetryInterval and internal/api's detachedPersistTimeout use.
var maintenanceStatementTimeout = 5 * time.Minute

// Advisory lock keys, one per maintenance operation, so a replica running the
// reaper never blocks a sibling replica's partition sweep even though both go
// through runMaintenanceLocked. Values are arbitrary and fixed, the same
// precedent internal/store/testpg's crossProcessLockKey documents: a
// session/transaction-scoped Postgres advisory lock lives on the server, not
// in any one replica's memory, which is what actually excludes a concurrent
// destructive run across pods rather than only within one process.
//
// lockKeyBase anchors the whole block well clear of testpg's own 913621175,
// so a test binary sharing the same database can never collide with these;
// every key is then lockKeyBase plus a fixed, sequential offset, so a future
// addition takes the next offset in the block below rather than a
// freestanding literal a reviewer has to cross-check by hand against every
// other advisory lock key in the module. lockKeyRetention is shared, on
// purpose, by both DropExpiredPartitions and DeleteExpiredConversations - a
// single retention tick calls both in sequence, and they must not be picked
// up by two different replicas at once - which
// TestSharedRetentionLockKeyExcludesBothOperations pins directly, along with
// a test that every key in the block is distinct.
const lockKeyBase = 913700000

const (
	lockKeyReaper lockKeyOffset = lockKeyBase + 1 + iota
	lockKeyPartitionMaintenance
	lockKeyRetention
	lockKeyJobRetention
)

// lockKeyOffset is int64 under the hood (runMaintenanceLocked's own
// parameter type), named only so the iota block above cannot silently widen
// into an untyped constant a future addition forgets to keep in the same
// family.
type lockKeyOffset = int64

// runMaintenanceLocked runs fn inside a transaction on a dedicated pool
// connection whose statement_timeout has been raised for maintenance work,
// after first taking a transaction-scoped advisory lock keyed by lockKey.
//
// pg_try_advisory_xact_lock is non-blocking and atomic in the database's own
// lock manager: across every replica connected to this database, at most one
// caller ever observes it granted for a given key at a given moment, which is
// the actual mutual-exclusion guarantee - not an assumption about how the Go
// processes calling it happen to be scheduled. Scoping it to the transaction
// rather than taking and later releasing a session-level lock means Postgres
// itself drops it at commit, rollback, or a connection that simply vanishes
// (a killed pod, a network partition), so there is no unlock path to forget
// and no way for a crashed replica to wedge the lock held forever - unlike a
// session-level lock, which survives until something explicitly releases it
// or the session ends.
//
// A caller that loses the race is not an error: fn simply never runs, and
// the zero value of T returns with a nil error, so a beaten replica's tick
// is indistinguishable from a tick that found nothing to do. That is a
// deliberate simplification - see internal/jobs' own doc comment for why the
// runner does not need to tell the two apart.
func runMaintenanceLocked[T any](ctx context.Context, pool *pgxpool.Pool, lockKey int64, fn func(ctx context.Context, tx pgx.Tx) (T, error)) (T, error) {
	var zero T

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return zero, fmt.Errorf("store: acquire maintenance connection: %w", err)
	}
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return zero, fmt.Errorf("store: begin maintenance tx: %w", err)
	}
	// A rollback after a successful commit is a documented no-op (pgx.ErrTxClosed);
	// this defer exists only to release the transaction on an early return.
	defer func() { _ = tx.Rollback(ctx) }()

	timeoutMS := strconv.FormatInt(maintenanceStatementTimeout.Milliseconds(), 10)
	if _, err := tx.Exec(ctx, "select set_config('statement_timeout', $1, true)", timeoutMS); err != nil {
		return zero, fmt.Errorf("store: raise statement timeout: %w", err)
	}

	var acquired bool
	if err := tx.QueryRow(ctx, "select pg_try_advisory_xact_lock($1)", lockKey).Scan(&acquired); err != nil {
		return zero, fmt.Errorf("store: acquire maintenance lock: %w", err)
	}
	if !acquired {
		return zero, nil
	}

	out, err := fn(ctx, tx)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(ctx); err != nil {
		return zero, fmt.Errorf("store: commit maintenance tx: %w", err)
	}
	return out, nil
}

func (p *Postgres) EnsurePartitions(ctx context.Context, aheadMonths int) ([]string, error) {
	start := time.Now()
	names, err := runMaintenanceLocked(ctx, p.pool, lockKeyPartitionMaintenance, func(ctx context.Context, tx pgx.Tx) ([]string, error) {
		return sqlcgen.New(tx).EnsurePartitions(ctx, ClampInt32(aheadMonths))
	})
	if err := observe("ensure_partitions", start, err); err != nil {
		return nil, err
	}
	return names, nil
}

func (p *Postgres) DropExpiredPartitions(ctx context.Context, retention time.Duration) ([]string, error) {
	start := time.Now()
	names, err := runMaintenanceLocked(ctx, p.pool, lockKeyRetention, func(ctx context.Context, tx pgx.Tx) ([]string, error) {
		return sqlcgen.New(tx).DropExpiredPartitions(ctx, retention.Seconds())
	})
	if err := observe("drop_expired_partitions", start, err); err != nil {
		return nil, err
	}
	return names, nil
}

// minDeleteBatch is the floor DeleteExpiredConversations clamps batch to. A
// batch of zero would silently delete nothing (LIMIT 0) and a negative batch
// reaches Postgres as an invalid LIMIT and errors; flooring to 1 means every
// call makes forward progress instead of either outcome.
const minDeleteBatch = 1

// DeleteExpiredConversations removes a batch of expired conversations
// together with the items and prefix blobs of their responses, in one
// transaction, mirroring deleteResponseCascade's own shape: conversations
// only cascades to responses at the schema level (migrations/00001_core_
// schema.sql), so items and prefix blobs would otherwise survive their
// conversation's deletion, reachable by response_id forever.
func (p *Postgres) DeleteExpiredConversations(ctx context.Context, retention time.Duration, batch int) (int64, error) {
	if batch < minDeleteBatch {
		batch = minDeleteBatch
	}
	start := time.Now()
	rows, err := runMaintenanceLocked(ctx, p.pool, lockKeyRetention, func(ctx context.Context, tx pgx.Tx) (int64, error) {
		q := sqlcgen.New(tx)
		ids, err := q.SelectExpiredConversationIDs(ctx, sqlcgen.SelectExpiredConversationIDsParams{
			RetentionSeconds: retention.Seconds(),
			RowLimit:         ClampInt32(batch),
		})
		if err != nil {
			return 0, fmt.Errorf("store: delete expired conversations: select candidates: %w", err)
		}
		if len(ids) == 0 {
			return 0, nil
		}
		if _, err := q.DeleteItemsForConversations(ctx, ids); err != nil {
			return 0, fmt.Errorf("store: delete expired conversations: delete items: %w", err)
		}
		if _, err := q.DeletePrefixBlobsForConversations(ctx, ids); err != nil {
			return 0, fmt.Errorf("store: delete expired conversations: delete prefix blobs: %w", err)
		}
		deleted, err := q.DeleteConversationsByID(ctx, ids)
		if err != nil {
			return 0, fmt.Errorf("store: delete expired conversations: delete conversations: %w", err)
		}
		return deleted, nil
	})
	if err := observe("delete_expired_conversations", start, err); err != nil {
		return 0, err
	}
	return rows, nil
}

// DeleteFinishedJobs has no caller today - internal/jobs.Runner never
// touches the JobStore claim queue, since nothing in this build enqueues
// background-response work for it to retire - but it is still a delete
// against a table replicas would otherwise race on, so it goes through
// runMaintenanceLocked like every other maintenance operation rather than
// being the one exception a future caller has to notice and fix.
func (p *Postgres) DeleteFinishedJobs(ctx context.Context, retention time.Duration) (int64, error) {
	start := time.Now()
	rows, err := runMaintenanceLocked(ctx, p.pool, lockKeyJobRetention, func(ctx context.Context, tx pgx.Tx) (int64, error) {
		return sqlcgen.New(tx).DeleteFinishedJobs(ctx, retention.Seconds())
	})
	if err := observe("delete_finished_jobs", start, err); err != nil {
		return 0, err
	}
	return rows, nil
}
