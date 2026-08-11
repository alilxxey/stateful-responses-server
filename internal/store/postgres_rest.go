package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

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
	rows, err := p.q.DeleteConversation(ctx, sqlcgen.DeleteConversationParams{ID: id, OwnerID: ownerID})
	return affected("delete_conversation", start, rows, err)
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

// retentionDays reduces a retention window to the whole days the day-grained
// retention queries take. It truncates rather than rounds: a window that has
// not yet completed a full day is not old enough to trim by, and rounding up
// would delete data before its window has actually elapsed.
func retentionDays(d time.Duration) int32 {
	return clampInt32(int(d / (24 * time.Hour)))
}

// maintenanceStatementTimeout bounds partition DDL and the retention sweep on
// the one connection that runs them, in place of the pool-wide statement_timeout
// OpenPostgres sets (postgres.go), which is sized for request-path queries and
// would abort these.
const maintenanceStatementTimeout = 5 * time.Minute

// runMaintenance runs fn inside a transaction on a pool connection whose
// statement_timeout has been raised for that transaction only.
// set_config's third argument (is_local = true) is the parameterized
// equivalent of SET LOCAL: the change reverts automatically at commit or
// rollback, so a raised timeout can never leak onto a connection the pool
// later hands back to an ordinary, owner-scoped request.
func (p *Postgres) runMaintenance(ctx context.Context, fn func(ctx context.Context, q *sqlcgen.Queries) ([]string, error)) ([]string, error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: acquire maintenance connection: %w", err)
	}
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: begin maintenance tx: %w", err)
	}
	// A rollback after a successful commit is a documented no-op (pgx.ErrTxClosed);
	// this defer exists only to release the transaction on an early return.
	defer func() { _ = tx.Rollback(ctx) }()

	timeoutMS := strconv.FormatInt(maintenanceStatementTimeout.Milliseconds(), 10)
	if _, err := tx.Exec(ctx, "select set_config('statement_timeout', $1, true)", timeoutMS); err != nil {
		return nil, fmt.Errorf("store: raise statement timeout: %w", err)
	}

	out, err := fn(ctx, sqlcgen.New(tx))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: commit maintenance tx: %w", err)
	}
	return out, nil
}

func (p *Postgres) EnsurePartitions(ctx context.Context, aheadMonths int) ([]string, error) {
	start := time.Now()
	names, err := p.runMaintenance(ctx, func(ctx context.Context, q *sqlcgen.Queries) ([]string, error) {
		return q.EnsurePartitions(ctx, clampInt32(aheadMonths))
	})
	if err := observe("ensure_partitions", start, err); err != nil {
		return nil, err
	}
	return names, nil
}

func (p *Postgres) DropExpiredPartitions(ctx context.Context, retention time.Duration) ([]string, error) {
	start := time.Now()
	names, err := p.runMaintenance(ctx, func(ctx context.Context, q *sqlcgen.Queries) ([]string, error) {
		return q.DropExpiredPartitions(ctx, retentionDays(retention))
	})
	if err := observe("drop_expired_partitions", start, err); err != nil {
		return nil, err
	}
	return names, nil
}

func (p *Postgres) DeleteExpiredConversations(ctx context.Context, retention time.Duration, batch int) (int64, error) {
	start := time.Now()
	rows, err := p.q.DeleteExpiredConversations(ctx, sqlcgen.DeleteExpiredConversationsParams{
		RetentionDays: retentionDays(retention),
		RowLimit:      clampInt32(batch),
	})
	if err := observe("delete_expired_conversations", start, err); err != nil {
		return 0, err
	}
	return rows, nil
}

func (p *Postgres) DeleteFinishedJobs(ctx context.Context, retention time.Duration) (int64, error) {
	start := time.Now()
	rows, err := p.q.DeleteFinishedJobs(ctx, retentionDays(retention))
	if err := observe("delete_finished_jobs", start, err); err != nil {
		return 0, err
	}
	return rows, nil
}
