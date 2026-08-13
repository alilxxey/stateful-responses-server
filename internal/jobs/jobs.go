// Package jobs runs the maintenance work the store layer depends on but does
// not schedule itself: retiring response rows a pod left in_progress when it
// died mid-turn, extending the monthly partition window before it runs out,
// and enforcing the retention window on conversations and old partitions.
//
// Runner drives all three from one goroutine tree per replica, on its own
// ticker per kind, calling straight through the store.Store interface -
// FailStaleResponses, EnsurePartitions, DropExpiredPartitions and
// DeleteExpiredConversations. Every replica runs the same schedule; what
// keeps two of them from performing the same destructive sweep at once lives
// one layer down, in internal/store's runMaintenanceLocked, which wraps each
// of those calls in a transaction-scoped Postgres advisory lock. A replica
// that loses that race is not treated as a failure here: its tick simply did
// no work, indistinguishable from a tick that found nothing due.
//
// store.JobStore's claim-based queue (EnqueueJob, ClaimJob, and the rest) has
// no producer in this build - request creation rejects background execution
// outright - and nothing in this package consumes it either. Runner is the
// reaper, the partition sweep and the retention sweep; it is not a worker
// pool for that queue.
package jobs

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// storeSource is satisfied by *api.StoreHandle without importing internal/api:
// the runner needs the same swappable, possibly-not-yet-connected handle the
// request path already reads from, not a package that itself has no reason
// to know about background maintenance.
type storeSource interface {
	Get() store.Store
}

// minTickInterval floors every configurable interval below it: a
// misconfigured zero or negative duration would otherwise panic
// time.NewTicker, and a value far below what any of these operations need
// would just add load for no benefit. A var, not a const, so a test can
// shrink it and observe more than one tick without waiting out a
// production-sized interval - the same technique cmd/server's own
// postgresRetryInterval uses.
var minTickInterval = 1 * time.Second

// partitionAheadMonths is how far past the current month EnsurePartitions
// pre-creates. Migration 00003 pre-creates 3 months ahead once, at deploy
// time; a replica with no maintenance runner reaches the end of that window
// in a little over 3 months and then falls into the DEFAULT partition, which
// makes creating that month's own partition permanently impossible (see
// runMaintenanceLocked's own callers). 6 months is chosen so that even a
// runner disabled or broken for a full quarter still leaves the window
// short of exhausted by the time anyone notices JobsLastSuccessUnixSeconds
// has stopped advancing.
const partitionAheadMonths = 6

// partitionMaintenanceInterval and retentionInterval are fixed rather than
// configurable: both operations are idempotent and cheap when there is
// nothing to do (EnsurePartitions checks to_regclass before creating
// anything; DropExpiredPartitions and DeleteExpiredConversations only touch
// rows actually past the window), so there is little to tune, and a daily
// cadence is already generous against a monthly partition window and a
// retention window measured in days.
const (
	partitionMaintenanceInterval = 24 * time.Hour
	retentionInterval            = 24 * time.Hour
)

// retentionDeleteBatch bounds how many conversations DeleteExpiredConversations
// removes per call within one retention tick; retentionMaxBatches caps how
// many such calls one tick makes, so a large backlog is worked down over
// several ticks instead of one tick running unbounded.
const (
	retentionDeleteBatch = 500
	retentionMaxBatches  = 50
)

// tickExecutionTimeout bounds one maintenance tick's own detached context on
// top of stripping the scheduling loop's cancellation.
//
// Deliberately shorter than the 5-minute maintenanceStatementTimeout every
// store call also carries at the SQL layer (internal/store, via
// runMaintenanceLocked): this is the pod's own shutdown budget, not a
// generous ceiling meant never to fire. The chart's terminationGracePeriodSeconds
// is drain.timeoutSeconds (120s) plus drain.gracePeriodBufferSeconds (30s) -
// 150s total - and cmd/server folds a tick's own Drain into the same
// drainCtx (120s) the stream and persistence drains already share, so this
// only needs to stay comfortably under that 120s window, not the full grace
// period, to guarantee the scheduling loop returns before the drain phase
// gives up on it.
//
// A single store call approaching the full 5-minute statement_timeout under
// real contention CAN still be interrupted here, shorter than that timeout
// would otherwise allow - accepted on purpose. Every store call this
// package makes runs inside runMaintenanceLocked's own transaction, so
// interrupting it here, via the pod's later SIGTERM grace-period SIGKILL,
// or via a dropped connection for any other reason, can only ever abort an
// uncommitted transaction: Postgres rolls it back cleanly (proven directly
// against a live backend by killing a lock-holding session mid-transaction
// and confirming the advisory lock releases with it, not merely reasoned
// about), so an interrupted tick never leaves partial state, only a delay
// until the next tick - this replica's or another's - retries the same
// work. A job legitimately outliving this bound costs time, never
// correctness.
//
// A var, not a const, so a test can shrink it and observe the deadline
// actually firing without waiting out a production-sized interval - the
// same technique cmd/server's own postgresRetryInterval and internal/api's
// detachedPersistTimeout use.
var tickExecutionTimeout = 90 * time.Second

// Options configures a Runner. Declared here rather than taken from
// internal/config, the same reason store.PostgresOptions is declared in
// internal/store rather than reusing internal/config.Postgres: this package
// stays constructible from a test with nothing but the fields it actually
// reads.
type Options struct {
	// Enabled gates the whole runner: when false, Run returns immediately
	// without starting any ticker, matching an operator who has decided no
	// replica should run maintenance (for example, a single dedicated
	// maintenance deployment elsewhere).
	Enabled bool
	// PollInterval is the reaper's own tick interval - how often a replica
	// checks for a response row gone stale, not how stale a row must be
	// before it qualifies (that is ReaperTimeout). Floored to
	// minTickInterval.
	PollInterval time.Duration
	// ReaperTimeout is how long a response may sit in_progress before
	// FailStaleResponses is willing to fail it.
	ReaperTimeout time.Duration
	// RetentionDays is how long a conversation, and the partitions holding
	// responses/items/prefix_blobs, are kept before the retention tick
	// removes them.
	RetentionDays int
}

func (o Options) pollInterval() time.Duration {
	if o.PollInterval < minTickInterval {
		return minTickInterval
	}
	return o.PollInterval
}

// retention floors RetentionDays at 1: a zero or negative value would
// otherwise widen into "retain nothing" or a negative interval Postgres
// would reject, either of which deletes far more than a misconfiguration
// should be able to.
func (o Options) retention() time.Duration {
	days := o.RetentionDays
	if days < 1 {
		days = 1
	}
	return time.Duration(days) * 24 * time.Hour
}

// Runner schedules and executes the reaper, partition maintenance and
// retention sweeps, one goroutine per kind, for the lifetime of the context
// passed to Run.
type Runner struct {
	pick storeSource
	log  *slog.Logger
	opts Options

	active atomic.Int64
	loops  sync.WaitGroup
}

// New builds a Runner. pick is consulted on every tick rather than captured
// once, so a Postgres that connects (or reconnects) after the runner has
// already started is picked up the same way the request path picks up
// *api.StoreHandle's own updates.
func New(pick storeSource, log *slog.Logger, opts Options) *Runner {
	return &Runner{pick: pick, log: log, opts: opts}
}

// kindSpec is one maintenance kind's schedule and body. interval is read
// once at Run time (not re-evaluated per tick), so a test overriding it
// before calling Run sees its own value applied to every tick that kind
// runs.
type kindSpec struct {
	label    string
	interval time.Duration
	run      func(ctx context.Context, s store.Store, opts Options) (affected int, err error)
}

func (r *Runner) kinds() []kindSpec {
	return []kindSpec{
		{label: obs.JobKindReaper, interval: r.opts.pollInterval(), run: runReaper},
		{label: obs.JobKindPartitions, interval: partitionMaintenanceInterval, run: runPartitionMaintenance},
		{label: obs.JobKindRetention, interval: retentionInterval, run: runRetention},
	}
}

// Run starts every kind's scheduling loop and blocks until ctx is cancelled
// and every loop has returned. A loop that is mid-tick when ctx is
// cancelled does not abandon that tick: the tick's own context is detached
// from ctx (see runTick), so the loop only observes ctx.Done() again once
// the in-flight tick returns, bounding how long Run can take to return by
// tickExecutionTimeout - never unbounded, and never by abruptly cutting off
// a statement still running under its own timeout.
//
// Each kind also runs once immediately, before its first ticker fire: a
// fresh deploy (every replica starting cold at once) must not leave partition
// maintenance and the reaper silent until the first interval elapses, and
// the advisory lock in internal/store makes an extra immediate run from
// every replica at once safe rather than redundant.
func (r *Runner) Run(ctx context.Context) {
	if !r.opts.Enabled {
		return
	}
	kinds := r.kinds()
	r.loops.Add(len(kinds))
	for _, k := range kinds {
		go r.scheduleLoop(ctx, k)
	}
	r.loops.Wait()
}

func (r *Runner) scheduleLoop(ctx context.Context, k kindSpec) {
	defer r.loops.Done()

	if ctx.Err() == nil {
		r.runTick(ctx, k, time.Now())
	}

	ticker := time.NewTicker(k.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case due := <-ticker.C:
			r.runTick(ctx, k, due)
		}
	}
}

// runTick executes one kind's body against a context detached from ctx's own
// cancellation (see terminate's own use of context.WithoutCancel in
// internal/api for the identical shape and reason: the process is shutting
// down, but a destructive statement already in flight must be allowed to
// finish rather than have its connection cut mid-way), bounded instead by
// tickExecutionTimeout so a wedged connection cannot hold the runner - and
// therefore shutdown - open indefinitely.
func (r *Runner) runTick(ctx context.Context, k kindSpec, due time.Time) {
	r.active.Add(1)
	defer r.active.Add(-1)

	obs.ObserveJobWait(k.label, time.Since(due))

	s := r.pick.Get()
	if s == nil {
		// No store configured, or not yet (re)connected: the store:false
		// path is fully healthy in this state, and there is nothing for
		// any of the three kinds to act on. This is not an error and does
		// not advance JobsLastSuccessUnixSeconds - a store that never
		// connects should read as a runner that has never successfully
		// run, not as one quietly succeeding at nothing.
		return
	}

	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tickExecutionTimeout)
	defer cancel()

	obs.ObserveJobRunning(k.label, func() {
		affected, err := k.run(dctx, s, r.opts)
		obs.RecordJobResult(k.label, affected, err)
		if err != nil {
			r.log.Error("maintenance tick failed", slog.String("kind", k.label), slog.Any("error", err))
		}
	})
}

// ActiveJobs reports how many ticks are currently executing across every
// kind, for shutdown's own visibility into what it may still be waiting on -
// the same purpose internal/api's ActivePersistence serves for detached
// persistence goroutines.
func (r *Runner) ActiveJobs() int64 {
	return r.active.Load()
}

// Drain waits for every in-flight tick to finish or ctx to end, whichever
// comes first, and returns how many were still running at that point - the
// same shape internal/api's persistTracker.Drain and StreamGate.Drain
// already establish, so a caller waiting on all three during shutdown reads
// one consistent kind of answer from each. Unlike an unconditional wait,
// this returns as soon as ctx ends even if a tick is still running:
// cmd/server's own caller is what decides how long that wait may take
// (folded into the same bounded window the stream and persistence drains
// share), not this method blocking indefinitely on tickExecutionTimeout's
// own, separate ceiling.
func (r *Runner) Drain(ctx context.Context) int64 {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		if remaining := r.active.Load(); remaining <= 0 {
			return 0
		}
		select {
		case <-ctx.Done():
			return r.active.Load()
		case <-ticker.C:
		}
	}
}

func runReaper(ctx context.Context, s store.Store, opts Options) (int, error) {
	stale, err := s.FailStaleResponses(ctx, opts.ReaperTimeout, staleResponseCause)
	if err != nil {
		return 0, err
	}
	return len(stale), nil
}

// staleResponseCause is the error object stamped onto a response the reaper
// retires, shaped to match translate.ResponseError's own two fields (code,
// message) so a client reading it back through GET gets the same envelope
// any other failed turn would produce. It carries no request- or
// response-specific content: the reaper runs across every owner
// (FailStaleResponses is not owner-scoped), so nothing here may name
// anything about the turn it is closing out. code mirrors translate.
// CodeServerError, kept as a literal rather than an import so this package
// does not have to depend on internal/translate for one string.
var staleResponseCause = []byte(`{"code":"server_error","message":"This response was left in progress by a server that stopped responding and has been marked failed."}`)

func runPartitionMaintenance(ctx context.Context, s store.Store, opts Options) (int, error) {
	created, err := s.EnsurePartitions(ctx, partitionAheadMonths)
	if err != nil {
		return 0, err
	}
	return len(created), nil
}

func runRetention(ctx context.Context, s store.Store, opts Options) (int, error) {
	retention := opts.retention()

	dropped, err := s.DropExpiredPartitions(ctx, retention)
	if err != nil {
		return 0, err
	}

	affected := len(dropped)
	for range retentionMaxBatches {
		deleted, err := s.DeleteExpiredConversations(ctx, retention, retentionDeleteBatch)
		if err != nil {
			return affected, err
		}
		obs.ObserveRetentionDeleted("conversations", int(deleted))
		affected += int(deleted)
		if deleted < retentionDeleteBatch {
			break
		}
		if err := ctx.Err(); err != nil {
			return affected, err
		}
	}
	return affected, nil
}
