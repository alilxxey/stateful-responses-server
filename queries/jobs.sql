-- name: EnqueueJob :exec
insert into jobs (
    response_id,
    state,
    run_after
) values (
    @response_id,
    'queued',
    coalesce(sqlc.narg('run_after')::timestamptz, now())
)
on conflict (response_id) do nothing;

-- SKIP LOCKED lets every worker take a different row without a broker: the inner
-- select locks exactly one candidate and concurrent claimers step over it.
-- The join carries owner_id out of responses so the worker's later reads stay
-- tenant-filtered; it is a left join so a job whose response is gone is still
-- claimed and can be failed instead of being retried forever.
-- name: ClaimJob :one
with claimed as (
    update jobs
    set state = 'running',
        locked_by = @locked_by,
        locked_at = now(),
        attempts = attempts + 1
    where response_id = (
        select response_id
        from jobs
        where state = 'queued'
          and run_after <= now()
        order by run_after asc, created_at asc
        for update skip locked
        limit 1
    )
    returning response_id, state, locked_by, locked_at, attempts, run_after, created_at
)
select
    claimed.response_id,
    claimed.state,
    claimed.locked_by,
    claimed.locked_at,
    claimed.attempts,
    claimed.run_after,
    claimed.created_at,
    r.owner_id,
    r.model,
    r.conversation_id,
    r.previous_response_id
from claimed
left join responses r on r.id = claimed.response_id;

-- name: FinishJob :execrows
update jobs
set state = @state,
    locked_by = null,
    locked_at = null
where response_id = @response_id
  and state = 'running';

-- name: RescheduleJob :execrows
update jobs
set state = 'queued',
    locked_by = null,
    locked_at = null,
    run_after = @run_after
where response_id = @response_id
  and state = 'running';

-- Requeues work whose owner pod died while holding the row.
-- name: ReapStaleJobs :many
update jobs
set state = 'queued',
    locked_by = null,
    locked_at = null
where state = 'running'
  and locked_at < now() - make_interval(secs => @stale_after_seconds::double precision)
returning response_id, attempts;

-- name: CountJobsByState :many
select state, count(*)::bigint as job_count
from jobs
group by state;

-- Oldest queued job, for the queue-wait metric.
-- name: OldestQueuedJobAge :one
select coalesce(extract(epoch from now() - min(run_after)), 0)::double precision as age_seconds
from jobs
where state = 'queued'
  and run_after <= now();
