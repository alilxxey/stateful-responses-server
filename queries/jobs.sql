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
--
-- responses' primary key is (id, created_at), not id alone, so a plain join on
-- id could in principle match more than one physical row and hand the worker
-- an arbitrary owner_id from whichever row won. claimed can never hold more
-- than one row (the inner select already limits the claim to one), so
-- resolving the response does not need the per-row LATERAL the response and
-- prefix chain walks use for a many-row recursion: the resolved CTE joins
-- responses to claimed once and applies the same created_at desc limit 1
-- tie-break those walks use. A named CTE also keeps sqlc's left-join
-- nullability inference correct for owner_id/model, which an inline derived
-- table or LATERAL subquery does not -- verified while writing this query.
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
),
resolved as (
    select r.*
    from responses r
    join claimed on claimed.response_id = r.id
    order by r.created_at desc
    limit 1
)
select
    claimed.response_id,
    claimed.state,
    claimed.locked_by,
    claimed.locked_at,
    claimed.attempts,
    claimed.run_after,
    claimed.created_at,
    resolved.owner_id,
    resolved.model,
    resolved.conversation_id,
    resolved.previous_response_id
from claimed
left join resolved on true;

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
