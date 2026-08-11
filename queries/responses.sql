-- name: InsertResponse :one
insert into responses (
    id,
    owner_id,
    conversation_id,
    previous_response_id,
    model,
    status,
    background,
    metadata,
    tools_raw,
    request_raw,
    created_at
) values (
    @id,
    @owner_id,
    sqlc.narg('conversation_id'),
    sqlc.narg('previous_response_id'),
    @model,
    @status,
    @background,
    @metadata,
    sqlc.narg('tools_raw'),
    sqlc.narg('request_raw'),
    coalesce(sqlc.narg('created_at')::timestamptz, now())
)
returning *;

-- name: GetResponse :one
select *
from responses
where id = @id
  and owner_id = @owner_id
order by created_at desc
limit 1;

-- name: UpdateResponseStatus :execrows
update responses
set status = @status,
    error = coalesce(sqlc.narg('error')::jsonb, error),
    incomplete_details = coalesce(sqlc.narg('incomplete_details')::jsonb, incomplete_details),
    completed_at = coalesce(sqlc.narg('completed_at')::timestamptz, completed_at)
where id = @id
  and owner_id = @owner_id;

-- name: UpdateResponseUsage :execrows
update responses
set usage = @usage
where id = @id
  and owner_id = @owner_id;

-- Terminal states are final: a late worker must not resurrect a cancelled response.
-- name: CancelResponse :execrows
update responses
set status = 'cancelled',
    completed_at = now()
where id = @id
  and owner_id = @owner_id
  and status in ('queued', 'in_progress');

-- name: DeleteResponse :execrows
delete from responses
where id = @id
  and owner_id = @owner_id;

-- Reaper for responses left in flight by a pod that died mid-stream.
-- name: FailStaleResponses :many
update responses
set status = 'failed',
    error = @error,
    completed_at = now()
where status = 'in_progress'
  and background = false
  and created_at < now() - make_interval(secs => @stale_after_seconds::double precision)
returning id, owner_id, created_at;

-- Walks the previous_response_id chain upward. The owner filter is applied to every
-- level, not only the head, so a chain may never cross a tenant boundary.
-- name: WalkResponseChain :many
with recursive chain as (
    select
        r.id,
        r.owner_id,
        r.conversation_id,
        r.previous_response_id,
        r.model,
        r.status,
        r.created_at,
        1::int as depth
    from responses r
    where r.id = @response_id
      and r.owner_id = @owner_id
    union all
    select
        parent.id,
        parent.owner_id,
        parent.conversation_id,
        parent.previous_response_id,
        parent.model,
        parent.status,
        parent.created_at,
        child.depth + 1
    from responses parent
    join chain child on parent.id = child.previous_response_id
    where parent.owner_id = @owner_id
      and child.depth < @max_depth::int
)
select
    id,
    owner_id,
    conversation_id,
    previous_response_id,
    model,
    status,
    created_at,
    depth
from chain
order by depth asc;
