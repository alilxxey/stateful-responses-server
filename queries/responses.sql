-- conversation_id is optional. When supplied, the insert proceeds only if a
-- conversation with that id exists for this owner: a foreign key alone would
-- let the insert succeed against someone else's conversation (the row exists,
-- so the constraint is satisfied), and would fail distinctly for a missing id
-- versus succeed for a foreign one. That asymmetry is an existence oracle over
-- another tenant's identifiers, so both cases collapse here into zero rows.
-- name: InsertResponse :one
insert into responses (
    id,
    owner_id,
    conversation_id,
    previous_response_id,
    model,
    status,
    background,
    instructions,
    metadata,
    tools_raw,
    request_raw,
    created_at
)
select
    @id,
    @owner_id,
    sqlc.narg('conversation_id')::text,
    sqlc.narg('previous_response_id')::text,
    @model,
    @status,
    @background,
    sqlc.narg('instructions')::text,
    @metadata,
    sqlc.narg('tools_raw')::bytea,
    sqlc.narg('request_raw')::bytea,
    coalesce(sqlc.narg('created_at')::timestamptz, now())
where sqlc.narg('conversation_id')::text is null
   or exists (
       select 1
       from conversations c
       where c.id = sqlc.narg('conversation_id')::text
         and c.owner_id = @owner_id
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
    completed_at = coalesce(sqlc.narg('completed_at')::timestamptz, completed_at),
    model = coalesce(sqlc.narg('model')::text, model)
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
--
-- previous_response_id carries no foreign key, so nothing stops it from
-- pointing into a cycle; visited carries every id seen so far and the
-- recursive term refuses to step onto one of them again, so a cycle
-- terminates instead of alternating rows until max_depth is exhausted.
--
-- The table's primary key is (id, created_at), not id alone, so a plain join
-- on id could in principle match more than one physical row per hop and fan
-- the recursion out. Both the anchor and the recursive term resolve a hop
-- through a LATERAL subquery ordered by created_at desc limit 1, the same
-- tie-break GetResponse itself uses, so every hop is exactly one row.
-- name: WalkResponseChain :many
with recursive chain as (
    select
        head.id,
        head.owner_id,
        head.conversation_id,
        head.previous_response_id,
        head.model,
        head.status,
        head.instructions,
        head.created_at,
        1::int as depth,
        array[head.id]::text[] as visited
    from (
        select *
        from responses r
        where r.id = @response_id
          and r.owner_id = @owner_id
        order by r.created_at desc
        limit 1
    ) head
    union all
    select
        parent.id,
        parent.owner_id,
        parent.conversation_id,
        parent.previous_response_id,
        parent.model,
        parent.status,
        parent.instructions,
        parent.created_at,
        child.depth + 1,
        child.visited || parent.id
    from chain child
    join lateral (
        select *
        from responses r2
        where r2.id = child.previous_response_id
          and r2.owner_id = @owner_id
        order by r2.created_at desc
        limit 1
    ) parent on true
    where child.depth < @max_depth::int
      and not (parent.id = any (child.visited))
)
select
    id,
    owner_id,
    conversation_id,
    previous_response_id,
    model,
    status,
    instructions,
    created_at,
    depth
from chain
order by depth asc;
