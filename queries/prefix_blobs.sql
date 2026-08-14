-- name: InsertPrefixBlob :exec
insert into prefix_blobs (
    response_id,
    kind,
    parent_id,
    body,
    raw_len,
    prompt_hash,
    created_at
) values (
    @response_id,
    @kind,
    sqlc.narg('parent_id'),
    @body,
    @raw_len,
    @prompt_hash,
    coalesce(sqlc.narg('created_at')::timestamptz, now())
);

-- name: GetPrefixBlob :one
select *
from prefix_blobs
where response_id = @response_id
order by created_at desc
limit 1;

-- Cascade half of DeleteResponse (internal/store/postgres.go). prefix_blobs
-- carries no owner_id column (see PrefixStore's own doc comment in
-- internal/store/store.go), so this statement is safe to run unconditionally
-- by response_id alone only because DeleteResponse's own transaction has
-- already matched and removed a real row for this owner before ever
-- reaching it.
-- name: DeletePrefixBlobsForResponse :execrows
delete from prefix_blobs
where response_id = @response_id;

-- Walks from a response back to its nearest snapshot, so the caller replays
-- snapshot + deltas in depth-descending order. Recursion stops at kind = 0.
--
-- parent_id carries no foreign key, so nothing stops it from pointing into a
-- cycle; visited carries every response_id seen so far and the recursive term
-- refuses to step onto one of them again, so a cycle terminates instead of
-- alternating rows until max_depth is exhausted.
--
-- The table's primary key is (response_id, created_at), not response_id
-- alone, so a plain join on response_id could in principle match more than
-- one physical row per hop and fan the recursion out. Both the anchor and the
-- recursive term resolve a hop through a subquery/LATERAL ordered by
-- created_at desc limit 1, the same tie-break GetPrefixBlob itself uses, so
-- every hop is exactly one row.
-- name: WalkPrefixChain :many
with recursive chain as (
    select
        head.response_id,
        head.kind,
        head.parent_id,
        head.body,
        head.raw_len,
        head.prompt_hash,
        head.created_at,
        1::int as depth,
        array[head.response_id]::text[] as visited
    from (
        select *
        from prefix_blobs newest
        where newest.response_id = @response_id
        order by newest.created_at desc
        limit 1
    ) head
    union all
    select
        parent.response_id,
        parent.kind,
        parent.parent_id,
        parent.body,
        parent.raw_len,
        parent.prompt_hash,
        parent.created_at,
        child.depth + 1,
        child.visited || parent.response_id
    from chain child
    join lateral (
        select *
        from prefix_blobs p2
        where p2.response_id = child.parent_id
        order by p2.created_at desc
        limit 1
    ) parent on true
    where child.kind = 1
      and child.depth < @max_depth::int
      and not (parent.response_id = any (child.visited))
)
select
    response_id,
    kind,
    parent_id,
    body,
    raw_len,
    prompt_hash,
    created_at,
    depth
from chain
order by depth desc;
