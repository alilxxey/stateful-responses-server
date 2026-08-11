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

-- Walks from a response back to its nearest snapshot, so the caller replays
-- snapshot + deltas in depth-descending order. Recursion stops at kind = 0.
-- Assumes at most one live blob per response: the recursive term of a UNION ALL
-- cannot carry its own ORDER BY / LIMIT, so it cannot pick a newest row per level.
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
        1::int as depth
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
        child.depth + 1
    from prefix_blobs parent
    join chain child on parent.response_id = child.parent_id
    where child.kind = 1
      and child.depth < @max_depth::int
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
