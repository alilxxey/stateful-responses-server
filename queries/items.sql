-- name: InsertItem :exec
insert into items (
    id,
    response_id,
    conversation_id,
    owner_id,
    origin,
    seq,
    type,
    role,
    call_id,
    payload,
    created_at
) values (
    @id,
    @response_id,
    sqlc.narg('conversation_id'),
    @owner_id,
    @origin,
    @seq,
    @type,
    sqlc.narg('role'),
    sqlc.narg('call_id'),
    @payload,
    coalesce(sqlc.narg('created_at')::timestamptz, now())
);

-- Batch path for a finished turn: COPY into a partitioned table routes rows itself.
-- name: InsertItems :copyfrom
insert into items (
    id,
    response_id,
    conversation_id,
    owner_id,
    origin,
    seq,
    type,
    role,
    call_id,
    payload,
    created_at
) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);

-- name: ListResponseItems :many
select *
from items
where response_id = @response_id
  and owner_id = @owner_id
order by origin asc, seq asc;

-- History rebuild for a whole chain in one round trip.
-- name: ListItemsForResponses :many
select *
from items
where response_id = any (@response_ids::text[])
  and owner_id = @owner_id
order by response_id asc, origin asc, seq asc;

-- name: GetItem :one
select *
from items
where id = @id
  and owner_id = @owner_id
order by created_at desc
limit 1;

-- Resolves a function_call_output back to its call. Indexed column, never a jsonb search.
-- name: GetItemByCallID :one
select *
from items
where call_id = @call_id
  and owner_id = @owner_id
order by created_at desc
limit 1;

-- name: DeleteItem :execrows
delete from items
where id = @id
  and owner_id = @owner_id;

-- GET /v1/responses/{id}/input_items, default order desc, keyset on seq.
-- name: ListResponseInputItemsDesc :many
select *
from items
where response_id = @response_id
  and owner_id = @owner_id
  and origin = 0
  and (sqlc.narg('after_seq')::int is null or seq < sqlc.narg('after_seq')::int)
order by seq desc
limit @row_limit;

-- name: ListResponseInputItemsAsc :many
select *
from items
where response_id = @response_id
  and owner_id = @owner_id
  and origin = 0
  and (sqlc.narg('after_seq')::int is null or seq > sqlc.narg('after_seq')::int)
order by seq asc
limit @row_limit;

-- Keyset pagination over (created_at, id), matching items_conversation_idx.
-- Offset pagination is not offered: the list is append-heavy and offsets drift.
-- name: ListConversationItemsDesc :many
select *
from items
where conversation_id = @conversation_id
  and owner_id = @owner_id
  and (
      sqlc.narg('after_created_at')::timestamptz is null
      or (created_at, id) < (sqlc.narg('after_created_at')::timestamptz, sqlc.narg('after_id')::text)
  )
order by created_at desc, id desc
limit @row_limit;

-- name: ListConversationItemsAsc :many
select *
from items
where conversation_id = @conversation_id
  and owner_id = @owner_id
  and (
      sqlc.narg('after_created_at')::timestamptz is null
      or (created_at, id) > (sqlc.narg('after_created_at')::timestamptz, sqlc.narg('after_id')::text)
  )
order by created_at asc, id asc
limit @row_limit;

-- name: DeleteConversationItem :execrows
delete from items
where id = @id
  and conversation_id = @conversation_id
  and owner_id = @owner_id;
