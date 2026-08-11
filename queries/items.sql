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

-- Batch path for a finished turn. A worker that appends output items and
-- then dies before its status update gets rescheduled and replays the same
-- batch; ON CONFLICT (id, created_at) DO NOTHING makes that a no-op instead
-- of duplicated history. A turn is a handful of items, never thousands, so a
-- multi-row insert costs nothing next to COPY and buys the conflict clause,
-- which the COPY protocol cannot express. RETURNING reports exactly the rows
-- that were actually written, so the caller can count metrics only for those.
-- name: InsertItems :many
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
)
select id, response_id, conversation_id, owner_id, origin, seq, type, role, call_id, payload, created_at
from jsonb_to_recordset(@batch::jsonb) as t (
    id text,
    response_id text,
    conversation_id text,
    owner_id text,
    origin smallint,
    seq int,
    type text,
    role text,
    call_id text,
    payload jsonb,
    created_at timestamptz
)
on conflict (id, created_at) do nothing
returning *;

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

-- GET /v1/responses/{id}/input_items, default order desc, keyset on the
-- tuple (seq, id). seq alone is not a total order: two input items can share
-- a seq (no unique index enforces otherwise), so ordering and the boundary
-- both fall back to id as a tiebreak, matching items_response_idx plus id.
-- after_id is accepted so this query can express a fully correct, exclusive,
-- never-drops-a-row boundary when both halves of the cursor are supplied.
-- InputItemPage (internal/store/store.go) carries only AfterSeq today, so
-- the Go call site always passes after_id = null past page one; with
-- after_id null this degrades to the previous seq-only exclusive boundary,
-- which still cannot disambiguate two rows sharing the boundary seq. Closing
-- that gap for real callers needs InputItemPage to carry the id half of the
-- cursor, which is a contract change outside the scope of this query.
-- name: ListResponseInputItemsDesc :many
select *
from items
where response_id = @response_id
  and owner_id = @owner_id
  and origin = 0
  and (
      sqlc.narg('after_seq')::int is null
      or seq < sqlc.narg('after_seq')::int
      or (seq = sqlc.narg('after_seq')::int and sqlc.narg('after_id')::text is not null and id < sqlc.narg('after_id')::text)
  )
order by seq desc, id desc
limit @row_limit;

-- name: ListResponseInputItemsAsc :many
select *
from items
where response_id = @response_id
  and owner_id = @owner_id
  and origin = 0
  and (
      sqlc.narg('after_seq')::int is null
      or seq > sqlc.narg('after_seq')::int
      or (seq = sqlc.narg('after_seq')::int and sqlc.narg('after_id')::text is not null and id > sqlc.narg('after_id')::text)
  )
order by seq asc, id asc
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
