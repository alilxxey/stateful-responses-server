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
-- json_to_recordset, not jsonb_to_recordset: casting @batch to jsonb would
-- parse and normalise the whole tree up front, corrupting each row's payload
-- before it ever reaches the payload column below (see that column's own
-- comment in the schema). json_to_recordset keeps the batch as text end to
-- end, so the substring it hands back for payload is exactly what the caller
-- put there.
select id, response_id, conversation_id, owner_id, origin, seq, type, role, call_id, payload, created_at
from json_to_recordset(@batch::json) as t (
    id text,
    response_id text,
    conversation_id text,
    owner_id text,
    origin smallint,
    seq int,
    type text,
    role text,
    call_id text,
    payload json,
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

-- Row count for a whole chain, without fetching or decoding a single
-- payload: a rendered message never outnumbers the stored rows that
-- produced it (several rows routinely collapse into one rendered message,
-- never the reverse), so this row count is the one ceiling a bound check
-- can apply identically whether it is measuring a fresh render or a
-- decompressed prefix blob that has no rows of its own left to count.
-- name: CountItemsForResponses :one
select count(*)
from items
where response_id = any (@response_ids::text[])
  and owner_id = @owner_id;

-- name: GetItem :one
select *
from items
where id = @id
  and owner_id = @owner_id
order by created_at desc
limit 1;

-- Resolves a function_call_output back to its call. Indexed column, never a
-- jsonb search. call_id is written for both a function_call and its own
-- function_call_output (translate.ToStored sets it on either), and the
-- output is always the later of the two in a real tool round trip, so the
-- type filter is load-bearing: without it, "order by created_at desc limit
-- 1" resolves to the output the caller already holds instead of the call
-- this query exists to find.
-- name: GetItemByCallID :one
select *
from items
where call_id = @call_id
  and owner_id = @owner_id
  and type = 'function_call'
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
-- after_id pairs with after_seq to give an exact, exclusive, never-drops-a-row
-- boundary; InputItemPage.AfterID (internal/store/store.go) carries it end to
-- end from ListInputItems, which the API layer's opaque item-id "after"
-- cursor resolves into both halves before calling in. after_id can still be
-- null on its own (page one, always), in which case the boundary falls back
-- to seq alone and cannot disambiguate two rows sharing that seq.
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

-- Cascade half of DeleteResponse (internal/store/postgres.go): items are
-- reachable by response_id and owner_id alone (ListItemsForResponses,
-- ListResponseItems, ListInputItems), never through a join back to the
-- responses row itself, so a response's own delete leaves every one of its
-- item rows fully reachable forever unless this runs alongside it.
-- name: DeleteItemsForResponse :execrows
delete from items
where response_id = @response_id
  and owner_id = @owner_id;
