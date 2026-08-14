-- Partitioned tables drop whole months instead of deleting rows; these two calls
-- are the retention mechanism for responses, items and prefix_blobs.
-- name: EnsurePartitions :many
select srs_ensure_partitions(@ahead_months::int) as partition_name;

-- The retention window travels as seconds and becomes an interval only here,
-- rather than being truncated to whole days in Go: a caller's Duration is
-- honoured exactly this way, so a sub-day window can never be widened into
-- deleting rows that have not actually aged out yet.
-- name: DropExpiredPartitions :many
select srs_drop_old_partitions(make_interval(secs => @retention_seconds::double precision)) as partition_name;

-- srs_maintain_partitions() is deliberately not exposed here: it returns a two
-- column table, which sqlc collapses into a single opaque value. It stays a psql
-- and cron entry point; callers in Go use the two scalar functions above.

-- conversations is not partitioned, so it needs row-level retention. Bounded by
-- row_limit so one call never holds a long delete lock; the caller re-invokes
-- this to work through a larger backlog rather than this query growing its own
-- limit unbounded.
-- name: SelectExpiredConversationIDs :many
select id
from conversations
where created_at < now() - make_interval(secs => @retention_seconds::double precision)
order by created_at asc
limit @row_limit;

-- Cascade half of DeleteExpiredConversations (internal/store/postgres_rest.go):
-- items and prefix_blobs carry no FK to conversations at all, only responses
-- does (on delete cascade), so deleting a conversation without this and its
-- sibling below leaves every item and prefix blob of its responses behind,
-- reachable forever by response_id even though the conversation that reached
-- them is gone. Same shape as DeleteResponse's own cascade, scoped to a batch
-- of conversation ids instead of one response id.
-- name: DeleteItemsForConversations :execrows
delete from items
using responses
where items.response_id = responses.id
  and responses.conversation_id = any (@conversation_ids::text[]);

-- name: DeletePrefixBlobsForConversations :execrows
delete from prefix_blobs
using responses
where prefix_blobs.response_id = responses.id
  and responses.conversation_id = any (@conversation_ids::text[]);

-- responses.conversation_id cascades from this delete on its own (see
-- migrations/00001_core_schema.sql); the two statements above must run first
-- because once this commits there is no join left back to the responses that
-- belonged to these conversations.
-- name: DeleteConversationsByID :execrows
delete from conversations
where id = any (@ids::text[]);

-- name: DeleteFinishedJobs :execrows
delete from jobs
where state in ('done', 'failed')
  and created_at < now() - make_interval(secs => @retention_seconds::double precision);
