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
-- row_limit and driven from a subquery so one call never holds a long delete lock.
-- name: DeleteExpiredConversations :execrows
delete from conversations c
using (
    select id
    from conversations
    where created_at < now() - make_interval(secs => @retention_seconds::double precision)
    order by created_at asc
    limit @row_limit
) expired
where c.id = expired.id;

-- name: DeleteFinishedJobs :execrows
delete from jobs
where state in ('done', 'failed')
  and created_at < now() - make_interval(secs => @retention_seconds::double precision);
