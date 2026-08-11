-- Partitioned tables drop whole months instead of deleting rows; these two calls
-- are the retention mechanism for responses, items and prefix_blobs.
-- name: EnsurePartitions :many
select srs_ensure_partitions(@ahead_months::int) as partition_name;

-- name: DropExpiredPartitions :many
select srs_drop_old_partitions(make_interval(days => @retention_days::int)) as partition_name;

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
    where created_at < now() - make_interval(days => @retention_days::int)
    order by created_at asc
    limit @row_limit
) expired
where c.id = expired.id;

-- name: DeleteFinishedJobs :execrows
delete from jobs
where state in ('done', 'failed')
  and created_at < now() - make_interval(days => @retention_days::int);
