-- +goose Up

-- No foreign key to responses: that table is partitioned and its primary key is
-- (id, created_at), so a single-column reference is not expressible. A claim that
-- resolves to a missing response is handled by the worker.
create table jobs (
    response_id text primary key,
    state       text not null default 'queued',
    locked_by   text,
    locked_at   timestamptz,
    attempts    int not null default 0,
    run_after   timestamptz not null default now(),
    created_at  timestamptz not null default now(),
    constraint jobs_state_check check (state in ('queued', 'running', 'done', 'failed'))
);

-- Drives the FOR UPDATE SKIP LOCKED claim: the partial predicate keeps the index
-- the size of the backlog rather than the size of the table.
create index jobs_claim_idx on jobs (run_after, created_at)
    where state = 'queued';

create index jobs_stale_idx on jobs (locked_at)
    where state = 'running';

create index jobs_created_idx on jobs (created_at);

-- +goose Down

drop table if exists jobs;
