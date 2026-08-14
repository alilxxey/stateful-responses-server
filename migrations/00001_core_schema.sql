-- +goose Up

create table conversations (
    id         text primary key,
    owner_id   text not null,
    metadata   jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now()
);

create index conversations_owner_created_idx on conversations (owner_id, created_at desc);

-- conversations is not partitioned, so retention has to delete rows by age.
create index conversations_created_idx on conversations (created_at);

create table responses (
    id                   text not null,
    owner_id             text not null,
    conversation_id      text references conversations (id) on delete cascade,
    previous_response_id text,
    model                text not null,
    status               text not null,
    background           boolean not null default false,
    usage                jsonb,
    error                jsonb,
    incomplete_details   jsonb,
    metadata             jsonb not null default '{}'::jsonb,
    tools_raw            bytea,
    request_raw          bytea,
    created_at           timestamptz not null default now(),
    completed_at         timestamptz,
    -- PostgreSQL requires the partition key in every unique constraint, so the
    -- logical key `id` is widened with created_at. Uniqueness of `id` alone is
    -- guaranteed by the ULID generator, not by the database.
    primary key (id, created_at),
    constraint responses_status_check check (
        status in ('queued', 'in_progress', 'completed', 'incomplete', 'failed', 'cancelled')
    )
) partition by range (created_at);

create index responses_prev_idx on responses (previous_response_id)
    where previous_response_id is not null;

create index responses_owner_created_idx on responses (owner_id, created_at desc);

-- Without this the cascade from conversations scans every responses partition.
create index responses_conversation_idx on responses (conversation_id, created_at)
    where conversation_id is not null;

create table items (
    id              text not null,
    response_id     text not null,
    conversation_id text,
    owner_id        text not null,
    origin          smallint not null,
    seq             int not null,
    type            text not null,
    role            text,
    -- Indexed column, never a jsonb search: the payload shape varies per item type.
    call_id         text,
    -- json, not jsonb: jsonb parses into a binary tree and always reserializes
    -- canonically, which reorders keys, drops all but the last of a duplicate
    -- key, and rewrites whitespace. json is stored as the input text and hands
    -- it back unchanged. call_id above is the reason payload is never queried
    -- into, so jsonb's indexing and containment buy nothing here, while its
    -- normalisation actively breaks the byte-for-byte replay an unmodelled
    -- item depends on. The neighbouring columns that carry a client's exact
    -- bytes (tools_raw, request_raw on responses) are bytea for the same
    -- reason; this one is json because it still has to parse as JSON on the
    -- way in, just not be re-encoded on the way out.
    payload         json not null,
    created_at      timestamptz not null default now(),
    primary key (id, created_at),
    constraint items_origin_check check (origin in (0, 1))
) partition by range (created_at);

create index items_response_idx on items (response_id, origin, seq);

create index items_call_id_idx on items (call_id)
    where call_id is not null;

create index items_conversation_idx on items (conversation_id, created_at, id)
    where conversation_id is not null;

create table prefix_blobs (
    response_id text not null,
    kind        smallint not null,
    parent_id   text,
    body        bytea not null,
    raw_len     int not null,
    prompt_hash bytea not null,
    created_at  timestamptz not null default now(),
    primary key (response_id, created_at),
    constraint prefix_blobs_kind_check check (kind in (0, 1))
) partition by range (created_at);

-- A DEFAULT partition means an insert whose created_at falls outside every existing
-- month partition still succeeds. It must be kept empty: creating a month partition
-- takes ACCESS EXCLUSIVE on the default and scans it to prove no row belongs to the
-- new range, so maintenance has to run far enough ahead of the clock.
create table responses_default partition of responses default;
create table items_default partition of items default;
create table prefix_blobs_default partition of prefix_blobs default;

-- +goose Down

drop table if exists prefix_blobs;
drop table if exists items;
drop table if exists responses;
drop table if exists conversations;
