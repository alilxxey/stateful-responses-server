-- +goose Up

-- A rebuild from items has only ChainEntry to work from, never the raw
-- request body: recovering instructions by re-parsing request_raw would
-- mean treating audit material as a second source of validated meaning,
-- which this codebase already rules out everywhere else. A column makes
-- the leading system message a fact the chain walk itself can return,
-- the same way every other field a rebuild needs already is one.
alter table responses add column instructions text;

-- +goose Down

alter table responses drop column if exists instructions;
