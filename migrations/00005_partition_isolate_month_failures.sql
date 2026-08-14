-- +goose Up

-- Each (table, month) pair below runs inside its own begin/exception/end
-- block, which PL/pgSQL implements with an implicit savepoint: an exception
-- there rolls back only that one iteration's own attempt, and the loop
-- continues to the next pair. Without this, a single (table, month) pair
-- already poisoned - the default-partition scenario migration 00001's own
-- comment warns about, a row landed there before its own month partition
-- could be created - would propagate its exception out of the whole
-- PL/pgSQL call, which runMaintenanceLocked rolls back as one transaction;
-- that would abort every OTHER (table, month) pair the same call would
-- otherwise have created too, including an earlier, unpoisoned month for
-- the same table and every month for the other two tables, not merely the
-- one pair that actually failed. The failure itself is not silently
-- dropped - it surfaces as a Postgres WARNING naming the table and month -
-- it only stops blocking every other pair's own forward progress.
-- +goose StatementBegin
create or replace function srs_ensure_partitions(ahead_months int default 3)
returns setof text
language plpgsql
as $fn$
declare
    parent_table text;
    month_start  date;
    base_month   date := date_trunc('month', now() at time zone 'UTC')::date;
    created      text;
    offset_month int;
begin
    if ahead_months < 0 then
        raise exception 'ahead_months must not be negative, got %', ahead_months;
    end if;

    foreach parent_table in array srs_partitioned_tables() loop
        for offset_month in 0..ahead_months loop
            month_start := (base_month + make_interval(months => offset_month))::date;
            begin
                created := srs_create_month_partition(parent_table, month_start);
            exception when others then
                raise warning 'srs_ensure_partitions: % % failed, skipping: %', parent_table, month_start, sqlerrm;
                created := null;
            end;
            if created is not null then
                return next created;
            end if;
        end loop;
    end loop;
end;
$fn$;
-- +goose StatementEnd

-- +goose Down

-- Restores migration 00003's original definition exactly, so a down
-- migration is a true inverse rather than merely dropping the function
-- outright and forcing a re-run of an earlier migration to get it back.
-- +goose StatementBegin
create or replace function srs_ensure_partitions(ahead_months int default 3)
returns setof text
language plpgsql
as $fn$
declare
    parent_table text;
    month_start  date;
    base_month   date := date_trunc('month', now() at time zone 'UTC')::date;
    created      text;
    offset_month int;
begin
    if ahead_months < 0 then
        raise exception 'ahead_months must not be negative, got %', ahead_months;
    end if;

    foreach parent_table in array srs_partitioned_tables() loop
        for offset_month in 0..ahead_months loop
            month_start := (base_month + make_interval(months => offset_month))::date;
            created := srs_create_month_partition(parent_table, month_start);
            if created is not null then
                return next created;
            end if;
        end loop;
    end loop;
end;
$fn$;
-- +goose StatementEnd
