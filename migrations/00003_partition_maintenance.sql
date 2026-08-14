-- +goose Up

-- +goose StatementBegin
create or replace function srs_partitioned_tables()
returns text[]
language sql
immutable
as $fn$
    select array['responses', 'items', 'prefix_blobs']::text[];
$fn$;
-- +goose StatementEnd

-- +goose StatementBegin
create or replace function srs_create_month_partition(parent_table text, month_start date)
returns text
language plpgsql
as $fn$
declare
    child_name   text;
    schema_name  text := current_schema();
    -- Bounds are pinned to UTC. Rendering a bare date literal would resolve it in
    -- the session time zone, so the same migration would produce different bounds
    -- on two servers and rows would land in the neighbouring month.
    range_from   timestamptz := (month_start::timestamp) at time zone 'UTC';
    range_to     timestamptz := ((month_start + interval '1 month')::timestamp) at time zone 'UTC';
begin
    child_name := format('%s_p%s', parent_table, to_char(month_start, 'YYYYMM'));

    if to_regclass(format('%I.%I', schema_name, child_name)) is not null then
        return null;
    end if;

    execute format(
        'create table %I.%I partition of %I.%I for values from (%L) to (%L)',
        schema_name, child_name, schema_name, parent_table, range_from, range_to
    );

    return child_name;
end;
$fn$;
-- +goose StatementEnd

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

-- +goose StatementBegin
create or replace function srs_drop_old_partitions(retention interval default interval '30 days')
returns setof text
language plpgsql
as $fn$
declare
    rec         record;
    cutoff      timestamptz := now() - retention;
    month_start date;
    upper_bound timestamptz;
begin
    for rec in
        select c.relname::text as child_name,
               p.relname::text as parent_name,
               cn.nspname::text as schema_name
        from pg_inherits i
        join pg_class c on c.oid = i.inhrelid
        join pg_class p on p.oid = i.inhparent
        join pg_namespace cn on cn.oid = c.relnamespace
        join pg_namespace pn on pn.oid = p.relnamespace
        where p.relname = any (srs_partitioned_tables())
          and pn.nspname = current_schema()
        order by c.relname
    loop
        -- Selection is by name on purpose. A partition this service did not create,
        -- the DEFAULT partition included, is never a drop candidate.
        if rec.child_name !~ ('^' || rec.parent_name || '_p[0-9]{6}$') then
            continue;
        end if;

        month_start := to_date(right(rec.child_name, 6), 'YYYYMM');
        upper_bound := ((month_start + interval '1 month')::timestamp) at time zone 'UTC';

        if upper_bound <= cutoff then
            execute format('drop table %I.%I', rec.schema_name, rec.child_name);
            return next rec.child_name;
        end if;
    end loop;
end;
$fn$;
-- +goose StatementEnd

-- +goose StatementBegin
create or replace function srs_maintain_partitions(
    ahead_months int default 3,
    retention interval default interval '30 days'
)
returns table (action text, partition_name text)
language plpgsql
as $fn$
begin
    -- Create before drop: a failed create must not leave the window short.
    return query select 'created'::text, part_name from srs_ensure_partitions(ahead_months) as part_name;
    return query select 'dropped'::text, part_name from srs_drop_old_partitions(retention) as part_name;
end;
$fn$;
-- +goose StatementEnd

select srs_ensure_partitions(3);

-- +goose Down

drop function if exists srs_maintain_partitions(int, interval);
drop function if exists srs_drop_old_partitions(interval);
drop function if exists srs_ensure_partitions(int);
drop function if exists srs_create_month_partition(text, date);
drop function if exists srs_partitioned_tables();
