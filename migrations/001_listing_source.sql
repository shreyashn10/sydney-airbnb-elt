-- Upgrade an EMPTY legacy listing table. Never infer filenames from scrape dates.
-- For populated databases, preserve the old database and replay in a fresh one.
begin;
lock table bronze.airbnb_listings_raw in access exclusive mode;
do $$
begin
    if exists (select 1 from bronze.airbnb_listings_raw) then
        raise exception 'Preserve the populated table and replay original files in a new database';
    end if;
end $$;
alter table bronze.airbnb_listings_raw
    add column source_file text not null,
    add column source_month date not null check (extract(day from source_month) = 1),
    add check (source_file = to_char(source_month, 'MM_YYYY') || '.csv');
create index listings_source_file_idx on bronze.airbnb_listings_raw (source_file);
commit;
