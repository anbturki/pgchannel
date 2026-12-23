do $setup$
begin
  perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('pgchannel setup', 0));
  if pg_catalog.current_setting('wal_level') <> 'logical' then
    raise exception 'Postgres must run with wal_level = logical';
  end if;
  if exists (select from pg_catalog.pg_namespace n where n.nspname = 'realtime'
      and pg_catalog.obj_description(n.oid, 'pg_namespace') is distinct from 'pgchannel') then
    raise exception 'the schema realtime exists and is not pgchannel''s';
  end if;
  if not exists (select from pg_catalog.pg_roles where rolname = 'anon') then
    create role anon nologin noinherit;
  end if;
  if not exists (select from pg_catalog.pg_roles where rolname = 'authenticated') then
    create role authenticated nologin noinherit;
  end if;
  if exists (select from pg_catalog.pg_roles where rolname in ('anon', 'authenticated')
      and (rolsuper or rolbypassrls)) then
    raise exception 'the roles anon and authenticated must not be superusers or bypass row level security';
  end if;
  -- A login of someone else's must not lose its password and privileges to this setup.
  if exists (select from pg_catalog.pg_roles r where r.rolname in ({{login_text}}, {{feed_text}})
      and (r.rolsuper or r.rolbypassrls
        or pg_catalog.shobj_description(r.oid, 'pg_authid') is distinct from 'pgchannel')) then
    raise exception 'a login in the URLs already exists and is not pgchannel''s; choose two new names';
  end if;
  if not exists (select from pg_catalog.pg_roles where rolname = {{login_text}}) then
    create role {{login}};
    comment on role {{login}} is 'pgchannel';
  end if;
  if not exists (select from pg_catalog.pg_roles where rolname = {{feed_text}}) then
    create role {{feed}};
    comment on role {{feed}} is 'pgchannel';
  end if;
end
$setup$;

-- Two logins on purpose: policies run code of the tables' owners as the first, so it must
-- never hold REPLICATION, which reads every change of the whole Postgres server.
alter role {{login}} login noinherit noreplication password {{login_password}};
alter role {{feed}} login noinherit replication password {{feed_password}};
grant anon, authenticated to {{login}};
grant connect on database {{database}} to {{login}}, {{feed}};

create schema if not exists realtime;
comment on schema realtime is 'pgchannel';
grant usage on schema realtime to public;

-- Never holds a committed row: a private join writes probe rows, reads and writes them as the
-- caller under the policies on this table, and rolls back.
create table if not exists realtime.messages (
  id uuid primary key default pg_catalog.gen_random_uuid(),
  topic text not null,
  extension text not null check (extension in ('broadcast', 'presence')),
  event text,
  payload jsonb,
  private boolean not null default true,
  inserted_at timestamptz not null default pg_catalog.now()
);
alter table realtime.messages enable row level security;
grant select, insert on realtime.messages to {{login}}, anon, authenticated;
drop policy if exists realtime_access_check on realtime.messages;
create policy realtime_access_check on realtime.messages
  for all to {{login}} using (true) with check (true);

create or replace function realtime.topic() returns text
language sql stable set search_path = '' as $body$
  select nullif(pg_catalog.current_setting('realtime.topic', true), '')
$body$;

create or replace function realtime.send(payload jsonb, event text, topic text, private boolean default true)
returns void language plpgsql volatile set search_path = '' as $body$
begin
  if topic is null or topic operator(pg_catalog.!~) {{topic_pattern}} then
    raise exception using errcode = '22023', message = 'realtime_topic_invalid';
  end if;
  perform pg_catalog.pg_logical_emit_message(true, {{send_prefix}}, pg_catalog.jsonb_build_object(
    'topic', topic, 'event', event, 'payload', payload, 'private', private)::text);
end
$body$;

do $publication$
begin
  if not exists (select from pg_catalog.pg_publication where pubname = {{publication_text}}) then
    create publication {{publication}} with (publish_via_partition_root = true);
  end if;
end
$publication$;
