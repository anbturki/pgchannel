-- A table whose changes are sent, and who may read its rows.
create table if not exists public.notes (
  id bigint generated always as identity primary key,
  body text not null
);
alter table public.notes enable row level security;
grant select on public.notes to anon, authenticated;
drop policy if exists notes_readable on public.notes;
create policy notes_readable on public.notes for select to anon, authenticated using (true);

do $$
begin
  if not exists (select from pg_publication_tables
      where pubname = 'pgchannel' and schemaname = 'public' and tablename = 'notes') then
    alter publication pgchannel add table public.notes;
  end if;
end
$$;

-- Who may join the private channel room:demo (select) and send on it (insert).
drop policy if exists demo_receive on realtime.messages;
create policy demo_receive on realtime.messages for select to anon using (realtime.topic() = 'room:demo');
drop policy if exists demo_send on realtime.messages;
create policy demo_send on realtime.messages for insert to anon with check (realtime.topic() = 'room:demo');
