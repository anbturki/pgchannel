# pgchannel

A realtime server for Postgres: one Go binary beside your database, and a TypeScript client.

- **Channels**: public, or private under your own row level security policies
- **Broadcast**: messages between clients, from a server over HTTP, or from SQL
- **Presence**: who is on a channel now
- **Postgres changes**: committed inserts, updates and deletes, each user getting only the rows they may read

**Status: alpha.** Anything may change between versions.

This project is provided as is. There is no promised support, response time or roadmap.

## Quickstart

You need Docker with Compose. From this folder:

Build the image.

```bash
docker build -t pgchannel:local .
```

Generate your keys and passwords.

```bash
docker run --rm pgchannel:local keys > .env
```

Start Postgres and the server.

```bash
docker compose up -d --wait pgchannel
```

Add a table to watch and the policies of one private channel.

```bash
docker compose exec -T postgres psql -U postgres -d app < examples/demo.sql
```

Run the demo client. It joins the channel, hears its own broadcast and shows who is present. Ctrl+C stops it.

```bash
docker compose run --rm demo
```

In a second terminal, change a row. The demo prints it.

```bash
docker compose exec postgres psql -U postgres -d app -c "insert into notes (body) values ('Hello')"
```

The server listens on `http://127.0.0.1:3941`; set `PGCHANNEL_PORT` in `.env` for another port. This removes everything, the database too:

```bash
docker compose --profile demo down -v
```

## Client

Install the client with `npm install pgchannel@next`. It has no dependencies and runs in browsers, Node.js 22 or later, Bun and Deno.

```ts
import { createRealtimeClient } from "pgchannel";

const client = createRealtimeClient({
  url: "https://realtime.example.com",
  apiKey: "publishable_...",
  accessToken: async () => session.token, // your user's JWT; leave out for anonymous
});

const room = client.channel("room:1", { config: { private: true } });

room
  .on("broadcast", { event: "cursor" }, ({ payload }) => draw(payload))
  .on("presence", { event: "sync" }, () => show(room.presenceState()))
  .on(
    "postgres_changes",
    { event: "INSERT", schema: "public", table: "notes", filter: "room=eq.1" },
    (change) => add(change.new),
  )
  .on("system", {}, ({ message }) => {
    if (message === "realtime_changes_missed") refetch();
  })
  .subscribe((state, error) => console.log(state, error?.message));

await room.send({ type: "broadcast", event: "cursor", payload: { x: 1, y: 2 } });
await room.track({ name: "Ana" });
```

## Your own database

The server is the image `ghcr.io/anbturki/pgchannel:next`, for amd64 and arm64.

Postgres 16 or later with `wal_level = logical`. Set `max_slot_wal_keep_size` too, so a server that crashed and stayed down cannot fill the disk; `setup` warns when it is not set.

1. Choose two new logins, not ones you already use, and write their URLs. `setup` creates them with these names and passwords. Without `sslmode` the connection is `verify-full`; `sslmode=disable` is for a private network only.
2. Run `pgchannel setup` once with `PGCHANNEL_ADMIN_URL`, `PGCHANNEL_DATABASE_URL` and `PGCHANNEL_REPLICATION_URL`. The admin must be able to create roles with `REPLICATION`. The server itself never needs the admin URL. Running it again is safe, and sets the logins' passwords to the ones given.
3. Run `pgchannel serve` with the [settings](docs/settings.md).

`setup` creates the schema `realtime`, the roles `anon` and `authenticated` when missing, the two logins and an empty publication. It refuses a database whose `realtime` schema is not its own, such as a Supabase project's.

### Send a table's changes

```sql
alter publication pgchannel add table public.notes;
```

A user gets a change only when they may read the row: grant `select` to `authenticated` (or `anon`) and turn on row level security. **A table with no row level security sends every row to anyone with `select`.** A deleted row can no longer be checked, so users get its primary key alone, and every subscriber of the table gets it.

### Let users into private channels

A policy on `realtime.messages` for `select` lets a user join and receive; one for `insert` lets them send. `realtime.topic()` is the channel's name, `extension` is `broadcast` or `presence`, and the token's claims are in `request.jwt.claims`.

```sql
create policy members_receive on realtime.messages for select to authenticated
using (exists (
  select from public.members
  where 'room:' || room_id = realtime.topic()
    and user_id::text = current_setting('request.jwt.claims', true)::jsonb ->> 'sub'
));
```

A policy's answer is kept for a minute (`PGCHANNEL_POLICY_CACHE_SECONDS`), and a client already on a channel stays until it leaves, its token is renewed or its token expires.

### Broadcast from SQL

```sql
select realtime.send('{"text":"hi"}', 'say', 'room:1');
```

It is sent when the transaction commits. Every role that can log in to the database may send this way, on any channel.

### Broadcast over HTTP

```bash
curl https://realtime.example.com/realtime/v1/broadcast -H "apikey: $PGCHANNEL_SECRET_KEY" -H "content-type: application/json" -d '{"messages":[{"topic":"room:1","event":"say","payload":{"text":"hi"},"private":true}]}'
```

## Sign-in

| Caller | Sends | Acts as |
|---|---|---|
| App, no user | publishable key | `anon` |
| App, signed-in user | publishable key and the user's JWT | `authenticated`, with the token's claims |
| Your server | secret key | no policy applies |

JWTs are yours: signed with one HS256 secret, or with keys at a JWKS URL. `sub` and `exp` are required. A `role` claim is ignored: a user is always `authenticated`. Never ship a secret key in an app.

## Limits to know

- **One server per database.** Two servers do not share channels or presence, and only one of them can read changes.
- **Changes are sent at most once.** When some are lost, for example across a server restart, each subscriber gets a `system` message with `realtime_changes_missed`: fetch the rows again.
- **With row level security, an insert or update is sent only while the row still holds its values.** The policy can judge only the row as it is now, so older values could reach someone who was never allowed to read them. When a row is inserted and updated at once, a listener of `*` gets only the `UPDATE`, and a listener of `INSERT` alone gets `realtime_changes_missed` when the user may read the row now and it matches the filter. It gets no notice when the primary key was changed too.
- Broadcasts are not stored. A client that is offline misses them.
- Put a TLS proxy in front of the server for anything but local use.

## More

- [Settings](docs/settings.md)
- [Protocol](PROTOCOL.md), to write a client in another language
- [Security](SECURITY.md) and [contributing](CONTRIBUTING.md)

## Licence

[Apache-2.0](LICENSE). See [NOTICE](NOTICE).
