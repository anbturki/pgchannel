# Settings

The server reads environment variables. It does not start with a value it cannot take, and names every one that is wrong.

## Required

| Variable | What it is |
|---|---|
| `PGCHANNEL_DATABASE_URL` | The login that checks policies: `postgres://user:password@host/database` |
| `PGCHANNEL_REPLICATION_URL` | The login that reads changes, on the same database |
| `PGCHANNEL_PUBLISHABLE_KEYS`, `PGCHANNEL_SECRET_KEYS` | At least one key in either. Lists split by commas, so a new key can work beside the old one while you change it. `pgchannel keys` makes a pair |

## Users' tokens

Set the secret or the JWKS URL. With neither, every token is refused.

| Variable | What it is |
|---|---|
| `PGCHANNEL_JWT_SECRET` | The HS256 secret, at least 32 bytes |
| `PGCHANNEL_JWT_JWKS_URL` | An `https` URL of a JSON Web Key Set. Each key needs a `kid`. ES256, ES384, ES512, EdDSA, RS256 and PS256 |
| `PGCHANNEL_JWT_JWKS_ALLOW_HTTP` | `true` also takes an `http` URL, for a private network. Default `false` |
| `PGCHANNEL_JWT_ISSUER` | The `iss` a token must have. Required with a JWKS URL |
| `PGCHANNEL_JWT_AUDIENCE` | The `aud` a token must hold |

## Access

| Variable | Default | What it is |
|---|---|---|
| `PGCHANNEL_LISTEN` | `:8080` | Address and port |
| `PGCHANNEL_ALLOWED_ORIGINS` | none | Browser origins served, split by commas, such as `https://app.example.com`. `*` is any. Calls from outside a browser need none |
| `PGCHANNEL_ALLOW_PUBLIC_CHANNELS` | `false` | `true` lets anyone with a key join and send on channels that are not private. No policy applies to them |

## Limits

The whole-server rates are counted twice, once for secret keys and once for everyone else, so an app cannot use up your server's share. HTTP sends with no user token count as one sender.

A new token has every private channel of its socket checked again. Each check counts, apart from joins:

- For the socket: `PGCHANNEL_MAX_CHANNELS_PER_CONNECTION` checks at once, enough for one refresh of a full socket, refilled at `PGCHANNEL_MAX_SENDER_PRIVATE_JOINS_PER_SECOND`. With the defaults, a socket with 100 private channels may bring a new token every 10 seconds.
- For the whole server: `PGCHANNEL_MAX_JOINS_PER_SECOND` checks a second, on top of as many joins and shared by all users' refreshes. Keep it above `PGCHANNEL_MAX_CHANNELS_PER_CONNECTION`.

A channel past either limit is closed with `realtime_too_many_joins`, and the client joins it again. The same token sent again costs none of this.

| Variable | Default | Bounds | What it is |
|---|---|---|---|
| `PGCHANNEL_DATABASE_POOL_SIZE` | 10 | 2 to 500 | Database sessions the policy and row checks share |
| `PGCHANNEL_DRAIN_TIMEOUT_SECONDS` | 20 | 1 to 600 | How long a stopping server waits for its clients to leave |
| `PGCHANNEL_HEARTBEAT_TIMEOUT_SECONDS` | 60 | 10 to 600 | A client that sends nothing for this long is closed |
| `PGCHANNEL_MAX_CONNECTIONS` | 10000 | 1 to 1000000 | Open sockets. The last tenth is kept for secret keys |
| `PGCHANNEL_MAX_CHANNELS_PER_CONNECTION` | 100 | 1 to 1000 | Channels one socket may join |
| `PGCHANNEL_SEND_QUEUE_FRAMES` | 256 | 16 to 10000 | Frames waiting for one slow socket before it is closed |
| `PGCHANNEL_SEND_QUEUE_KIB` | 4096 | 64 to 1000000 | The same, in KiB. One frame of any size always fits |
| `PGCHANNEL_MAX_MESSAGES_PER_SECOND` | 10000 | 1 to 1000000 | Broadcasts, whole server |
| `PGCHANNEL_MAX_JOINS_PER_SECOND` | 1000 | 1 to 1000000 | Joins, whole server |
| `PGCHANNEL_MAX_PRESENCE_EVENTS_PER_SECOND` | 1000 | 1 to 1000000 | Presence calls, whole server |
| `PGCHANNEL_MAX_SENDER_MESSAGES_PER_SECOND` | 100 | 1 to 100000 | Messages of one socket or HTTP sender |
| `PGCHANNEL_MAX_SENDER_PRIVATE_JOINS_PER_SECOND` | 10 | 1 to 1000 | Private joins of one socket |
| `PGCHANNEL_MAX_BROADCAST_PAYLOAD_KIB` | 256 | 1 to 10000 | One broadcast payload, KiB |
| `PGCHANNEL_MAX_BATCH_MESSAGES` | 100 | 1 to 1000 | Messages in one HTTP send |
| `PGCHANNEL_MAX_PRESENCE_PAYLOAD_KIB` | 4 | 1 to 64 | One tracked state, KiB. Everyone who joins gets every state |
| `PGCHANNEL_IDEMPOTENCY_SECONDS` | 86400 | 60 to 604800 | How long an `Idempotency-Key` is remembered |
| `PGCHANNEL_IDEMPOTENCY_ENTRIES` | 10000 | 1 to 1000000 | Keys remembered at once |
| `PGCHANNEL_MAX_PRESENCE_KEYS` | 10 | 1 to 100 | Top-level keys in one tracked state |
| `PGCHANNEL_MAX_PRESENCE_CALLS` | 5 | 1 to 1000 | Presence calls of one socket per window |
| `PGCHANNEL_PRESENCE_CALLS_WINDOW_SECONDS` | 30 | 1 to 3600 | That window |
| `PGCHANNEL_POLICY_CACHE_SECONDS` | 60 | 1 to 3600 | How long a policy's answer is kept |
| `PGCHANNEL_POLICY_CACHE_ENTRIES` | 10000 | 1 to 1000000 | Answers kept at once |
| `PGCHANNEL_MAX_CHANGES_PER_SECOND` | 1000 | 1 to 100000 | Row changes delivered; more wait in the queue |
| `PGCHANNEL_CHANGE_QUEUE` | 10000 | 1 to 1000000 | Changes waiting; past it they are lost and clients are told |
| `PGCHANNEL_CHANGE_RETRY_SECONDS` | 5 | 1 to 300 | Wait before the change stream is opened again |
| `PGCHANNEL_MAX_CHANGE_SUBSCRIPTIONS_PER_JOIN` | 100 | 1 to 1000 | Change subscriptions in one join |
| `PGCHANNEL_MAX_CHANGE_SUBSCRIPTIONS_PER_CONNECTION` | 200 | 1 to 10000 | Change subscriptions of one socket |
| `PGCHANNEL_MAX_FILTER_CONDITIONS` | 10 | 1 to 100 | Conditions in one filter |
| `PGCHANNEL_MAX_FILTER_IN_VALUES` | 100 | 1 to 1000 | Values in one `in` filter |
| `PGCHANNEL_MAX_CHANGE_PAYLOAD_KIB` | 1024 | 1 to 10000 | One change; past it only its small fields are sent, KiB |
| `PGCHANNEL_MAX_CHANGE_CHECKS` | 4 | 1 to 100 | Row checks one change runs at once |

## Commands

| Command | What it does |
|---|---|
| `pgchannel serve` | Runs the server |
| `pgchannel setup` | Prepares the database. Needs `PGCHANNEL_ADMIN_URL` and the two URLs above |
| `pgchannel keys` | Prints new keys and passwords |
| `pgchannel healthcheck` | Exits 0 while the server beside it answers |

`GET /healthz` answers 200 while the server runs. `GET /readyz` answers 200 or 503 with `{ "ready": true, "draining": false, "changes": "live" }`:

| `changes` | Status | Meaning |
|---|---|---|
| `live` | 200 | Row changes are being read |
| `held` | 200 | Another connection reads this database's changes, such as the old server's in a rolling update. This server takes over when it closes |
| `starting` | 503 | The first read has not begun |
| `failing` | 503 | The last read failed. It is tried again every `PGCHANNEL_CHANGE_RETRY_SECONDS`; the log has the kind of failure and Postgres's SQLSTATE |

A server that is stopping answers 503 too, with `draining` true. Broadcast and presence between clients work whatever `changes` says; use `/healthz` if you would rather keep the server in rotation. A rolling update needs two connections of the replication login at once.

When a read fails and the next one fails too, at once or within 10 seconds, every subscriber is told `realtime_changes_unavailable`, and `realtime_changes_missed` once a read begins again.

When Postgres gives up the server's replication slot, for example past `max_slot_wal_keep_size`, the server makes a new one by itself. Every subscriber of row changes is told `realtime_changes_unavailable`, then `realtime_changes_missed` once the new one is read. Messages sent with `realtime.send()` in between are lost without a notice.

Logs are JSON lines on standard output, and never hold a key, a token or a payload.
