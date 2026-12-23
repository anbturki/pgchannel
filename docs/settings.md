# Settings

The server reads environment variables. It does not start with a value it cannot take, and names every one that is wrong.

## Required

| Variable | What it is |
|---|---|
| `ROWWIRE_DATABASE_URL` | The login that checks policies: `postgres://user:password@host/database` |
| `ROWWIRE_REPLICATION_URL` | The login that reads changes, on the same database |
| `ROWWIRE_PUBLISHABLE_KEYS`, `ROWWIRE_SECRET_KEYS` | At least one key in either. Lists split by commas, so a new key can work beside the old one while you change it. `rowwire keys` makes a pair |

## Users' tokens

Set the secret or the JWKS URL. With neither, every token is refused.

| Variable | What it is |
|---|---|
| `ROWWIRE_JWT_SECRET` | The HS256 secret, at least 32 bytes |
| `ROWWIRE_JWT_JWKS_URL` | An `https` URL of a JSON Web Key Set. Each key needs a `kid`. ES256, ES384, ES512, EdDSA, RS256 and PS256 |
| `ROWWIRE_JWT_JWKS_ALLOW_HTTP` | `true` also takes an `http` URL, for a private network. Default `false` |
| `ROWWIRE_JWT_ISSUER` | The `iss` a token must have. Required with a JWKS URL |
| `ROWWIRE_JWT_AUDIENCE` | The `aud` a token must hold |

## Access

| Variable | Default | What it is |
|---|---|---|
| `ROWWIRE_LISTEN` | `:8080` | Address and port |
| `ROWWIRE_ALLOWED_ORIGINS` | none | Browser origins served, split by commas, such as `https://app.example.com`. `*` is any. Calls from outside a browser need none |
| `ROWWIRE_ALLOW_PUBLIC_CHANNELS` | `false` | `true` lets anyone with a key join and send on channels that are not private. No policy applies to them |

## Limits

The whole-server rates are counted twice, once for secret keys and once for everyone else, so an app cannot use up your server's share. HTTP sends with no user token count as one sender.

| Variable | Default | Bounds | What it is |
|---|---|---|---|
| `ROWWIRE_DATABASE_POOL_SIZE` | 10 | 2 to 500 | Database sessions the policy and row checks share |
| `ROWWIRE_DRAIN_TIMEOUT_SECONDS` | 20 | 1 to 600 | How long a stopping server waits for its clients to leave |
| `ROWWIRE_HEARTBEAT_TIMEOUT_SECONDS` | 60 | 10 to 600 | A client that sends nothing for this long is closed |
| `ROWWIRE_MAX_CONNECTIONS` | 10000 | 1 to 1000000 | Open sockets. The last tenth is kept for secret keys |
| `ROWWIRE_MAX_CHANNELS_PER_CONNECTION` | 100 | 1 to 1000 | Channels one socket may join |
| `ROWWIRE_SEND_QUEUE_FRAMES` | 256 | 16 to 10000 | Frames waiting for one slow socket before it is closed |
| `ROWWIRE_SEND_QUEUE_KIB` | 4096 | 64 to 1000000 | The same, in KiB. One frame of any size always fits |
| `ROWWIRE_MAX_MESSAGES_PER_SECOND` | 10000 | 1 to 1000000 | Broadcasts, whole server |
| `ROWWIRE_MAX_JOINS_PER_SECOND` | 1000 | 1 to 1000000 | Joins, whole server |
| `ROWWIRE_MAX_PRESENCE_EVENTS_PER_SECOND` | 1000 | 1 to 1000000 | Presence calls, whole server |
| `ROWWIRE_MAX_SENDER_MESSAGES_PER_SECOND` | 100 | 1 to 100000 | Messages of one socket or HTTP sender |
| `ROWWIRE_MAX_SENDER_PRIVATE_JOINS_PER_SECOND` | 10 | 1 to 1000 | Private joins of one socket |
| `ROWWIRE_MAX_BROADCAST_PAYLOAD_KIB` | 256 | 1 to 10000 | One broadcast payload, KiB |
| `ROWWIRE_MAX_BATCH_MESSAGES` | 100 | 1 to 1000 | Messages in one HTTP send |
| `ROWWIRE_MAX_PRESENCE_PAYLOAD_KIB` | 4 | 1 to 64 | One tracked state, KiB. Everyone who joins gets every state |
| `ROWWIRE_IDEMPOTENCY_SECONDS` | 86400 | 60 to 604800 | How long an `Idempotency-Key` is remembered |
| `ROWWIRE_IDEMPOTENCY_ENTRIES` | 10000 | 1 to 1000000 | Keys remembered at once |
| `ROWWIRE_MAX_PRESENCE_KEYS` | 10 | 1 to 100 | Top-level keys in one tracked state |
| `ROWWIRE_MAX_PRESENCE_CALLS` | 5 | 1 to 1000 | Presence calls of one socket per window |
| `ROWWIRE_PRESENCE_CALLS_WINDOW_SECONDS` | 30 | 1 to 3600 | That window |
| `ROWWIRE_POLICY_CACHE_SECONDS` | 60 | 1 to 3600 | How long a policy's answer is kept |
| `ROWWIRE_POLICY_CACHE_ENTRIES` | 10000 | 1 to 1000000 | Answers kept at once |
| `ROWWIRE_MAX_CHANGES_PER_SECOND` | 1000 | 1 to 100000 | Row changes delivered; more wait in the queue |
| `ROWWIRE_CHANGE_QUEUE` | 10000 | 1 to 1000000 | Changes waiting; past it they are lost and clients are told |
| `ROWWIRE_CHANGE_RETRY_SECONDS` | 5 | 1 to 300 | Wait before the change stream is opened again |
| `ROWWIRE_MAX_CHANGE_SUBSCRIPTIONS_PER_JOIN` | 100 | 1 to 1000 | Change subscriptions in one join |
| `ROWWIRE_MAX_CHANGE_SUBSCRIPTIONS_PER_CONNECTION` | 200 | 1 to 10000 | Change subscriptions of one socket |
| `ROWWIRE_MAX_FILTER_CONDITIONS` | 10 | 1 to 100 | Conditions in one filter |
| `ROWWIRE_MAX_FILTER_IN_VALUES` | 100 | 1 to 1000 | Values in one `in` filter |
| `ROWWIRE_MAX_CHANGE_PAYLOAD_KIB` | 1024 | 1 to 10000 | One change; past it only its small fields are sent, KiB |
| `ROWWIRE_MAX_CHANGE_CHECKS` | 4 | 1 to 100 | Row checks one change runs at once |

## Commands

| Command | What it does |
|---|---|
| `rowwire serve` | Runs the server |
| `rowwire setup` | Prepares the database. Needs `ROWWIRE_ADMIN_URL` and the two URLs above |
| `rowwire keys` | Prints new keys and passwords |
| `rowwire healthcheck` | Exits 0 while the server beside it answers |

`GET /healthz` answers 200 while the server runs. `GET /readyz` answers 503 once it is stopping. Logs are JSON lines on standard output, and never hold a key, a token or a payload.
