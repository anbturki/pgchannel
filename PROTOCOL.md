# Protocol 1.0.0

JSON text frames over WebSocket, in the style of Phoenix channels.

## Connect

`GET /realtime/v1/websocket?vsn=1.0.0`, offering the subprotocol `pgchannel.v1`. `vsn` may be left out.

Send the API key in the `apikey` header. A browser cannot set headers on a WebSocket, so it offers a second subprotocol, `apikey.<key>`; the server always selects `pgchannel.v1`. A key in the URL is refused.

A refused upgrade is an HTTP error with a problem document (RFC 9457): `title`, `status`, `detail` and `code`. Act on `code`; it does not change.

## Frames

```json
{ "topic": "realtime:room:1", "event": "phx_join", "payload": {}, "ref": "1", "join_ref": "1" }
```

| Field | Meaning |
|---|---|
| `topic` | `realtime:` and the channel's name, or `phoenix` for heartbeats. A name is 1 to 164 of `A-Z a-z 0-9 _ = @ , . ; : -` |
| `ref` | Yours, up to 64 characters. The reply carries it back |
| `join_ref` | The `ref` of the join the frame belongs to |
| `seq` | On server frames: counts the topic's frames on this socket, so a gap is a lost frame |

A frame that is not valid JSON of this shape closes the socket, and so does a binary one.

## Client events

| Event | Payload |
|---|---|
| `heartbeat` | `{}` on topic `phoenix`. Send one every 25 seconds |
| `phx_join` | `{ "config": {...}, "access_token": "..." }`. The token is optional. Joining again replaces the first join |
| `phx_leave` | `{}` |
| `access_token` | `{ "access_token": "..." }`: a new token for the same user. Private channels are checked again, as they are when a join brings a new token. Once per connection is enough: the same token again changes nothing |
| `broadcast` | `{ "type": "broadcast", "event": "say", "payload": {...} }` |
| `presence` | `{ "type": "presence", "event": "track", "payload": {...} }`, or `untrack` |

All answer with `phx_reply`, but a `broadcast` only when the join asked for `ack` or it was refused:

```json
{ "status": "ok", "response": {} }
```

With `"status": "error"`, `response` is a problem document.

### Join config

```json
{
  "private": true,
  "broadcast": { "self": false, "ack": false },
  "presence": { "key": "", "enabled": true },
  "postgres_changes": [
    { "event": "*", "schema": "public", "table": "notes", "filter": "room=eq.1", "select": ["id", "body"] }
  ]
}
```

- `event` is `INSERT`, `UPDATE`, `DELETE` or `*`.
- `filter` is `column=operator.value`, several joined by commas, all of which must hold. Operators: `eq`, `neq`, `lt`, `lte`, `gt`, `gte`, `in`, `like`, `ilike`, `match`, `imatch`, `is`, `isdistinct`, each also after `not.`. `match` and `imatch` are regular expressions, which can be very slow, so only a secret key may use them.
- The reply's `response.postgres_changes` lists the subscriptions in the same order, each with its `id`.

One socket has one user. Another user's token is refused: open a new socket.

## Server events

| Event | Payload |
|---|---|
| `phx_reply` | As above |
| `phx_close` | `{}`, or a problem document when the server ended the channel. After `realtime_too_many_joins` or `unavailable`, join again after a wait. Any other code is final |
| `broadcast` | As sent |
| `presence_state` | After a join: `{ "<key>": { "metas": [{ "phx_ref": "...", ... }] } }` |
| `presence_diff` | `{ "joins": {...}, "leaves": {...} }`, both in that shape |
| `postgres_changes` | `{ "ids": [1], "data": {...} }`. `data` has `schema`, `table`, `type`, `commit_timestamp`, `columns`, `record`, `old_record`, `errors` |
| `system` | `{ "extension": "postgres_changes", "status": "ok", "channel": "room:1", "message": "..." }`. `ok` once changes are live. `error` with `realtime_changes_missed` (fetch the rows again) or `realtime_changes_unavailable` (no changes come for now; `realtime_changes_missed` follows once they do) |

## Close reasons

| Reason | Code | Then |
|---|---|---|
| `draining` | 1012 | Reconnect after a random wait |
| `heartbeat_timeout` | 1008 | Reconnect |
| `token_expired` | 1008 | Reconnect with a new token |
| `send_queue_full` | 1013 | Reconnect; you were too slow |
| `frame_invalid` | 1007 | Do not reconnect: fix the client |
| `binary_unsupported` | 1003 | Do not reconnect: fix the client |

## HTTP send

`POST /realtime/v1/broadcast` with the `apikey` header and, for a user, `Authorization: Bearer <JWT>`.

```json
{ "messages": [{ "topic": "room:1", "event": "say", "payload": {}, "private": true }] }
```

`topic` is the name without `realtime:`. The answer is 202 with no body: all messages were sent, or none. An `Idempotency-Key` header makes a retry safe: once a send is accepted, the same key and body is not sent again, and the same key with another body is refused.
