# Contributing

Issues and pull requests are welcome. There is no promise that one is answered or merged.

You need Go, Bun and Docker. This runs every test, on throwaway containers:

```bash
scripts/test.sh
```

- Tests go through the public surface: a real server and a real Postgres. There are no unit tests.
- A change to the wire changes `PROTOCOL.md`, `internal/realtime/protocol.go` and `client/src/constants.ts` together.
- After a change to the Go modules run `scripts/licenses.sh`.

Contributions are taken under the Apache License 2.0.
