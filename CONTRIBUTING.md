# Contributing

Issues and pull requests are welcome. There is no promise that one is answered or merged.

You need Go, Bun and Docker. This runs every test, on throwaway containers:

```bash
scripts/test.sh
```

- Tests go through the public surface: a real server and a real Postgres. There are no unit tests.
- A change to the wire changes `PROTOCOL.md`, `internal/realtime/protocol.go` and `client/src/constants.ts` together.
- After a change to the Go modules run `scripts/licenses.sh`.

## Releases

One tag versions the client package and the container image. Maintainers release from a clean `main`:

```sh
cd client
bun run version:bump prerelease
version="v$(jq -r .version package.json)"
git commit -am "Release $version"
git tag "$version"
git push origin main "$version"
```

A pre-release is published under the `next` tag.

Contributions are taken under the Apache License 2.0.
