#!/bin/sh
# Runs every test: the row security tests on a throwaway Postgres, then the end-to-end test
# on the compose stack. Needs Docker, Go and Bun.
set -eu
cd "$(dirname "$0")/.."
port="${PGCHANNEL_TEST_PG_PORT:-3949}"
container="pgchannel-test-postgres-$$"
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT INT TERM

docker run -d --name "$container" -p "127.0.0.1:$port:5432" --tmpfs /var/lib/postgresql \
	-e POSTGRES_PASSWORD=test postgres:18-alpine -c wal_level=logical >/dev/null
until docker exec "$container" pg_isready -q -h 127.0.0.1 -U postgres; do sleep 0.5; done

PGCHANNEL_TEST_ADMIN_URL="postgres://postgres:test@127.0.0.1:$port/postgres?sslmode=disable" go test -count=1 -race ./...
docker rm -f "$container" >/dev/null

cd client
bun install --frozen-lockfile
bun run typecheck
bun run test
