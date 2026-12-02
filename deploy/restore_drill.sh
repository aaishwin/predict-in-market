#!/usr/bin/env bash
#
# Usage: deploy/restore_drill.sh
#
# The anchor line 540 drill: take a full backup now, restore it into a scratch
# cluster, and assert the restored row count equals the count recorded at backup
# time. Every step runs inside the compose network, so run it from a host with a
# container runtime and the stack already up:
#
#   docker compose up -d --wait
#   deploy/restore_drill.sh
#
# Safe to re-run: the probe table is truncated before the insert, and the scratch
# cluster and its data directory are removed before the drill and after it.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

SCRATCH=/tmp/restore-drill
SCRATCH_PORT=55433
ROWS=5000
# Dev-only password, the same value as POSTGRES_PASSWORD in docker-compose.yml.
# The scratch cluster is reachable only from inside this container, on a port
# that no published mapping exposes.
export PGPASSWORD=postgres

# docker compose exec defaults to root, matching the image's entrypoint. Only the
# steps that must own PGDATA pass -u postgres.
as_postgres() { docker compose exec -T -u postgres postgres "$@"; }
trim() { tr -d '[:space:]' <<<"$1"; }

# Leave nothing behind from an aborted earlier run.
as_postgres pg_ctl -D "$SCRATCH" -m immediate -w stop || true
docker compose exec -T postgres rm -rf "$SCRATCH"

echo "== probe table: $ROWS rows"
as_postgres psql -v ON_ERROR_STOP=1 -U postgres -d pme \
    -c 'CREATE TABLE IF NOT EXISTS restore_probe(n int)'
as_postgres psql -v ON_ERROR_STOP=1 -U postgres -d pme \
    -c 'TRUNCATE restore_probe'
as_postgres psql -v ON_ERROR_STOP=1 -U postgres -d pme \
    -c "INSERT INTO restore_probe(n) SELECT generate_series(1, $ROWS)"

expected="$(trim "$(as_postgres psql -U postgres -d pme \
    -tAc 'SELECT count(*) FROM restore_probe')")"
# A failed query yields "", and "" would compare equal to a failed restore. Gate
# on the number this script inserted, so a drill that restored nothing cannot pass.
if [ "$expected" != "$ROWS" ]; then
    echo "FAIL: probe table holds '$expected' rows, expected $ROWS" >&2
    exit 1
fi
echo "== row count recorded at backup time: $expected"

echo "== full backup"
as_postgres pgbackrest --stanza=main stanza-create
as_postgres pgbackrest --stanza=main --type=full backup

echo "== restore into $SCRATCH"
as_postgres mkdir -p "$SCRATCH"
as_postgres pgbackrest --stanza=main --pg1-path="$SCRATCH" --delta restore

echo "== start scratch cluster on port $SCRATCH_PORT"
# archive_mode=off: the restored config archives, and archive_command resolves
# pg1-path to the primary, so the scratch cluster would push the primary's WAL
# into the repository again. A test cluster must not write to the repo.
as_postgres pg_ctl -D "$SCRATCH" -l /tmp/restore-drill.log -w start \
    -o "-p $SCRATCH_PORT -k /tmp -c archive_mode=off"

actual="$(trim "$(as_postgres psql -h 127.0.0.1 -p "$SCRATCH_PORT" \
    -U postgres -d pme -tAc 'SELECT count(*) FROM restore_probe')")"
if [ -z "$actual" ]; then
    echo "FAIL: the restored cluster returned no row count" >&2
    exit 1
fi

echo "== stop scratch cluster"
as_postgres pg_ctl -D "$SCRATCH" -m fast -w stop
docker compose exec -T postgres rm -rf "$SCRATCH" /tmp/restore-drill.log

if [ "$actual" != "$expected" ]; then
    echo "FAIL: restored count $actual != count recorded at backup time $expected" >&2
    exit 1
fi

echo "OK: restored row count $actual matches the count recorded at backup time"

# The drill runs against the dev stack, so this table must not survive it; a
# failed drill exits above and keeps it on purpose, as the evidence to inspect.
as_postgres psql -v ON_ERROR_STOP=1 -U postgres -d pme \
    -c 'DROP TABLE IF EXISTS restore_probe'
