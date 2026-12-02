#!/usr/bin/env bash
#
# Usage: deploy/backup.sh
#
# Nightly full backup entry point. Runs pgBackRest inside the postgres container
# of the compose stack, so it must be invoked from a host with a container
# runtime, with the stack already up:
#
#   docker compose up -d --wait
#   deploy/backup.sh
#
# Safe to re-run: stanza-create skips a stanza that already exists, and a second
# full backup simply adds a backup set that retention expires later.
#
# Deliberately no --delta: a full backup that depends on the previous one is not
# a full backup, and retention of 7 (deploy/pgbackrest.conf) assumes seven
# independent fulls.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Runs as postgres: pgBackRest must read the data directory and the config file.
pg() {
    docker compose exec -T -u postgres postgres "$@"
}

# Required before the first archive-push succeeds; a no-op afterwards.
pg pgbackrest --stanza=main stanza-create

pg pgbackrest --stanza=main --type=full backup

# Human-readable summary of what the repository holds now.
pg pgbackrest --stanza=main info
