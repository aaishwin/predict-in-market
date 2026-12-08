# Backup and recovery

Postgres is the system of record for everything except the captured venue frames,
which live in the object store. This document states what is backed up, how often,
where to, and how long it is kept. `deploy/backup.sh` is the nightly entry point and
`deploy/restore_drill.sh` proves a backup restores.

## Prerequisite: a container runtime

Both scripts drive `docker compose`, so they need Docker Desktop, or Podman with the
compose plugin, on the host that runs the stack. This repo's CI runner is where they
are proven: the `infra` job in `.github/workflows/ci.yml` brings the stack up,
checks the alert rules parse, and runs the restore drill on every pull request and
push to `main`. A workstation without a runtime can do everything else (`uv run pytest`,
`uv run lint-imports`) but cannot run a backup or a drill.

## Recovery point objective

Continuous WAL archiving, so **RPO is the last WAL segment that reached the archive**.
`archive_timeout = 60` in `deploy/postgres-archive.conf` forces a segment switch after
60 s of inactivity, so an idle cluster still archives a segment at least once a minute.
Worst case after a host loss is therefore about one minute of committed writes, plus
whatever the archiver had not yet pushed.

`archive-async=y` in `deploy/pgbackrest.conf` holds WAL in the spool path for a short
window before it reaches the object store. The spool is on the Postgres data volume, so
losing the host loses it; the bound above already accounts for that.

## Recovery time objective

Not stated here. A restore of the current cluster size plus WAL replay; measure it with
the drill rather than guessing. The engine's own RTO of 60 s to the next keyframe
(anchor line 440) is a different number and is not what a database restore costs.

## Schedule

Nightly full backup, `deploy/backup.sh`, run by cron or a scheduler on the host:

```cron
15 3 * * * bash /path/to/repo/deploy/backup.sh >> /var/log/pme-backup.log 2>&1
40 0 * * * cd /path/to/repo && uv run python -m pme.store.partitions >> /var/log/pme-partitions.log 2>&1
```

Partition maintenance is the second line and it is not optional: it creates today's and
tomorrow's partition for each of the four `dt`-partitioned parents and drops the ones
past retention. A day it does not run is a day the capture `INSERT` fails with "no
partition of relation … found for row". It needs the same fail-closed environment as the
engine, because it reads `RETENTION_DAYS_*` from `Settings`.

Both scripts are meant to carry the executable bit (`chmod +x deploy/*.sh` after a
clone that lost the mode). Invoking them through `bash` works either way, so the
cron line above does.

Full only, never `--delta`. Seven independent fulls is what `repo1-retention-full=7`
assumes. A full backup that depends on an earlier one is not a full backup.

The first run also creates the stanza (`stanza-create`), which is required before
`archive_command` can succeed. Re-running it is a documented no-op.

## Destination

Bucket `pme-backups` on the S3-compatible store, under the prefix `/pgbackrest`. That
bucket is **separate from the bronze bucket** (`pme-bronze`) so a retention run over
backups cannot delete the captured frames, which are the artifact that cannot be
recreated.

In dev the store is SeaweedFS inside the compose network, reached at
`http://seaweedfs:8333` with path-style addressing. In production the endpoint, bucket
and credentials come from the environment per anchor D-09, and the same configuration
works against S3 or R2 with a TLS endpoint and no other change.

`pme-backups` is created by the `seaweedfs` service at stack start, through
`weed shell` and `s3.bucket.create`; pgBackRest does not create an S3 bucket and
fails when one is absent. A production endpoint has no such step, so credentials
limited to an existing bucket need `pme-backups` created before the first
`deploy/backup.sh`.

### Dev-only credentials

`deploy/seaweedfs/s3.json` holds the access key `pme` with secret `pme-dev-secret`, and
`deploy/pgbackrest.conf` reuses that pair. They are for the loopback-only dev stack and
are worthless elsewhere. Production uses its own credentials, injected as environment
values, never committed. Rotating the dev pair means editing both files and recreating
the SeaweedFS container.

## Retention

`repo1-retention-full=7` keeps seven full backups and expires the oldest once an eighth
completes. Expiry happens automatically after each successful backup. Retention counts
full backups, so the window is roughly a week.

## Bronze needs versioning and object lock

Retention on the backup repo protects Postgres. The bronze bucket needs its own
protection: **bucket versioning plus object lock on the bronze prefix** (anchor line
442), so no retention run, no mistaken delete and no compromised writer can destroy the
only copy of a day of venue frames.

SeaweedFS supports versioning and object lock from 3.94 onward, which is why it is the
dev object store. It is a bucket property, set at creation: `weed shell` with
`s3.bucket.create -name pme-bronze -withLock` turns on versioning and Object Lock in
one step. This stack creates `pme-bronze` without that flag, so the dev bucket has no
immutability. Treat dev captures as expendable and keep the production bucket locked.

## What is not backed up

Redis. It holds stream state that is repairable from bronze by design (anchor D-08), so
a lost Redis costs the pending window, not data of record.

## Restore

`docs/runbooks/restore.md` has the operator steps. `deploy/restore_drill.sh` is the
automatic version: it creates a 5000-row probe table, takes a full backup, restores
into `/tmp/restore-drill` inside the Postgres container, starts a scratch cluster on
port 55433, and exits non-zero unless the restored count matches the count recorded at
backup time.
