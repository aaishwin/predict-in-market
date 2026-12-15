# Deploy and local stack

Stack configuration and operator scripts. `docker-compose.yml` at the repository root drives the services.

## Database images and backups

- `Dockerfile.postgres`: Postgres 17 image with pgBackRest installed.
- `pgbackrest.conf`, `postgres-archive.conf`, `backup.sh`: WAL archive and backup destination.
- `backup.md`: backup schedule, RPO, retention and the daily partition cron line.
- `restore_drill.sh`: restores the latest backup into a probe database and drops `restore_probe` on success.

## Monitoring and storage

- `alerts.yml`: nine Prometheus alert rules (five SLOs, two gap alerts, two bronze writer rules).
- `prometheus.yml`: scrape configuration for the stack.
- `seaweedfs/s3.json`: SeaweedFS S3 identity for the dev bronze store.

## Relations and conventions

- The CI `infra` job builds the Postgres image, waits for compose health, checks alert rules with promtool and runs the restore drill.
- `tests/architecture/test_deploy_docs.py` and `test_restore_drill.py` pin the docs and script invariants.
- Dev SeaweedFS has no object lock or versioning; that stays a bucket setting.
- Shell scripts use `set -euo pipefail` and fail loudly instead of exiting zero.
