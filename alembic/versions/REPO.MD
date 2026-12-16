# Database migrations

Alembic revision files for the Postgres schema. One linear chain.

## Revisions

- `0001_initial.py`: venue, market, market_version, outcome, book_head and partition helpers.
- `0002_bulk_tables.py`: partitioned bulk tables (`raw_segment`, `book_snapshot_index`, `trade`, `resolution`) and lookup tables.
- `0003_age_basis_and_sha256_checks.py`: `book_head.age_basis` default and sha256 checks.
- `0004_pipeline_check_and_ingest_checkpoint.py`: `pipeline_check.observed_at_ms` key and `mode`, plus the `ingest_checkpoint` table.
- `0005_identity_columns.py`: Phase 9 identity columns on `venue_event` and `market`, with the `group_semantics` and `group_role_cardinality` checks.
- `0006_silver_normalization.py`: `market_version.clause_hash` and `cap_threshold_micros` columns with their checks, the comparator check recreated to include `BETWEEN`, and the `dead_letter` table.

## How the pieces connect

- `alembic/env.py` reads `POSTGRES_DSN` with no fallback and maps `postgresql://` to `postgresql+psycopg://`.
- `target_metadata` comes from `pme.store.schema.metadata`.
- `include_name` skips partition children via `pme.store.partitions.is_partition_child`, because the partition CLI owns them.
- Each migration sets `SET LOCAL lock_timeout = '3s'` so DDL does not block forever.
- `alembic/script.py.mako` is the revision template; it emits no `from __future__ import annotations`.

## Conventions

- Revision id equals the filename prefix; `down_revision` points at the previous head.
- Downgrades reverse every change so downgrade then upgrade is clean.
- Migration files are outside `src/`, so ruff lints them and `mypy src` does not.
