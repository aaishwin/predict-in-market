# Store

Postgres schema metadata, DDL helpers and partition maintenance. Ordered below venues and above `contracts` and `platform`; migrations live in `alembic/`.

## Files

- `schema.py`: SQLAlchemy `metadata` and all table definitions with named check constraints and indexes. Partitioned parents declare `postgresql_partition_by="RANGE (dt)"`.
- `partitions.py`: registry of partitioned tables with intervals and lazy retention accessors; CLI: `python -m pme.store.partitions [--now YYYY-MM-DD]`.
- `plan_window` builds sorted create and drop tuples from `SortedSet` starts, reserves the current and next period, and caps creation at `MAX_CREATE_PER_RUN` (24); `partition_maintenance` takes an advisory transaction lock, sets a 3 s lock timeout, creates, detaches and drops children, then analyzes changed parents.
- `raw_segment.py`: parameterized insert and select helpers; refuses to insert when the dt child is not attached (`MissingPartitionError`).
- `market.py`: canonical upserts for `venue_series`, `venue_event` and `market`, plus `write_identity`.
- `outcome.py`: outcome upsert and `token_owner`, the owner lookup `write_identity` uses to skip a token conflict.

## Relations

- `alembic/env.py` imports `metadata` and `is_partition_child`; migrations mirror the tables declared here.
- `bronze/writer.py` inserts segments through `insert_segment`; the ingest pollers call `write_identity` once per complete discovery cycle.
- Settings are imported inside retention callables, so importing this package does not need the environment.
- Writes never run `CREATE TABLE ... PARTITION OF`; the partition CLI owns DDL.
- Tests in `tests/store/` cover schema, migrations, partitions and the cap guarantee.
