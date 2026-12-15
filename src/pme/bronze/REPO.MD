# Bronze layer

Capture-first storage for raw venue frames. Frames buffer in memory, persist as Parquet segments, and spill to local disk when the store or database is unavailable.

## Layout and segment

- `layout.py`: object keys (`venue=…/channel=…/dt=…/hour=…/epoch=…/part-<uuid>.parquet`), `part_id` (uuid5 over sha256), `dt_hour`, `object_key`, `parse_key`, `validate_names`.
- `segment.py`: `RawFrame`, `Segment`, `BRONZE_SCHEMA`, `frames_to_frame`, sidecar codec, timestamp plausibility, `frame_bytes`, `partition_of`, `split_by_partition` and `Run`.
- `split_by_partition` uses `more_itertools.split_when` and keeps consecutive grouping; tests pin that non-consecutive frames of one partition stay separate.

## Writer, spill and adapters

- `writer.py`: `BronzeWriter`. `append` buffers frames; the drain thread rotates by bytes or seconds; `write_batch` persists synchronously. Re-exports `ObjectStoreError`, `ObstoreStore`, `rehash_object`.
- `spill.py`: `SpillArea` owns staging and pending dirs, the disk budget, spill, eviction and drain; `sha256_file`.
- `object_store.py`: `ObjectStore` protocol, `ObstoreStore` (S3 via obstore), `PsycopgSegmentInserter`, `rehash_object`.
- `metrics.py`: `Outcome` literal and `count` for `bronze_writes_total`.

## Relations

- Writes rows through `pme.store.raw_segment.insert_segment`; a missing partition raises `MissingPartitionError`, and the writer spills instead of creating DDL.
- Uses `pme.platform.clock`, `pme.platform.retry` and bronze metrics.
- `Settings` is imported only for type checking, so importing `pme.bronze.writer` does not load settings.
- `tests/bronze/` covers layout, segment, adapters, writer behaviour and failure paths.
