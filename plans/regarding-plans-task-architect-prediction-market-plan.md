# Phase 5 — Bronze writer

## Goal

Implement Phase 5 of `plans/task-architect-prediction-market-mispricing-engi-plan.md` (line 744): immutable, replayable raw capture in the object store, with one `raw_segment` row per flushed file.

A frame is buffered without blocking the receive loop, rotated into a Parquet file on a size, time, epoch or UTC-day boundary, uploaded under a content-derived key, and recorded in Postgres.

Bronze is the only irreplaceable artifact (D-03, D-04). The writer retries and spills rather than dropping, and a drop is counted.

Proven by: `read_parquet` over the prefix returns the exact captured payload bytes in `(market_id, ts_recv_ms)` order, every `raw_segment.object_key` resolves to `byte_size` bytes, and a second flush of the same batch adds no object and no row.

## Decisions

1. **`append()` is sync, non-blocking, and does no I/O.** It takes a lock, appends to a byte-bounded deque, and returns. One `threading.Thread` per writer drains it.

2. **No executor hop.** obstore, Polars and psycopg are all synchronous, so an `await` would land on the receive path, which `plans/...:579` forbids. Revisit trigger: `ws_interframe_gap_ms` p99 over 2 s from writer GIL contention.

3. **The lock covers the deque only.** The drainer swaps the list under the lock and writes unlocked. A lock held across `put` stalls the WS loop and the watchdog kills the socket.

4. **`write_parquet`, not `sink_parquet`.** The batch is already in RAM and bounded by `BRONZE_BUFFER_BYTES`, so `sink_parquet` streams nothing, and it cannot express the required sort. No pyarrow.

5. **Files are sorted `(market_id, ts_recv_ms)`, `nulls_last=True`.** `plans/...:405` requires it and row-group pruning follows sort order. A replay re-sorts by `ts_recv_ms`.

6. **The key is `part-{uuid5(NAMESPACE_OID, sha256)}.parquet`.** The bytes carry `ts_recv_ms`, `conn_epoch`, `dt` and `hour`, so identical bytes imply an identical path.

7. **Uploads use `mode="overwrite"`.** The bytes are identical by construction. `mode="create"` forces a non-multipart upload and materialises the object in RAM.

8. **No boto3.** The `ObjectStore` Protocol is the seam. A second client means two retry policies with one untested. Trigger: obstore cannot express an operation the writer needs.

9. **`BadDigest` is not re-provable through obstore.** There is no per-put digest parameter and no such class; a 400 is `GenericError`. The proof is client-side: sha256 over the uploaded bytes, a `head` size check, a round-trip rehash.

10. **`allow_http` is mandatory and was missing from the phase text.** obstore enables HTTPS only, and `S3_ENDPOINT_URL` is `http://` locally.

11. **The durability boundary is the flush.** An fsync per append would block the receive loop. A SIGKILL loses at most one rotation window, counted by `dropped` plus buffer depth at kill.

12. **The spill holds two different things.** An upload failure spills the file plus its sidecar. An insert-only failure spills the sidecar alone, because the frame is already in bronze.

13. **Metric labels are `{ok, error, dropped}`.** `plans/...:1179` asserts `error` stays 0 in the 429 drill, so `error` means "not persisted this attempt, recoverable from spill". A duplicate insert is `ok`.

14. **No partition DDL from the writer.** `alembic/versions/0002_bulk_tables.py` makes children a deploy step, and `create_partition_sql` documents why `IF NOT EXISTS` is a hazard.

15. **`insert_segment` raises `MissingPartitionError`** from a `to_regclass` pre-check naming `python -m pme.store.partitions`. A mid-flush `CREATE TABLE ... PARTITION OF` would take `ACCESS EXCLUSIVE` on the parent.

16. **`conn_epoch` and the venue clock are columns from day one.** Capture cannot be backfilled (D-04), so a column absent on day one is absent from all history.

17. **`ts_recv_ms` more than 24 h from `clock.now_s() * 1000` is refused** with `outcome="error"`. A µs/ms confusion would otherwise write to year 55,000, where no partition exists.

## Tasks

1. **Add dependencies.** `backend`. `polars>=2.2,<3` and `obstore>=0.12.1,<0.13` in `pyproject.toml`, locked with `uv`. Check: `uv run python -c "import polars, obstore"` and `uv run mypy` clean.

2. **Settings retrofit.** `backend`. In `src/pme/platform/settings.py`: `s3_access_key_id: str = ""`, `s3_secret_access_key: SecretStr`, `s3_region: str = "us-east-1"`, `bronze_rotate_bytes` (256 MiB), `bronze_rotate_seconds` (300.0), `bronze_buffer_bytes` (64 MiB), `bronze_spill_dir: Path`.

3. **Settings fixtures.** `backend`. Update `tests/platform/_env.py::_VALID`, which enumerates every field, and `.env.example`. Check: `uv run pytest tests/platform/test_settings.py`.

4. **`src/pme/bronze/layout.py`.** `backend`. Pure: `object_key`, `parse_key`, `dt_hour(ts_recv_ms)`, `part_id(sha256_hex)`, and `_segment_name` rejecting anything outside `^[a-z0-9][a-z0-9_-]{0,63}$` for `venue` and `channel`.

5. **Layout tests.** `backend`. `tests/bronze/test_layout.py`: a hypothesis property over hostile names (`..`, `/`, `%2f`, empty, 300 chars, NUL) asserting `ValueError`, plus a key round-trip property.

6. **`src/pme/bronze/segment.py`.** `backend`. `RawFrame` with no headers field, `Segment`, `BRONZE_SCHEMA`, `segment_row`, `sidecar_json` / `sidecar_from_json`.

7. **Schema order.** `backend`. Columns: `market_id Utf8`, `ts_recv_ms Int64`, `ts_exchange_ms Int64`, `conn_epoch Int64`, `seq Int64`, `clock_value Utf8`, `payload Binary`. Check: `tests/bronze/test_segment.py` writes to Parquet and reads back with identical dtypes and order.

8. **Segment timestamps.** `backend`. `first_ts_ms`/`last_ts_ms` are min/max of `ts_recv_ms`, never of `ts_exchange_ms`. Check: the same test asserts it.

9. **`src/pme/store/raw_segment.py`.** `database`. Plain psycopg: `insert_segment` (`ON CONFLICT (venue, channel, sha256, dt) DO NOTHING RETURNING 1`), `segment_for`, `segments_in_window`, `MissingPartitionError`.

10. **Store tests.** `database`. `tests/store/test_raw_segment.py`, marked `postgres`, calls `partition_maintenance(conn, now=today)` first as the deploy does. Asserts one row after two inserts, `False` on the second, min `first_ts_ms`, and `MissingPartitionError` with no child.

11. **`ObjectStore` Protocol and `ObstoreStore`.** `backend`. In `src/pme/bronze/writer.py`: `put(key, path)`, `head(key) -> int | None`, `get(key) -> bytes`. Builds `S3Store` with `virtual_hosted_style_request=False`, `client_options={"allow_http": True}` for an `http` endpoint, and `checksum_algorithm="sha256"`.

12. **Store integration test.** `backend`. `tests/bronze/test_store.py`, marked `integration`, against compose SeaweedFS. Asserts `head` size, `get` bytes, `PermissionDeniedError` on a bad credential, `None` for a missing key, and that the backend accepts the checksum argument.

13. **`BronzeWriter` buffer and rotation.** `backend`. `append(frame) -> bool` under the deque lock. Rotation on `bronze_rotate_bytes`, `bronze_rotate_seconds` from `Clock.monotonic_s()`, a `conn_epoch` change, or a `(dt, hour)` change.

14. **`flush()` and `close()`.** `backend`. `flush()` sets an event and waits, never running a second concurrent drain. `close()` joins the non-daemon thread with a deadline.

15. **Writer tests.** `backend`. `tests/bronze/test_writer.py` with `FakeClock` and an in-memory store: a 300 s advance flushes once; a 00:00 UTC rollover yields two segments each inside its own `dt`; an epoch change yields two; `append()` p99 under 50 µs while the store sleeps 2 s; a drainer exception increments `error` and the thread survives.

16. **Spill and drain.** `backend`. Upload failure after `RetryPolicy` exhaustion moves the file plus sidecar to `bronze_spill_dir`; insert-only failure moves the sidecar alone; the drainer retries oldest-first on each tick and on `start()`.

17. **Spill bound.** `backend`. Budget is `min(SPILL_BUFFER_BYTES, 0.5 * shutil.disk_usage(spill_dir).free)` measured at start. Exceeding it drops the oldest file and increments `dropped` by its `row_count`. Check: a one-file budget evicts the oldest and increments by exactly that file's rows.

18. **`write_batch()` and the context manager.** `backend`. `write_batch(frames)` writes one segment synchronously with no thread, for P8's discovery runs. Check: two sequential calls with one field changed produce two segments and a larger frame count, and no thread is created.

19. **Metrics and alert.** `devops`. Add `bronze_buffer_depth` and `bronze_spill_bytes` gauges to `src/pme/platform/metrics.py`. Add `BronzeWriterStalled` to `deploy/alerts.yml`: `bronze_buffer_depth > 0 and rate(bronze_writes_total{outcome="ok"}[5m]) == 0` for 5m.

20. **Compose.** `devops`. A `bronze-spill` volume mounted at `BRONZE_SPILL_DIR`, not shared with Postgres, Redis or SeaweedFS. Set `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` and `S3_REGION` on the capture service. Check: `promtool check rules deploy/alerts.yml` exits 0 and `docker compose config` shows the mount.

21. **Adversarial suite.** `qa`. `tests/bronze/test_writer_adversarial.py`: a truncated upload leaves no row; a corrupted body fails the round-trip rehash; a `SIGKILL` after `flush()` loses zero frames; a `SIGKILL` before flush loses at most one window, equal to `dropped` plus buffer depth at kill.

22. **Clock and range refusals.** `qa`. Same file: a backwards wall-clock step neither forces nor stalls a flush, and a `ts_recv_ms` 48 h from the clock is refused.

## Acceptance

- A batch flushed twice yields exactly one object under the prefix and exactly one `raw_segment` row; the second flush reports `ok` and `row_count` is unchanged.

- `read_parquet` over the prefix returns the exact captured payload bytes, sorted `(market_id, ts_recv_ms)`.

- Every `raw_segment.object_key` resolves via `head()` to `byte_size` bytes, and every object under the prefix has a row.

- No file's frames disagree with its own `dt=` or `hour=` prefix, tested across a 00:00 UTC rollover and a backwards wall-clock step.

- `append()` under a store stalled for 2 s returns `False` only at the byte bound, and lock-wait p99 stays under 50 µs.

- `SIGKILL` after `flush()` loses zero frames; before flush it loses at most one rotation window, accounted for by `dropped` plus buffer depth at kill.

- A corrupted body is rejected by the round-trip rehash.

## Dependencies

- P4 complete: `raw_segment` in `src/pme/store/schema.py:277`, `partition_maintenance` and its CLI in `src/pme/store/partitions.py`, `scratch_db` in `tests/store/conftest.py`.

- P2 complete: `Settings`, `Clock`/`FakeClock`, `RetryPolicy`, `bronze_writes_total`, `deploy/alerts.yml`.

- Consumed by P6, P7 (adapter output), P8 (REST capture, `write_batch`), P12, P13 (WS capture), P16 (depth lake), P27 (replay).

- `pme.bronze` may import `pme.store`, `pme.contracts` and `pme.platform`. `.importlinter` already lists it, so no contract edit.

## Done

- P1–P4: package, toolchain, CI, import layers, settings, logging, metrics, retry, clock, contracts, Postgres schema, Alembic, partition maintenance.

- `bronze_writes_total{outcome}` and `bronze_write_failures_total` are declared in `src/pme/platform/metrics.py:27`.

- Local object store is SeaweedFS 4.56 on `:8333`, buckets `pme-bronze` and `pme-backups`, credentials `pme` / `pme-dev-secret`, region `us-east-1`, path-style.

## Remaining

1. `obstore` 0.12.1 is pre-1.0 and no 0.13 exists, so `<0.13` excludes nothing today. The pin is a forward guard, not a capability guarantee.

2. SeaweedFS's treatment of `x-amz-checksum-sha256` is unverified. Task 12 proves it; if the backend ignores the header, the client-side rehash is the whole proof and the argument is dropped.

3. Whether `write_parquet` output is byte-stable for identical input within one Polars version is unmeasured. If it is not, the same-batch-twice acceptance fails and the digest moves to frame content.

4. The parent plan's data model shows `part-00042.parquet`; this plan uses `part-{uuid}.parquet` per the phase text, because a per-process counter needs coordination and a content-derived id does not.

5. `parse_key` has no production caller. It stays as the oracle for the layout round-trip test.

## Blockers

None. The open items above are answered by task 12 and task 21 rather than by a decision that must land first.
