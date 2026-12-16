# Ingest

Phase 8 REST pollers. Each walk writes one bronze frame per HTTP response, commits the cursor checkpoint only after that write, and records one `pipeline_check` run row with a completeness ratio.

## Files

- `checkpoint.py`: `CheckpointState`, the `WalkJournal` protocol, `PostgresJournal` (one transaction per `save_page` and per `finish`, run row before baseline row) and `prepare(conn, clock)` for `partition_maintenance`.
- `poller.py`: `Walk`, `WalkResult`, `run_walk` (resume, write, checkpoint, terminal handling), `raw_frame`, `page_fingerprint_of`, `finish_walk`, `pause`, and `RecordingWriter` (delegates `write_batch` and records the persisted frames).
- `kalshi_rest.py`: `python -m pme.ingest.kalshi_rest [--once] [--interval-s 900] [--with-books]`. Channels `rest_markets`, `rest_events`, `rest_series`, `rest_orderbooks`. `orderbook_chunk_size` chunks at `min(100, max(1, capacity // 10))`.
- `polymarket_rest.py`: `python -m pme.ingest.polymarket_rest` with the same flags. Channels `rest_markets`, `rest_events`, `rest_books`; token ids chunk at 500 through `get_books` (POST `/books`).

## Relations

- Imports `pme.venues.*`, `pme.bronze`, `pme.identity`, `pme.store`, `pme.platform` and `pme.contracts`; sits below `matcher | pricing` in `.importlinter`.
- Each `run_cycle` runs the identity pass once after a complete, non-resumed markets and events walk and hands the batch to its optional `on_canonical` sink; a sink failure logs `ingest.identity.failed` and ends the pass without killing the cycle. `serve` wires that sink to `store.market.write_identity` on its cycle connection and logs `identity.token_conflicts`.
- `Settings` is imported inside `main` and `serve`, so `--help` needs no environment.
- The Kalshi `/series` list shape is assumed, not observed; see `tests/ingest/fixtures/_provenance.yaml`.
