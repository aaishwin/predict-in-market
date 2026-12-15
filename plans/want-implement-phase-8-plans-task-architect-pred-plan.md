# Phase 8 — REST ingestion, idempotency, cursor checkpoints

## Goal

Ship Phase 8: both venues' REST discovery writes raw pages to bronze, records one `pipeline_check` row per run with a completeness ratio, and resumes from a Postgres checkpoint after a kill. Polling defaults to 900 s, the book sweep is opt-in, and no canonical row is written until Phase 9.

## Decisions

- **Migration `0004` takes the revision id.**

  `pipeline_check` gains `observed_at_ms BIGINT NOT NULL` and `mode TEXT NOT NULL DEFAULT 'LIVE'` with a CHECK over `{LIVE,DELAYED,REPLAY,BACKFILL}`. Its unique key becomes `(check_name, partition_key, observed_at_ms)`, plus an index on `(check_name, observed_at_ms DESC)`.

- **Backfill and renumbering.**

  The migration backfills `observed_at_ms` from `extract(epoch from created_at) * 1000`. Reserved ids shift by one: `fee_spec` 0005, `market_link`+`match_evidence` 0006, `match_decision` 0007, `edge_ladder` 0008, `opportunity`+`opportunity_event` 0009, `backtest_run` 0010, `paper_fill` 0011.

- **`ingest_checkpoint` is a new table in the same migration.**

  Key `(venue, endpoint, canonical_query)`; columns `cursor`, `last_fingerprint`, `pages`, `updated_at_ms`, `completed_at_ms`. A lost checkpoint costs a restart from page 1, so it lives in Postgres beside `raw_segment`, not Redis (D-08).

- **One bronze frame per HTTP response.**

  `payload` is the exact `response.raw` bytes. `market_id` is a route sentinel (`kalshi:/markets`, `polymarket:/markets`), with `ts_exchange_ms=None`, `conn_epoch=0`, `seq=None`, `clock_value=""`.

- **Channels and write path.**

  Kalshi: `rest_markets`, `rest_events`, `rest_series`, `rest_orderbooks`. Polymarket: `rest_markets`, `rest_events`, `rest_books`. Pages use `BronzeWriter.write_batch([frame])`, which persists before returning, so the checkpoint never leads `raw_segment`.

- **`pipeline_check` row convention.**

  A baseline row uses `check_name = "<run check>.baseline"` with `items_expected` set, `items_seen NULL`, `completeness_micros NULL`. A run row copies the latest baseline and stores `min(1_000_000, items_seen * 1_000_000 // items_expected)`, or `NULL` with no baseline. A complete walk writes its own baseline row after its run row.

- **Phase 8 writes bronze, `pipeline_check` and `ingest_checkpoint` only.**

  The five canonical tables stay empty; the acceptance test asserts zero rows in them. M2's one-row-per-market clause moves to P9.

- **Fix the shipped Gamma keyset cursor name.**

  `src/pme/venues/polymarket/gamma.py` sends `("cursor", current)`; the spec requires `after_cursor`, with 422 on offset or a bad cursor. Change the param name and the `canonical_query` drop list.

- **Batch book requests are bounded by the lane bucket.**

  Kalshi bills each ticker in a batch separately (10 tokens), so 100 tickers need 1000 tokens while the default rest lane holds 32. Kalshi chunk = `min(100, max(1, capacity // 10))`; Polymarket POST `/books` takes at most 500 token ids.

- **No per-market fallback.**

  A failed batch fails that book set for the cycle and records `degraded_reason`. Unknown Kalshi tickers already return 200 with empty arrays.

- **Cadence is a CLI flag, not a setting.**

  `--once`, `--interval-s` (default 900), `--with-books` opt-in. Entrypoints are `python -m pme.ingest.kalshi_rest` and `python -m pme.ingest.polymarket_rest`. SIGTERM stops after the current page. No Dagster (P18), no Redis, no shared limiter (P24).

- **`pme.ingest` gets its own import-linter layer.**

  It sits between `pme.matcher | pme.pricing` and `pme.identity | pme.book | pme.bronze`, so it may import venues, bronze, store, platform and contracts.

- **`store/idempotency.py` is deferred.**

  It has no consumer in P8. Content-addressed bronze plus the checkpoint transaction carry P8's idempotency.

- **Duplicate-id pages are gaps, not silent stalls.**

  A page whose ids are all seen trips `CursorStalled` (`no_new_ids`). Record `degraded_reason='duplicate_page_ids'`, leave the checkpoint unadvanced, restart that walk from page 1 next run.

## Tasks

Knowledge base per owner: `database` — `modeling/schema-patterns.md`, `migrations/schema-evolution-and-migrations.md`; `backend` — `architecture/error-handling-and-logging.md`, `integrations/webhooks-and-data-ingestion.md`, `apis/input-validation-and-contracts.md`; `devops` — `backend/operations/observability-and-config.md`; `qa` — `reliability/retries-timeouts-and-idempotency.md`, `database-testing/integrity-and-transaction-testing.md`.

1. **Migration `0004`** (owner `database`). Reshape `pipeline_check`, create `ingest_checkpoint`.

   Files: `alembic/versions/0004_pipeline_check_and_ingest_checkpoint.py`, `src/pme/store/schema.py`, `tests/store/{test_schema,test_migrations,test_phase4_qa}.py`. Check: `uv run pytest tests/store -q`; `alembic upgrade head` twice is a no-op; downgrade to `0003` then upgrade succeeds.

2. **`PipelineMode` enum** (owner `backend`). Add `{LIVE, DELAYED, REPLAY, BACKFILL}` to `src/pme/contracts/enums.py`.

   Files: `src/pme/contracts/enums.py`, `tests/contracts/test_enums.py`. Check: `uv run mypy src` clean.

3. **Store writers** (owner `backend` + `database`). `pipeline_check.py` gets `append_run`, `record_baseline`, `latest_baseline`, `latest_run`. `ingest_checkpoint.py` gets `load`, `save`, `complete`.

   Files: `src/pme/store/{pipeline_check,ingest_checkpoint}.py`, `tests/store/{test_pipeline_check,test_ingest_checkpoint}.py`. Check: `scratch_db` tests prove append-only rows at two `observed_at_ms`, baseline lookup, and `NULL`/numeric/capped completeness.

4. **Gamma keyset cursor fix** (owner `backend`). Send `after_cursor` and drop it in `canonical_query`.

   Files: `src/pme/venues/polymarket/gamma.py`, `tests/venues/polymarket/test_gamma.py`. Check: a resumed walk sends `after_cursor=<saved>` on page two; existing gamma tests pass.

5. **Kalshi page walker** (owner `backend`). New `pagination.py` re-exports the platform names and adds `walk_markets`, `walk_events`, `walk_series` reading `payload["cursor"]` and applying `single_fetch_reason`. Add `SERIES_LIST` to `limits.py`.

   Files: `src/pme/venues/kalshi/{pagination,limits}.py`, `tests/venues/kalshi/test_pagination.py`. Check: a damaged `/markets` cursor returns page 1 and raises `CursorStalled` after one page; `/events` 400 is terminal; `event_ticker`/`tickers` is `SINGLE_FETCH`.

6. **Shared poller loop** (owner `backend`). Per page: build `RawFrame`, `write_batch([frame])`, then commit checkpoint advance plus the run row in one transaction. Run `partition_maintenance` before the first page.

   Files: `src/pme/ingest/{__init__,poller,checkpoint}.py`, `tests/ingest/test_poller.py`. Check: scripted pages prove resume cursor, stall suppression with no `raw_segment` write, refetch of only the last page after a crash between commits, and frame field invariants.

7. **Venue pollers and entrypoints** (owner `backend`). `--once`, `--interval-s` 900, `--with-books`. Kalshi uses the rest lane budget and chunks at `min(100, max(1, capacity // 10))`; Polymarket reuses its budget and chunks token ids at 500.

   Files: `src/pme/ingest/{kalshi_rest,polymarket_rest}.py`, `tests/ingest/{test_kalshi_rest,test_polymarket_rest}.py`, `tests/ingest/fixtures/_provenance.yaml`. Check: 250 tickers on a budget admitting 100 gives 100/100/50 calls; default budget gives chunks of 3; 1200 token ids give three POSTs and no GET.

8. **M2 acceptance tests** (owner `qa`). Volatile-`last_price` rerun writes more `raw_segment` rows, never fewer; identical bytes at a frozen clock give one row; canonical tables stay empty; completeness is recorded per run.

   Files: `tests/ingest/test_acceptance.py`. Check: `uv run pytest tests/ingest -q` passes against Postgres; a 200-only mock server shows the lane budget, not the server, sets the request rate.

9. **Import contract** (owner `backend`). Add the `pme.ingest` layer to `.importlinter`.

   Files: `.importlinter`, `tests/architecture/test_import_contract.py`. Check: `uv run lint-imports` passes; a temporary `pme.ingest` → `pme.matcher` import fails it.

10. **Runbook line** (owner `devops`). Document both poller commands and the `--once` smoke check.

    Files: `docs/runbooks/ingest.md` (or the closest existing runbook). Check: `docker compose config` carries the required settings; the doc names `--once`.

11. **Amend the master plan** (owner orchestrator). Move M2's and P8's canonical clause to P9, shift reserved migration ids, and add `ingest_checkpoint` plus the baseline convention to the Data model.

    Files: `plans/task-architect-prediction-market-mispricing-engi-plan.md`. Check: no `0004_fee_spec.py` reference remains; P9 acceptance names the one-row-per-market assertion.

## Dependencies

- Shipped modules used: `platform/{pagination,http,retry,clock}.py`, `venues/kalshi/{client,limits,parse}.py`, `venues/polymarket/{client,limits,gamma,clob,data,parse}.py`, `bronze/{writer,layout,segment}.py`, `store/{raw_segment,partitions,schema}.py`, `contracts/enums.py`, `platform/settings.py`.
- Task order: 1 → 3 → 6 → 7 → 8. Tasks 2, 4, 5, 9 run before their consumers; tasks 10 and 11 are independent.
- Later consumers: P9 (canonical rows), P10 (normalizer over bronze), P18 (Dagster replaces the CLI loop), P19/P24/P30 (read `pipeline_check` history and `mode`).

## Done

Nothing yet. Phase 8 has not started; tasks 1–11 are open. Phases 1–7 are shipped and verified by their own suites.

## Remaining

- P9 owns canonical `market`, `market_version` and `outcome` writes and inherits M2's one-row-per-market assertion.
- `store/idempotency.py` waits for the API client-key caller.
- CLOB `/prices-history` is 410 Gone per the Dec 2026 changelog; that is P7 scope, not P8.
- `raw_segment` volume under the 900 s cadence is unmeasured; measure one day before changing cadence or retention.

## Blockers

- **CLOB `GET /books` contradiction.** The spec documents a GET batch form; the plan and the shipped P7 fixture say GET returns 400/405. P8 uses POST only; re-probe before touching `clob_batch_get_400`.
- **Kalshi OpenAPI drift.** The plan pins v3.39.0; the live spec reports v3.40.0. New fixtures for `/markets/orderbooks` and `/series` need `_provenance.yaml` entries from the current spec.
- **Baseline naming is a proposal.** If P19 or P24 names the baseline `check_name` differently, adopt theirs before task 3 lands.
- **Kalshi `/series` list shape** (response key, id field) is assumed; confirm from a live fixture before task 5.
