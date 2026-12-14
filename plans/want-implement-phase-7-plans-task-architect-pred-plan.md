# Phase 7 — Polymarket REST adapters: implementation plan

## Goal

Implement Phase 7 of `plans/task-architect-prediction-market-mispricing-engi-plan.md`: Gamma, CLOB and Data REST adapters in `src/pme/venues/polymarket/` that parse a market, an event, a book, a price history and a resolution offline from fixtures, and handle the current API contract (JSON-string fields, keyset paging past the offset 2000 limit, POST-body batch reads, the `69` sentinel, micro-USDC payouts). This is Milestone M1 and the base for Phase 8 ingestion.

## Decisions

- Implement the API as it exists on 2026-12-14, and record the changes to the master plan's 2026-12-02 facts in an append-only dated amendment at the end of `plans/task-architect-prediction-market-mispricing-engi-plan.md`. Do not rewrite the Phase 7 block in place: 141 `anchor line N` citations in `src/` and `tests/` point at plan line numbers, and the master plan's Remaining item 6 already tracks that drift.

- `CLOB /prices-history` was retired on 2026-12-11 and returns 410. Use `GET data-api.polymarket.com/v2/prices-history`; the CLOB endpoint is never called.

- Gamma `offset > 2000` now returns 422, not a silent stop, so `list_markets` refuses it locally. `/markets/keyset` ends by absence of `next_cursor`.

- `active`/`archived` are gone from the Gamma spec (still ignored) and `closed` is the only working state filter, defaulting to open markets only. The adapter never sends `active`/`archived`.

- `positionIds` is a JSON array and valid only when `version == "v2"`; `clobTokenIds` stays a JSON string. `GET /price?side=BUY` returns the best bid. Batch reads are POST-body only, max 500.

- One transport core in `client.py` under three thin facades. Three copies of a retry loop that must treat 425, 429, 410 and 422 the same way is the defect this prevents. Task 1 adds `client.py` to the master plan's Phase 7 `Files:` line.

- Share the cursor-stall guard, keep the limiter local. Move the pure `venues/kalshi/pagination.py` to `platform/pagination.py` and have Kalshi re-export it, because `venues` may not import another venue and the guard is venue-independent. Polymarket's limiter stays in its own `limits.py`: a sliding 10 s window charged against a specific pool and a surface pool per request (plus Gamma's 900 combined listing) at a 0.8 derate, which is not the Kalshi per-second bucket.

- Typed tradability is venue-local: `Tradability(TRADABLE | UNTRADABLE | INCOMPLETE)` plus `incomplete_fields`, in `parse.py`. Adding `INCOMPLETE` to `contracts/enums.py` would force a store schema migration and re-export churn for a Polymarket-only rule. Phase 9/10 can promote it with an ADR.

- No new `ReasonCode`. A malformed declared JSON-string field maps to `TICK_OFF_GRID` (its docstring already covers unparseable numeric text) with the field named in `detail`; a non-binary outcome or payout set maps to `SCALAR_OR_COMBO`. Revisit when `contract_validation_failures_total{reason_code="TICK_OFF_GRID"}` exceeds 1% of Polymarket frames for 7 days.

- Payouts pass through as integers in micro-USDC. `Resolution.payouts_micro_usdc` is already per-share micro-USDC; the master plan's "divided from micro-USDC" wording was wrong and the amendment corrects it.

- Price-history terminal point: drop the trailing point when `resolution_seconds == 0`. This rests on one 2026-12-14 live walk and is unproven for resolved markets; task 5 names the flip check.

- Keep `pm_data_url` as the bare host; `/v2` lives in the endpoint table. The new validator refuses a base URL with a path, embedded credentials, a query or a non-http(s) scheme.

- POST needs no `platform/http.py` change: request building and `read_capped` are method-agnostic, and `max_ids` bounds the body before a socket opens.

- Emit `http_429_total{venue="polymarket"}` and `http_request_duration_ms{route,method}` per attempt in `PolymarketClient`. The master plan's observability table needs the 429 metric for the alert, and no venue emits metrics today.

- Fixtures carry honest provenance. Prefer live-captured 200s; where the implementer has no network, mark `kind: doc-derived` and keep the gap as an open blocker. Never rename or move `tests/venues/polymarket/fixtures/gamma_markets_200.json` or `gamma_events_200.json`: `tests/contracts/test_market.py` cites them.

- No `public-search` and no slug routes. `get_market(id)` and `get_event(id)` cover the re-fetch-by-key rule; add routes when a consumer needs them.

## Tasks

1. **Record the API amendment.** Owner `architect`. Append `### Polymarket facts amended 2026-12-14 (P7)` after the `Blockers` section of `plans/task-architect-prediction-market-mispricing-engi-plan.md`, covering the divergences in Decisions, the revised Phase 7 `Files:` line (`client.py` added), the retired CLOB price-history task and its Data replacement. Change nothing above the appended block. Check: `git diff --stat` shows one file, insertions at EOF only; `uv run pytest tests/architecture -q` passes. About 10 minutes.

2. **Pin the Polymarket base URLs.** Owner `backend`. In `src/pme/platform/settings.py` add one `@field_validator` for `pm_gamma_url`, `pm_clob_url`, `pm_data_url`: http(s) scheme, hostname, no credentials, no query, empty path. Tests in `tests/platform/test_settings.py`: a `/v2` path, a `user:pass@host` authority and a relative URL each fail validation. Check: `uv run pytest tests/platform/test_settings.py -q`. About 15 minutes.

3. **Move the cursor guard to platform.** Owner `backend`. Move `src/pme/venues/kalshi/pagination.py` verbatim to new `src/pme/platform/pagination.py`; rewrite `src/pme/venues/kalshi/pagination.py` as a re-export shim (`CursorStalled`, `Page`, `PaginationState`, `Done`, `NextQuery`, `advance`, `page_fingerprint`, `canonical_query`). No test edits. Check: `uv run pytest tests/venues/kalshi -q` and `uv run lint-imports` pass unchanged. About 15 minutes.

4. **Write the limiter and transport.** Owner `backend`. Files: new `src/pme/venues/polymarket/limits.py`, `src/pme/venues/polymarket/client.py`; tests `tests/venues/polymarket/test_limits.py`, `tests/venues/polymarket/test_client.py`.
   - `limits.py`: frozen `Endpoint(name, surface, method, max_ids, max_limit, pools)`; module constants for the researched budgets (Gamma `/markets` 300, `/events` 500, combined 900, general 4000; CLOB `/book` 1500, batch `/books` 500, general 9000; Data general 800, `/v2/prices-history` 200; all per 10 s); `DERATE = 0.8`; `InProcessBudget` sliding-window deque over an injectable `Clock`; `acquire(endpoint, items=1)` charges the specific pool and the surface pool before a request.
   - `client.py`: `VenueResponse(raw, payload, status, headers)`, `Retry`, `Fail`, total `classify_status(status, body)`, `decode_envelope(raw)` (Data's `{error, code, parameter, retryable, trace_id}`), `PolymarketClient.request(endpoint, *, path, query=(), body=None, items=1) -> VenueResponse`. 200 returns; 425 sleeps `Retry-After` when present else bounded backoff; 429 honours `Retry-After` when present else full jitter from `RetryPolicy.schedule`; 5xx retries; 400, 405, 410, 422 fail on the first attempt; a Data 4xx with `retryable: false` fails on the first attempt. POST bodies are sent as given. Emit the two metrics per attempt.
   - Check: `uv run pytest tests/venues/polymarket/test_limits.py tests/venues/polymarket/test_client.py -q`; cases: 425 with `Retry-After` waits at least the header value; 429 without the header uses jitter; 410, 422, 400 and 405 send exactly one request; a Data envelope with `retryable: false` sends one request. About 1.5 hours.

5. **Write the pure parsers and parsing fixtures.** Owner `backend`. Files: new `src/pme/venues/polymarket/parse.py`; fixtures under `tests/venues/polymarket/fixtures/` — reuse `gamma_markets_200.json` and `gamma_events_200.json`, add `gamma_market_single_200.json`, `gamma_markets_keyset_200.json`, `gamma_markets_keyset_terminal_200.json`, `clob_book_200.json`, `clob_book_empty_side_200.json`, `clob_books_200.json`, `data_tokens_200.json`, `data_resolutions_200.json`, `data_resolutions_split_200.json`, `data_prices_history_200.json`; tests `tests/venues/polymarket/test_parse.py`. Provenance for these files is finished in task 7.
   - Exports: `Tradability`, `parse_market(payload, *, ts_recv_ms) -> MarketVersion | Refusal`, `parse_event`, `parse_event_market`, `parse_book`, `parse_price_history`, `parse_tokens`, `parse_resolution`, `proposed_price_micros`, `page_items`, `next_cursor`. Pure, no I/O, never raises: a Pydantic `ValidationError` or malformed JSON becomes a `Refusal`.
   - Rules: decode JSON strings only for `{outcomes, outcomePrices, clobTokenIds, umaResolutionStatuses}` after a size cap; `clobRewards` is an array and is never decoded, `positionIds` is an array. Token ids come from `contracts.parse_token_ids(payload, version=payload["version"])`, so a v1 market ignores a populated `positionIds`. Prices go through `parse_price_micros`; the 34-digit Gamma price yields `PRICE_BELOW_TICK`, never a float. `/prices-history.p` goes through `parse_venue_float`. Book levels are not re-sorted; `seq_or_hash = hash`, `ts_exchange_ms = int(timestamp)`, and an absent `hash` or `timestamp` yields the `AGE_UNVERIFIABLE` path. `proposed_price` is sentinel-checked before micros conversion (`"69"`, `"69.0"`, `69` -> `None`). Payouts stay micro-USDC ints. Price history drops only the trailing point with `resolution_seconds == 0`. Tradability is read only from the `/markets` shape; an absent `acceptingOrders`, `orderMinSize` or tick field yields `Tradability.INCOMPLETE` with `incomplete_fields`, never `False`, and an event-nested market stays `INCOMPLETE` until re-fetched by key.
   - Check: `uv run pytest tests/venues/polymarket/test_parse.py -q`, with a case per rule above; every new fixture parses offline with no network. The terminal-point rule is asserted in `test_terminal_point_dropped` with a comment naming its flip condition: a resolved token's `interval=max` series whose last two points decide it. About 2.5 hours.

6. **Write the three facades.** Owner `backend`. Files: new `src/pme/venues/polymarket/gamma.py`, `clob.py`, `data.py`; error fixtures `gamma_offset_422.json`, `clob_batch_get_400.json`, `clob_prices_history_410.json`, `polymarket_425_retry_after.json`, `polymarket_429_no_retry_after.json`; tests `test_gamma.py`, `test_clob.py`, `test_data.py`.
   - `gamma.py`: `list_markets_keyset` walks with `platform.pagination.advance` and ends when `next_cursor` is absent (never when a page is empty); `list_markets` refuses `offset > 2000` locally before a request; `list_events_keyset`; `get_market(id)`; `get_event(id)`.
   - `clob.py`: `get_book(token_id)`, `get_books(token_ids)` (POST body only, more than 500 refused before a socket opens), `get_price(token_id, side)`.
   - `data.py`: `get_tokens(token_id= | condition=)` with exactly one selector and the researched id caps, `get_resolutions(condition= | event_id= | question_id=)` with exactly one selector, `get_price_history(token_id=, interval= | start=+end=, bucket_seconds=, cursor=)` with window at most 15 days and `bucket_seconds` in 60..86400, plus a pure `price_history_query` helper.
   - Check: `uv run pytest tests/venues/polymarket/test_gamma.py tests/venues/polymarket/test_clob.py tests/venues/polymarket/test_data.py -q`; cases: keyset walk crosses offset 2000 with an injected terminal page; a GET to `/books` is one attempt and never retried; `max_ids + 1` is refused before a socket opens; 410 and 422 are single attempts; an out-of-range `bucket_seconds` never reaches the transport. About 1.5 hours.

7. **Finish provenance.** Owner `backend`. Update `tests/venues/polymarket/fixtures/_provenance.yaml`: one entry per new fixture with `kind` (`recorded | doc-derived`), endpoint, request query or `unknown`, `http_status`, `captured_at`, `openapi_version` and state; remove the three satisfied Polymarket `missing` entries (CLOB book, price history, resolution) and keep the two WS ones; add a `divergences:` section for the 2026-12-14 facts, keeping OBS-1, OBS-3 and OBS-4 as they are. Add `tests/venues/polymarket/test_provenance.py` asserting every `*.json` fixture has an entry with a `kind`. Check: `uv run pytest tests/venues/polymarket/test_provenance.py -q`. About 30 minutes.

8. **Adversarial QA suite.** Owner `qa`, authored from the amended Phase 7 text before reading the implementation. File: `tests/venues/polymarket/test_phase7_qa.py`. Attack surface: `len(recorded_requests) == 1` after each of 410, 422, 400, 405; absent and empty `next_cursor` both terminate; a page of 100 ids is charged once; `parse_*` never raises for a generated JSON value (hypothesis); a `version: "v1"` payload with `positionIds` never yields `positionIds`; one bad market in a page does not abort the page; `max_ids + 1` is refused before a socket opens; an event-nested market missing `acceptingOrders` yields `INCOMPLETE`; `69` never reaches micros; the price-history terminal point is dropped; a 50-50 split resolution gives `symmetric_payout is True`; GET `/books` returns 400 and is never retried. Check: `uv run pytest tests/venues/polymarket/test_phase7_qa.py -q` passes; a failure goes back to the owning task, never to a test edit. About 1.5 hours.

9. **Run the gates.** Owner `backend`. Run `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy src`, `uv run lint-imports`, `uv run pytest`. Fix failures only inside the files tasks 2–7 own. Check: all five commands exit 0, with no new test skipped. About 30 minutes.

## Dependencies

- Order: tasks 1, 2 and 3 start together. Task 4 needs 2 and 3. Task 5 needs 1 and 3. Task 6 needs 4 and 5. Task 7 needs 6. Task 8 needs 1 and 7. Task 9 needs all.

- Already in the repo: Phase 3 contracts, Phase 5 bronze writer, Phase 6 Kalshi adapter (commit `9795373`), `platform.{http, retry, clock, metrics}`. `src/pme/venues/polymarket/__init__.py` is empty; callers import the modules directly, as with Kalshi.

- Consumers after Phase 7: Phase 8 `src/pme/ingest/polymarket_rest.py` needs `VenueResponse.raw` for bronze, `get_market(id)` for the re-fetch-by-key rule, `get_books` with the 500 cap, and the `advance`-driven keyset walk. Phase 9 needs `parse_tokens`, the event-market group fields and the version rule.

- Knowledge-base documents to read before starting, under `~/.pi/agent/agents/agent-docs/`:
  - `backend` (tasks 2–7, 9): `backend/architecture/service-boundaries.md`, `backend/architecture/error-handling-and-logging.md`, `backend/performance/concurrency-and-async-jobs.md`, `backend/integrations/webhooks-and-data-ingestion.md`, `backend/apis/input-validation-and-contracts.md`.
  - `qa` (task 8): `qa/methodology/test-design-techniques.md`, `qa/methodology/fuzzing-property-and-mutation-testing.md`, `qa/reliability/retries-timeouts-and-idempotency.md`, `qa/reliability/resilience-and-chaos-testing.md`, `qa/automation/assertions-oracles-and-snapshots.md`.

## Done

- Nothing in this plan has landed yet. P1–P6 are complete at commit `9795373`; the two existing Gamma fixtures and the empty `polymarket/__init__.py` are the starting point.

## Remaining

- Re-probe the Gamma and CLOB 429 bodies and whether they carry `Retry-After`; research could not provoke them. One short request burst per surface, then record a fixture. Not blocking: the limiter derates and the retry path accepts an absent header.

- Confirm the price-history terminal-point rule for resolved markets; the flip condition is written beside `test_terminal_point_dropped`.

- Phase 8 ingestion and Phase 9 identity consume these adapters and are out of scope here.

- `src/pme/venues/kalshi/client.py` claims "Phase 8 cannot import venues"; `.importlinter` does not list `pme.ingest`, so the claim is false. Phase 7 leaves it alone and Phase 8 settles the layer.

- The master plan's Remaining item 6 (anchor-line citation scheme) stays open. Task 1 appends at EOF so no existing anchor moves.

## Blockers

- Live capture needs network. If the implementer has none, the new fixtures are `kind: doc-derived` and the master plan's "recorded fixtures from real 200/4xx/425/429 payloads" criterion is met only by the two existing Gamma 200s. One live capture pass is needed before M1 is called closed.

- The 2026-12-14 divergence facts come from official docs and live probes in the research pass, not from a re-run. If an implementation probe contradicts one, correct the fixture and the amendment in the same change.
