# Phase 6 — Kalshi REST adapter (Milestone M1)

## Goal

Ship `src/pme/venues/kalshi/` so that a Kalshi market, event page, order book, trade, candlestick window and resolution all parse offline from captured fixtures into `pme.contracts` types, and a live `GET /markets?limit=1` parses through the same code. The client must be unable to be surprised by the documented Kalshi quirks: a query string left in the signature, a silently ignored cursor, an ascending bid-only book, a piecewise tick, and eight venue statuses mapped onto four.

Phase 6 does not write to Postgres, Redis or bronze. Phase 8 owns ingestion; Phase 6 must only keep the raw response bytes intact so Phase 8 can build a `RawFrame` from them.

## Decisions

**P6-D1 — `venues.kalshi` may import `contracts` and `platform` only.** `.importlinter` orders layers highest-to-lowest and a line may import only what is below it. `pme.venues.kalshi` sits above `pme.contracts | pme.platform` and beside `pme.store`, with `book`, `bronze` and `identity` above it. So the master plan's `Depends on: P3, P5` carries a paper edge: the bronze writer is unreachable from this layer. The edge stays in the master plan's `EDGES` block because a test parses that block and asserts it matches the phase text in both directions; changing it is a separate edit. Phase 6's real prerequisite is P3 alone.

**P6-D2 — the clock-skew guard fires from a response, never from a local comparison.** Comparing a timestamp derived from `clock.now_s()` against `clock.now_s()` is identically zero and can never raise. The only available signal is `401` with error code `header_timestamp_expired`, so `auth.py` raises `ClockSkew` from that, and a local pre-send check is not written. That is the difference between detecting a clock fault and shipping dead code that reads as a guard.

**P6-D3 — the tick is piecewise, so `MarketVersion` gains `tick_ranges` and `tick_at(price)`.** Kalshi `price_ranges` is a list of `{start, end, step}` bands with different steps, and the tick is keyed on price, not on market. Resolving one scalar from the best bid then validates a 0.905 ask against the tick chosen for a 0.04 bid: G1 passes, rungs compute, nothing refuses. That is a plausible wrong number. Refusing multi-band markets instead is a blind bet on an unmeasured share of Kalshi against M3's 99% floor. The change is additive, `tick_micros` stays required, and `tick_at` falls back to it when `tick_ranges` is empty, so no existing test or Polymarket path moves.

**P6-D4 — `tick_ranges` stays out of `ClaimFields`.** Putting it in would force `CLAIM_HASH_VERSION = v3` and rewrite stored digests for a field no consumer hashes. The accepted debt is that a band reshuffle which does not change `min(step)` is invisible to SCD2. Payback trigger: the first observed band change with an unchanged `min(step)`.

**P6-D5 — the venue status is mapped to four values and the raw string is kept beside it.** `MarketStatus` stays `ACTIVE/CLOSED/RESOLVED/ARCHIVED`. It is pinned by a `CHECK` in `store/schema.py`, by `tests/contracts/test_enums.py`, and it is shared with Polymarket, which has no equivalent lifecycle. Widening it is a migration plus a contract change for a problem that belongs to one venue. `parse.py` holds a venue-local `KalshiStatus` enum, maps it, and carries `venue_status_raw` on `MarketVersion` so `disputed` and `amended` survive to the phases that raise `POST_PROPOSAL_CHALLENGE` and `RULE_AMENDMENT`.

**P6-D6 — the rate setting is tokens per second, not requests per second.** Kalshi's tiers are documented in tokens per second with a default cost of 10 tokens per request, and the master plan's own clause "the three values sum to the tier" only holds in the venue's unit. A setting named `_RPS` bakes an inferred cost into a name, then breaks silently the first time a path charges per item. This deviates from the literal `KALSHI_TIER_RPS_{CAPTURE,REST,BACKFILL}` name in the master plan, and the deviation is recorded here rather than hidden.

**P6-D7 — the three lanes are shares of one budget, not three full budgets.** Three buckets each sized at 80% of the tier allow 2.4× the account budget. The three settings are lane shares, a `model_validator` rejects a sum above the tier, and the 0.8 derating is applied in code so the operator enters the true tier and not 0.8× of it.

**P6-D8 — a batch request is charged per member item.** Kalshi charges tokens per item, so charging a 100-ticker order book batch as one request under-throttles the path that runs during capture, and a 429 storm there produces a gap no backfill can close (D-04). `Endpoint` carries `cost_tokens` and the per-item flag, and `Budget.acquire(endpoint, items)` takes the count.

**P6-D9 — one `AsyncClient` per process lives in `platform/http.py`.** `platform` is the lowest layer, so both venue packages can reach it and neither can reach the other. Two venue packages each constructing a client honours D-09's pooling requirement only by coincidence. The factory also takes an injectable client, which is what makes `MockTransport` fixture replay work offline.

**P6-D10 — `httpx` becomes a runtime dependency and the architecture test is rewritten, not deleted.** `tests/architecture/test_packaging.py::test_httpx_is_not_a_runtime_dependency` asserts the opposite of what Phase 6 needs. D-09 already settled that httpx is runtime. The test becomes a positive assertion plus the two pinning requirements D-09 names: `follow_redirects=False` and a streamed response-size cap. Deleting the assertion without a replacement drops the only guard on those two.

**P6-D11 — `client.get()` returns the raw bytes beside the decoded payload.** `KalshiResponse(raw: bytes, payload: dict, status: int, headers: Mapping)`. Phase 8 cannot import `venues`, so it must re-serialise a decoded dict to build a `RawFrame`, and a re-serialised payload is a different byte string from the one the venue sent. Returning `raw` keeps bronze honest with no import from `bronze` in either direction.

**Venue facts this plan is built on**: verified 2026-12-08 against the rendered spec at `docs.kalshi.com` v3.39.0 and the authentication, pagination, rate-limit, fixed-point, orderbook and lifecycle guides. Six beliefs in the master plan's facts block are corrected or extended, and each correction changes code.

```text
BATCH BOOKS    GET /markets/orderbooks?tickers=  repeated query param, NOT a POST body
               max 100 tickers, item maxLength 200, response in request order
depth          depth=0 means ALL levels, not zero levels; outside 0..100 is a 400
scale          prices are 4 dp in practice, schema says responses emit up to 6 - read
               the scale from the string; counts are 2 dp at 0.01 granularity
error bodies   TWO shapes: {"error":{"code","message","details"}} and top-level
               {"code","message","details"} - read error.code, fall back to code
silent page 1  /markets, /markets/trades AND /historical/markets; only /events 400s
event fields   mutually_exclusive, collateral_return_type, series_ticker are on
               Event, not Market; no `strikes` field - strike_type plus
               floor_strike / cap_strike / functional_strike / custom_strike
```

## Tasks

1. **Add a shared HTTP client factory.** New file `src/pme/platform/http.py` with `shared_client(...)` returning one `httpx.AsyncClient` per process: `follow_redirects=False`, a streamed response-size cap applied by reading the body in bounded chunks, and an optional injected client for `MockTransport`. Test `tests/platform/test_http.py` proves a 302 is returned rather than followed and that a body over the cap raises a named error before it is buffered.

2. **Promote `httpx` to a runtime dependency.** `pyproject.toml` moves `httpx>=0.28` from `[dependency-groups].test` to `[project].dependencies`; `tests/architecture/test_packaging.py` replaces `test_httpx_is_not_a_runtime_dependency` with `test_httpx_is_a_runtime_dependency` and adds assertions that the factory sets `follow_redirects=False` and passes a size cap. Check: `uv run pytest tests/architecture/test_packaging.py` passes and `uv.lock` is regenerated.

3. **Replace the single Kalshi rate setting with three lane shares, and add the base URL.** `src/pme/platform/settings.py` drops `kalshi_tier_rps` for `kalshi_tier_tokens_per_s_capture`, `_rest`, `_backfill` (default 200, the documented Basic read budget) plus `kalshi_api_url` (default `https://api.elections.kalshi.com/trade-api/v2`); a `model_validator` rejects a lane sum above the tier. Update `.env.example`, `tests/platform/_env.py` and `tests/platform/test_settings.py` in the same commit, because `_env.py` enumerates every field and breaks loudly otherwise. Check: a test asserting a lane sum above the tier fails at import naming the fields, and one asserting `kalshi_api_url` is honoured by the client.

4. **Add `TickRange`, `tick_ranges`, `tick_at` and `venue_status_raw` to the contract.** `src/pme/contracts/market.py` gains a frozen `TickRange(start_micros, end_micros, step_micros)`, `MarketVersion.tick_ranges: tuple[TickRange, ...] = ()`, `MarketVersion.tick_at(price_micros) -> int | Refusal`, and `MarketVersion.venue_status_raw: str | None = None`. A validator requires bands ascending, non-overlapping on half-open `[start, end)`, and `tick_micros == min(step)`. Export both names from `src/pme/contracts/__init__.py`. Check: `tests/contracts/test_market.py` gains a two-band version where `tick_at` disagrees with `tick_micros` for the same price, a version with empty `tick_ranges` where it falls back, and a validator test rejecting a scalar tick its bands contradict.

5. **Declare the endpoint table and the budget.** New `src/pme/venues/kalshi/limits.py`: an `Endpoint` record per endpoint (`max_limit`, `default_limit`, `paginated`, `cost_tokens`, `per_item`, `max_depth`, `max_tickers`, `max_periods`) seeded from the verified facts; `Endpoint.cost(n_items)`; `Endpoint.clamp_limit(requested)`; a `Budget` Protocol with `async acquire(endpoint, items=1)`; and `InProcessBudget` holding tokens and a last-refill instant from `Clock.monotonic_s` so `FakeClock` makes it deterministic. Check: `tests/venues/kalshi/test_limits.py` proves a 100-ticker batch costs 100× a single book read, that `depth=0` survives clamping while `depth=101` is refused, and that a `FakeClock` advance of exactly `cost / capacity` seconds permits exactly one further acquire.

6. **Write the signer.** New `src/pme/venues/kalshi/auth.py`: load the PEM and detect RSA versus Ed25519 by parsing the key, never by sniffing the banner; `sign(timestamp_ms, method, path) -> str` over `str(timestamp_ms) + method + path` with the query string stripped and the `/trade-api/v2` prefix kept; RSA-PSS with SHA-256, MGF1-SHA-256 and salt length equal to the digest length; base64 output for both. `ClockSkew` is raised from a `401` whose error code is `header_timestamp_expired`. A fresh timestamp is generated per attempt, not per request object. Check: `tests/venues/kalshi/test_auth.py` generates a throwaway RSA key and a throwaway Ed25519 key, signs a fixed triple, verifies with the public key, and asserts the exact pre-sign string for a request built by `httpx` from both a `base_url`-relative and an absolute URL — the missing `/trade-api/v2` prefix is the classic miss and presents as `INVALID_API_KEY_SIGNATURE`.

7. **Write the pagination guard.** New `src/pme/venues/kalshi/pagination.py`: `page_fingerprint(endpoint, canonical_query, first_id, last_id, item_count)` — the exact function Phase 8 specifies, so both phases share one definition — plus `advance(state, page) -> NextQuery | Done | CursorStalled` and `Page.exhausted_reason ∈ {CURSOR_EMPTY, SINGLE_FETCH}`. The stall test compares seen `(cursor, fingerprint)` pairs and a zero-new-ids count, because a repeated page with a dropped or reordered market changes `first_id` and defeats a fingerprint-only guard. Check: `tests/venues/kalshi/test_pagination.py` replays a fixture that returns page 1 for every cursor and asserts `CursorStalled` after one page; a second case repeats the cursor with different ids and also stalls; a third asserts an `event_ticker`-only response reports `SINGLE_FETCH` and not `CURSOR_EMPTY`.

8. **Write the parsers.** New `src/pme/venues/kalshi/parse.py`, pure and free of `httpx`: `KalshiStatus` mapped to `MarketStatus` as `initialized|inactive|closed|disputed|amended -> CLOSED`, `active -> ACTIVE`, `determined|finalized -> RESOLVED`, with the raw string kept on `venue_status_raw`; `parse_market`, `parse_event`, `parse_orderbook`, `parse_trade`, `parse_candlestick`, `parse_resolution`; and `contract_qty_micros(text)` as the single place a `_fp` count becomes canonical micros. Every function returns a `Refusal` rather than raising. Check: `tests/venues/kalshi/test_parse.py` asserts a market parses into `MarketVersion` with its tick bands; an order book parses through `assemble_view` with the best bid first although `yes_dollars` is ascending; an event keeps `mutually_exclusive`, `collateral_return_type` and `series_ticker` by name; a side present as `[]` yields an empty tuple and `BookStatus.INCOMPLETE`, never `best_bid == 0`; and `contract_qty_micros("13.00") == 13_000_000`.

9. **Write the client.** New `src/pme/venues/kalshi/client.py`: takes the shared client, a `Budget` and a `Clock` as parameters; a module-level pure `classify_status(status: int, error_code: str | None) -> Retry | Fail` that retries 429, 500 and 503 and never retries 400, 401, 403, 404 or 409, scheduled through `platform.retry.RetryPolicy` with no `Retry-After` expectation; a dual-shape error decoder; `KalshiResponse` carrying `raw`, `payload`, `status` and `headers`; `depth` clamped 0..100; per-endpoint `limit` clamps from the table; an `event_ticker` or `tickers`-only request issued as one unpaged fetch. Check: `tests/venues/kalshi/test_client.py` tables every status through `classify_status`; a `MockTransport` run proves a 429 is retried and a 400 is not; and a test asserts `raw` equals the exact bytes the transport produced.

10. **Capture the live fixtures.** `tests/venues/kalshi/fixtures/` gains an unsigned `GET /markets?limit=1` capture, an unsigned `GET /markets/{ticker}/orderbook` capture, and a `401` capture taken by sending a bogus `KALSHI-ACCESS-KEY`, each with a `_provenance.yaml` recording URL, status, capture instant, `ts_recv` and object count. Add one multi-band market to the markets fixture so task 4's divergence case is exercised against real bytes rather than a hand-written object. Check: the suite passes with no network access, and `tests/venues/kalshi/test_parse.py` reads every fixture from disk.

11. **Close the gates.** `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy src`, `uv run lint-imports`, `uv run pytest`. Confirm by inspection that no module under `src/pme/venues/kalshi/` imports `pme.bronze`, `pme.store`, `pme.book`, `pme.identity` or `pme.venues.polymarket`, which the layer contract already enforces but which the task list should not silently rely on. Check: all five commands exit 0 on a clean checkout.

## Dependencies

- **P3 (contracts) — real.** `TickRange`, `tick_at` and `venue_status_raw` are additions to a shipped module, so they are retrofits in the sense Phase 3's text describes: a contract change plus a fixture change in the same commit. Task 4 must land before tasks 8 and 9.
- **P5 (bronze writer) — paper edge.** Confirmed unreachable from this layer (P6-D1). No task here reads or writes bronze.
- **P1 (toolchain) — real.** `ruff`, `mypy`, `import-linter` and the `pytest` markers must be green before tasks 1-10 can be judged.
- Task order: 1 → 9, 2 → 1, 3 → 6 and 9, 4 → 8 and 9, 5 → 9, 7 → 9, 8 → 10.
- Downstream couplings this plan creates: Phase 8 imports `page_fingerprint` and `Page.exhausted_reason`; Phase 8 reads `KalshiResponse.raw` to build `RawFrame`; Phase 7 takes the same `shared_client`; Phase 9's MECNET grouping reads `mutually_exclusive`, `collateral_return_type` and `series_ticker` off parsed events; Phase 25's G1 calls `tick_at`.
- Knowledge base for the implementing agent: `backend` reads `architecture/service-boundaries.md`, `architecture/error-handling-and-logging.md`, `performance/concurrency-and-async-jobs.md`, `integrations/webhooks-and-data-ingestion.md`, `apis/input-validation-and-contracts.md`. `qa` reads `methodology/test-design-techniques.md`, `reliability/retries-timeouts-and-idempotency.md`, `automation/assertions-oracles-and-snapshots.md`.

## Done

- Phases 1-5 are shipped: module tree with the layer contract enforced in CI, typed settings failing at import, JSON logs, metrics, the compose stack, the restore drill, `pme.contracts` with the canonical vocabulary, the Postgres schema and partition maintenance, and the bronze writer (uncommitted, working).
- `src/pme/venues/kalshi/` exists as an empty package and is already named in `.importlinter` and in `tests/architecture/test_import_contract.py`, so the layer position is enforced before the first module lands.
- `pme.platform.retry` supplies delay scheduling with full jitter and a `Retry-After` clamp at 300 s; `pme.platform.clock` supplies `Clock`, `SystemClock` and `FakeClock`; both are injectable and already used that way by the bronze writer.
- `pme.contracts.scalars` supplies `parse_price_micros`, `parse_fixed`, `parse_count_micros` and `is_on_tick`, all returning `Refusal` rather than raising.
- Venue facts re-verified 2026-12-08 against the rendered Kalshi spec v3.39.0 and the authentication, pagination, rate-limit, fixed-point, orderbook and lifecycle guides. Six corrections to the master plan's facts block are recorded in Decisions.

## Remaining

1. **M1's signed-call half cannot be closed by this phase.** M1 asks for a signed Kalshi call captured from a live 200. No private key exists on this machine, so Phase 6 proves the signing path with generated keypairs offline and captures the live endpoints unsigned, which is legal because every market-data GET is public. Closing M1 needs `KALSHI_KEY_ID` and a PEM at `KALSHI_PRIVATE_KEY_PATH`, then one captured signed response. Owner: operator.

2. **`parse_count_micros` returns hundredths and its name does not say so.** `BookLevel.qty_micros` wants micros, and the factor between them is 10⁴. Phase 6 contains the error with a venue-local `contract_qty_micros`, but the contracts function is still a trap for the next caller. Rename it to `parse_count_hundredths` in `src/pme/contracts/scalars.py` and its tests before Phase 25 consumes it. Owner: P3 follow-on.

3. **The Python floor is 3.11, not 3.12.** `requires-python`, ruff `target-version`, `mypy python_version` and `.python-version` all say 3.11. Phase 6 stays compatible by refusing a batch over the endpoint maximum instead of chunking it. Phase 8 owns the chunking and so owns the bump, which is a four-place edit plus `uv.lock`.

4. **The endpoint cost table is a hypothesis.** `GET /account/endpoint_costs` is the authority and it needs a signature. Until credentials exist, `cost_tokens = 10` per endpoint with `per_item` for batches is the documented default and nothing more. Flip condition: the first run with credentials.

5. **`tick_ranges` has no column yet.** Phase 14 owns persistence; until then the model carries the bands and the database does not. If Phase 17 reads `MarketVersion` fields off a database row rather than the model, the column is needed sooner.

6. **The share of Kalshi markets with a multi-band tick is unmeasured.** P6-D3 is right regardless of the answer, but the number decides how much of Phase 25's G1 refuses at a band boundary. Measure it over the first 500 markets Phase 8 normalizes.

7. **`end` inclusivity at a band boundary is an assumption.** Bands are read as half-open `[start, end)` with the topmost band inclusive at 1.000000. Verify against a live multi-band market's quoted price at a shared boundary; task 10 captures one.

## Blockers

```text
ITEM                          BLOCKS                              UNBLOCKED BY
KALSHI_KEY_ID + a PEM         M1's signed-capture half, and the    Operator supplies a key, places
                              authority to fill the endpoint      the PEM at KALSHI_PRIVATE_KEY_PATH,
                              cost table                          and runs one signed capture.
                                                                  Nothing in tasks 1-11 waits on it.
```

No task in this plan is blocked. Tasks 1-11 can run today.
