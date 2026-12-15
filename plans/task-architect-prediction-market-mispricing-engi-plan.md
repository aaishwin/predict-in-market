# Prediction Market Mispricing Engine — Implementation Plan

## Goal

Build a data platform that ingests Kalshi and Polymarket market data, normalizes both venues into one model, matches equivalent markets, and reports a cost ladder from theoretical probability deviation down to executable edge after fees, depth, and settlement risk. It adds a paper-trading simulator and point-in-time backtests. Correctness of numbers outranks feature count, and nothing places a live order.

Eight milestones gate the work. Each is proven by an artifact, not an opinion, and every threshold below is a number a test can compare against.

A gate a stub can pass is not a gate. "100% normalized or dead-lettered" passes when everything is dead-lettered. "Zero false positives on AUTO" passes when the matcher AUTOs three pairs out of 150. Where the old wording allowed refusing, the floor is now stated.

```text
M1 Initial API connectivity          P6, P7     signed Kalshi call + open Polymarket call, captured from a live
                                                 200 (not hand-written) and replayed through the adapter
M2 First ingestion pipeline          P8         two discovery runs with one field changed between them: bronze
                                                 rows monotone; canonical tables stay empty until P9
M3 Unified market schema             P10        >= 99% of the top 500 markets by 24 h volume normalize;
                                                 dlq_rate <= 0.02, reported per reason code
M4 Verified cross-platform matching  P23        >= 60 declared-equivalent pairs carry tier AUTO, precision 1.0
                                                 on those, labels adjudicated by two labellers
                                                 (names self-asserted behind one shared token)
M5 First mispricing detection        P25        >= 10 pairs produce a numeric L3 at some clip; every reason code
                                                 reachable by a test; no rung value without a rung status
M6 Historical backtesting            P27        replay of a captured window reproduces stored ladders:
                                                 identical integer value-tuple hash and a row set that
                                                 matches on state_hash; a deliberately holed window FAILS
M7 Functional dashboard              P30        four routes; a stale book shows UNQUANTIFIED plus its reason,
                                                 produced by the WS-freeze drill rather than a seeded row
M8 Complete paper trading            P28        fills with reject reasons, fees and P&L from captured books,
                                                 reconciling to the micro
```

## Decisions

Every decision below carries its evidence. Where research contradicted the proposed stack the deviation is flagged. The one overridable deviation, dbt, was declined by the user on 2026-12-01: the deferral in D-09 stands.

### Verified venue API facts

Researched 2026-12-02 from the official specs and live unauthenticated probes: `docs.kalshi.com/openapi.yaml` (v3.39.0), `docs.kalshi.com/asyncapi.yaml`, `docs.polymarket.com/api-spec/gamma-openapi.yaml`, `docs.polymarket.com/api-spec/clob-openapi.yaml`, `data-api.polymarket.com/v2/openapi.json`. The orchestrator re-ran five probes independently: `/markets`, an order book with `depth=3`, a candlestick window, the Gamma market object, and a CLOB `/book`. These facts drive phases 6, 7, 9, 20 and 24.

```text
KALSHI     root https://api.elections.kalshi.com/trade-api/v2  (external-api.kalshi.com also valid)
  auth      KALSHI-ACCESS-KEY / -TIMESTAMP(ms) / -SIGNATURE ; sign timestamp+METHOD+path, no query
            RSA-PSS-SHA256 or Ed25519 ; 30 s window ; all market-data GETs are public
  ws auth   handshake is signed too (timestamp+"GET"+"/trade-api/ws/v2") - no keyless realtime feed
  prices    fixed-point DOLLAR STRINGS (_dollars, up to 6 dp), counts as _fp (2 dp, 0.01 granularity)
            integer-cent fields were removed ; tick is per market via price_ranges 0.01/0.001/0.0001
  book      BIDS ONLY for both sides, ascending, so BEST BID IS THE LAST ELEMENT:
            {"orderbook_fp":{"yes_dollars":[["0.42","13.00"]],"no_dollars":[...]}}
            asks are derived ask_yes = 1 - best_no_bid ; unknown ticker returns 200 with empty arrays
            depth <= 100 ; batch /markets/orderbooks takes <= 100 tickers
  ws        orderbook_snapshot then orderbook_delta ; per-sid contiguous seq (gap -> snapshot)
            delta_fp is signed ; clock may regress in maintenance ; snapshot OMITS an empty side entirely
            server Ping "heartbeat" after 10 s idle ; conflate via update_interval_ms 0/100/1000
  limits    token buckets, 10 tokens/request default, read 200-12,000/s by tier ; 429 has NO Retry-After
            public GETs omit X-RateLimit-* ; unauthenticated limits are unpublished
  paging    /markets 1000, /markets/trades 1000, /events 200 ; opaque cursor
            an undecodable cursor is SILENTLY IGNORED and returns page 1 (infinite loop) ; /events 400s
  cache     REST market data is cached server-side for several seconds; status can lag
  history   live/historical split by moving cutoffs from GET /historical/cutoff
            settled markets and old trades vanish from live endpoints
            candlestick period_interval in {1,60,1440} min (batch endpoint takes any minute value)
  settle    result (yes/no/scalar/""), settlement_value_dollars, settlement_ts, latest_expiration_time,
            close_time, can_close_early, rules_primary, rules_secondary, market_type, status, strikes
            settlement sources live on Event/Series, not on Market
  fees      taker ceil(M * 0.07 * C * P * (1-P)) ; maker multiplier default 0 ; fee_type per series
            with event overrides ; six-decimal dollars with a rounding/rebate alignment step
  groups    mutually_exclusive / collateral_return_type=MECNET: each outcome is its own binary market
            combos (KXMVE*) settle fractionally via allowed_leg_misses
```

```text
POLYMARKET Gamma https://gamma-api.polymarket.com   CLOB https://clob.polymarket.com
           Data https://data-api.polymarket.com/v2
  auth      ALL READS NEED NO AUTH ; the ingester holds no keys
  gamma     limit capped at 100 silently ; offset capped at 2000 on /markets -> use /markets/keyset
            archived and active params are SILENTLY IGNORED on /markets (filter client-side)
  encoding  outcomes, outcomePrices, clobTokenIds, umaResolutionStatuses, clobRewards are JSON STRINGS
            mixed types: volume string vs volumeNum number ; Gamma prices numbers, CLOB prices strings
  identity  event id -> market id -> conditionId -> clobTokenIds (index 0 = YES) -> asset_id
            v1: JSON.parse(clobTokenIds) ; v2: positionIds ; both can be populated, presence proves nothing
            canonical mapping: data-api/v2/tokens?token_id= | condition=
  book      bids ascending (best last), asks descending (BEST LAST) ; includes tick_size, min_order_size,
            neg_risk, hash, timestamp ; batch variants are POST-BODY ONLY (GET returns 400/405)
            /clob-markets/{cid} returns minified undocumented keys
  ws        wss://ws-subscriptions-clob.polymarket.com/ws/market , {"assets_ids":[...],"type":"market"}
            FIRST FRAME IS A JSON ARRAY ; book = authoritative snapshot keyed by hash
            price_change.size is the NEW AGGREGATE SIZE (0 removes the level) ; no seq number
            application-level PING/PONG every 10 s
  history   /prices-history?market=<token> : 1-minute grain retained ~30 days, daily for the full life
            a terminal point at "now" is ALWAYS appended ; Data /v2/prices-history gives 12 h buckets
            for whole life (interval=max), explicit windows capped at 15 days
  depth     no historical L2 depth anywhere (the 2 MB Polymarket docs have no such endpoint)
  resolution data-api/v2/resolutions?condition= : status, payouts in MICRO-USDC, and 69 is the UNSET
            sentinel in proposed_price ; a market can resolve 50-50 (split) ; negRisk never splits
  negRisk   each member is a binary ; a NO share converts into 1 YES in every other member,
            so sum(Yes) ~ 1 and deviations are realizable only through conversion
  fees      NOT ZERO: fee = C * rate * p * (1-p), taker only, rate 0.01 or 0.05 by category,
            5 dp rounding, min 0.00001 USDC, symmetric at p=0.5 ; conversion fee is undocumented
  gating    closed != resolved ; trade gate is active && !closed && acceptingOrders
            (/markets shape only - an /events-nested market omits acceptingOrders, orderMinSize
            and tick, so the gate must re-fetch by key; see P7)
            orderMinSize is a USDC NOTIONAL, not shares ; tick in {0.1,0.01,0.005,0.0025,0.001,0.0001}
  limits    IP-based Cloudflare throttling that DELAYS before it 429s:
            Gamma /markets 300/10s, /events 500/10s ; CLOB /book and /price 1,500/10s,
            /prices-history 1,000/10s ; Data /v2/prices-history 200/10s ; 425 + Retry-After on restarts
```

### D-01 One repo, one package, five entrypoints

Modular monolith under `src/pme/` with `contracts`, `platform`, `venues/{kalshi,polymarket}`, `bronze`, `identity`, `book`, `store`, `matcher`, `pricing`, `opportunity`, `backtest`, `api`, `orchestration`, plus process entrypoints `ingest/kalshi`, `ingest/polymarket`, `engine`, `api`, Dagster. Process splits follow lifecycle, not ownership: a long-lived listener, a request server, a scheduler. Imports point downward only, enforced by `import-linter` in CI.

```text
  Kalshi REST/WS --> [kalshi-capture] --+                          +-- [poly-capture] <-- Polymarket REST/WS
                                        |                          |
                     bronze Parquet     v      Redis Streams      v     bronze Parquet
                        +--------> [engine: book state + pricing] <--------+
                                            |            |
                                    PostgreSQL: book_head, edge_ladder, opportunity
                                            |            |
                                       S3 silver/gold    [FastAPI] --> Next.js (4 routes)
                                            |
                                       [Dagster] backfills, reconciliation, DQ, partitions
```

### D-02 Integers only, with an explicit quantity basis

`price_micros BIGINT` on [0, 1_000_000], where 1_000_000 is $1.00. Both venues' finest tick (0.0001 and 0.001) is exact in micros. `qty_micros BIGINT` plus `qty_basis` in {contract, share, notional_micros} on every quantity-bearing type and on `Clip`.

Kalshi counts are contracts, Polymarket sizes are shares, and Polymarket `orderMinSize` is notional. Adding "100" across venues without a basis is a silent bug that produces a plausible number. Conversion happens at one place, the leg adapter, and a validator rejects a basket whose legs disagree after conversion. `Decimal` at parse, `Fraction` for fee division, never float.

### D-03 Bronze holds raw frames in S3; depth never becomes Postgres rows

Worst case is ~15k active markets at 1 snapshot/s, two sides, ~20 levels: 6×10⁵ level rows/s. That is **1.56×10¹² rows/month** (600,000 × 86,400 × 30), not the 10¹⁰ an earlier draft carried — the old figure was 155× low and implied 3,858 rows/s. At roughly 20 bytes per row compressed, order 30 TB/month. The conclusion stands (depth cannot live in Postgres) but the retention question is a budget, not a preference.

Postgres keeps `book_head` (one upserted row per market), `book_snapshot_index` (pointer, hash, top of book), and `edge_ladder` (small). Depth goes to Parquet.

`book_snapshot_index` is written **once per keyframe, not once per frame**. The keyframe interval is per venue and is `max(60 s, n_markets / (0.8 × keyframe_limit))`, because a 60 s sweep is a 250 req/s demand that only one of the two venues can serve. Kalshi takes batch `/markets/orderbooks` at ≤100 tickers, so 15k markets is 150 requests per sweep and 60 s holds. Polymarket has single-book GETs at 1,500/10 s — 150/s, 120/s at the plan's own 80% ceiling — so 15,000/120 is ~125 s, and the real sweep there is ~125 s, not 60. At that interval Polymarket writes ~120 rows/s: 1.04×10⁷/day, 9.4×10⁸ over a 90-day window, against the 250 rows/s and 2.2×10⁷/day the same market count would cost at a forced 60 s. At frame cadence either venue is 1.3×10⁹/day — 60× more — so the rate is a decision, and keyframe cadence is the rate this plan assumes. POST `/books` batches are the lever if 125 s proves too slow for the ladder's freshness SLO.

`raw_segment` is one row per flushed file, not per frame. Changing either choice later means rewriting a partitioned table and its partition key while capture must keep running.

### D-04 Capture is the irreplaceable asset, so it starts early

Neither venue publishes historical L2 depth. A snapshot we captured is the only source of executable-arbitrage history, which forces three rules:

- capture starts at P12/P13, before matching, fees or the API, and the user confirmed it **starts now** (2026-12-01) rather than waiting for verified matching; depth history cannot be backfilled, so every day of delay is a day missing from every future backtest;
- capture writes bronze first and survives a Postgres or Redis outage;
- capture emits a keyframe per subscribed market at D-03's per-venue interval — 60 s where the venue can serve the sweep, its computed interval where it cannot — taken from an **independent REST re-fetch** rather than from the capture's own accumulated state, so a lost frame is repaired as well as a lagging consumer.

P11 runs a REST-only vertical slice so the thesis is tested before any streaming code exists.

### D-05 Matching is deterministic, evidenced, and human-authorised

Hard gates read canonical fields only. No score enters the gate path. `AUTO` needs every hard gate true, a soft total above threshold, current market versions, and no open resolution challenge. `REVIEW` needs a human, recorded append-only with identity and timestamp; that identity is self-asserted behind one shared static token (see Security and operations), so the record is what a verifier claimed, not an authenticated account. An LLM or an embedding may only propose candidates; nothing may authorise an opportunity. Soft scores are stored as per-rule components, never one opaque number.

### D-06 The five-rung ladder, with refusal as a first-class value

`L0` mid deviation, `L1` top-of-book edge, `L2` depth-walked edge at a named clip, `L3` after fees, `L4` after fill risk and settlement haircut. Only `L4` with `tier=AUTO` may be called arbitrage. Every rung stores its status, and a rung is either a number or `NOT_COMPUTED` with a non-empty reason. An unknown cost is never zero.

The depth walk is the impact model. A second per-leg slippage tick on top of it double-counts the same effect, so `L4` deducts fees, an explicit `fill_risk` term, and a settlement haircut. A clip larger than displayed depth yields `CLIP_EXCEEDS_DEPTH`; the excess is never extrapolated.

### D-07 Every price carries its age

A ladder input is valid only when `age_leg <= max(5 s, 3 x conflation_interval)` and cross-leg skew `|age_a - age_b| <= 3 s`. `conflation_interval` is **0 for a venue with no conflation setting** (Polymarket), so its bound is 5 s and is not left to the implementer to guess.

Age is measured from the **venue's own timestamp** where the payload carries one. CLOB `/book` returns `timestamp`; Kalshi book frames carry their own. Where a payload carries none, the leg is `NOT_COMPUTED/AGE_UNVERIFIABLE` rather than age 0.

Receive time is not an age. The venue caches REST market data server-side for several seconds, so a fresh fetch can carry seconds-old data with a receive-time age of 0 and pass a receive-time gate. A gate that only measures transport is vacuous.

Crossed books, missing sides, sequence gaps, resyncs and clock regressions are flagged and produce `NOT_COMPUTED`, never a corrected number.

### D-08 Stability comes from repair, not from replay

Redis Streams trimmed by `MAXLEN ~` under the `ACKED` entry-reference policy. These are two orthogonal settings and neither substitutes for the other: `MAXLEN` says how much to keep, `ACKED` says which entries a trim may delete, and the default `KEEPREF` deletes entries a lagging consumer has not read while leaving its pending entries dangling. `ACKED` exists only from Redis 8.2, and `MAXLEN ~` under `ACKED` trimmed nothing at all until **8.2.7**, so the floor is 8.2.7 and not "Redis 8". `MINID ~` is not the safer form: its propagation fix is unreleased and its retention behaviour without a consumer group is documented to differ from the same command with one. AOF `everysec` plus RDB. The lag gauge reports `XPENDING` age, not count. The keyframe is the repair mechanism, and Redis is never the system of record: bronze is.

### D-09 Stack deviations, all settled

```text
PROPOSED                FINDING                                   DECISION
dbt between Postgres    dbt v2 (the default install) has NO        No dbt on the critical path. Gold is
and Polars              Postgres adapter; dbt-postgres is v1-only  SQL views + DuckDB + Dagster asset
                        and pinned dbt-core<2.0. dbt is batch SQL  checks. A narrow dbt-postgres v1
                        whose tests are SQL queries. Inserting it   project is allowed later only if gold
                        between Postgres and Polars makes a        SQL gains a consumer SQL cannot serve.
                        second transform layer for one hop.        Override declined by the user on
                                                                   2026-12-01: dbt stays out of v1.
MinIO for local S3      Community edition is source-only and the   Keep the plain S3 API behind one
                        repo is archived; last release 2025-10-15  S3_ENDPOINT_URL. Dev default is the
                                                                   pinned frozen image, prod is S3/R2.
                                                                   Garage or SeaweedFS is the swap.
TimescaleDB             Current release splits into a TSL          Native RANGE partitioning, btree on
                        community edition and a reduced            (market_id, ts), BRIN on ts, and a
                        Apache-2 edition.                          Dagster partition op. No pg_partman.
Polars as the stream    Polars 2.x is a batched engine; collect()  Live book state is a plain Python state
                        defaults to streaming, does not guarantee  machine. Polars does micro-batch
                        row order, and it is not a stateful        aggregation and all backtests, with
                        stream processor.                          maintain_order=True on group_by, unique,
                                                                   join and sort only. Never on collect(),
                                                                   where the parameter does not exist, and
                                                                   never on group_by in a path that must
                                                                   stream.
Object store client     obstore <0.13, behind bronze/writer.py     Rust S3 client; path-style addressing is its
                                                                   default, which is what S3_ENDPOINT_URL
                                                                   needs, and it carries no botocore chain.
                                                                   Pre-1.0, so boto3 is the pinned fallback.
                                                                   P5's boto3-based single-part ChecksumSHA256
                                                                   / BadDigest task and its test are rewritten
                                                                   against it: that proof does not carry over.
httpx (test group)      httpx is runtime, not test-only            One AsyncClient per process with connection
                                                                   pooling, follow_redirects=False, and a
                                                                   streamed response-size cap. httpx2 is the
                                                                   escape hatch, trigger: an unpatched CVE in
                                                                   httpx, or a need for its built-in WS client.
Snapshot tests          syrupy, not a hand-rolled baseline mode    Supplies the one property the testing section
                                                                   was going to hand-roll: a missing snapshot
                                                                   fails the suite unless --snapshot-update is
                                                                   passed. It has no --ci flag, because the
                                                                   default is already the CI behaviour.
Python floor            requires-python >=3.12                     stdlib itertools.batched covers the
                                                                   100-ticker and POST-batch chunking with no
                                                                   dependency. The cost is stated, not hidden:
                                                                   ruff target-version, mypy python_version and
                                                                   .python-version all say 3.11 today and move
                                                                   with it, and each one is a place the floor
                                                                   can drift back.
pyarrow                 a NEW dependency, and named as one          Not a Polars requirement: Polars writes
                                                                   Parquet natively with use_pyarrow=False by
                                                                   default, and LazyFrame.sink_parquet streams
                                                                   with bounded memory. sink_parquet is the
                                                                   first choice for the bronze writer; pyarrow
                                                                   is added only if sink_parquet cannot express
                                                                   the buffer-rotation flush.
Shared rate budget      limits over Redis, at P24 (not v1)         New trigger, written because no existing one
                                                                   names this: a second process spending the
                                                                   same Kalshi budget concurrently. The ops
                                                                   escalation trigger is a p99 inter-frame gap
                                                                   or a Postgres connection budget, and neither
                                                                   of those is a venue rate budget.
pg_partman              implements create/detach/drop/ANALYZE      Rejected. store/partitions.py already
                        plus maintenance, in an extension          implements and tests all four; the extension
                                                                   adds a PGDG apt layer, a maintenance role and
                                                                   part_config sync, and p_analyze defaults
                                                                   false and fires only on child creation, so it
                                                                   does not replace the nightly parent ANALYZE.
                                                                   Free addition: a pipeline_check counting rows
                                                                   in a default partition, which is the failure
                                                                   mode child-creation races produce.
sortedcontainers        dormant since 2021-05-16                 Rejected. At Kalshi's <=100 levels a
                                                                   dict price->size plus a bisect-maintained
                                                                   price list is faster and is ~40 testable
                                                                   lines.
Small iterator libs     more_itertools, boltons, funcy,           Rejected: they overlap each other, and
                        cytoolz                                    stdlib covers the one real shape once the
                                                                   floor is 3.12.
Fast JSON/schema        orjson, msgspec                           Rejected: neither deletes code. Pydantic v2
                                                                   is not the bottleneck at discovery cadence,
                                                                   and bronze writes raw bytes without parsing
                                                                   them.
State machines          transitions, python-statemachine           Rejected: "a total function over the gate
                                                                   set" is a dict plus an exhaustiveness test,
                                                                   and a library makes it less testable than
                                                                   the dict is.
Retry and rate limits   tenacity, stamina, aiolimiter,            Rejected: platform/retry.py already encodes
                        pyrate-limiter                             what none of them models (Kalshi 429s carry
                                                                   no Retry-After; a venue Retry-After is
                                                                   honoured above max_delay yet clamped at
                                                                   300 s), and the limiters are per-process,
                                                                   which is the wrong scope for an account-wide
                                                                   budget.
HTTP cache              hishel, or any HTTP cache                 Anti-requirement: caching contradicts D-07's
                                                                   venue-timestamp age rule.
Fuzzy matching          rapidfuzz                                 Deferred with a trigger: only if the 150-pair
                                                                   golden set shows recall short AND the misses
                                                                   are spelling-only subject variants.
                                                                   Candidate blocking stays exact
                                                                   fingerprinting.
```

Everything else in the proposed stack stays: Python, FastAPI, asyncio, Pydantic v2, Next.js/React/TypeScript, PostgreSQL, Redis Streams, S3-compatible storage, Polars, Dagster, Docker Compose, Prometheus, Grafana. Four additions fill gaps nothing else owns: Alembic for DDL, `pydantic-settings` for config, DuckDB for lake SQL, and OpenTelemetry instrumentation from P2 — retrofitting trace context through a websocket hop is the painful version.

### D-10 Postgres is narrowed to what it is good at

Monthly RANGE partitions on time only. Per-market partitions would blow past Dagster's 100k-partition guidance, so markets are filtered in SQL. Upserts on a partitioned table need the partition key in the conflict target, and `COPY` has no `ON CONFLICT`, so bulk loads go `COPY` into staging then `INSERT ... SELECT ... ON CONFLICT`.

Autovacuum does not `ANALYZE` partitioned parents, so a nightly `ANALYZE` runs in the same Dagster job as partition create/drop, before any post-outage drain. Raw frames never enter Postgres; JSONB TOAST bloat buys nothing here.

### Data model

```text
POSTGRES                              kind        key / idempotency                              partition
venue_series, venue_event             upsert      (venue, venue_id)                              -
market                                upsert      market_id ; uniq (venue, venue_market_id)      -
market_version                        append+close(market_id, valid) EXCLUDE USING gist ; claim_hash  -
outcome                               upsert      (market_id, outcome_index) ; uniq token        -
raw_segment                           append      uniq (venue, channel, sha256, dt)              dt
book_snapshot_index                   append      uniq (venue, market_id, conn_epoch, seq_or_hash, dt)  dt
book_head                             upsert      (venue, market_id) - one row per market        -
trade                                 append      uniq (venue, venue_trade_id, dt)               dt
resolution                            append      uniq (venue, market_id, observed_at, status, dt)  dt
market_link                           upsert      uniq (a_market_id, b_market_id, direction)     -
match_evidence                        append      uniq (a_version, b_version, scorer_version)    -
match_decision                        append      uniq (pair_id, decision_seq) ; current = max(decision_seq)  -
fee_spec                              append      uniq (venue, spec_hash) ; one live version     -
edge_ladder                           append      uniq (pair_id, direction, clip_micros, clip_basis, realization, fee_spec_version, state_hash, dt)  dt
opportunity                           upsert      ON CONFLICT (pair_id, direction) WHERE state IN ('DETECTED','QUALIFIED') DO UPDATE  -
opportunity_event                     append      uniq (opportunity_event_id, dt)                dt
paper_fill                            append      uniq (run_id, ladder_id, leg, dt)              dt
backtest_run                          upsert      (run_id)                                       -
idempotency_key                       upsert      (scope, key) + request_hash                    -
pipeline_check                        append      uniq (check_name, partition_key, observed_at_ms)  -
ingest_checkpoint                     upsert      (venue, endpoint, canonical_query)             -

KEYS AND COLUMNS THAT ARE NOT OPTIONAL
  * Every UNIQUE on a dt-partitioned table includes dt. Postgres rejects a unique constraint
    that omits the partition key, so all seven tables above carry dt in the key. Idempotency
    becomes per-day, which is what the partition already means.
  * dt is the **snapshot's** date, derived from the same timestamp that names snapshot_a, not
    the date the row was computed. The same rule covers edge_ladder, opportunity_event and
    paper_fill: replaying the same snapshot pair lands in the same partition and collides on
    the same key, which is what makes M6 a comparison rather than an insertion. Any other
    reading turns a replayed window into a rewrite of yesterday.
  * CREATE EXTENSION IF NOT EXISTS btree_gist in migration 0001. market_version's
    EXCLUDE USING gist (market_id WITH =, valid WITH &&) does not exist without it.
  * qty_basis in {contract, share, notional_micros} on every quantity-bearing column:
    opportunity, paper_fill, and `Clip`, which keeps the three-valued basis because a
    Polymarket order minimum is notional and a `Clip` may describe one. A 100-contract Kalshi
    clip and a 100-share Polymarket clip must not collide on the same arbiter key.
  * edge_ladder.clip_basis is a **separate two-valued ClipBasis in {contract, share}**, not a
    QtyBasis. L1..L4 = clip * 1_000_000 - costs is payout arithmetic valid only for a count
    basis, and a validator that only asserts rung basis equals clip basis accepts a notional
    ladder today. QtyBasis stays three-valued because other quantities are notional (a
    Polymarket order minimum is USDC), and a notional clip is refused at the contract
    boundary by the ClipBasis validator rather than by a new reason code, since the set is
    closed. For a binary paying $1 a contract and a share are 1:1, so the two values
    interoperate with no conversion factor.
  * edge_ladder's key carries state_hash, sha256 over the five (rung status, rung value)
    tuples, so "one row per distinct ladder state" is a key rather than the unenforceable
    sentence "write only when a rung changes". snapshot_a and snapshot_b stay as columns.
    The engine tick is 1 Hz per (pair, direction) and is stated here because every storage
    number depends on it: 150 pairs x 2 directions x 1 Hz is 2.6x10^7 evaluations a day,
    which is a ceiling on rows and not an estimate of them. At a 1% state-change rate the
    table takes 2.6x10^5 rows/day, 2.3x10^7 over the 90-day retention, ~4.6 GB; at the
    ceiling, where every tick is a distinct state, it is 2.6x10^7/day and 460 GB. P25
    measures the rate; the key is what bounds it either way.
  * edge_ladder carries, **per leg** (suffix _a and _b), its own inputs as at pricing:
    venue, best_bid_micros, best_ask_micros, cost_at_clip_micros, depth_at_clip,
    book_status, book_source in {KEYFRAME, DELTA}, age_ms, age_basis in {VENUE, RECEIVE},
    qty_basis and settlement_authority. book_head and book_snapshot_index hold the values
    **now**, and serving those is the current-versus-pricing defect P29 forbids: book_head's
    age_ms is the age at read time, not the age pricing used.
  * edge_ladder carries its terms too: clip_micros, realization in {SETTLEMENT,
    CONVERSION}, fee_spec_version, haircut_spec_version, fill_risk_micros, and
    haircut_micros NOT NULL CHECK >= 0. haircut_micros is required and may be 0: G5 refuses
    an *unknown* haircut, so zero is admissible, but the row records the registered zero
    beside its version rather than leaving it to be inferred from absence.
  * pipeline_check keys on (check_name, partition_key, observed_at_ms). Two columns admit one
    row per check per partition, which makes "a run row with counts" and P19's per-refresh
    lineage row upserts in disguise and destroys run history. Reads take max(observed_at_ms)
    per check_name, so PipelineBanner's pipeline_status, last_success and lag_seconds keep
    one unambiguous answer.
  * pipeline_check.items_expected is the distinct market_id count of the last **complete**
    keyset walk, recorded as its own row named "<run check>.baseline" with items_expected
    set and items_seen and completeness_micros NULL. The venue will not tell you the
    population: Gamma clamps a page at 100 silently and caps offset at 2000. A self-reported
    expected count makes the completeness ratio a number over itself, and M2 and M3 gate on
    that ratio, so where no such baseline row exists completeness is NULL and not 1.0. A
    run row copies the latest baseline and stores min(1_000_000, items_seen * 1_000_000 //
    items_expected), or NULL with no baseline; a complete walk writes its own baseline row
    after its run row.
  * ingest_checkpoint keys on (venue, endpoint, canonical_query) and carries cursor,
    last_fingerprint, pages, updated_at_ms and completed_at_ms. A lost checkpoint costs a
    restart from page 1, so it lives in Postgres beside raw_segment, not Redis (D-08).
  * pipeline_check carries mode in {LIVE, DELAYED, REPLAY, BACKFILL}, which is what ModeChip
    reads. Mode is a per-process fact of the running refresh while opportunity is
    per-pair-per-tick, so a run fact written per opportunity is six orders of magnitude of
    duplication.
  * match_decision is APPEND-ONLY (decision_seq), because D-05 records human verification
    as an audit trail. A verification is never an update; an undo is a new row naming the
    row it supersedes. Reads take max(decision_seq) per pair. verifier_id is a required,
    self-asserted string from one shared static token and decided_at records when it was
    claimed, so the trail proves what was claimed and when, not which human proved it.
  * book_snapshot_index keys on seq_or_hash: Kalshi emits seq, Polymarket emits no sequence
    number and is keyed by the book hash. A single column named seq has no value for half
    the rows.

INDEXES THAT MATTER   market(venue, status), market_version(claim_hash), outcome(condition_id),
                      market_version GiST on valid,
                      book_snapshot_index(venue, market_id, ts_recv_ms DESC),
                      trade(venue, market_id, ts_recv_ms DESC) + BRIN(ts_recv_ms),
                      edge_ladder(pair_id, ts DESC),
                      opportunity partial WHERE state IN ('DETECTED','QUALIFIED'),
                      book_head partial WHERE status <> 'LIVE'

PARTITION INTERVAL AND RETENTION (interval must be <= retention, or the window cannot be honoured)
  book_snapshot_index   DAILY     retain 90 days      (a monthly interval would retain 90-120 days here)
  trade                 DAILY     retain 365 days
  raw_segment           MONTHLY   retain indefinitely
  resolution            MONTHLY   retain indefinitely
  edge_ladder           MONTHLY   retain 90 days
  opportunity_event     MONTHLY   retain indefinitely
  paper_fill            MONTHLY   retain indefinitely
  Drop rule: DETACH when upper_bound <= now() - retention. State the resulting overshoot
  (up to one partition) rather than implying the window is exact.
```

```text
OBJECT STORE
s3://pme/bronze/venue=kalshi/channel=orderbook_delta/dt=2026-12-02/hour=05/epoch=.../part-00042.parquet
s3://pme/bronze/venue=polymarket/channel=book/...
s3://pme/silver/book/venue=.../dt=.../hour=.../bucket=.../   depth-walked, (market_id, ts)-sorted, replayable
s3://pme/gold/ladder/   gold/matches/   gold/backtests/run_id=...
```

One writer per file, immutable files, append means a new file, 100–500 MB targets, sorted by `(market_id, ts)` inside the file. The sort key is `(market_id, ts)` and not `ts` because Parquet pruning follows row-group statistics, which follow sort order: a globally `ts`-sorted file makes every per-market read — P16's clip walk, P27's replay — scan the whole file. Column position buys nothing; `ts` as column 0 prunes nothing on its own. Three choices are expensive to reverse: depth outside Postgres (D-03), `raw_segment` at file granularity, and `ts_exchange_ms` never in a key, because Kalshi's `clock` regresses during maintenance.

### Matching methodology

A pair is equivalent only when every hard gate passes. Gates read canonical fields; no scores.

```text
H1 type      market_type == market_type == 'binary' and group_role equal (member-member, whole-whole)
H2 predicate subject equal, comparator equal (EQ|GE|GT|LE|LT), threshold_micros equal
H3 deadline  |deadline_a - deadline_b| <= tolerance and time_basis equal ('instant'|'close_of_period')
H4 source    resolution source FAMILY equal (proxied source -> REVIEW, never AUTO)
H5 group     group_cardinality equal and group_semantics equal ('one_yes'|'independent')
```

`comparator` is an enum parsed at the adapter, never inferred from prose. "at least 4.5" and "more than 4.4" are different claims when the series prints 4.45, so `GE` never auto-matches `GT`. Kalshi's `latest_expiration_time` is a resolution deadline while Polymarket's `endDate` is often a date boundary, so when the deadline is only inferable the gate returns `REVIEW` with `DEADLINE_INFERRED`.

```text
FAILURE                                          CAUGHT BY
threshold direction                              H2 comparator
"by more than X" (movement) vs "at least X"      H2 subject class
date-window mismatch, early close on one leg     H3
different resolution source, or a proxy          H4
MECNET member vs standalone binary, scalar,      H1
  combo (KXMVE* with allowed_leg_misses)
negRisk member vs whole event, 5 vs 6 members    H1 group_role, H5
bucket bracket (floor+cap) vs one-sided strike   H2 both bounds
rule text amended after verification              market_version bump -> decision STALE
```

Structural pairs are generated mechanically from the group tables when H5 passes: negRisk members and MECNET members are equivalent by construction. They are not gated behind text similarity, which removes the largest recall risk.

### Mispricing methodology

Per direction, per contract: `D1 = buy YES(a) + buy NO(b)`, `D2 = buy NO(a) + buy YES(b)`. Either basket pays exactly 1.000000 **conditional on both legs settling consistently** — that condition is a gate, not an assumption. Kalshi asks are derived, so a leg with no derivable ask is unpriceable, not zero.

Settlement is not guaranteed to agree across venues. Split resolution (`50-50`), a Kalshi `result` of `""`, a voided market, a UMA challenge, and a MECNET fractional settlement each pay one leg and not the other. On `clip = 100` at 0.45 + 0.54 a divergence is a **-$99 loss on a $99 "riskless" basket**, and no haircut can express it: the haircut is a per-market-class scalar while divergence is a per-pair property of the two adjudicators. Two rules follow, and both are required before any L4 is published:

- **G4 `SETTLEMENT_DIVERGENCE`** — a pair prices at `L4` only when both legs share an adjudicator class (`settlement_authority`), recorded **per leg** as `settlement_authority_a` and `settlement_authority_b` on the `edge_ladder` row. It was recorded nowhere before — not on the row, not in the field list — so the gate had no stored input. Different adjudicators, a proxied source, or an unresolvable authority yields `NOT_COMPUTED/SETTLEMENT_DIVERGENCE`. `tier=AUTO` alone does not satisfy this gate.
- **`symmetric_payout` is a stored fact, not an inference** — every resolution records its payout per share (0, 0.5 or 1). A pair whose two legs ever resolved to different payouts is barred from `AUTO` permanently, and the bar is recorded on `market_link`.

Row-level guards run **once per row, before any rung is attempted**, and a failure short-circuits the row with its code. They are not per-rung: a crossed or off-grid book invalidates `L1` through `L4` equally.

```text
GUARD  CONDITION                                        CODE ON FAILURE
G1     both legs priced and on the market's tick grid    TICK_UNKNOWN / TICK_OFF_GRID
G2     no leg price below 500 micros                     PRICE_BELOW_TICK
G3     books LIVE, uncrossed, not resyncing              NO_BOOK / MISSING_SIDE / SEQ_GAP / HASH_MISMATCH /
                                                         RESYNCING / CROSSED_BOOK / STALE_BOOK /
                                                         STALE_SKEW / CLOCK_REGRESSION / VENUE_MAINTENANCE
G4     both legs share a settlement_authority class       SETTLEMENT_DIVERGENCE
G5     settlement haircut known for both market classes   HAIRCUT_UNSET

RUNG  FORMULA (integer micros)                        REQUIRED
L0    10_000 * (1e6 - (mid_yes_a + mid_yes_b)) / 1e6   both mids, tier >= REVIEW   [bps]
L1    clip * (1e6 - (ask_yes_a + ask_no_b))            both asks present
L2    clip * 1e6 - (cost_a(clip) + cost_b(clip))       cumulative depth >= clip on both legs
L3    L2 - fee_a - fee_b                               known fee spec for both legs
L4    L3 - clip * fill_risk_micros - clip * haircut_micros   tier AUTO, G3-G5 pass

kalshi_taker_micros     = ceil( M * 7 * C * p * (1_000_000 - p) / 100_000_000 )
polymarket_taker_micros = max(10, round_to_10( C * rate * p * (1_000_000 - p) / 1_000_000 ))
```

`L0` is a rate in bps. `L1`-`L4` are **totals in micros for the named clip**; divide by `clip` for a per-contract figure. Nothing may be stored or compared across the two scales, and the `edge_ladder` row records both `clip_micros` and `clip_basis`, the latter as `ClipBasis` in {contract, share} rather than the three-valued `QtyBasis`.

`cost_leg(clip)` is the micros actually paid walking that leg's book best-first — the sum of `price x qty` over the levels consumed, in that leg's own `qty_basis`. It is not a VWAP times a clip, because the two legs need not share a basis.

`fill_risk_micros` and `haircut_micros` are **per-contract constants from the fee/risk registry** (P20), each stored on the row beside its own `*_spec_version` and neither defaulted by the ladder. `haircut_micros` may legitimately be 0 — a zero registered for a market class whose adjudicators agree — but the row records the zero with its version, because G5 refuses an unknown haircut and not a zero one. `fill_risk_micros` defaults to `5_000` (half a cent per contract) and a 0 is rejected. It must not be a proportion of `L3`: a 20% haircut scales with the opportunity and can never flip `L4`'s sign, so it filters nothing and a marginal edge still reads as arbitrage. A per-contract constant can cross zero, which is the whole point of the rung.

`L2` prices both legs at one instant and assumes both fill. That is `realization = SETTLEMENT` and it is the only realization the 2-leg signature supports. A basket needing more than two legs, or one needing a venue conversion, is `realization = CONVERSION` and returns `NOT_COMPUTED/UNKNOWN_CONVERSION_FEE`. Cross-leg *sequencing* risk — leg A filling at the walked price while leg B reprices between the two walks — is not priced by `L2` and is not covered by `fill_risk_micros`; it is reported by `LEG_SEQUENCE_RISK` on the row, and a row carrying it may not be labelled arbitrage even at `L4 > 0`.

`M` comes from the series `fee_multiplier` with event overrides. Kalshi's rounding and rebate alignment step is unverified against real fills (no live trading), so it is a named step behind `fee_spec_version` with a parity fixture; a mismatch invalidates the version rather than silently adjusting. The rounding rule is data on `fee_spec` — `micro_ceiling` or `cent_ceiling` — because it is the only thing standing between `L3` and the sign of a marginal edge. Polymarket `exponent != 1` gives `NOT_COMPUTED/UNKNOWN_FEE_SCHEME`, maker rebates are ignored as the conservative direction, and any direction needing a negRisk conversion gives `NOT_COMPUTED/UNKNOWN_CONVERSION_FEE`.

Worked examples, verified by exact integer arithmetic with `clip = 100`, Kalshi `M = 1`, Polymarket `rate = 0.01`:

```text
A  dies      Kalshi best_no_bid 0.55 -> ask_yes 0.45 ; Poly NO ask 0.54
             L1 = 100 * (1e6 - (450_000 + 540_000)) = 1_000_000 u = $1.00 total
             kalshi fee = ceil(7*100*450_000*550_000/1e8) = 1_732_500 u = $1.7325   (p = 0.45)
             poly fee   = 100*0.01*540_000*460_000/1e6 = 248_400 u = $0.2484     (p = 0.54, the NO ask)
             L3 = 1_000_000 - 1_732_500 - 248_400 = -980_900 u     -> not arbitrage

B  survives  Kalshi best_no_bid 0.60 -> ask_yes 0.40 ; Poly NO ask 0.55
             L1 = 100 * 50_000 = 5_000_000 u = $5.00 total
             kalshi fee = 1_680_000 u = $1.68 ; poly fee = 247_500 u = $0.2475
             L3 = 5_000_000 - 1_680_000 - 247_500 = 3_072_500 u = $3.07 on $95 of capital
             haircut = 0 u, the registered value for this market class under
                       haircut_spec_version B-v1 - a zero on record, not an unset haircut
             L4 = 3_072_500 - 100*5_000 - 100*0 = 2_572_500 u = $2.57

C  negRisk   k = 5, buy all five NO at 0.78, clip 100
             cost $390.00 ; payout (k-1)*100 = 400 shares -> $400.00
             a naive 2-leg ladder would print +$9.14 here. EXPECTED OUTPUT IS A REFUSAL:
             NOT_COMPUTED / UNKNOWN_CONVERSION_FEE
             The basket is realisable only through a negRisk NO->YES conversion, whose fee
             Polymarket does not publish. The arithmetic is recorded so the refusal can be
             checked for the right cause and so nobody "fixes" it back into a number. A k-leg
             basket needs k book views, k fee terms and k snapshot ids; the L1-L4 signature is
             2-leg until realization = CONVERSION is implemented. C is the refusal oracle.
```

A and C are computed under the **micro-ceiling** model, so the arithmetic stays checkable. Kalshi ceils to whole cents, so under a cent ceiling A becomes $1.74 (1_740_000 micros) and `L3 = -988_400` rather than `-980_900`, while B is unchanged at $1.68 because `0.07 x 100 x 0.40 x 0.60 = $1.68` is already cent-aligned. The numbers above are not adjusted: they are correct for the stated model, and the difference belongs in `fee_spec`'s rounding rule, which the parity fixture asserts.

Reason codes, each rendered as `UNQUANTIFIED` with the code visible. Twenty-one original codes, plus five added where a failure had no representation:

`NO_BOOK`, `MISSING_SIDE`, `SEQ_GAP`, `HASH_MISMATCH`, `RESYNCING`, `STALE_BOOK`, `STALE_SKEW`, `CROSSED_BOOK`, `TICK_UNKNOWN`, `FEE_UNKNOWN`, `UNKNOWN_FEE_SCHEME`, `UNKNOWN_CONVERSION_FEE`, `CLIP_EXCEEDS_DEPTH`, `MARKET_CLOSED`, `SCALAR_OR_COMBO`, `MATCH_TIER_NOT_AUTO`, `RULE_AMENDED`, `CLOCK_REGRESSION`, `VENUE_MAINTENANCE`, `POST_PROPOSAL_CHALLENGE`, `PRICE_BELOW_TICK`, `TICK_OFF_GRID`, `SETTLEMENT_DIVERGENCE`, `LEG_SEQUENCE_RISK`, `HAIRCUT_UNSET`, `AGE_UNVERIFIABLE`.

`PRICE_BELOW_TICK` exists because a venue price under half a micro cannot survive `price_micros`. Gamma publishes prices such as `0.0000004113679809846114013590098187297978` (34 significant digits, observed in `tests/venues/polymarket/fixtures/gamma_events_200.json`); quantized to 6 dp that becomes `0`, and `L1 = 1e6 - (0 + ask_b)` reads as a fabricated ~45-cent edge. The adapter rejects the price and the row refuses; it is never rounded down to zero.

Three more codes are raised outside the ladder and belong to the same enum: `RULE_AMENDMENT` and `ENGINE_RESTART` are `opportunity_event` reasons (P17, P26); `DEADLINE_INFERRED` is a matcher gate outcome that forces `tier=REVIEW` (H3). `MARKET_CLOSED`, `SCALAR_OR_COMBO` and `POST_PROPOSAL_CHALLENGE` are ladder refusals raised in P25. Every code in this list is raised by exactly one owner, named in the phase that produces it, so M5's "every reason code reachable by a test" is checkable.

### Testing and observability strategy

```text
LAYER        REQUIRED TEST                                    ORACLE
venues/*     recorded fixtures from real 200/4xx/425/429       a renamed field fails a fixture,
             payloads, pinned against OpenAPI snapshots        not a dashboard
kalshi auth  signature vectors (RSA-PSS, Ed25519), 30 s expiry known-good signature string
pagination   undecodable-cursor fixture returns page 1         CursorStalled raised after one page
book         property tests: best-first after complement,      hypothesis monotonicity assertions
             apply-idempotent, gap on out-of-order delta,
             absent side -> None, crossed flagged and refused (`CROSSED_BOOK`)
pricing      worked examples A-C, both ceil models, rung        equality to the micro
             monotonicity, every reason code reached, notional
             clip refused by ClipBasis
matcher      150-pair golden set with adversarial cases        precision 1.0 on AUTO
store        double-insert idempotency, COPY->staging->upsert, row count per key = 1 after replay,
             partition pruning                                 EXPLAIN touches one child
backtest     replay determinism: integer value-tuple hash,     3 fixed frame sets, 3 runs, 1 hash
             maintain_order=True on the four ordering ops,
             no-lookahead assertion on the query bound
api          contract test on the dashboard field list,         response schema diff
             stale book -> 200 with NOT_COMPUTED
cross-cut    Toxiproxy: 429 without Retry-After, 425, WS       chaos hypotheses with abort
             kill mid-delta, trim with a lagging consumer,     conditions
             PG failover, clock regression
```

CI gates on ruff, mypy strict, `import-linter` layers, pytest against a real Postgres and Redis service container, and `syrupy` snapshots. The snapshot behaviour is the property that matters and it is the default: a missing snapshot fails the suite unless `--snapshot-update` is passed. There is no `--ci` flag to set, and no hand-rolled baseline mode to maintain.

Metrics per phase, each attached to an SLO or an alert. A metric with neither is deleted rather than emitted:

```text
ws_reconnects_total                     panel only (ingest health)
seq_gap_total                           panel + alert: any increase in 5 min
contract_validation_failures_total      panel + alert: rate > 1/s
bronze_writes_total{outcome}            bronze write success SLO
bronze_write_failures_total             panel; never alone (no denominator)
ws_interframe_gap_ms                    capture continuity SLO
book_age_ms                             ladder freshness SLO
dlq_depth                               panel + alert: > 0 for 1 h
redis_stream_pending_age_seconds        panel + alert: > 2 x keyframe interval
ladder_computed_total{reason}           panel; reason mix is the product signal
http_429_total{venue}                   panel + alert: rate spike before a 429 storm
http_request_duration_ms                API latency SLO
replay_hash_total{result}               replay determinism SLO
```

Alert rules live in `deploy/alerts.yml`, added in P2, one rule per SLO plus the two gap alerts. Grafana boards: ingest health, pipeline health, opportunity counts. Logs are JSON with `venue, market_id, conn_epoch, seq, run_id, trace_id`.

`prometheus-client` 0.26.0 needs `app.mount("/metrics", make_asgi_app())`; `add_route` raises `TypeError` on that version. One process per container, so multiprocess mode is never needed.

### Security and operations

Venue to us: all venue JSON is untrusted, validated through Pydantic at the edge and failing closed. Hosts are pinned to `https`, no user-supplied URL is fetched (SSRF), response size is capped. The only secret is the Kalshi signing key, read through `pydantic-settings`, never logged, and request headers are stripped before persistence.

Us to browser: one static token for all operators, covering the read routes and the verification writes; verification writes are append-only (`INSERT`/`SELECT` grants only, with `UPDATE` and `DELETE` withheld on `match_decision`). There is no per-user account and no second factor: `verifier_id` is self-asserted, so the audit trail proves what was claimed and when, not who claimed it. Accepted because the token is shared only by the two people who verify, on one host, with no untrusted network exposure; the token is the only barrier and is rotated if it leaks, and per-user auth lands before anyone else gets the token. Venue rules and resolution text are untrusted third-party prose, rendered as plain text and never as HTML; stored XSS is the realistic hole. Dependencies are locked and images pinned by digest.

SPOFs and accepted risk: bronze object store (bounded local disk buffer, sized in bytes, degrading to `NOT_COMPUTED` with a drop counter on exhaustion rather than blocking), single engine (RTO 60 s to next keyframe), single Redis (engine degrades to `NOT_COMPUTED`), Postgres primary.

**Backup is a mechanism, not an acronym.** "RPO = last WAL" needs a WAL archive, a schedule and a destination: pgBackRest with continuous WAL archiving to the object store under a separate prefix, a nightly full backup, a 7-day retention, and **bucket versioning plus object-lock** on the bronze prefix so a bad retention run cannot destroy the only irreplaceable artifact. The restore drill is a P2 deliverable, not a P30 drill, and it is not deferrable.

"Bounded disk buffer" and "zero dropped frames" cannot both hold: the bound must be stated in bytes, and when it is reached the writer degrades to an explicit refusal with a drop counter.

**The frame loop's shape is what keeps the watchdog alive.** The receive loop does one thing per frame: a non-blocking `append` to a bounded deque. Everything else is a different task. Bronze is owned by **one writer per `(venue, channel)`** — one channel per venue today, `orderbook_delta` for Kalshi and `book` for Polymarket, so **two bronze writers**, a count that follows the channel count if a venue gains a second — and Redis by one writer per venue, so **two**. Each writer has its own bounded buffer and its own drop counter, so a slow Redis never consumes the bronze budget or the reverse. The loop's maximum per-frame work is one `append`, and its failure mode is a counter, never a stall.

An `await` in the receive loop stalls it exactly as a blocking call does, and the venue's watchdog cannot tell the two apart: Kalshi's server heartbeat goes unanswered and Polymarket's 10 s application-level PING goes unsent either way, and either one kills the socket. So "never blocks" means no `await` in the loop, not just no synchronous I/O.

**Topology is one host until a stated trigger.** The plan is a single machine running `docker compose`: capture, engine, API, Postgres, Redis, Prometheus and Grafana. That is the smallest thing that satisfies these SLOs, and it is named so that "no multi-AZ" is an accepted risk rather than an unexamined default.

The escalation trigger is either a p99 inter-frame gap over 2 s attributable to local contention, or a Postgres connection budget exhausted by three co-located writers. The first rung above a single host is one host per process class with managed Postgres and object storage, not Kubernetes. Crossing the trigger is a written decision, not an emergency.

SLOs, each with the metric that measures it and the alert that fires on it. An SLO with no metric cannot be computed and an alert with no rule cannot page.

```text
SLO                              THRESHOLD                          METRIC                      ALERT
capture continuity               p99 inter-frame gap <= 2 s          ws_interframe_gap_ms        > 2 s for 5 min
bronze write success             >= 99.99% of frames persisted       bronze_writes_total{outcome}  ratio < 0.9999 for 10 min
ladder freshness                 p95 age <= max(5 s, 3 x conflate)   book_age_ms                 p95 over gate for 10 min
API latency                      p95 <= 200 ms at 5 rps              http_request_duration_ms    p95 > 200 ms for 10 min
replay determinism               integer value-tuple hash, 3 sets    replay_hash_total{result}   any mismatch (CI gate)
```

The freshness SLO bound is the **same expression as D-07's gate** (`max(5 s, 3 x conflation_interval)`). The earlier wording used `2 x conflation`, which is tighter than the gate: at 1000 ms conflation a system behaving exactly as specified shows 5 s against a 2 s target and the SLO is permanently red. `bronze_writes_total` carries an `outcome` label because `bronze_write_failures_total` alone cannot compute a success ratio.

### Risk register

```text
#   RISK                                          MITIGATION
R1  no historical depth at either venue           capture from P12/P13; every pre-capture backtest is
                                                  labelled theoretical-only. The plan's central limit.
R2  venue API drift (expiration_time and          adapter contract fixtures + nightly contract_probe
    liquidity_dollars were already removed)       asset diffing pinned OpenAPI snapshots
R3  a verified match becomes a different claim    market_version SCD2 + clause_hash; version change
    after a rule edit                             demotes the decision and closes the opportunity
R4  wrong fee model (unverified Kalshi rounding,  versioned fee_spec + parity fixtures + explicit
    undocumented negRisk conversion fee)          NOT_COMPUTED; a mismatch invalidates a version
R5  asymmetric staleness fabricates arbitrage     per-leg age gate plus cross-leg skew gate
R6  silent partial ingestion (undecodable cursor, page-fingerprint guard, keyset paging, client-side
    Gamma offset cap 2000, ignored active param)  filtering, completeness ratio recorded per run
R7  basis confusion (contracts/shares/notional)   qty_basis everywhere plus a basket validator
R8  fake precision from floats                    integers + Fraction + a lint rule banning float in
                                                  pricing and store
R9  jurisdiction (Polymarket writes geo-           read-only ingestion, no order placement; restricted
    restricted, Kalshi is CFTC-regulated)         is context, never a tradable flag
R10 market re-listed with new ids                  identity graph per version + a staleness sweep on
                                                  pairs whose legs are closed
R11 unauthenticated verifier identity             single static token + self-asserted verifier_id;
    (one shared token, claimed names)             append-only trail preserves the claim; add per-user
                                                  auth before a third person or any untrusted exposure.
```

### Knowledge-base references for task owners

- `architect`: `design/domain-boundaries-and-modularity.md`, `design/distributed-and-event-driven-systems.md`, `scalability/data-scaling-and-partitioning.md`, `resilience-security/fault-isolation-and-consistency.md`, `documentation/adrs-traceability-and-communication.md`
- `backend`: `architecture/service-boundaries.md`, `architecture/error-handling-and-logging.md`, `performance/concurrency-and-async-jobs.md`, `integrations/webhooks-and-data-ingestion.md`, `apis/input-validation-and-contracts.md`
- `database`: `modeling/schema-patterns.md`, `modeling/data-types-and-integrity.md`, `indexing/index-structures-and-selection.md`, `migrations/schema-evolution-and-migrations.md`, `querying/execution-plans-and-tuning.md`
- `frontend`: `nextjs-patterns.md`, `runtime-integrity.md`, `typescript.md`, `plan-fidelity.md`, plus `ux/visual/typography.md`, `ux/visual/layout-responsive.md`, `ux/accessibility/inclusive-design.md`

- `devops`: `architect/stack/infrastructure-auth-and-observability.md`, `backend/operations/observability-and-config.md`, `backend/security/secrets-and-cryptography.md`
- `qa`: `methodology/test-design-techniques.md`, `methodology/fuzzing-property-and-mutation-testing.md`, `reliability/retries-timeouts-and-idempotency.md`, `reliability/resilience-and-chaos-testing.md`, `automation/assertions-oracles-and-snapshots.md`, `database-testing/integrity-and-transaction-testing.md`
- `researcher`: `general-docs/research.md` — every venue claim is re-checked against the official spec before it enters code

## Tasks

Thirty sequential phases. Each is one deliverable with a check that proves it. `P<n>` means a phase dependency. Each phase carries the ten required fields: objective, tasks, files, dependencies, decisions, acceptance, testing, failure scenarios, definition of done, and owner.

---

**Phase 1 — Repository scaffold, toolchain, CI, module boundaries** — owner `devops`
- **Objective:** a repo where the architecture's dependency rules are mechanically enforced.
- **Tasks:** `uv` project on Python 3.12+ (`requires-python >=3.12`, so stdlib `itertools.batched` covers the ticker and POST-batch chunking; `ruff`'s `target-version`, `mypy`'s `python_version` and `.python-version` all say 3.11 today and move with it, and each is a place the floor can drift back); `src/pme/` tree for every module; ruff, mypy strict, pytest; `import-linter` layer contract (`contracts`/`platform` at the bottom, `pricing` pure, `api` may not import `pricing`); pre-commit; CI running lint, types, tests against a Postgres and Redis service container; `.env.example`.
- **Files:** `pyproject.toml`, `uv.lock`, `.github/workflows/ci.yml`, `.importlinter`, `src/pme/__init__.py`, `tests/conftest.py`.
- **Depends on:** none.
- **Decisions:** D-01, one package and five entrypoints with downward-only imports.

- **Acceptance:** CI green on an empty suite; a planted `from pme.venues.kalshi import ...` inside `pme.pricing` fails `import-linter`.
- **Testing:** the planted violation is the proof; one passing and one failing test both run.
- **Failure scenarios:** a pinned Python too old for Polars 2; a C extension missing on CI.
- **Done when:** a fresh clone runs `uv run pytest` and `uv run lint-imports`, and the boundary contract fails on the planted import.

---

**Phase 2 — Platform foundations: config, secrets, logging, metrics, compose** — owner `devops`
- **Objective:** one place for configuration, one log shape, one metrics endpoint, and the local infrastructure.
- **Tasks:** typed `pydantic-settings` `Settings` failing at import; structlog JSON with a context binder and a redaction filter; metrics via `start_http_server` for services and `app.mount` for FastAPI; health and readiness probes; `deploy/alerts.yml` with one rule per SLO; pgBackRest WAL archiving plus a nightly full backup, and the restore drill that proves it; compose services for Postgres 17, **Redis 8.2.7 or newer** (`appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`), and S3-compatible storage behind `S3_ENDPOINT_URL`.

- **Redis is pinned by capability, not by major version.** The compose image is **8.2.7 or newer, pinned by digest** — a tag is not a range. "Redis 8" does not guarantee the `ACKED` reference policy exists, and 8.2.7 is the release that made `MAXLEN ~` trim under it at all (D-08). The client is pinned to a `redis-py` release whose `xadd` accepts the reference-policy argument. `redis>=5.2` is not enough, because a client that cannot express the option silently falls back to `KEEPREF` and every setting in this phase measures the wrong thing.

- **Every setting, named.** A setting that is not listed here gets a default nobody chose:
```text
POSTGRES_DSN  REDIS_URL  S3_ENDPOINT_URL  S3_BUCKET  S3_PREFIX
KALSHI_KEY_ID  KALSHI_PRIVATE_KEY_PATH
KALSHI_TIER_RPS_{CAPTURE,REST,BACKFILL}
PM_GAMMA_URL  PM_CLOB_URL  PM_DATA_URL
CONFLATION_INTERVAL_MS_{KALSHI,POLYMARKET}   (Polymarket = 0)
LADDER_CLIP_MICROS  LADDER_CLIP_BASIS  OPPORTUNITY_DECAY_FLOOR_MICROS
OPPORTUNITY_ENTER_MARGIN_MICROS  FILL_RISK_MICROS
RETENTION_DAYS_{BOOK_INDEX,TRADE,EDGE_LADDER}
API_STATIC_TOKEN  LOG_LEVEL  SPILL_BUFFER_BYTES
```
  Seven of these must have **no default**, failing at import if unset, because a silent default produces a wrong number rather than a crash: `CONFLATION_INTERVAL_MS_*` (moves D-07's gate and the SLO denominator), `LADDER_CLIP_MICROS`/`BASIS` (ignores `qty_basis`), `FILL_RISK_MICROS` (a 0 inflates L4), `OPPORTUNITY_DECAY_FLOOR_MICROS` (dead edges stay `QUALIFIED`), `OPPORTUNITY_ENTER_MARGIN_MICROS` (a 0 deletes the hysteresis).

  The Kalshi budget is **three** settings, not one. Capture, REST discovery and backfill are separate entrypoints, so one per-process bucket sized for the account's tier lets each spend the whole budget and silently triples the account's rate. The three values sum to the tier.

  This phase shipped with a single `kalshi_tier_rps` and no enter margin. The split, `OPPORTUNITY_ENTER_MARGIN_MICROS` and P3's `ClipBasis` are therefore **retrofits to `platform/settings.py` and `contracts/enums.py`**, carried in the phases that own those files.
  `Settings` also validates `OPPORTUNITY_ENTER_MARGIN_MICROS > 0`, so the enter margin cannot collapse into the floor and leave the chattering the setting exists to stop.
- **Files:** `src/pme/platform/{settings.py,logging.py,metrics.py,retry.py,clock.py}`, `docker-compose.yml`, `deploy/alerts.yml`, `deploy/backup.md`, `docs/runbooks/restore.md`, `.env.example`, `src/pme/api/app.py`, `tests/platform/`.
- **Depends on:** P1.
- **Decisions:** D-08 (Redis persistence), D-09 (frozen image behind one endpoint variable), secrets never logged.

- **Acceptance:** `docker compose up -d` exits 0 and within 90 s `docker compose ps --format json` reports every service `healthy`; `/metrics` returns exposition text; a missing required setting fails at import naming the field; `alerts.yml` parses under `promtool check rules`; a restore into a scratch database returns the row count recorded at backup time.
- **Testing:** a settings test per required field, including one asserting each of the five no-default keys raises at import; a redaction test asserting `KALSHI-ACCESS-SIGNATURE` never appears in logs; `promtool check rules` as a CI step.
- **Failure scenarios:** Redis started on default policies (silent stream loss); blob storage unreachable at startup; a secret leaked through a `Settings` repr; alerts defined but never loaded by the evaluator.
- **Done when:** a service starts, logs JSON, serves metrics, `docker compose up` is the documented dev path, and the restore drill has run once against a scratch database.

---

**Phase 3 — Canonical contracts, validators, and the ADR set** — owner `backend` (ADR text authored by `architect`, who reviews)
- **Objective:** one typed vocabulary shared by the venue adapters and the pure pricing module, with the invariants that catch venue quirks at the edge.
- **Tasks:** Pydantic v2 models for `MarketVersion`, `Outcome`, `BookLevel`, `BookView`, `BookDelta`, `Trade`, `Resolution`, `FeeSpec`, `MatchEvidence`, `EdgeLadder`, `PaperFill`; enums for `status`, `reason_code`, `comparator`, `group_role`, `qty_basis`, `clip_basis`; a `LadderRequest` bundle carrying every L4 and G4 input, because the ladder signature may not reach `platform` for them; validators for price range, tick alignment, missing side to `None`, crossed flag, `qty_basis` agreement, `rung is None <=> NOT_COMPUTED`; ADRs 0001–0007.
- **Files:** `src/pme/contracts/*.py`, `docs/adr/0001..0007`, `tests/contracts/`.

- **This phase shipped before the ladder work, so three of its products are retrofits and the plan says so once, here.** They are `ClipBasis`, the `LadderRequest` bundle, and the `EdgeLadder` columns P25 persists (`state_hash`, `haircut_micros`, `settlement_authority_a`/`_b`, and the per-leg as-at-pricing block). A retrofit is a contract change plus a fixture change in the same commit; the suite is green today, so a later phase that adds a required field without updating `tests/contracts/test_ladder.py` turns a green suite red for a reason the task list did not predict.
- **`ClipBasis` is a second enum, and the comparison that mixes it with `QtyBasis` must be by value.** `QtyBasis` stays three-valued; `ClipBasis` is `{contract, share}`. The shipped validator reads `rung.qty_basis is not self.clip_basis`, an identity test, and two `StrEnum` members with the same value are not identical — so when the rung basis and the clip basis come from different enums every ladder is rejected. The validator compares `!=`, and a fixture pins the cross-enum case so the identity form cannot come back.
- **Depends on:** P2.
- **Decisions:** D-02, D-06, D-09. The contract layer flags an observed state, it never raises inside a delta handler.

- **ADR titles, fixed here so no later phase can renumber them:**
```text
0001  Import layers and the modular-monolith boundary
0002  Integer micros and an explicit qty_basis on every quantity
0003  Depth lives in the object store, never in Postgres
0004  Capture first; matching, fees and the API come after
0005  Fees, fill risk and settlement haircuts are versioned data, not code constants
0006  Redis repairs state; bronze is the system of record
0007  The AUTO tier is a conjunction of hard gates, never a score
```

- **Acceptance:** property tests pass on generated books; an absent side yields `best_bid=None, status=INCOMPLETE`, never `0`; a crossed book is flagged and yields `NOT_COMPUTED/CROSSED_BOOK`, matching D-07.
- **Testing:** hypothesis property suite plus one regression fixture per venue quirk (bids only, best last, JSON-string arrays, `69` sentinel).
- **Failure scenarios:** validators too strict and rejecting real payloads; a validator throwing inside the delta path and killing capture.
- **Done when:** every later module imports types from `pme.contracts` only, and the quirk fixtures pass.

---

**Phase 4 — Postgres schema v1, Alembic, partition maintenance** — owner `database`
- **Objective:** the persistence model, migratable and prunable.
- **Tasks:** Alembic with autogenerate for plain tables and hand-written scripts for partition DDL; `CREATE EXTENSION IF NOT EXISTS btree_gist` in migration 0001; tables for `market`, `market_version` (SCD2 with `tstzrange` plus exclusion constraint), `outcome`, `venue_series`, `venue_event`, `raw_segment`, `book_head`, `book_snapshot_index`, `trade`, `resolution`, `idempotency_key`, `pipeline_check`; per-table partition interval and retention as listed under Data model; the index set; a `partition_maintenance` function creating the next partition, dropping past retention, and running `ANALYZE` on parents.

- **Autogenerate must be fenced off from partition children.** Alembic reflects `pg_class`, so `trade_2026_03` looks like a table absent from `MetaData`, and the next `revision --autogenerate` emits `op.drop_table('trade_2026_03')`. P18 runs `alembic upgrade head` as an automated op.
```python
def include_name(name, type_, parents):
    return not (type_ == "table" and re.match(r".+_\d{4}_\d{2}$", name or ""))
```
  A CI gate rejects any revision file containing `drop_table` or `drop_column` unless it references a migration-managed table.

- **Nine tables arrive after this phase, so the fence is widened here once.** `fee_spec` (0005, P20), `market_link` and `match_evidence` (0006, P21), `match_decision` (0007, P22), `edge_ladder` (0008, P25), `opportunity` and `opportunity_event` (0009, P26), `backtest_run` (0010, P27), `paper_fill` (0011, P28). Migration 0004 is P8's `pipeline_check` reshape and `ingest_checkpoint`; the reserved ids start at 0005. `database` owns the DDL and the writing phase owns the semantics: the columns, the keys and the writer ship in the phase that inserts the rows, and each late revision is held to this phase's CI gate and its own fence predicate. The fence as written excludes partition children only, so an autogenerate run against a database that already holds those tables proposes `drop_table` for every one of them; widen it to the tables each later revision owns until that revision's `MetaData` entry is in the branch.
- **Files:** `alembic/versions/0001_initial.py`, `alembic/versions/0002_bulk_tables.py`, `src/pme/store/{schema.py,partitions.py}`, `tests/store/test_migrations.py`.
- **Depends on:** P3.
- **Decisions:** D-03, D-10.

- **Acceptance:** `alembic upgrade head` twice is a no-op; `EXPLAIN` on a window query touches exactly one partition; the exclusion constraint rejects overlapping versions; a `revision --autogenerate` run against a database holding `trade_2026_03` produces an **empty** revision.
- **Testing:** up/down/re-up; pruning asserted from `EXPLAIN (FORMAT JSON)`; overlap rejection; an autogenerate-drift test that creates a partition child then asserts no `drop_table` is proposed.
- **Failure scenarios:** a unique key omitting the partition key (uncreatable on a partitioned table); autogenerate proposing `drop_table` on a partition child; autovacuum left to analyze parents; a parent `ALTER` locking a large partition set during capture.
- **Done when:** a fresh database builds from migrations alone, the maintenance op is idempotent, and autogenerate is a no-op on a fully partitioned database.

---

**Phase 5 — Bronze writer** — owner `backend`
- **Objective:** immutable, replayable raw capture in the object store, with one pointer row per flushed file.
- **Tasks:** S3 client over `S3_ENDPOINT_URL` with path-style addressing, `obstore` pinned `<0.13` behind `bronze/writer.py` because path-style is its default and it carries no botocore chain, with `boto3` as the pinned fallback; write-once layout `bronze/venue=.../channel=.../dt=.../hour=.../epoch=.../part-{uuid}.parquet`; buffering with size and time rotation, `LazyFrame.sink_parquet` first because it streams with bounded memory and `pyarrow` only if `sink_parquet` cannot express the rotation flush; sha256 as the idempotency key; one `raw_segment` row per file; bounded local disk spill for object-store outages; request headers stripped before persistence.
- **Files:** `src/pme/bronze/{writer.py,layout.py,segment.py}`, `src/pme/store/raw_segment.py`, `tests/bronze/`.
- **Depends on:** P4.
- **Decisions:** D-03. Bronze is the only irreplaceable artifact, so the **writer** blocks and retries rather than dropping. The **frame handler** never does: it appends to a bounded buffer and returns, and a drop happens only on buffer exhaustion inside the stated byte bound (see Security and operations).

- **`ChecksumSHA256` and `BadDigest` are re-proven, not inherited.** The single-part upload check and its test were written against the `boto3` client, and `obstore` does not carry that behaviour over. Both are rewritten here against the new client; the old pair is not a proof of the new one.

- **Acceptance:** the same batch written twice yields one object and one row; killing the process mid-buffer loses no acknowledged frame; the prefix matches the documented layout exactly.
- **Testing:** duplicate-write idempotency; spill-buffer drain against a stub S3 that fails for N seconds; a round trip back into a Polars frame.
- **Failure scenarios:** clock skew producing a future `dt=` prefix; unbounded small files from per-message writes; disk spill exhausting the volume.
- **Done when:** `read_parquet` over the written prefix returns the captured rows and `raw_segment` resolves every file.

---

**Phase 6 — Kalshi REST adapter** — owner `backend` — **Milestone M1**
- **Objective:** a client that cannot be surprised by the documented Kalshi quirks.
- **Tasks:** RSA-PSS-SHA256 and Ed25519 signing over `timestamp + METHOD + path`; 30 s timestamp guard with a clock-skew error; token bucket at 80% of the tier; retry with full jitter on 429 (no `Retry-After` exists) and 5xx; opaque-cursor pagination with a page-fingerprint guard raising `CursorStalled`; per-endpoint `limit` clamps (1000 markets/trades, 200 events); `event_ticker`-only requests treated as one unpaged fetch; `depth` clamped to 100; `_dollars`/`_fp` parsed to micros; the ascending book reversed so best bid is first.
- **Files:** `src/pme/venues/kalshi/{client.py,auth.py,pagination.py,limits.py,parse.py}`, `tests/venues/kalshi/fixtures/`.
- **Depends on:** P3, P5.
- **Decisions:** D-02. Complement derivation lives here, not downstream.

- **Acceptance:** signature vectors pass; a fixture replaying page 1 for a damaged cursor raises `CursorStalled` after one page; a live `GET /markets?limit=1` parses into contracts types.
- **Testing:** recorded fixtures for 200/400/401/429; signature vectors; cursor fixture; pagination termination.
- **Failure scenarios:** clock skew producing a persistent 401 read as a credential bug; a silent cursor reset looping forever; assuming cents anywhere.
- **Done when:** a market, an event page, an order book and a candlestick window all parse offline from fixtures.

---

**Phase 7 — Polymarket REST adapters** — owner `backend` — **Milestone M1**
- **Objective:** Gamma, CLOB and Data clients that handle JSON-string fields, the offset cap, and POST-only batch reads.
- **Tasks:** Gamma discovery with the 100 clamp and `/markets/keyset` paging past offset 2000; client-side filtering for the ignored `active`/`archived` params; JSON-string decoding; CLOB single reads plus POST-body batch reads; `/prices-history` with documented grain limits and the terminal "now" point dropped; Data `/v2/tokens` and `/v2/resolutions` with `69` mapped to `None` and `payouts` divided from micro-USDC; per-endpoint limiters that expect delay before 429 and honour 425 `Retry-After`.
- **Files:** `src/pme/venues/polymarket/{gamma.py,clob.py,data.py,limits.py,parse.py}`, `tests/venues/polymarket/fixtures/`.
- **Depends on:** P3, P5.
- **Decisions:** D-02, D-09 (no keys stored, reads need none).

- **Gamma returns two market shapes, and they differ.** A market nested inside an `/events` payload carries no `acceptingOrders`, no `orderMinSize` and no tick size; the same market fetched from `/markets` carries all three. A tradability gate written as `active && !closed && acceptingOrders` therefore reads `.get("acceptingOrders")` as absent, which is falsy, and marks every event-discovered market untradable. The gate is evaluated only on the `/markets` shape; a market resolved through `/events` is re-fetched by key before any gate reads it, and an absent gate field is a typed `INCOMPLETE`, never `False`.

- **Acceptance:** keyset paging walks past offset 2000; a GET to a batch endpoint returns 400 and is never retried; a `v1` and a `v2` fixture both resolve to token ids; `proposed_price: 69` parses to `None`; an `/events`-nested market missing `acceptingOrders` yields `INCOMPLETE`, not an untradable verdict.
- **Testing:** a fixture per documented quirk; a keyset walk with an injected terminal page; a POST-batch shape test.
- **Failure scenarios:** a 400 on a batch read retried as transient; `clobTokenIds` parsed as an array yielding characters; the appended "now" point corrupting a series.
- **Done when:** a market, an event, a book, a price history and a resolution all parse offline from fixtures.

---

**Phase 8 — REST ingestion, idempotency, cursor checkpoints** — owner `backend` — **Milestone M2**
- **Objective:** repeatable discovery and snapshot ingestion for both venues.
- **Tasks:** asyncio pollers for markets, events, series and current books; raw payload to bronze then `raw_segment`; a page fingerprint for cursor-stall detection; cursor checkpoints so a killed run resumes; a `pipeline_check` run row with counts and a completeness ratio; batch book fetches (Kalshi 100 tickers, Polymarket POST `/books`) instead of per-market calls.

- **Page fingerprint, defined once:** `sha256(endpoint, canonical_query, first_id, last_id, item_count)`. It exists only to detect a cursor that stops advancing, and it raises `CursorStalled`. It is **not** a dedupe key. Bronze is an append-only log: a page whose `last_price` moved is a real new capture and must be written. Over page bytes, one changed field double-writes; over the id list, a real price change is silently dropped. Neither dedupes `raw_segment`, whose key is a different hash. Canonical state is deduped at the upsert on `(venue, venue_market_id)`, never on a payload hash.
- **Files:** `src/pme/ingest/{kalshi_rest.py,polymarket_rest.py,checkpoint.py}`, `src/pme/store/{idempotency.py,pipeline_check.py}`, `tests/ingest/`.
- **Depends on:** P6, P7.
- **Decisions:** D-04 (completeness is recorded, never assumed), D-08.

- **Acceptance:** two discovery runs with one volatile field (`last_price`) changed between them produce **more** bronze rows, never fewer, and Phase 8 writes no canonical row; a damaged cursor raises `CursorStalled` instead of writing a repeated page; a `SIGKILL` mid-pagination resumes from its checkpoint; the completeness ratio is recorded per run.
- **Testing:** a volatile-field re-run (the case the old acceptance could not fail); bronze monotonicity across two runs; checkpoint resume; a rate-budget test asserting the limiter is the binding constraint, not the server.
- **Failure scenarios:** resuming from a cursor the venue no longer honours (fingerprint mismatch, restart and record a gap); a partial market set stored as complete.
- **Done when:** `raw_segment` and `pipeline_check` show a complete, repeatable discovery run for both venues.

---

**Phase 9 — Identity resolution** — owner `backend`
- **Objective:** one canonical identity graph across both venues' identifier chains.
- **Tasks:** resolve series to event to market to version to outcome; version-dependent token extraction (`v1` `clobTokenIds`, `v2` `positionIds`); capture `conditionId`, `questionID`, `negRiskMarketID`, `negRiskRequestID`; negRisk membership from `negRisk`, `groupItemTitle` and event `enableNegRisk`/`negRiskAugmented`; Kalshi MECNET grouping from `mutually_exclusive`/`collateral_return_type`; `group_role`; detection of combos and scalar markets.
- **Files:** `src/pme/identity/{resolver.py,polymarket.py,kalshi.py,groups.py}`, `src/pme/store/{market.py,outcome.py}`, `tests/identity/`.
- **Depends on:** P8.
- **Decisions:** D-05. `group_role` and `group_cardinality` are matcher inputs, so they are resolved here.

- **Acceptance:** of 200 sampled active markets per venue, **at least 95% resolve to an outcome pair** and the remainder land in a typed unresolved reason (all 200 typed unresolved passes nothing); both version fixtures pass; a negRisk event's member count equals its group cardinality; every canonical table holds exactly one row per market (moved here from M2 and P8).
- **Testing:** a fixture per identifier shape; a v2 market with `clobTokenIds: null`; a group whose cardinality changes between polls.
- **Failure scenarios:** deriving YES/NO from `primary_token_id` (undocumented and observed inverted); treating a negRisk member as a standalone binary.
- **Done when:** `market`, `market_version` and `outcome` are populated for both venues with group structure intact.

---

**Phase 10 — Silver normalization, validation, dead-letter** — owner `backend` — **Milestone M3**
- **Objective:** canonical records with a policy that never discards a malformed record silently.
- **Tasks:** pure `raw -> canonical` functions per venue; validation with a typed reason enum; a dead-letter table plus object-store prefix; retry then DLQ with the original payload pointer preserved; a replay command that re-runs the normalizer over a DLQ batch after a fix; clause extraction and `clause_hash`; a `contract_probe` field-presence report against the pinned OpenAPI snapshot.
- **Files:** `src/pme/normalize/{kalshi.py,polymarket.py,clauses.py,validate.py}`, `src/pme/store/{dead_letter.py,market_version.py}`, `tests/normalize/`.
- **Depends on:** P9.
- **Decisions:** malformed data is preserved and quarantined, never dropped and never invented; an absent field stays absent.

- **Acceptance:** at least 99% of the top 500 markets by 24 h volume normalize and `dlq_rate <= 0.02`, reported per reason code (dead-lettering all 500 passes nothing); a corrupted fixture lands in DLQ with a replayable pointer and no partial row; a renamed field appears in the `contract_probe` report.
- **Testing:** a poison-record fixture per venue; replay-after-fix; clause-hash stability; a drift probe against a mutated schema.
- **Failure scenarios:** a validator that half-writes a row before failing; DLQ growth nobody replays; drift detected but not surfaced.
- **Done when:** silver tables carry real markets from both venues and the DLQ is empty or explained.

---

**Phase 11 — Vertical slice: REST-only ladder on 20 hand-matched pairs** — owner `qa` (rule pre-registered by `architect`)

- **Objective:** answer the question that decides the project: after fees, does a matched pair hold a positive edge for more than ten minutes?
- **What this is:** an experiment with a pre-registered decision rule. It is not a measurement graded afterwards, and the person who grades it is not the person who wants it to succeed.
- **Population.** Rank active markets by 24 h volume, take the top 200, drop anything failing H1/H5 structurally, then hand-verify 20 pairs. Two people verify independently and a disagreement drops the pair. Identity is self-asserted on both, so the two-name rule is process discipline, not a tool guarantee.
- **Cadence and window.** Poll at the venue's documented minimum, not 60 s, and run at least three separate days. One day cannot separate a persistent edge from a flash.
- **Decision rule.** `PROCEED` if at least 3 pairs hold `L3 > 0` for at least 10 continuous minutes on at least 2 distinct days. `RE-SCOPE` if at least 14 of the 20 produce a computed L3 and none qualify. `INCONCLUSIVE` otherwise, which widens the sample and does not license proceeding.
- **What does not count.** A single positive print; a pair whose legs are not equivalent; any edge measured through the venue-side REST cache. Every probe row is stamped `theoretical_only = true`.

- **Tasks:** hand-match 20 pairs by eye, recorded in YAML with the reason and the verifier identity; a throwaway `fees_v0.py` with both documented formulas; compute L0–L3 from REST snapshots; write results to a scratch table; a one-page findings note.
- **Files:** `scratch/pairs_v0.yaml`, `src/pme/pricing/fees_v0.py`, `scratch/ladder_probe.py`, `docs/findings/vertical-slice.md`.
- **Depends on:** P1, P2, P3. Not P10. The probe consumes no table, no identity graph, no matcher and no normalizer, so its only upstream need is the `price_micros` contract from P3.

- **Decisions:** D-06 with no shortcuts. D-07 is **not applied**: REST polling cannot satisfy a 5 s age gate, so applying it returns `STALE_BOOK` on every row, and skipping it silently is worse. The explicit `theoretical_only` label replaces it. Throwaway code may be ugly; it is deleted here, and `fees_v0.py` has no second deletion point.

- **Acceptance:** `scratch/ladder_probe.py` prints one of the three decision words; at least 1,400 rows per pair-direction-clip; `reason_code != "" <=> rung_status == NOT_COMPUTED` on every row; the note states the per-pair count of `L3 > 0` rows and the longest contiguous run in seconds.
- **Testing:** the decision rule is a pure function over the row set, unit-tested against three synthetic row sets: one that must PROCEED, one RE-SCOPE, one INCONCLUSIVE. The probe's own assertions are not the oracle for its conclusion; the rule is.
- **Failure scenarios:** hand-matched pairs turn out not to be equivalent (the likeliest outcome, and itself a finding); REST caching makes edges look better than they are; the sample is too small to reach any word and someone proceeds anyway.
- **Done when:** `docs/findings/vertical-slice.md` states `PROCEED`, `RE-SCOPE` or `INCONCLUSIVE` with the rule's inputs printed; `scratch/ladder_probe.py` and `pairs_v0.yaml` are deleted or archived under `docs/findings/`; `fees_v0.py` is deleted.

---

**Phase 12 — Kalshi WebSocket capture** — owner `backend`
- **Objective:** continuous, gap-detected order-book capture over a signed handshake.
- **Tasks:** handshake re-signed per attempt; subscribe by `market_ticker` never `market_id`; snapshot then delta with per-`sid` contiguous `seq`; gap triggers a snapshot, a second gap a resubscribe; empty side keys treated as absent; signed `delta_fp` application; `(conn_epoch, seq)` ordering with `clock` stored but never keyed; a two-miss Ping watchdog; configurable conflation; every frame appended to the channel's bounded buffer and nothing else — the bronze writer task owns the object store and a second task owns Redis (the shape is stated in Security and operations), so the receive loop never awaits a write; canonical deltas to Redis; keyframe at D-03's interval.
- **Files:** `src/pme/ingest/kalshi_ws.py`, `src/pme/venues/kalshi/{ws.py,decode.py}`, `tests/venues/kalshi/test_ws_replay.py`.
- **Depends on:** P11. **Starts now**, user-confirmed on 2026-12-01: capture runs from this phase onward and is not deferred until matching is verified (D-04). It never stops once running, because book state rebuilds from bronze and bronze rebuilds from nothing.
- **Decisions:** D-04, D-07, D-08.

- **Acceptance:** a 10-minute session shows zero unexplained gaps and records `max_gap_ms`; a killed socket recovers within one backoff cycle; a replayed capture produces identical book state.
- **Testing:** recorded-session replay; gap injection; empty-side snapshot fixture; a clock-regression fixture that must not raise.
- **Failure scenarios:** a 401 from clock skew misdiagnosed as bad credentials; a `market_id`-only subscribe receiving nothing; clock regression breaking an ordering assertion.
- **Done when:** 24 h of Kalshi bronze exists with a documented maximum inter-frame gap.

---

**Phase 13 — Polymarket WebSocket capture** — owner `backend`
- **Objective:** the equivalent capture path, including its array-wrapped frames.
- **Tasks:** connect to `/ws/market` and subscribe by `assets_ids`; a parser accepting dict or list from frame 1; `book` as an authoritative replacement keyed by `hash`; `price_change` applying `size` as the new aggregate (0 removes the level); hash mismatch to `HASH_MISMATCH` awaiting a fresh `book`; PING every 10 s with a PONG watchdog, which is why this receive loop runs P12's shape: one non-blocking append per frame and publisher tasks behind it; reconnect with full jitter; bronze, Redis, keyframe.

- **Polymarket has no sequence number**, so a dropped `price_change` is invisible to the stream itself. The keyframe is a REST `/book` re-fetch compared level by level against the applied-delta set. Any difference emits `HASH_MISMATCH`, and the market stays `RESYNCING` until a fresh authoritative `book` arrives. A keyframe built from the capture's own state proves nothing: the state that missed the frame is the state that built the keyframe, and a replay of the holed capture reproduces the same wrong numbers and hashes identically.
- **Files:** `src/pme/ingest/polymarket_ws.py`, `src/pme/venues/polymarket/{ws.py,decode.py}`, `tests/venues/polymarket/test_ws_replay.py`.
- **Depends on:** P11, P12 (shares the capture rig).
- **Decisions:** D-04, D-07, D-08.

- **Acceptance:** 10 minutes of capture with no unexplained hash mismatch; a fixture whose first element is a list parses; a `price_change` with `size: 0` removes the level.
- **Testing:** recorded-session replay; array-first fixture; size-zero removal; hash-mismatch path.
- **Failure scenarios:** treating `size` as a trade size or a delta (book corruption with plausible output); relying on a `seq` that does not exist.
- **Done when:** both captures run side by side and a 24 h joint capture has a documented max gap per venue.

---

**Phase 14 — Book state service and staleness machine** — owner `backend`
- **Objective:** the in-memory L2 state machine that pricing and the API read.
- **Tasks:** `BookState` per market applying snapshots and deltas; complement derivation so both sides expose bids and asks; best-first ordering; the `LIVE/RESYNCING/INCOMPLETE/STALE/CLOSED` machine; age from the venue timestamp, `AGE_UNVERIFIABLE` when absent; crossed books flagged **and refused** (`CROSSED_BOOK`), matching D-07; depth arrays for the walk; a keyframe that disagrees with the applied-delta set forces `RESYNCING`; a determinism rig replaying a capture twice and hashing the state sequence.

- **Determinism is not correctness.** Two replays of one capture agree even when both are wrong. The holed-capture test is the one that catches a book which is LIVE and wrong.
- **Files:** `src/pme/book/{state.py,apply.py,view.py,staleness.py}`, `tests/book/`, `tests/determinism/`.
- **Depends on:** P12, P13.
- **Decisions:** D-06, D-07. Book state never touches Postgres or S3, so a database stall cannot stop delta application.

- **Acceptance:** property tests pass; two replays of one capture yield identical hashes; every status transition is reachable in tests; a capture with one dropped `price_change` frame ends `RESYNCING`, never `LIVE`, once the keyframe comparison runs.
- **Testing:** hypothesis suite; gap injection; out-of-order delta; crossed book; the stale transition at threshold.
- **Failure scenarios:** an assertion throwing inside the delta handler and killing capture; deriving asks from the wrong side; treating a venue-held quiet book as fresh.
- **Done when:** a `BookView` for every subscribed market is reproducible from bronze alone.

---

**Phase 15 — Redis bus, keyframes, lag gauges, DLQ replay** — owner `backend`
- **Objective:** a bus whose worst failure is added latency.
- **Tasks:** stream publisher and consumer with consumer groups; `XADD ... MAXLEN ~ ... ACKED`, where the reference policy is an argument of the `XADD` and not a separate `XTRIM`; `XADD` **pipelined with a 5-10 ms flush**, because one round trip per frame serialises the writer (at this plan's 15,000 frames/s and a ~0.1 ms loopback RTT — an assumption to be measured, not a measurement — one-at-a-time `XADD` spends ~1.5 s waiting per wall second); periodic `XAUTOCLAIM`; keyframe entries at D-03's per-venue interval; `XPENDING` age and `XINFO GROUPS` lag as gauges updated by a task in the owning process; a bounded local ring in capture for a Redis outage; the phase-10 DLQ replay wired into the same runner.
- **Files:** `src/pme/bus/{publisher.py,consumer.py,keyframe.py}`, `src/pme/platform/metrics.py`, `tests/bus/`.
- **Depends on:** P14.
- **Decisions:** D-08. The gauge reads pending age, not count: a growing count with a flat delivered-id is the signature of a dangling pending list.

- **Acceptance:** a consumer stopped for 3 minutes is fully repaired within two keyframes with zero dangling entries; killing Redis mid-stream loses no bronze data.
- **Testing:** lagging-consumer drill; trim-policy assertion that `ACKED` retained; `XAUTOCLAIM` recovery after a killed consumer.
- **Failure scenarios:** default `KEEPREF` trimming dropping unread entries; a consumer that never acks blocking trim forever; keyframe cadence exceeding the object-store cost budget.
- **Done when:** the drill passes and the lag gauges show up in Grafana.

---

**Phase 16 — Depth persistence: Parquet lake, `book_head`, snapshot index** — owner `database` + `backend`
- **Objective:** queryable, replayable depth history that never becomes Postgres rows.
- **Tasks:** a silver Parquet writer for depth-walked snapshots, **one file per `(venue, hour, bucket)`** where a bucket holds ~35 market-hours — ~430 files/hour at the 100-500 MB target, where one file per market-hour is ~2.9 MB, 360k files/day and 34.7× under it; **sorted by `(market_id, ts)`** (row-group statistics, not column position, are what prune a per-market read); `book_head` upsert of the latest view; `book_snapshot_index` pointer rows with hash and top of book; retention per table and prefix; a bucket rollover job replacing the small-file compaction pass; a DuckDB/Polars read path proving a clip walk over a historical hour.
- **Files:** `src/pme/store/{book_head.py,book_index.py}`, `src/pme/bronze/silver.py`, `tests/store/test_depth_lake.py`.
- **Depends on:** P15.
- **Decisions:** D-03, D-09 (DuckDB for lake SQL; Polars for compute, with `maintain_order=True` only on `group_by`, `unique`, `join` and `sort` — `collect()` has no such parameter, and the flag on `group_by` blocks the streaming engine).

- **Acceptance:** a historical clip walk returns the same VWAP as the live walk of the same book; `book_head` holds one row per market; a 30-day retention drop runs as `DeleteObjects` batches or a lifecycle rule — ~430 files/hour x 24 ≈ 10.3k objects/day, 1000 keys per request ≈ 11 calls/day. S3 has no directory delete, so the drop is an enumeration and not a prefix removal.
- **Testing:** live-versus-lake VWAP equality; compaction assertion; retention idempotency.
- **Failure scenarios:** small-file explosion slowing lake scans; `book_head` left `LIVE` after a crash; Parquet sorted `ts`-first across the whole file, so every per-market read scans it.
- **Done when:** depth for a captured day is queryable from S3 alone with Postgres holding only pointers.

---

**Phase 17 — `market_version` SCD2 and rule-amendment detection** — owner `database`
- **Objective:** a verified match cannot silently become a different claim.
- **Tasks:** close-and-insert version rows when `claim_hash` changes; `claim_hash` over normalized rules text, description, close/expiry deadline, tick, outcome set and comparator; an amendment detector; on change: demote `match_decision` to `STALE`, emit `opportunity_event(RULE_AMENDMENT)`, set affected ladders to `RULE_AMENDED`; keep the clause diff (max 20 lines) for the dashboard; a staleness sweep for pairs whose legs closed.

- **`status` is not part of the claim.** An earlier draft versioned on a change to "rules, description, deadline, tick or status", while the acceptance said unrelated changes create no version. Thousands of markets close daily, so every routine close would fire a version, demote a human-verified `AUTO` pair to `STALE`, and emit `RULE_AMENDMENT`. Within a week the amendment signal is noise and R3 has no detector left.
- **Excluded from `claim_hash` and stated here so nobody re-adds them:** `status`, `active`, `closed`, `last_price`, `volume`, `liquidity`, `open_interest`, best bid/ask, venue `updated_at`. Each moves for reasons that are not a change of claim.
- **The normalizer is one pure function with a version, because `claim_hash` is the join a human-verified match hangs on.** `clause_normalizer(text) -> str` is the whole definition: NFKC, casefold, collapse every whitespace run to one space, strip, and nothing else. No configuration, no optional steps. `claim_hash = sha256(NORMALIZER_VERSION + "\x00" + clause_normalizer(text))`, so an intentional change is a new version and an accidental one is visible. The Unicode risk is bounded rather than dramatic — the mappings NFKC and casefold use are fixed by the stability policy and do not move between CPython releases, so a CPython minor bump is a worst case rather than an expected re-versioning of every market — but an unversioned hash makes the blast radius unbounded for the release where one does move, and a version bump is exactly the R3 re-verification event, which is the correct outcome.
- **Files:** `src/pme/store/market_version.py`, `src/pme/identity/amendments.py`, `tests/identity/test_amendments.py`.
- **Depends on:** P16.
- **Decisions:** D-05, R3. Version rows are append-only; a change is a new version, never an update.

- **Acceptance:** editing a rules string creates a version, demotes the decision, and closes the opportunity with the right event; a `status` flip from `active` to `closed` creates **no** version and leaves the decision intact; a `last_price` change creates no version.
- **Testing:** an amendment fixture per venue; a status-flip fixture asserting zero new versions; an idempotent no-change poll; the exclusion constraint rejecting overlap.
- **Failure scenarios:** a venue re-serializing identical rules with whitespace differences causing churn (`clause_normalizer` under `NORMALIZER_VERSION`, above); a demotion that misses open opportunities.
- **Done when:** an amended market shows a clause diff on the dashboard and no ladder prices after the amendment.

---

**Phase 18 — Dagster orchestration, data-quality gates, freshness** — owner `devops` + `backend`
- **Objective:** batch work is observed, partitioned, and cannot wedge the queue.
- **Tasks:** Dagster with Postgres storage; external assets for both capture streams; an observation sensor for lag and freshness; schedules for discovery, resolution polling, reconciliation, partition maintenance (`ANALYZE` first) and DQ checks; `DailyPartitionsDefinition` backfills with `dagster/max_runtime` and run monitoring; asset checks for completeness, duplicate keys, missing days and unmatched ratio; `alembic upgrade head` as an op, never an entrypoint.
- **Files:** `src/pme/orchestration/{definitions.py,assets.py,sensors.py,schedules.py,checks.py}`, `dagster.yaml`, `tests/orchestration/`.
- **Depends on:** P17.
- **Decisions:** D-01, D-09, D-10. Dagster hosts nothing long-lived; capture owns its sockets.

- **Acceptance:** a stale asset turns the freshness check red; a stuck backfill is killed by `max_runtime` and the queue drains; a partition-range backfill is idempotent on re-run.
- **Testing:** sensor evaluation on fabricated observations; asset-check failure injection; a run-timeout drill.
- **Failure scenarios:** a sensor importing listener internals (blocked by import-linter); partition growth from per-market partitions; a backfill racing capture on one table.
- **Done when:** both streams show freshness, the DQ board is green or explained, and every batch job has a timeout.

---

**Phase 19 — Gold layer without dbt, plus settlement reconciliation** — owner `database`
- **Objective:** analytical tables a backtest and the dashboard can read, with provenance.
- **Tasks:** Postgres SQL views for market and opportunity summaries; DuckDB views over the lake for backtest-shaped reads; gold models as versioned SQL files applied by a Dagster op; settlement reconciliation comparing venue resolution state to stored `resolution`; a `pipeline_check` lineage row naming the inputs of every gold refresh; ADR **0008** recording the dbt decision and its revisit trigger.
- **Files:** `sql/gold/*.sql`, `src/pme/orchestration/gold.py`, `src/pme/store/reconcile.py`, `docs/adr/0008-no-dbt-on-critical-path.md`.

- **ADR numbers are allocated once.** P3 owns 0001-0007 and P19 owns 0008. An earlier draft had both phases writing 0007; a record that gets overwritten is not a record.
- **Depends on:** P18.
- **Decisions:** D-09. One transform layer per hop: SQL for SQL consumers, Polars for backtests.

- **Acceptance:** every gold table declares its inputs and refresh time; reconciliation reports zero unexplained mismatches on a settled sample; no dbt in the dependency tree.
- **Testing:** gold refresh idempotency; reconciliation against a hand-checked settled market; a missing input failing the lineage check.
- **Failure scenarios:** gold SQL drifting from the silver schema; a reconciliation that reads missing venue data as agreement.
- **Done when:** the gold schema reproduces from silver alone and every number has a refresh timestamp.

---

**Phase 20 — Fee and settlement model registry** — owner `backend`
- **Objective:** costs as versioned data, not code constants.
- **Tasks:** `fee_spec` rows per venue and market class with effective ranges; Kalshi `fee_type`/`fee_multiplier` with event and series overrides; Polymarket `feesEnabled`/`feeSchedule`/`feeType`; exact integer implementations (Kalshi `ceil(Fraction)`, Polymarket 5 dp plus a minimum); a settlement haircut per market class; parity fixtures; one resolver used by live pricing, backtest and API replay alike.
- **Files:** `src/pme/pricing/{fees.py,settlement.py,registry.py}`, `src/pme/store/fee_spec.py`, `alembic/versions/0005_fee_spec.py`, `sql/seed/fee_spec.sql`, `tests/pricing/test_fees.py`.
- **Depends on:** P16, P19.
- **Decisions:** D-06. An unknown scheme is `NOT_COMPUTED`; a mismatch with a real fill invalidates the version.

- **Acceptance:** worked examples A–C reproduce to the micro; every documented `fee_type` resolves or returns `UNKNOWN_FEE_SCHEME`; a fee change creates a version without mutating history.
- **Testing:** table-driven cases including `p=0`, `p=1`, six-decimal prices, `exponent != 1`, the minimum fee floor, and event-override precedence.
- **Failure scenarios:** float rounding drift; a maker multiplier applied to a taker fill; a negRisk direction priced as if conversion were free.
- **Done when:** fee output is reproducible from `fee_spec_version` alone.

---

**Phase 21 — Deterministic matching rules and evidence record** — owner `backend` — **Milestone M4**
- **Objective:** equivalence decided by gates, with the evidence stored.
- **Tasks:** clause parsing to `(subject_class, subject, comparator, threshold_micros, time_basis, source_family)` for both venues; hard gates H1–H5; structural pair generation from group tables; `match_evidence` with per-gate booleans and per-rule soft components; `market_link` creation; tiering `AUTO`/`REVIEW`/`REJECT`; `scorer_version` recorded.
- **Files:** `src/pme/matcher/{clauses.py,gates.py,evidence.py,tier.py,pairs.py}`, `src/pme/store/{market_link.py,match_evidence.py}`, `alembic/versions/0006_market_link_and_match_evidence.py`, `tests/matcher/`.
- **Depends on:** P17, P20.
- **Decisions:** D-05. No LLM or embedding in the gate path.

- **Acceptance:** zero hard-gate false positives on the labelled subset; every gate has a failing fixture; a structural negRisk pair is generated without text similarity.
- **Testing:** adversarial fixtures for all eight failure rows; gate-by-gate isolation; `GE` versus `GT` cases.
- **Failure scenarios:** a comparator inferred from prose; a date tolerance wide enough to match two different claims; a proxied source passing H4.
- **Done when:** `market_link` and `match_evidence` hold pairs a human agrees with and every AUTO has all gates true.

---

**Phase 22 — Candidate discovery, tiers, human verification** — owner `backend` + `frontend` — **Milestone M4**
- **Objective:** find candidates cheaply, then let a human authorise them on the record.
- **Tasks:** candidate generation from normalized-clause fingerprints (subject, threshold, date bucket) before any similarity approach; a review queue with server-side filtering; `match_decision` with a required self-asserted `verifier_id`, timestamp, reason codes, `decision_seq` and `supersedes_id`; one shared static token, no per-user accounts (decided 2026-12-01); reject-reason presets that feed future rules; a bulk action endpoint; a CLI path so verification works before the dashboard exists.

- **Undo is an append, not a delete.** Verification rows are INSERT-only into an append-only table, so a keystroke can never be un-done by removal. An undo writes a new row naming the row it supersedes, and a read takes `max(decision_seq)` per pair. The queue's undo button posts that row; it does not flip state in the client, and it disables once the row has been refetched and the page has advanced. Updating `match_decision` in place would silently overwrite the first verifier's decision on the second verification, which is the audit trail D-05 exists to produce. Identity is asserted, not authenticated: one shared static token, and the operator types their own `verifier_id`, which is required and non-empty. The trail records a claim, not an authenticated account. Per-user auth later is a token-store change plus a lookup, not a change to this table or the gate logic.
- **Bulk returns both halves.** `POST /matches/bulk` takes an explicit id list and returns `{applied: [...], failed: [{id, reason}]}`. A single toast for a partial application is how 40 pairs get recorded as verified when 12 were rejected.
- **Files:** `src/pme/matcher/{candidates.py,queue.py}`, `src/pme/store/match_decision.py`, `alembic/versions/0007_match_decision.py`, `src/pme/api/routes/matches.py`, `tests/matcher/test_queue.py`.
- **Depends on:** P21.
- **Decisions:** D-05. A reject without a reason is refused. Embeddings wait until the golden set shows recall is short, and adding them needs an ADR.

- **Acceptance:** 50 candidates can be triaged with every decision auditable and every prior decision still readable; an undo leaves two rows and `max(decision_seq)` selects the newer; an AUTO pair needs no human; a REVIEW pair cannot reach the ladder as AUTO; a bulk call reports applied and failed counts separately.
- **Testing:** audit immutability under undo; queue pagination; reject-without-reason rejection; an empty `verifier_id` rejected; a bulk call with one invalid id asserting the failed list; a missing or wrong token returning 401 on the verification endpoint.
- **Failure scenarios:** verification stored without identity; a bulk action touching unselected rows; an embedding added for recall without a golden-set justification.
- **Done when:** verified pairs exist with an asserted verifier id and timestamp, visibly separate from unverified ones.

---

**Phase 23 — Golden-set matcher evaluation and drift alarms** — owner `qa`
- **Objective:** know the matcher's precision and recall, and notice when they move.
- **Tasks:** a 150-pair labelled golden set spanning both venues, both structures and the adversarial cases; precision and recall scripts; a CI gate on AUTO precision; a drift alarm comparing current scorer output to the golden set on every rule change; a review of reject reasons for rule candidates.
- **Files:** `tests/matcher/golden/pairs.yaml`, `tests/matcher/test_golden.py`, `src/pme/matcher/evaluate.py`, `docs/findings/matcher-eval.md`.
- **Depends on:** P22.
- **Decisions:** D-05. A rule change that lowers AUTO precision below 1.0 does not ship.

- **Acceptance:** at least 60 pairs carry tier AUTO from the declared-equivalent set; precision 1.0 on those; recall at least 0.95 against the 60; a fixture pair deliberately matched too loosely by H2 fails the gate. "Precision 1.0" alone passes when the matcher AUTOs nothing.
- **Testing:** the golden set is the test; mutating a gate must change the score.
- **Failure scenarios:** a golden set containing only easy pairs; label drift after a venue edits a market.
- **Done when:** precision and recall are published on a labelled set and CI enforces the precision bar.

---

**Phase 24 — Historical backfill** — owner `backend`
- **Objective:** as much history as each venue actually publishes, recorded honestly.
- **Tasks:** Kalshi `/historical/cutoff`-aware backfill for markets, trades, candlesticks (1/60/1440 minute grains, batch of up to 100 tickers) and lifecycle; Polymarket `/prices-history` with documented grain limits and the terminal point dropped, Data `/v2/prices-history` at 12 h buckets, resolutions and trade history; coverage metadata per market and grain; a `pipeline_check` row stating what is missing and why; labelling that pre-capture windows are theoretical-only.
- **Files:** `src/pme/ingest/backfill_{kalshi,polymarket}.py`, `src/pme/orchestration/backfill.py`, `tests/ingest/test_backfill.py`.
- **Depends on:** P18.
- **Decisions:** R1. A gap is data; an interpolation is fabrication.

- **Acceptance:** re-running any backfill writes zero duplicates; coverage is recorded per market and grain; a closed market returns zero fine-grain rows and the run records "grain unavailable" rather than an empty success.
- **Testing:** idempotent re-run; a cutoff-crossing market; the grain-unavailable case; a candle with no trades (`price: {}`) parsing to null.
- **Failure scenarios:** the live/historical boundary moving mid-backfill; fine grain silently returning nothing for older dates; rate exhaustion turning a partial run into a "complete" one.
- **Done when:** coverage metadata answers "what history do we have" per venue and grain.

---

**Phase 25 — Depth walk, ladder rungs L0–L4, reason codes** — owner `backend` — **Milestone M5**
- **Objective:** the product's central number, computed one way, in one place.
- **Tasks:** a pure `pricing.ladder(request: LadderRequest) -> EdgeLadder`; a best-first VWAP walk with `qty_basis` conversion at the leg adapter; rungs L0–L4; the `fill_risk` term; settlement haircut; a reason code on every refusal path; `edge_ladder` persistence with `state_hash`, the snapshot ids, the per-leg as-at-pricing inputs and ages; a rung monotonicity assertion.

- **The signature takes everything L4 and G4 need, as arguments.** `LadderRequest` carries both `BookView`s, the `Clip`, `fee_spec_set`, `fill_risk_micros`, `haircut_micros` with `haircut_spec_version`, `tier`, and each leg's `settlement_authority`. A signature without those cannot compute L4 or evaluate G4, and it could not have before: `settlement_authority` was recorded nowhere, which is why it lands on the row as `settlement_authority_a`/`_b` in this phase.
- **`LadderRequest` lives in `pme.contracts`, not `pme.pricing`.** `.importlinter`'s `pricing-imports-contracts-only` contract forbids `pme.pricing` importing `pme.platform`, which owns `FILL_RISK_MICROS` and every other risk constant, and contracts already holds `EdgeLadder` — one vocabulary in one place. `pricing` receives risk constants **as arguments** and reads no global, so the pure module stays pure and a test can price with a `fill_risk_micros` the process never loaded.
- **`clip_basis` is `ClipBasis` in {contract, share}.** `L1..L4 = clip * 1_000_000 - costs` is payout arithmetic valid only for a count basis, and a validator that asserts only "rung basis equals clip basis" accepts a notional ladder today. `QtyBasis` stays three-valued, because quantities such as an order minimum are notional; a notional clip is refused at the contract boundary by the `ClipBasis` validator, not by a new reason code (the set is closed).
- **Files:** `src/pme/pricing/{ladder.py,depth.py,risk.py}`, `src/pme/contracts/ladder.py`, `src/pme/store/edge_ladder.py`, `alembic/versions/0008_edge_ladder.py`, `tests/pricing/test_ladder.py`.
- **Depends on:** P16, P20, P21.
- **Decisions:** D-02, D-06, D-07. The depth walk is the impact model; no extra tick.

- **Acceptance:** worked examples A–C reproduce; every reason code has a test; `L1 >= L2 >= L3 >= L4`, with L0 excluded from the ordering because it is a rate in bps and nothing compares across the two scales; a stale leg yields `NOT_COMPUTED/STALE_BOOK`.
- **Testing:** a monotonicity property test over the four micros rungs; table-driven reason-code tests; a clip slightly above depth giving `CLIP_EXCEEDS_DEPTH`; a notional clip refused by `ClipBasis` before any rung is attempted; a `qty_basis` mismatch failing the basket validator.
- **Failure scenarios:** double-counting impact (tick plus walk); extrapolating past displayed depth; a cost marked known while its fee version is missing; a haircut that arrives absent and silently becomes 0.
- **Done when:** one ladder row per (pair_id, direction, clip, basis, realization, fee_spec_version, state_hash, dt) exists — one row per distinct ladder state, not one per snapshot pair — and no number lacks a rung status.

---

**Phase 26 — Opportunity lifecycle and risk gates** — owner `backend`
- **Objective:** an edge that appears, decays and disappears is a state machine, not a row.
- **Tasks:** states `DETECTED`, `QUALIFIED`, `EXPIRED`, `CLOSED` — the four values `pme.contracts.enums.OpportunityState` ships, in its spelling, not extended; gates for tier, staleness, skew, crossed, closed, settlement divergence, clock regression and maintenance; `opportunity_event` transitions with reasons; dedupe so one edge does not create one row per tick; hysteresis on the decay floor.

- **The enum has four members and the state machine has four states.** A decay is `QUALIFIED -> EXPIRED` with the decay record below, and an invalidation is `QUALIFIED -> CLOSED` carrying the gate's own reason code (`STALE_BOOK`, `CROSSED_BOOK`, `SETTLEMENT_DIVERGENCE`, `ENGINE_RESTART`, ...). Two new members would buy a display label each and cost the contract test that pins the enum, so they are not added.
- **Hysteresis is an enter margin, not a dwell timer.** One floor alone makes an `L4` sitting on it chatter in and out, inserting a row per oscillation, which is the failure this phase exists to prevent. A dwell timer is worse the other way: it holds a genuinely dead edge `QUALIFIED` for the timer's whole length, which is the failure the restart sweep exists to prevent. So the ladder enters at `OPPORTUNITY_DECAY_FLOOR_MICROS + OPPORTUNITY_ENTER_MARGIN_MICROS` and leaves below the floor, and the setting is validated so the margin is positive.
- **The decay reason is a record, not a code.** The ladder that decays is *computed*, not refused, so it has no reason code to carry and the reason set is closed. `opportunity_event` therefore allows a NULL reason on exactly one transition — `QUALIFIED -> EXPIRED` — and that row carries `l4_before`, `l4_now`, the floor and the margin. A validator refuses a NULL reason on every other transition. The invalidation path always has a code, because it always names a failed gate.
- **The upsert names the partial index.** `ON CONFLICT (opportunity_id)` never fires: the arbiter of "one open row per direction" is the partial unique index, so a second open row raises `23505` instead of upserting. The conflict target is `(pair_id, direction)` with that index's predicate repeated — `ON CONFLICT (pair_id, direction) WHERE state IN ('DETECTED','QUALIFIED') DO UPDATE` — because a partial index only arbitrates a conflict inference that states the same predicate.

- **Restart sweep.** The keyframe repairs book state; nothing repairs the opportunities that were open when the engine died. At startup the engine sweeps every row in `DETECTED` or `QUALIFIED` to `CLOSED` with reason `ENGINE_RESTART`, then re-derives from the current books. Without it an opportunity invalidated mid-death stays `QUALIFIED` forever and the dashboard renders a frozen L4 as live.
- **Files:** `src/pme/opportunity/{lifecycle.py,gates.py}`, `src/pme/store/opportunity.py`, `alembic/versions/0009_opportunity.py`, `tests/opportunity/`.
- **Depends on:** P25.
- **Decisions:** D-06, D-07. Transitions are append-only and every state change names a reason, except the single decay transition, which records its ladder pair instead because a computed ladder is not a refusal.

- **Acceptance:** a book going stale closes the opportunity with the right event; a re-appearing edge opens a new opportunity rather than reopening the old one; an engine killed with two `QUALIFIED` rows leaves zero `QUALIFIED` rows after restart; transitions are a total function over the gate set; a second open row cannot be inserted at all — the partial index refuses it with `23505`, which is why the upsert names that index.
- **Testing:** a state-machine property test over all gate combinations; dedupe; decay; a chatter test asserting an edge oscillating across the floor inserts one row and not one per tick; a kill-and-restart test asserting the sweep.
- **Failure scenarios:** an opportunity that never expires because it is upserted forever; two directions of one pair merged.
- **Done when:** the opportunity table reflects the observed life of an edge, with reasons, and no row is stuck.

---

**Phase 27 — Historical analytics and backtesting** — owner `backend` + `qa` — **Milestone M6**
- **Objective:** ask "would this have worked" without lookahead.
- **Tasks:** point-in-time replay over captured lake snapshots with the query bound asserted against the decision timestamp; a small custom event loop (not vectorbt or backtrader) with the fill model as explicit testable functions; `maintain_order=True` on the four operators where row order reaches an output — `group_by`, `unique`, `join` and `sort` — and nowhere else, because `collect()` has no such parameter and the flag on `group_by` blocks the streaming engine; discrepancy history and convergence analysis (how long an edge persisted and whether it decayed unaided); strategy metrics (hit rate, decay time, edge capture ratio, capacity at clip); `backtest_run` persistence and a determinism hash over the integer value-tuple stream.
- **Files:** `src/pme/backtest/{replay.py,fill_model.py,metrics.py,runner.py}`, `src/pme/store/backtest_run.py`, `alembic/versions/0010_backtest_run.py`, `tests/backtest/`, `docs/findings/backtest.md`.

- **Determinism is a hash over values, not over Parquet.** Parquet bytes are not stable across writer versions, so a byte hash tests the encoder as much as the replay. The hash is over the stream of integer value tuples in emission order: same window, same tuples, same digest.
- **Depends on:** P26.
- **Decisions:** R1 (pre-capture windows are labelled theoretical-only), D-09.

- **Acceptance:** two runs over one window produce an identical integer value-tuple hash; a lookahead query fails its assertion; a run over a capture window reproduces the ladders stored live, matched on `state_hash`.
- **Testing:** determinism hash; lookahead assertion; fill-model units; a window containing a data gap.
- **Failure scenarios:** silent lookahead from joining a later snapshot (the classic); row-order nondeterminism from Polars streaming where no ordering operator was pinned; a strategy metric reported on a window with no depth.
- **Done when:** a backtest reproduces from a run id and every metric names its input window.

---

**Phase 28 — Paper trading** — owner `backend` — **Milestone M8**
- **Objective:** simulated execution with honest fills and recorded failures.
- **Tasks:** order intent to fill simulation against the snapshot at decision time; legs walked with the same depth function as the ladder; fees from the same `fee_spec_version`; partial fills when depth is short; a conservative fill rule (nothing beyond displayed depth, no price that was never displayed); positions plus realized and unrealized P&L in integer micros; rejected fills recorded with `reject_reason` and both quantities; a run-level P&L report.
- **Files:** `src/pme/backtest/{paper.py,positions.py,pnl.py}`, `src/pme/store/paper_fill.py`, `alembic/versions/0011_paper_fill.py`, `tests/backtest/test_paper.py`.
- **Depends on:** P27.
- **Decisions:** D-06, D-07. A rejected fill is a first-class record, not an exception.

- **Acceptance:** a fill never exceeds displayed depth; fees match the ladder's version; P&L reconciles to the fill log to the micro; a rejected fill shows both quantities.
- **Testing:** partial fill; the reject-reason set; P&L reconciliation; a fee-version mismatch refusal.
- **Failure scenarios:** optimistic fills assuming liquidity nobody saw; float accumulation in P&L; a split settlement silently paying 0.5 without recording it.
- **Done when:** a paper run over a captured day produces fills, rejections and P&L that reconcile.

---

**Phase 29 — Read API** — owner `backend` + `frontend`
- **Objective:** serve stored numbers with their provenance, never recompute.
- **Tasks:** FastAPI with `app.mount("/metrics", ...)`; four UI routes plus two machine-consumer routes; response models per the field list below; keyset pagination; one shared static token with no per-user accounts; 503 with a pipeline banner rather than stale numbers; a committed OpenAPI snapshot as a contract fixture.

- **The dashboard's required field list exists here.** An earlier draft cited it three times as the acceptance oracle and never wrote it, so P29 had nothing to satisfy and P30 had two components with no data source.
```text
COMPONENT        FIELDS IT READS                                                  SOURCE
EdgeLadder       rungs[0..4] = {value, unit, qty_basis, status, reason},            edge_ladder
                 clip_micros, clip_basis, realization, fee_spec_version,
                 market_version_a, market_version_b, snapshot_a, snapshot_b,
                 computed_at_ms
LegPanel         per leg: venue, best_bid_micros, best_ask_micros,                  edge_ladder, per-leg
                 cost_at_clip_micros, depth_at_clip, qty_basis, book_status,        as-at-pricing columns
                 source (KEYFRAME|DELTA), age_ms, age_basis (VENUE|RECEIVE)
GateList         gates = {H1..H5: PASS|FAIL|UNKNOWN}, tier, scorer_version          match_evidence
ProvenanceLine   state_hash, snapshot ids, fee_spec_version,                        edge_ladder
                 haircut_spec_version, haircut_micros, fill_risk_micros,
                 market_version_a/b, clause_diff[], computed_at_ms
ModeChip         mode in LIVE|DELAYED|REPLAY|BACKFILL                               pipeline_check,
                                                                                  refresh row
RowActions       pair_id, decision_seq, current_decision, verifier_id,              match_decision
                 decided_at, allowed_actions[]
PipelineBanner   pipeline_status, last_success, lag_seconds, degraded_reason       pipeline_check
```
  Every number is an object, never a bare scalar: `{value, unit, qty_basis}`. `clip_micros` and `clip_basis` live once on the row, not inside each number.

  **Stored columns and read-time derivations are distinguished here, because a derived field is not an unwritten one.** Stored on `edge_ladder`: `market_version_a`, `market_version_b`, `computed_at_ms` (the shipped `EdgeLadder` already requires it), `state_hash`, `haircut_micros` with `haircut_spec_version`, and the per-leg as-at-pricing block. `clause_diff[]` is stored on `market_version` by P17 and read by join, not copied. Three `RowActions` and `PipelineBanner` fields are derived at read time from a stated source and are deliberately not columns: `current_decision` is `max(decision_seq)` per pair (`match_decision`), `allowed_actions[]` is a function of that decision and the row's state, and `degraded_reason` is the newest `pipeline_check` row's own column.

  The `EdgeLadder` key is `(pair_id, direction, clip_micros, clip_basis, realization, fee_spec_version, state_hash, dt)`. A recompute at a new fee version or a new ladder state is a new row rather than an overwrite, and the snapshot ids are carried columns rather than key members, so replaying the same snapshot pair collides and does not append.

  Every field above is a stored column with a writer, not a value derived at request time. `LegPanel` reads the ladder's own `*_a`/`*_b` columns and never `book_head`: `book_head.age_ms` is the age at read time, so serving it would report the current age rather than the age pricing used, which this phase forbids. `ModeChip` reads the `pipeline_check` refresh row, because mode is a per-process fact while `opportunity` is per-pair-per-tick.

  Units in use are `micros` (totals), `price_micros` (0..1_000_000), `bps` (L0 only), `ms` and `s`. A cell that renders `3_072_500` as dollars, or as a per-contract figure at clip 100, misprices the trade by orders of magnitude.
- **/markets and /backtests are machine-consumer routes.** They have no P30 page and no later phase. They serve the backtest and paper-trading reports, so label them that way in the OpenAPI description: nobody builds UI against them and nobody deletes them as dead code.
- **Files:** `src/pme/api/{app.py,deps.py,errors.py,schemas.py}`, `src/pme/api/routes/*.py`, `tests/api/`.
- **Depends on:** P26, P28.
- **Decisions:** D-06, D-07. `api` may not import `pricing`: a handler that could compute an edge would diverge from the backtest.

- **Acceptance:** the committed OpenAPI snapshot matches the field list above, field for field, and `tests/api/test_dashboard_contract.py` asserts each component's fields by name; a stale book returns 200 with `UNQUANTIFIED` (wire value `NOT_COMPUTED`) plus a non-null reason; no route recomputes an edge (import-linter plus a review rule).
- **Testing:** the contract test above; auth; pagination; the 503 path; a test asserting no rung field is ever a bare number without `unit`.
- **Failure scenarios:** an endpoint recomputing "to help" the UI; ages computed at request time instead of from the snapshot; unbounded list responses.
- **Done when:** every number the dashboard shows traces to a stored row and a snapshot id.

---

**Phase 30 — Dashboard and hardening pass** — owner `frontend` + `devops` + `qa` — **Milestone M7**
- **Objective:** an instrument a cautious operator trusts, plus the operational evidence that it holds.
- **Tasks:** four routes with the edge ladder as a real table, `UNQUANTIFIED` rows bound to `reason_code`, ages inline in monospace cells, a skew column, a mode chip as text, a gate list with `PASS`/`FAIL`, a provenance line, a keyboard queue with undo and reject reasons, and refusal to compute on stale books; a token set with tabular numerals and one accent; TanStack Table, no component library.

- **Controls are a component, not an afterthought.** The six display components above are all read-only, so the queue's accept/reject and the mandatory reject-reason preset had nowhere to live. `RowActions` carries them with visible text labels, not icon-only, sized at least 24x24 CSS px (44x44 when it is a touch target), with a documented focus ring.
- **A table of refusals needs a population view.** In a quiet market most rows are `UNQUANTIFIED`, and sorted by edge they sink out of sight, so the operator reads the page as "nothing here". Every route renders a count line: `showing 12 of 47, hidden 35 refused: NO_BOOK 22, FEE_UNKNOWN 9, STALE_BOOK 4`. Transient codes are hidden by default; structural codes (`FEE_UNKNOWN`, `UNKNOWN_CONVERSION_FEE`, `MATCH_TIER_NOT_AUTO`) are never hidden, because those are fixable and may conceal the only persistent edge. Hiding is never silent.
- **Two states that mean the opposite must not look alike.** `NO_BOOK` (there is nothing) and `STALE_BOOK` (there was something and the engine refused to show it) currently render as the same word plus a code. The cell leads with plain language and shows the code second: "no book" against "went stale 12 s ago, number refused". The same split applies to `RESYNCING` (recovering) against `FEE_UNKNOWN` (permanent).
- **Every route has four states.** `idle | loading | success | empty` in `web/lib/api.ts`, a route-level `loading.tsx` and `error.tsx` that preserve the table's geometry, and a `PipelineBanner` for the 503 case, separate from a row-level `UNQUANTIFIED`. An unresolved fetch that renders an empty table is indistinguishable from "no mispricing exists", which is the inverse of this phase's goal. The token stays server-side and the fetch happens in the Server Component; a browser fetch would put the static token in the bundle.

- **Files:** `web/app/{opportunities,[id],matches,pipeline}/{page,loading,error}.tsx`, `web/components/{EdgeLadder,LegPanel,GateList,ProvenanceLine,ModeChip,NumCell,RowActions,PipelineBanner}.tsx`, `web/lib/api.ts`, `docs/runbooks/*.md`, `tests/load/*.py`.
- **Depends on:** P29.
- **Decisions:** D-06, D-07. Rules render as text, never HTML. No charts in this phase. A number without a timestamp is a bug.

- **Hardening tasks:** a 5 rps load test; chaos drills (WS freeze, trim with a lagging consumer, clock regression, 429 storm); a security review of both trust boundaries; runbooks per alert; an ADR index. The PG-failover drill is **removed**: the plan declares a single primary whose recovery mode is restore from backup, so a failover drill measures a standby that is not in the architecture. The restore drill that replaces it moved to P2 and is not deferrable.
- **Every drill's abort condition is a pre-registered number**, recorded in `tests/load/drills.yaml` before injection: the metric, the threshold, and the observation window. A drill without a threshold does not run. The four recorded here: WS freeze — zero numeric rungs in the frozen window and `STALE_SKEW` count > 0; lagging-consumer trim — zero dangling pending entries after two keyframes; clock regression — zero numeric rungs in the 60 s window after injection and `CLOCK_REGRESSION` count > 0; 429 storm — `http_429_total` rises by at least 50 in 60 s while `bronze_writes_total{outcome="error"}` stays 0 and `ws_interframe_gap_ms` p99 stays under 2 s.
- **The WS-freeze drill is what proves M7.** Freeze one venue's feed for 30 s, then assert `count(edge_ladder WHERE rung3_value IS NOT NULL AND ts IN window) == 0` and `ladder_computed_total{reason="STALE_SKEW"} > 0`. Without it, "a stale book renders UNQUANTIFIED" is provable only by seeding a row, which proves the renderer and not the gate.

- **Acceptance:** four routes render against the live API; the WS-freeze drill produces an `UNQUANTIFIED` row with a non-null reason and zero numeric rungs in the frozen window; the refusal count line matches the underlying row count; `NO_BOOK` and `STALE_BOOK` render distinct plain-language text; the queue accepts, rejects and undoes with a reason, leaving two rows; grayscale and forced-colors pass; every remaining drill meets its abort condition.
- **Testing:** component tests for ladder states (computed, `UNQUANTIFIED`, `n/a`, depth-limited); a test per route that `loading` and `empty` render differently; `RowActions` keyboard order and target size; tabular numerals; a Playwright smoke per route; the chaos suite.
- **Failure scenarios:** a plausible number rendered from stale inputs, which is the one failure that destroys trust; colour-only status encoding; charts added before correctness.
- **Done when:** an operator can triage the queue, read a ladder, and see why a number is missing, and the chaos drills are green.

## Dependencies

Critical path: `P3 → P11 → P12 → P13 → P14 → P15 → P16 → P17 → P18 → P19 → P20 → P21 → P25 → P26 → P27 → P28 → P29 → P30`. Eighteen phases.

P11 sits at P3 and runs in parallel with P4–P10, so the decision point arrives in the first days rather than after ten phases. The M3 chain (`P4 → P5 → P6 → P8 → P9 → P10`) is six phases and branches off; it gates M3 only.

```text
EDGES. `P<n> <- ...` lists that phase's prerequisites, copied from its own "Depends on"
field. All 41 are written out; none is implied by transitivity. A test parses this block
and asserts it matches the phase text exactly, in both directions.

  P2  <- P1                      P16 <- P15
  P3  <- P2                      P17 <- P16
  P4  <- P3                      P18 <- P17
  P5  <- P4                      P19 <- P18
  P6  <- P3, P5                  P20 <- P16, P19
  P7  <- P3, P5                  P21 <- P17, P20
  P8  <- P6, P7                  P22 <- P21
  P9  <- P8                      P23 <- P22
  P10 <- P9                      P24 <- P18
  P11 <- P1, P2, P3              P25 <- P16, P20, P21
  P12 <- P11                     P26 <- P25
  P13 <- P11, P12                P27 <- P26
  P14 <- P12, P13                P28 <- P27
  P15 <- P14                     P29 <- P26, P28
                                 P30 <- P29

  Terminals: P10 gates M3 only; P23 gates M4 only; P24 is backfill only.
```

Soft edges, reorderable without breaking anything: P19 before or after P21; P23 anywhere after P22; P24 anywhere after P18; the analytics half of P27 can follow P30.

Deferrable: P24, the analytics half of P27, and the chaos drills in P30 other than the WS-freeze drill that proves M7.

Not deferrable: P12–P16, because history only accrues once capture runs and neither venue can backfill depth; and the P2 backup and restore drill, because it is the only test of the one thing that cannot be rebuilt.

Parallel workstreams once P16 lands: backend on P20 and P25, database on P19 and P24, devops on P18, frontend starting the P22 queue UI against a stub API before P29 is final.

## Done

- Research finished and re-verified: Kalshi REST and WS surfaces, order-book encoding, pagination traps, settlement fields and fees; Polymarket Gamma, CLOB and Data surfaces, the identifier chain, WS framing, history limits, fees and resolution; data-stack fit for Dagster, dbt, Polars, Redis Streams, Postgres, object storage and Prometheus.
- Orchestrator re-ran five live probes to confirm the load-bearing claims: Kalshi markets, order book with `depth=3`, candlesticks; Gamma market object; CLOB book ordering.
- The three findings that changed the plan are recorded in D-09: dbt is not on the critical path, MinIO is frozen behind one endpoint variable, Polars is not a stream processor.
- Decisions D-01 to D-10 written with evidence, including the dbt deferral now accepted. The other two decisions asked on 2026-12-01 are folded in: capture starts now at P12, and verification runs on one static token with a self-asserted `verifier_id`.
- Data model, matching hard gates, the five-rung ladder with worked examples verified by exact integer arithmetic, the reason-code set, the risk register, the SLOs and the 30-phase roadmap with dependencies and milestones.
- Dashboard direction settled: four routes, edge ladder, `UNQUANTIFIED` rows, staleness refusal, dense monospace numerals.

## Remaining

1. Execution starts at P1. P11 is the first decision point and needs only P1–P3, so it can run alongside P4–P10 rather than after them.
2. Two probes before P20 and P25, neither blocking design: whether Polymarket `price_change` frames carry a `hash` (affects gap detection), and whether Kalshi documents the fee rebate-alignment step (affects `fee_spec` parity).
3. Confirm the operator's cents-versus-percent preference before P30 locks the formatting table.
4. Confirm the depth retention window (proposed: full lake, 90 days for `book_snapshot_index`) before P16 ships its drop policy.
5. Verifier token: answered 2026-12-01. One token, self-asserted identity. P22 stores a required `verifier_id` string and needs no second table; per-user auth is deferred, not forgotten (R11).
6. Citation scheme, owner `backend`. `src/` and `tests/` carry 141 `anchor line N` citations pointing at this document's line numbers. Nothing reads the plan at runtime, so an in-place amendment breaks no test, but every edit drifts the pointers. Two options, one decision: a mechanical refresh of all 141 citations once this revision lands, or a migration of the citations to heading-based references so the next amendment costs nothing. The second stops the drift; the first is one pass and pays it again next time.

## Blockers

None. The three decisions that were open are answered and applied, recorded here so the phase text is not the only record.

| Item | Blocks | Answer (2026-12-01) |
|---|---|---|
| dbt | P19 | Deferral accepted. No dbt in v1; P19's gold layer is SQL views plus DuckDB plus a Dagster op, and ADR 0008 records the decision and the revisit trigger. |
| Book-capture start date | P12, P13 | Start now. P12 begins as soon as P11's slice runs and P13 follows it; neither is gated on verified matching. History that is not captured cannot be recovered. |
| Verifier identity | P22, P29 | One static token, self-asserted `verifier_id`. `match_decision` keeps a single verifier column; the audit trail records what was claimed and when. Accepted risk, R11. |

### Polymarket facts amended 2026-12-14 (P7)

Researched 2026-12-14 against `docs.polymarket.com` (`gamma-openapi.yaml`, `clob-openapi.yaml`), `data-api.polymarket.com/v2/openapi.json` and live unauthenticated probes. Five claims in the verified venue facts and in the Phase 7 text were stale.

This section records each correction and its implementation consequence. The text above it is unchanged on purpose: `src/` and `tests/` cite this document by line number (`anchor line N`), so an in-place edit moves every pointer.

Where the two disagree, the amended fact wins. Remaining item 6 still tracks the citation scheme.

| Old claim (2026-12-02) | Amended fact (2026-12-14) | Consequence |
|---|---|---|
| Gamma `offset` is capped at 2000 and over-cap requests stop silently | `offset > 2000` returns **422**; `/markets/keyset` is the paging route and ends when `next_cursor` is absent | `list_markets` refuses `offset > 2000` locally, before a socket opens; the keyset walk terminates on an absent `next_cursor`, never on an empty page; 422 is a single attempt, never retried |
| `active` and `archived` are sent and silently ignored | Both are gone from the Gamma spec. `closed` is the only state filter that works, and its default returns open markets only | The adapter never sends `active` or `archived`; state filtering is an explicit `closed` value plus client-side checks |

| Old claim (2026-12-02) | Amended fact (2026-12-14) | Consequence |
|---|---|---|
| `clobTokenIds` and `positionIds` are both JSON strings | `positionIds` is a JSON **array**, valid only when `version == "v2"`. `clobTokenIds` stays a JSON string | Decoding is per field, not per market. Token ids come from `contracts.parse_token_ids(payload, version=payload["version"])`, so a `v1` payload with populated `positionIds` still yields the `clobTokenIds` pair |
| CLOB `/prices-history` serves price history | CLOB `/prices-history` was retired on 2026-12-11 and returns **410**. History lives at `GET data-api.polymarket.com/v2/prices-history` | The CLOB history task is retired and replaced by the Data route, which is the only source. 410 is a single attempt and a fixture records it |
| `payouts` are "divided from micro-USDC" | `Resolution.payouts_micro_usdc` is already **per-share micro-USDC** (`1_000_000` = 1 USDC per share). No division happens anywhere | Payouts pass through as integers. `records.py` already rejects a payout above `1_000_000`, so a rescaled value fails loudly instead of producing a 100x edge |

**Reads and batch calls.**

- `GET /price?side=BUY` returns the best bid, not the mid and not the ask.
- Batch book reads are POST-body only: `GET /books` returns 400 or 405 and is never retried.
- The body cap is 500 ids, and `max_ids + 1` is refused before a socket opens.
- `POST` needs no change to `platform/http.py`: request building and `read_capped` are method-agnostic, and the cap bounds the body first.

**One transport, three facades.**

`src/pme/venues/polymarket/client.py` holds the single request core: status classification, the Data error envelope `{error, code, parameter, retryable, trace_id}`, and the two metrics.

- 200 returns. 425 waits for `Retry-After` when present, else bounded backoff.
- 429 honours `Retry-After` when present, else full jitter. 5xx retries.
- 400, 405, 410 and 422 fail on the first attempt. A Data 4xx carrying `retryable: false` also fails on the first attempt.

`gamma.py`, `clob.py` and `data.py` are thin facades over it. Three copies of one retry rule is the defect this prevents. The Phase 7 `Files:` line becomes:

`src/pme/venues/polymarket/{client.py,gamma.py,clob.py,data.py,limits.py,parse.py}`, `tests/venues/polymarket/fixtures/`

**Shared cursor guard, venue-local limiter.**

The cursor-stall guard (`CursorStalled`, `advance`, `page_fingerprint`, `canonical_query`) carries no Kalshi semantics. `.importlinter` places `pme.venues.kalshi` and `pme.venues.polymarket` in one layer as siblings that may not import each other.

The guard therefore lives in `src/pme/platform/pagination.py`, and `src/pme/venues/kalshi/pagination.py` re-exports its public names so Kalshi callers and tests keep their import path.

Polymarket's limiter stays in `venues/polymarket/limits.py`: a sliding 10 s window charged against a specific pool and a surface pool per request, plus Gamma's 900 combined listing, at a 0.8 derate. That is not the Kalshi per-second bucket, so sharing it would be a wrong abstraction.

**Tradability stays venue-local.** `Tradability(TRADABLE | UNTRADABLE | INCOMPLETE)` and `incomplete_fields` live in `venues/polymarket/parse.py`. Adding `INCOMPLETE` to `contracts/enums.py` would pull a store schema migration and re-export churn for a rule only Polymarket needs. The reason it exists is the `/events`-nested market shape, which omits `acceptingOrders`, `orderMinSize` and the tick. Phase 9 or 10 promotes it with an ADR if a second venue needs it.

**No new reason code.** `ReasonCode` is unchanged. A malformed declared JSON-string field (`outcomes`, `outcomePrices`, `clobTokenIds`, `umaResolutionStatuses`) maps to `TICK_OFF_GRID` with the field name in `detail`, which `scalars.py` already does for unparseable numeric text. A non-binary outcome or payout set maps to `SCALAR_OR_COMBO`. Revisit when `contract_validation_failures_total{reason_code="TICK_OFF_GRID"}` exceeds 1% of Polymarket frames for 7 days.

**Price-history terminal point.** The Data series ends with a point at "now" whose `resolution_seconds == 0`. The parser drops that trailing point and keeps the rest. The rule rests on one 2026-12-14 live walk and is unproven for resolved markets.

The flip check is a resolved token's `interval=max` series whose last two points disagree, and it is asserted beside `test_terminal_point_dropped`. The drop happens in the parsed view only: `VenueResponse.raw` reaches bronze first, so the dropped point stays recoverable.

**Base URLs.** `pm_data_url` stays the bare host `https://data-api.polymarket.com`. The `/v2` segment lives in the data adapter's endpoint table, so one settings value serves the `/v2` routes and any later route. A `@field_validator` on `pm_gamma_url`, `pm_clob_url` and `pm_data_url` refuses a path, embedded credentials, a query and a non-http(s) scheme. One trailing `/` is tolerated and normalised away.

**Observability.** `PolymarketClient` emits `http_429_total{venue="polymarket"}` and `http_request_duration_ms{route,method}` once per attempt. Both series already exist in `platform/metrics.py`; `http_request_duration_ms` is emitted today only by `api/app.py`, and no venue emits either.

Venue attempts must use a `route` namespace disjoint from the API routes: `ApiLatencySLOBreach` in `deploy/alerts.yml` sums `rate(http_request_duration_ms_bucket[10m])` with no label filter. A venue observation in that histogram would enter the API p95 and fire a false breach. The 429 counter is what the rate-limit alert reads.

**Routes not added.** No `public-search` route and no slug routes. `get_market(id)` and `get_event(id)` cover the re-fetch-by-key rule. A route is added when a consumer needs it.

**Unchanged by this amendment.** Phase 7's scope, its acceptance criteria, its dependencies (P3, P5), the `69` sentinel rule, and the fixture paths `tests/venues/polymarket/fixtures/gamma_markets_200.json` and `gamma_events_200.json`, which `tests/contracts/test_market.py` cites.

**Verification.** No test reads this document, so the amendment cannot fail CI by itself. The fixtures and the adapter tests are the evidence. A live probe that contradicts a line here wins: correct the fixture and this section in the same change.
