# Prediction Market Mispricing Engine — Implementation Plan

## Goal

Build a data platform that ingests Kalshi and Polymarket market data, normalizes both venues into one model, matches equivalent markets, and reports a cost ladder from theoretical probability deviation down to executable edge after fees, depth, and settlement risk. It adds a paper-trading simulator and point-in-time backtests. Correctness of numbers outranks feature count, and nothing places a live order.

Eight milestones gate the work. Each is proven by an artifact, not an opinion.

```text
M1 Initial API connectivity          P6, P7     signed Kalshi call + open Polymarket call, pinned as fixtures
M2 First ingestion pipeline          P8         raw Parquet + raw_segment rows; a re-run writes zero duplicates
M3 Unified market schema             P10        100% of active markets normalized, or dead-lettered with a reason
M4 Verified cross-platform matching  P21, P22   golden set of 150 pairs, zero hard-gate false positives on AUTO
M5 First mispricing detection        P25 (P11)  ladder rows with rungs 0-4, each a number or a reason code
M6 Historical backtesting            P27        replay of a captured window reproduces stored ladders exactly
M7 Functional dashboard              P30        four routes; a stale book shows NOT COMPUTED plus its reason
M8 Complete paper trading            P28        fills with reject reasons, fees and P&L from captured books
```

## Decisions

Every decision below carries its evidence. Where research contradicted the proposed stack the deviation is flagged, and the one real override (dbt) is available to the user.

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

Worst case is ~15k active markets at 1 snapshot/s, two sides, ~20 levels: about 6×10⁵ level rows/s and 10¹⁰ rows/month. Postgres keeps `book_head` (one upserted row per market), `book_snapshot_index` (pointer, hash, top of book), and `edge_ladder` (tiny). Depth goes to Parquet.

`raw_segment` is one row per flushed file, not per frame. Changing either choice later means rewriting a partitioned table and its partition key while capture must keep running.

### D-04 Capture is the irreplaceable asset, so it starts early

Neither venue publishes historical L2 depth. A snapshot we captured is the only source of executable-arbitrage history, which forces three rules:

- capture starts at P12/P13, before matching, fees or the API;
- capture writes bronze first and survives a Postgres or Redis outage;
- capture emits a full keyframe per subscribed market every 60 s, so any consumer is repaired within one keyframe and no replay sits on the critical path.

P11 runs a REST-only vertical slice so the thesis is tested before any streaming code exists.

### D-05 Matching is deterministic, evidenced, and human-authorised

Hard gates read canonical fields only. No score enters the gate path. `AUTO` needs every hard gate true, a soft total above threshold, current market versions, and no open resolution challenge. `REVIEW` needs a human, recorded append-only with identity and timestamp. An LLM or an embedding may only propose candidates; nothing may authorise an opportunity. Soft scores are stored as per-rule components, never one opaque number.

### D-06 The five-rung ladder, with refusal as a first-class value

`L0` mid deviation, `L1` top-of-book edge, `L2` depth-walked edge at a named clip, `L3` after fees, `L4` after fill risk and settlement haircut. Only `L4` with `tier=AUTO` may be called arbitrage. Every rung stores its status, and a rung is either a number or `NOT_COMPUTED` with a non-empty reason. An unknown cost is never zero.

The depth walk is the impact model. A second per-leg slippage tick on top of it double-counts the same effect, so `L4` deducts fees, an explicit `fill_risk` term, and a settlement haircut. A clip larger than displayed depth yields `CLIP_EXCEEDS_DEPTH`; the excess is never extrapolated.

### D-07 Every price carries its age

A ladder input is valid only when `age_leg <= max(5 s, 3 x conflation_interval)` and cross-leg skew `|age_a - age_b| <= 3 s`. Crossed books, missing sides, sequence gaps, resyncs and clock regressions are flagged and produce `NOT_COMPUTED`, never a corrected number.

### D-08 Stability comes from repair, not from replay

Redis Streams with `XTRIM ... ACKED`, because the default `KEEPREF` deletes entries a lagging consumer has not read and leaves dangling pending entries. AOF `everysec` plus RDB. The lag gauge reports `XPENDING` age, not count. The 60 s keyframe is the repair mechanism, and Redis is never the system of record: bronze is.

### D-09 Two stack deviations, one of them reversible by the user

```text
PROPOSED                FINDING                                   DECISION
dbt between Postgres    dbt v2 (the default install) has NO        No dbt on the critical path. Gold is
and Polars              Postgres adapter; dbt-postgres is v1-only  SQL views + DuckDB + Dagster asset
                        and pinned dbt-core<2.0. dbt is batch SQL  checks. A narrow dbt-postgres v1
                        whose tests are SQL queries. Inserting it   project is allowed later only if gold
                        between Postgres and Polars makes a        SQL gains a consumer SQL cannot serve.
                        second transform layer for one hop.        Override: the user may require dbt; the
                                                                   cost is a pinned v1 toolchain plus one
                                                                   redundant transform station.
MinIO for local S3      Community edition is source-only and the   Keep the plain S3 API behind one
                        repo is archived; last release 2025-10-15  S3_ENDPOINT_URL. Dev default is the
                                                                   pinned frozen image, prod is S3/R2.
                                                                   Garage or SeaweedFS is the swap.
TimescaleDB             Current release splits into a TSL          Native RANGE partitioning, btree on
                        community edition and a reduced            (market_id, ts), BRIN on ts, and a
                        Apache-2 edition.                          Dagster partition op. No pg_partman.
Polars as the stream    Polars 2.x is a batched engine; collect()  Live book state is a plain Python state
                        defaults to streaming, does not guarantee  machine. Polars does micro-batch
                        row order, and it is not a stateful        aggregation and all backtests, always
                        stream processor.                          with maintain_order=True.
```

Everything else in the proposed stack stays: Python, FastAPI, asyncio, Pydantic v2, Next.js/React/TypeScript, PostgreSQL, Redis Streams, S3-compatible storage, Polars, Dagster, Docker Compose, Prometheus, Grafana. Four additions fill gaps nothing else owns: Alembic for DDL, `pydantic-settings` for config, DuckDB for lake SQL, and OpenTelemetry instrumentation from P2 — retrofitting trace context through a websocket hop is the painful version.

### D-10 Postgres is narrowed to what it is good at

Monthly RANGE partitions on time only. Per-market partitions would blow past Dagster's 100k-partition guidance, so markets are filtered in SQL. Upserts on a partitioned table need the partition key in the conflict target, and `COPY` has no `ON CONFLICT`, so bulk loads go `COPY` into staging then `INSERT ... SELECT ... ON CONFLICT`.

Autovacuum does not `ANALYZE` partitioned parents, so a nightly `ANALYZE` runs in the same Dagster job as partition create/drop, before any post-outage drain. Raw frames never enter Postgres; JSONB TOAST bloat buys nothing here.

### Data model

```text
POSTGRES                              kind        key / idempotency                        partition
venue_series, venue_event             upsert      (venue, venue_id)                        -
market                                upsert      market_id ; uniq (venue, venue_market_id) -
market_version                        append+close(market_id, valid) EXCLUDE USING gist       -
outcome                               upsert      (market_id, outcome_index) ; uniq token  -
raw_segment                           append      uniq (venue, channel, sha256)             dt
book_snapshot_index                   append      (venue, market_id, conn_epoch, seq)        dt
book_head                             upsert      (venue, market_id) - one row per market    -
trade                                 append      uniq (venue, venue_trade_id)               dt
resolution                            append      (venue, market_id, observed_at, status)     dt
market_link                           upsert      uniq (a_market_id, b_market_id, direction) -
match_evidence                        append      uniq (a_version, b_version, scorer_version)-
match_decision                        upsert      (pair_id)                                  -
fee_spec                              append      uniq (venue, spec_hash) ; one live version -
edge_ladder                           append      uniq (pair, direction, clip, snapshot_a/b)  dt
opportunity                           upsert      (opportunity_id) ; uniq (pair, direction)  -
opportunity_event                     append      (event_id)                                 dt
paper_fill                            append      uniq (run_id, ladder_id, leg)              dt
backtest_run                          upsert      (run_id)                                   -
idempotency_key                       upsert      (scope, key) + request_hash                -
pipeline_check                        append      uniq (check_name, partition)               -

INDEXES THAT MATTER   market(venue, status), market(clause_hash) via market_version,
                      market_version GiST on valid, outcome(condition_id),
                      book_snapshot_index(venue, market_id, ts_recv_ms DESC),
                      trade(venue, market_id, ts_recv_ms DESC) + BRIN(ts_recv_ms),
                      edge_ladder(pair_id, ts DESC) + partial WHERE rung4_value > 0,
                      book_head partial WHERE status <> 'LIVE'
```

```text
OBJECT STORE
s3://pme/bronze/venue=kalshi/channel=orderbook_delta/dt=2026-12-02/hour=05/epoch=.../part-00042.parquet
s3://pme/bronze/venue=polymarket/channel=book/...
s3://pme/silver/book/venue=.../dt=.../      depth-walked, ts-sorted, replayable
s3://pme/gold/ladder/   gold/matches/   gold/backtests/run_id=...
```

One writer per file, immutable files, append means a new file, 100–500 MB targets, `ts` first and sorted inside the file so predicate pushdown works. Three choices are expensive to reverse: depth outside Postgres (D-03), `raw_segment` at file granularity, and `ts_exchange_ms` never in a key, because Kalshi's `clock` regresses during maintenance.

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

Per direction, per contract: `D1 = buy YES(a) + buy NO(b)`, `D2 = buy NO(a) + buy YES(b)`. Either basket pays exactly 1.000000 whatever the outcome. Kalshi asks are derived, so a leg with no derivable ask is unpriceable, not zero.

```text
RUNG  FORMULA (integer micros)                       REQUIRED
L0    10_000 * (1e6 - (mid_yes_a + mid_yes_b)) / 1e6  both mids, not crossed, tier >= REVIEW  [bps]
L1    1e6 - (ask_yes_a + ask_no_b)                    both asks present
L2    1e6 - (vwap_a(clip) + vwap_b(clip))             displayed cumulative depth >= clip on both legs
L3    L2_total - fee_a - fee_b                        known fee spec for both legs
L4    L3 - fill_risk - settlement_haircut             tier AUTO, both books LIVE, no split risk

kalshi_taker_micros     = ceil( M * 7 * C * p * (1_000_000 - p) / 100_000_000 )
polymarket_taker_micros = max(10, round_to_10( C * rate * p * (1_000_000 - p) / 1_000_000 ))
```

`M` comes from the series `fee_multiplier` with event overrides. Kalshi's rounding and rebate alignment step is unverified against real fills (no live trading), so it is a named step behind `fee_spec_version` with a parity fixture; a mismatch invalidates the version rather than silently adjusting. Polymarket `exponent != 1` gives `NOT_COMPUTED/UNKNOWN_FEE_SCHEME`, maker rebates are ignored as the conservative direction, and any direction needing a negRisk conversion gives `NOT_COMPUTED/UNKNOWN_CONVERSION_FEE`.

Worked examples, verified by exact integer arithmetic with `clip = 100`, Kalshi `M = 1`, Polymarket `rate = 0.01`:

```text
A  dies      Kalshi best_no_bid 0.55 -> ask_yes 0.45 ; Poly NO ask 0.54
             L1 = 1e6 - (450_000 + 540_000) = 10_000 u/contract -> $1.00 total
             kalshi fee = ceil(7*100*450_000*550_000/1e8) = 1_732_500 u = $1.7325
             poly fee = 248_400 u = $0.2484
             L3 = 1_000_000 - 1_732_500 - 248_400 = -980_900 u     -> not arbitrage

B  survives  Kalshi best_no_bid 0.60 -> ask_yes 0.40 ; Poly NO ask 0.55
             L1 = 50_000 u/contract -> $5.00 total
             kalshi fee = 1_680_000 u = $1.68 ; poly fee = 247_500 u = $0.2475
             L3 = 3_072_500 u = $3.07 on $95 of capital
             L4 = L3 - fill_risk(20%) - 0 = 2_458_000 u = $2.46

C  negRisk   k = 5, buy all five NO at 0.78, clip 100
             cost $390.00 ; payout (k-1)*100 = 400 shares -> $400.00 ; L2 = +$10.00
             fees ~ $0.858 -> L3 = $9.14          (5 NO shares pay 4, not 5)
```

Reason codes, each rendered as `UNQUANTIFIED` with the code visible: `NO_BOOK`, `MISSING_SIDE`, `SEQ_GAP`, `HASH_MISMATCH`, `RESYNCING`, `STALE_BOOK`, `STALE_SKEW`, `CROSSED_BOOK`, `TICK_UNKNOWN`, `FEE_UNKNOWN`, `UNKNOWN_FEE_SCHEME`, `UNKNOWN_CONVERSION_FEE`, `CLIP_EXCEEDS_DEPTH`, `MARKET_CLOSED`, `SCALAR_OR_COMBO`, `MATCH_TIER_NOT_AUTO`, `RULE_AMENDED`, `CLOCK_REGRESSION`, `VENUE_MAINTENANCE`, `POST_PROPOSAL_CHALLENGE`.

### Testing and observability strategy

```text
LAYER        REQUIRED TEST                                    ORACLE
venues/*     recorded fixtures from real 200/4xx/425/429       a renamed field fails a fixture,
             payloads, pinned against OpenAPI snapshots        not a dashboard
kalshi auth  signature vectors (RSA-PSS, Ed25519), 30 s expiry known-good signature string
pagination   undecodable-cursor fixture returns page 1         CursorStalled raised after one page
book         property tests: best-first after complement,      hypothesis monotonicity assertions
             apply-idempotent, gap on out-of-order delta,
             absent side -> None, crossed flagged not rejected
pricing      worked examples A-C, ceil exactness, rung         equality to the micro
             monotonicity, every reason code reached
matcher      150-pair golden set with adversarial cases        precision 1.0 on AUTO
store        double-insert idempotency, COPY->staging->upsert, row count per key = 1 after replay,
             partition pruning                                 EXPLAIN touches one child
backtest     replay determinism with maintain_order=True,      3 fixed frame sets, 3 runs, 1 hash
             no-lookahead assertion on the query bound
api          contract test on the dashboard field list,         response schema diff
             stale book -> 200 with NOT_COMPUTED
cross-cut    Toxiproxy: 429 without Retry-After, 425, WS       chaos hypotheses with abort
             kill mid-delta, trim with a lagging consumer,     conditions
             PG failover, clock regression
```

CI gates on ruff, mypy strict, `import-linter` layers, pytest against a real Postgres and Redis service container, and `--ci` snapshot mode that forbids baseline writes.

Metrics per phase: `ws_reconnects_total`, `seq_gap_total`, `contract_validation_failures_total`, `dlq_depth`, `redis_stream_pending_age_seconds`, `book_age_ms` histogram, `ladder_computed_total{reason}`, `http_429_total{venue}`, `bronze_write_failures_total`. Logs are JSON with `venue, market_id, conn_epoch, seq, run_id, trace_id`. One Grafana board each for ingest health, pipeline health, opportunity counts.

`prometheus-client` 0.26.0 needs `app.mount("/metrics", make_asgi_app())`; `add_route` raises `TypeError` on that version. One process per container, so multiprocess mode is never needed.

### Security and operations

Venue to us: all venue JSON is untrusted, validated through Pydantic at the edge and failing closed. Hosts are pinned to `https`, no user-supplied URL is fetched (SSRF), response size is capped. The only secret is the Kalshi signing key, read through `pydantic-settings`, never logged, and request headers are stripped before persistence.

Us to browser: a read-only single-operator API behind a static token, with verification writes append-only (`INSERT`/`SELECT` grants only). Venue rules and resolution text are untrusted third-party prose, rendered as plain text and never as HTML; stored XSS is the realistic hole. Dependencies are locked and images pinned by digest.

SPOFs and accepted risk: bronze object store (bounded local disk buffer, block and retry, zero dropped frames), single engine (RTO 60 s to next keyframe, no data loss), single Redis (engine degrades to `NOT_COMPUTED`), Postgres primary (restore from backup, RPO = last WAL). None of these justify multi-AZ, Kafka or a second data store at this traffic.

SLOs: capture continuity `p99 inter-frame gap <= 2 s` per subscribed market while the venue is up; bronze write success `>= 99.99%` with zero dropped frames; ladder freshness `p95 age(leg) <= 2 x conflation`; API `p95 <= 200 ms` at 5 rps; replay determinism byte-identical on three fixed frame sets.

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
- **Tasks:** `uv` project on Python 3.11+; `src/pme/` tree for every module; ruff, mypy strict, pytest; `import-linter` layer contract (`contracts`/`platform` at the bottom, `pricing` pure, `api` may not import `pricing`); pre-commit; CI running lint, types, tests against a Postgres and Redis service container; `.env.example`.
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
- **Tasks:** typed `pydantic-settings` `Settings` failing at import; structlog JSON with a context binder and a redaction filter; metrics via `start_http_server` for services and `app.mount` for FastAPI; health and readiness probes; compose services for Postgres 17, Redis 8 (`appendonly yes`, `appendfsync everysec`, `maxmemory-policy noeviction`), and S3-compatible storage behind `S3_ENDPOINT_URL`.
- **Files:** `src/pme/platform/{settings.py,logging.py,metrics.py,retry.py,clock.py}`, `docker-compose.yml`, `.env.example`, `src/pme/api/app.py`, `tests/platform/`.
- **Depends on:** P1.
- **Decisions:** D-08 (Redis persistence), D-09 (frozen image behind one endpoint variable), secrets never logged.

- **Acceptance:** `docker compose up` leaves all infra healthy; `/metrics` returns exposition text; a missing required setting fails at import naming the field.
- **Testing:** a settings test per required field; a redaction test asserting `KALSHI-ACCESS-SIGNATURE` never appears in logs.
- **Failure scenarios:** Redis started on default policies (silent stream loss); blob storage unreachable at startup; a secret leaked through a `Settings` repr.
- **Done when:** a service starts, logs JSON, serves metrics, and `docker compose up` is the documented dev path.

---

**Phase 3 — Canonical contracts, validators, and the ADR set** — owner `architect` + `backend`
- **Objective:** one typed vocabulary shared by the venue adapters and the pure pricing module, with the invariants that catch venue quirks at the edge.
- **Tasks:** Pydantic v2 models for `MarketVersion`, `Outcome`, `BookLevel`, `BookView`, `BookDelta`, `Trade`, `Resolution`, `FeeSpec`, `MatchEvidence`, `EdgeLadder`, `PaperFill`; enums for `status`, `reason_code`, `comparator`, `group_role`, `qty_basis`; validators for price range, tick alignment, missing side to `None`, crossed flag, `qty_basis` agreement, `rung is None <=> NOT_COMPUTED`; ADRs 0001–0007.
- **Files:** `src/pme/contracts/*.py`, `docs/adr/0001..0007`, `tests/contracts/`.
- **Depends on:** P2.
- **Decisions:** D-02, D-06, D-09. The contract layer flags an observed state, it never raises inside a delta handler.

- **Acceptance:** property tests pass on generated books; an absent side yields `best_bid=None, status=INCOMPLETE`, never `0`; a crossed book is flagged and accepted.
- **Testing:** hypothesis property suite plus one regression fixture per venue quirk (bids only, best last, JSON-string arrays, `69` sentinel).
- **Failure scenarios:** validators too strict and rejecting real payloads; a validator throwing inside the delta path and killing capture.
- **Done when:** every later module imports types from `pme.contracts` only, and the quirk fixtures pass.

---

**Phase 4 — Postgres schema v1, Alembic, partition maintenance** — owner `database`
- **Objective:** the persistence model, migratable and prunable.
- **Tasks:** Alembic with autogenerate for plain tables and hand-written scripts for partition DDL; tables for `market`, `market_version` (SCD2 with `tstzrange` plus exclusion constraint), `outcome`, `venue_series`, `venue_event`, `raw_segment`, `book_head`, `book_snapshot_index`, `trade`, `resolution`, `idempotency_key`, `pipeline_check`; monthly partitions; the index set; a `partition_maintenance` function creating next month, dropping past retention, and running `ANALYZE` on parents.
- **Files:** `alembic/versions/0001_initial.py`, `alembic/versions/0002_bulk_tables.py`, `src/pme/store/{schema.py,partitions.py}`, `tests/store/test_migrations.py`.
- **Depends on:** P3.
- **Decisions:** D-03, D-10.

- **Acceptance:** `alembic upgrade head` twice is a no-op; `EXPLAIN` on a window query touches exactly one partition; the exclusion constraint rejects overlapping versions.
- **Testing:** up/down/re-up; pruning asserted from `EXPLAIN (FORMAT JSON)`; overlap rejection.
- **Failure scenarios:** a unique key omitting the partition key (uncreatable on a partitioned table); autovacuum left to analyze parents; a parent `ALTER` locking a large partition set during capture.
- **Done when:** a fresh database builds from migrations alone and the maintenance op is idempotent.

---

**Phase 5 — Bronze writer** — owner `backend`
- **Objective:** immutable, replayable raw capture in the object store, with one pointer row per flushed file.
- **Tasks:** S3 client over `S3_ENDPOINT_URL` with path-style addressing; write-once layout `bronze/venue=.../channel=.../dt=.../hour=.../epoch=.../part-{uuid}.parquet`; buffering with size and time rotation; sha256 as the idempotency key; one `raw_segment` row per file; bounded local disk spill for object-store outages; request headers stripped before persistence.
- **Files:** `src/pme/bronze/{writer.py,layout.py,segment.py}`, `src/pme/store/raw_segment.py`, `tests/bronze/`.
- **Depends on:** P4.
- **Decisions:** D-03. Bronze is the only irreplaceable artifact, so it blocks and retries rather than dropping.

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

- **Acceptance:** keyset paging walks past offset 2000; a GET to a batch endpoint returns 400 and is never retried; a `v1` and a `v2` fixture both resolve to token ids; `proposed_price: 69` parses to `None`.
- **Testing:** a fixture per documented quirk; a keyset walk with an injected terminal page; a POST-batch shape test.
- **Failure scenarios:** a 400 on a batch read retried as transient; `clobTokenIds` parsed as an array yielding characters; the appended "now" point corrupting a series.
- **Done when:** a market, an event, a book, a price history and a resolution all parse offline from fixtures.

---

**Phase 8 — REST ingestion, idempotency, cursor checkpoints** — owner `backend` — **Milestone M2**
- **Objective:** repeatable discovery and snapshot ingestion for both venues.
- **Tasks:** asyncio pollers for markets, events, series and current books; raw payload to bronze then `raw_segment`; an `idempotency_key` per (venue, endpoint, page fingerprint); cursor checkpoints so a killed run resumes; a `pipeline_check` run row with counts and a completeness ratio; batch book fetches (Kalshi 100 tickers, Polymarket POST `/books`) instead of per-market calls.
- **Files:** `src/pme/ingest/{kalshi_rest.py,polymarket_rest.py,checkpoint.py}`, `src/pme/store/{idempotency.py,pipeline_check.py}`, `tests/ingest/`.
- **Depends on:** P6, P7.
- **Decisions:** D-04 (completeness is recorded, never assumed), D-08.

- **Acceptance:** two identical discovery runs write zero duplicate `raw_segment` rows; a `SIGKILL` mid-pagination resumes from its checkpoint; the completeness ratio is recorded per run.
- **Testing:** double-run idempotency; checkpoint resume; a rate-budget test asserting the limiter is the binding constraint, not the server.
- **Failure scenarios:** resuming from a cursor the venue no longer honours (fingerprint mismatch, restart and record a gap); a partial market set stored as complete.
- **Done when:** `raw_segment` and `pipeline_check` show a complete, repeatable discovery run for both venues.

---

**Phase 9 — Identity resolution** — owner `backend`
- **Objective:** one canonical identity graph across both venues' identifier chains.
- **Tasks:** resolve series to event to market to version to outcome; version-dependent token extraction (`v1` `clobTokenIds`, `v2` `positionIds`); capture `conditionId`, `questionID`, `negRiskMarketID`, `negRiskRequestID`; negRisk membership from `negRisk`, `groupItemTitle` and event `enableNegRisk`/`negRiskAugmented`; Kalshi MECNET grouping from `mutually_exclusive`/`collateral_return_type`; `group_role`; detection of combos and scalar markets.
- **Files:** `src/pme/identity/{resolver.py,polymarket.py,kalshi.py,groups.py}`, `src/pme/store/{market.py,outcome.py}`, `tests/identity/`.
- **Depends on:** P8.
- **Decisions:** D-05. `group_role` and `group_cardinality` are matcher inputs, so they are resolved here.

- **Acceptance:** 200 sampled active markets per venue resolve to at least one outcome pair or land in a typed unresolved reason; both version fixtures pass; a negRisk event's member count equals its group cardinality.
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

- **Acceptance:** every active market normalizes or lands in DLQ with a reason; a corrupted fixture lands in DLQ with a replayable pointer and no partial row; a renamed field appears in the `contract_probe` report.
- **Testing:** a poison-record fixture per venue; replay-after-fix; clause-hash stability; a drift probe against a mutated schema.
- **Failure scenarios:** a validator that half-writes a row before failing; DLQ growth nobody replays; drift detected but not surfaced.
- **Done when:** silver tables carry real markets from both venues and the DLQ is empty or explained.

---

**Phase 11 — Vertical slice: REST-only ladder on 20 hand-matched pairs** — owner `architect` + `backend`
- **Objective:** answer the question that decides the project: after fees, does a matched pair hold a positive edge for more than ten minutes?
- **Tasks:** hand-match 20 pairs by eye, recorded in YAML with the reason; a throwaway `fees_v0.py` with both documented formulas; compute L0–L3 from REST snapshots at a 60 s cadence for a day; write results to a scratch table; a one-page findings note.
- **Files:** `scratch/pairs_v0.yaml`, `src/pme/pricing/fees_v0.py` (deleted at P20), `scratch/ladder_probe.py`, `docs/findings/vertical-slice.md`.
- **Depends on:** P10.
- **Decisions:** D-06 with no shortcuts. Throwaway code is allowed to be ugly; it is deleted.

- **Acceptance:** the probe runs unattended for a day; every ladder row is a number or a reason code; the note states whether any pair held a positive L3 and for how long.
- **Testing:** only the probe's own assertions. This phase is a measurement, not a deliverable.
- **Failure scenarios:** hand-matched pairs turn out not to be equivalent (the likeliest outcome, and itself a finding); REST caching makes edges look better than they are.
- **Done when:** `docs/findings/vertical-slice.md` answers the kill criterion and says either "proceed" or "re-scope to theoretical mispricing only". Deleting the slice code is part of the phase.

---

**Phase 12 — Kalshi WebSocket capture** — owner `backend`
- **Objective:** continuous, gap-detected order-book capture over a signed handshake.
- **Tasks:** handshake re-signed per attempt; subscribe by `market_ticker` never `market_id`; snapshot then delta with per-`sid` contiguous `seq`; gap triggers a snapshot, a second gap a resubscribe; empty side keys treated as absent; signed `delta_fp` application; `(conn_epoch, seq)` ordering with `clock` stored but never keyed; a two-miss Ping watchdog; configurable conflation; every frame to bronze, canonical deltas to Redis, keyframe every 60 s.
- **Files:** `src/pme/ingest/kalshi_ws.py`, `src/pme/venues/kalshi/{ws.py,decode.py}`, `tests/venues/kalshi/test_ws_replay.py`.
- **Depends on:** P11.
- **Decisions:** D-04, D-07, D-08.

- **Acceptance:** a 10-minute session shows zero unexplained gaps and records `max_gap_ms`; a killed socket recovers within one backoff cycle; a replayed capture produces identical book state.
- **Testing:** recorded-session replay; gap injection; empty-side snapshot fixture; a clock-regression fixture that must not raise.
- **Failure scenarios:** a 401 from clock skew misdiagnosed as bad credentials; a `market_id`-only subscribe receiving nothing; clock regression breaking an ordering assertion.
- **Done when:** 24 h of Kalshi bronze exists with a documented maximum inter-frame gap.

---

**Phase 13 — Polymarket WebSocket capture** — owner `backend`
- **Objective:** the equivalent capture path, including its array-wrapped frames.
- **Tasks:** connect to `/ws/market` and subscribe by `assets_ids`; a parser accepting dict or list from frame 1; `book` as an authoritative replacement keyed by `hash`; `price_change` applying `size` as the new aggregate (0 removes the level); hash mismatch to `HASH_MISMATCH` awaiting a fresh `book`; PING every 10 s with a PONG watchdog; reconnect with full jitter; bronze, Redis, keyframe.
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
- **Tasks:** `BookState` per market applying snapshots and deltas; complement derivation so both sides expose bids and asks; best-first ordering; the `LIVE/RESYNCING/INCOMPLETE/STALE/CLOSED` machine; age from receive time; crossed-book flagging without rejection; depth arrays for the walk; a determinism rig replaying a capture twice and hashing the state sequence.
- **Files:** `src/pme/book/{state.py,apply.py,view.py,staleness.py}`, `tests/book/`, `tests/determinism/`.
- **Depends on:** P12, P13.
- **Decisions:** D-06, D-07. Book state never touches Postgres or S3, so a database stall cannot stop delta application.

- **Acceptance:** property tests pass; two replays of one capture yield identical hashes; every status transition is reachable in tests.
- **Testing:** hypothesis suite; gap injection; out-of-order delta; crossed book; the stale transition at threshold.
- **Failure scenarios:** an assertion throwing inside the delta handler and killing capture; deriving asks from the wrong side; treating a venue-held quiet book as fresh.
- **Done when:** a `BookView` for every subscribed market is reproducible from bronze alone.

---

**Phase 15 — Redis bus, keyframes, lag gauges, DLQ replay** — owner `backend`
- **Objective:** a bus whose worst failure is added latency.
- **Tasks:** stream publisher and consumer with consumer groups; `XADD` with `MAXLEN ~` and `XTRIM ... ACKED`; periodic `XAUTOCLAIM`; keyframe entries every 60 s; `XPENDING` age and `XINFO GROUPS` lag as gauges updated by a task in the owning process; a bounded local ring in capture for a Redis outage; the phase-10 DLQ replay wired into the same runner.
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
- **Tasks:** a silver Parquet writer for depth-walked snapshots (ts-sorted, one file per market-hour); `book_head` upsert of the latest view; `book_snapshot_index` pointer rows with hash and top of book; retention per table and prefix; a compaction job for small files; a DuckDB/Polars read path proving a clip walk over a historical hour.
- **Files:** `src/pme/store/{book_head.py,book_index.py}`, `src/pme/bronze/silver.py`, `tests/store/test_depth_lake.py`.
- **Depends on:** P15.
- **Decisions:** D-03, D-09 (DuckDB for lake SQL, Polars for compute with `maintain_order=True`).

- **Acceptance:** a historical clip walk returns the same VWAP as the live walk of the same book; `book_head` holds one row per market; a 30-day retention drop removes whole prefixes in minutes.
- **Testing:** live-versus-lake VWAP equality; compaction assertion; retention idempotency.
- **Failure scenarios:** small-file explosion slowing lake scans; `book_head` left `LIVE` after a crash; Parquet written out of ts order, defeating pushdown.
- **Done when:** depth for a captured day is queryable from S3 alone with Postgres holding only pointers.

---

**Phase 17 — `market_version` SCD2 and rule-amendment detection** — owner `database`
- **Objective:** a verified match cannot silently become a different claim.
- **Tasks:** close-and-insert version rows on any change to rules, description, deadline, tick or status; `clause_hash` over normalized clauses; an amendment detector; on change: demote `match_decision` to `STALE`, emit `opportunity_event(RULE_AMENDMENT)`, set affected ladders to `RULE_AMENDED`; keep the clause diff (max 20 lines) for the dashboard; a staleness sweep for pairs whose legs closed.
- **Files:** `src/pme/store/market_version.py`, `src/pme/identity/amendments.py`, `tests/identity/test_amendments.py`.
- **Depends on:** P16.
- **Decisions:** D-05, R3. Version rows are append-only; a change is a new version, never an update.

- **Acceptance:** editing a rules string creates a version, demotes the decision, and closes the opportunity with the right event; unrelated field changes create no version.
- **Testing:** an amendment fixture per venue; an idempotent no-change poll; the exclusion constraint rejecting overlap.
- **Failure scenarios:** a venue re-serializing identical rules with whitespace differences causing churn (normalize before hashing); a demotion that misses open opportunities.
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
- **Tasks:** Postgres SQL views for market and opportunity summaries; DuckDB views over the lake for backtest-shaped reads; gold models as versioned SQL files applied by a Dagster op; settlement reconciliation comparing venue resolution state to stored `resolution`; a `pipeline_check` lineage row naming the inputs of every gold refresh; ADR 0007 recording the dbt decision and its revisit trigger.
- **Files:** `sql/gold/*.sql`, `src/pme/orchestration/gold.py`, `src/pme/store/reconcile.py`, `docs/adr/0007-no-dbt-on-critical-path.md`.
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
- **Files:** `src/pme/pricing/{fees.py,settlement.py,registry.py}`, `sql/seed/fee_spec.sql`, `tests/pricing/test_fees.py`.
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
- **Files:** `src/pme/matcher/{clauses.py,gates.py,evidence.py,tier.py,pairs.py}`, `tests/matcher/`.
- **Depends on:** P17, P20.
- **Decisions:** D-05. No LLM or embedding in the gate path.

- **Acceptance:** zero hard-gate false positives on the labelled subset; every gate has a failing fixture; a structural negRisk pair is generated without text similarity.
- **Testing:** adversarial fixtures for all eight failure rows; gate-by-gate isolation; `GE` versus `GT` cases.
- **Failure scenarios:** a comparator inferred from prose; a date tolerance wide enough to match two different claims; a proxied source passing H4.
- **Done when:** `market_link` and `match_evidence` hold pairs a human agrees with and every AUTO has all gates true.

---

**Phase 22 — Candidate discovery, tiers, human verification** — owner `backend` + `frontend` — **Milestone M4**
- **Objective:** find candidates cheaply, then let a human authorise them on the record.
- **Tasks:** candidate generation from normalized-clause fingerprints (subject, threshold, date bucket) before any similarity approach; a review queue with server-side filtering; `match_decision` with `verifier_id`, timestamp, reason codes and an append-only audit trail; reject-reason presets that feed future rules; a bulk action endpoint; a CLI path so verification works before the dashboard exists.
- **Files:** `src/pme/matcher/{candidates.py,queue.py}`, `src/pme/store/match_decision.py`, `src/pme/api/routes/matches.py`, `tests/matcher/test_queue.py`.
- **Depends on:** P21.
- **Decisions:** D-05. A reject without a reason is refused. Embeddings wait until the golden set shows recall is short, and adding them needs an ADR.

- **Acceptance:** 50 candidates can be triaged with every decision auditable; an AUTO pair needs no human; a REVIEW pair cannot reach the ladder as AUTO.
- **Testing:** audit immutability; queue pagination; reject-without-reason rejection; an auth test on the verification endpoint.
- **Failure scenarios:** verification stored without identity; a bulk action touching unselected rows; an embedding added for recall without a golden-set justification.
- **Done when:** verified pairs exist with a human's identity and timestamp, visibly separate from unverified ones.

---

**Phase 23 — Golden-set matcher evaluation and drift alarms** — owner `qa`
- **Objective:** know the matcher's precision and recall, and notice when they move.
- **Tasks:** a 150-pair labelled golden set spanning both venues, both structures and the adversarial cases; precision and recall scripts; a CI gate on AUTO precision; a drift alarm comparing current scorer output to the golden set on every rule change; a review of reject reasons for rule candidates.
- **Files:** `tests/matcher/golden/pairs.yaml`, `tests/matcher/test_golden.py`, `src/pme/matcher/evaluate.py`, `docs/findings/matcher-eval.md`.
- **Depends on:** P22.
- **Decisions:** D-05. A rule change that lowers AUTO precision below 1.0 does not ship.

- **Acceptance:** precision 1.0 on AUTO; recall on REVIEW candidates measured and reported.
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
- **Tasks:** a pure `pricing.ladder(pair, view_a, view_b, clip, fee_spec_set, now_ms)`; a best-first VWAP walk with `qty_basis` conversion at the leg adapter; rungs L0–L4; the `fill_risk` term; settlement haircut; a reason code on every refusal path; `edge_ladder` persistence with snapshot ids and ages; a rung monotonicity assertion.
- **Files:** `src/pme/pricing/{ladder.py,depth.py,risk.py}`, `src/pme/store/edge_ladder.py`, `tests/pricing/test_ladder.py`.
- **Depends on:** P16, P20, P21.
- **Decisions:** D-02, D-06, D-07. The depth walk is the impact model; no extra tick.

- **Acceptance:** worked examples A–C reproduce; every reason code has a test; rungs are monotone non-increasing; a stale leg yields `NOT_COMPUTED/STALE_BOOK`.
- **Testing:** a monotonicity property test; table-driven reason-code tests; a clip slightly above depth giving `CLIP_EXCEEDS_DEPTH`; a `qty_basis` mismatch failing validation.
- **Failure scenarios:** double-counting impact (tick plus walk); extrapolating past displayed depth; a cost marked known while its fee version is missing.
- **Done when:** one ladder row per (pair, direction, clip, snapshot pair) exists and no number lacks a rung status.

---

**Phase 26 — Opportunity lifecycle and risk gates** — owner `backend`
- **Objective:** an edge that appears, decays and disappears is a state machine, not a row.
- **Tasks:** states `detected`, `qualified`, `decayed`, `invalidated`, `expired`; gates for tier, staleness, skew, crossed, closed, split risk, clock regression and maintenance; `opportunity_event` transitions with reasons; dedupe so one edge does not create one row per tick; a decay rule when L4 falls below a configurable floor.
- **Files:** `src/pme/opportunity/{lifecycle.py,gates.py}`, `src/pme/store/opportunity.py`, `tests/opportunity/`.
- **Depends on:** P25.
- **Decisions:** D-06, D-07. Transitions are append-only and every state change names a reason.

- **Acceptance:** a book going stale closes the opportunity with the right event; a re-appearing edge opens a new opportunity rather than reopening the old one; transitions are a total function over the gate set.
- **Testing:** a state-machine property test over all gate combinations; dedupe; decay.
- **Failure scenarios:** an opportunity that never expires because it is upserted forever; two directions of one pair merged.
- **Done when:** the opportunity table reflects the observed life of an edge, with reasons, and no row is stuck.

---

**Phase 27 — Historical analytics and backtesting** — owner `backend` + `qa` — **Milestone M6**
- **Objective:** ask "would this have worked" without lookahead.
- **Tasks:** point-in-time replay over captured lake snapshots with the query bound asserted against the decision timestamp; a small custom event loop (not vectorbt or backtrader) with the fill model as explicit testable functions; `maintain_order=True` everywhere; discrepancy history and convergence analysis (how long an edge persisted and whether it decayed unaided); strategy metrics (hit rate, decay time, edge capture ratio, capacity at clip); `backtest_run` persistence and byte-identical determinism.
- **Files:** `src/pme/backtest/{replay.py,fill_model.py,metrics.py,runner.py}`, `tests/backtest/`, `docs/findings/backtest.md`.
- **Depends on:** P26.
- **Decisions:** R1 (pre-capture windows are labelled theoretical-only), D-09.

- **Acceptance:** two runs over one window are byte-identical; a lookahead query fails its assertion; a run over a capture window reproduces the ladders stored live.
- **Testing:** determinism hash; lookahead assertion; fill-model units; a window containing a data gap.
- **Failure scenarios:** silent lookahead from joining a later snapshot (the classic); row-order nondeterminism from Polars streaming; a strategy metric reported on a window with no depth.
- **Done when:** a backtest reproduces from a run id and every metric names its input window.

---

**Phase 28 — Paper trading** — owner `backend` — **Milestone M8**
- **Objective:** simulated execution with honest fills and recorded failures.
- **Tasks:** order intent to fill simulation against the snapshot at decision time; legs walked with the same depth function as the ladder; fees from the same `fee_spec_version`; partial fills when depth is short; a conservative fill rule (nothing beyond displayed depth, no price that was never displayed); positions plus realized and unrealized P&L in integer micros; rejected fills recorded with `reject_reason` and both quantities; a run-level P&L report.
- **Files:** `src/pme/backtest/{paper.py,positions.py,pnl.py}`, `src/pme/store/paper_fill.py`, `tests/backtest/test_paper.py`.
- **Depends on:** P27.
- **Decisions:** D-06, D-07. A rejected fill is a first-class record, not an exception.

- **Acceptance:** a fill never exceeds displayed depth; fees match the ladder's version; P&L reconciles to the fill log to the micro; a rejected fill shows both quantities.
- **Testing:** partial fill; the reject-reason set; P&L reconciliation; a fee-version mismatch refusal.
- **Failure scenarios:** optimistic fills assuming liquidity nobody saw; float accumulation in P&L; a split settlement silently paying 0.5 without recording it.
- **Done when:** a paper run over a captured day produces fills, rejections and P&L that reconcile.

---

**Phase 29 — Read API** — owner `backend` + `frontend`
- **Objective:** serve stored numbers with their provenance, never recompute.
- **Tasks:** FastAPI with `app.mount("/metrics", ...)`; routes `/opportunities`, `/opportunities/{id}`, `/matches/review`, `/pipeline`, `/markets`, `/backtests`; response models carrying snapshot ids, per-leg ages, skew, fee `spec_version`, `reason_code`, verifier identity and mode (`LIVE`/`DELAYED`/`REPLAY`/`BACKFILL`); keyset pagination; static-token auth; 503 with a pipeline banner rather than stale numbers; a committed OpenAPI snapshot as a contract fixture.
- **Files:** `src/pme/api/{app.py,deps.py,errors.py,schemas.py}`, `src/pme/api/routes/*.py`, `tests/api/`.
- **Depends on:** P26, P28.
- **Decisions:** D-06, D-07. `api` may not import `pricing`: a handler that could compute an edge would diverge from the backtest.

- **Acceptance:** the OpenAPI snapshot matches the dashboard's required field list; a stale book returns 200 with `NOT_COMPUTED` and a reason; no route recomputes an edge (import-linter plus a review rule).
- **Testing:** contract test against the field list; auth; pagination; the 503 path.
- **Failure scenarios:** an endpoint recomputing "to help" the UI; ages computed at request time instead of from the snapshot; unbounded list responses.
- **Done when:** every number the dashboard shows traces to a stored row and a snapshot id.

---

**Phase 30 — Dashboard and hardening pass** — owner `frontend` + `devops` + `qa` — **Milestone M7**
- **Objective:** an instrument a cautious operator trusts, plus the operational evidence that it holds.
- **Tasks:** four routes with the edge ladder as a real table, `UNQUANTIFIED` rows bound to `reason_code`, ages inline in monospace cells, a skew column, a mode chip as text, a gate list with `PASS`/`FAIL`, a provenance line, a keyboard queue with undo and reject reasons, and refusal to compute on stale books; a token set with tabular numerals and one accent; TanStack Table, no component library. Hardening: a 5 rps load test; chaos drills (WS kill, trim with a lagging consumer, PG failover, clock regression, 429 storm); a security review of both trust boundaries; a restore drill; runbooks per alert; an ADR index.
- **Files:** `web/app/{opportunities,[id],matches,pipeline}/page.tsx`, `web/components/{EdgeLadder,LegPanel,GateList,ProvenanceLine,ModeChip,NumCell}.tsx`, `web/lib/api.ts`, `docs/runbooks/*.md`, `tests/load/*.py`.
- **Depends on:** P29.
- **Decisions:** D-06, D-07. Rules render as text, never HTML. No charts in this phase. A number without a timestamp is a bug.

- **Acceptance:** four routes render against the live API; a stale book shows `NOT COMPUTED` plus its blocking reason; the queue accepts and rejects with undo and a reason; grayscale and forced-colors pass; every chaos drill meets its abort condition.
- **Testing:** component tests for ladder states (computed, `UNQUANTIFIED`, `n/a`, depth-limited); focus order, 24 px targets and tabular numerals; a Playwright smoke per route; the chaos suite.
- **Failure scenarios:** a plausible number rendered from stale inputs, which is the one failure that destroys trust; colour-only status encoding; charts added before correctness.
- **Done when:** an operator can triage the queue, read a ladder, and see why a number is missing, and the chaos drills are green.

## Dependencies

Critical path: `P3 → P4 → P5 → P6/P7 → P8 → P9 → P10 → P11 → P12/P13 → P14 → P25 → P26 → P29 → P30`.

```text
P1 ─ P2 ─ P3 ─ P4 ─ P5 ─┬─ P6 ─┬─ P8 ─ P9 ─ P10 ─ P11 ─ P12 ─┬─ P14 ─ P15 ─ P16 ─┬─ P20 ─┐
                        └─ P7 ─┘                          └─ P13 ─┘               │        │
                        P14 ─ P17 ─────────────────────────────────┐             │        │
                        P15 ─ P18 ─ P19 ────────────────────────────┴─────────────┘        │
                        P17 + P20 ─ P21 ─ P22 ─ P23                              P16 + P20 + P21
                        P18 ─ P24                                                        │
                                                                        P25 ─ P26 ─┬─ P27 ─ P28 ─┐
                                                                                    └─ P29 ──────┴─ P30
```

Soft edges, reorderable without breaking anything: P19 before or after P21; P23 anywhere after P22; P24 anywhere after P18; the analytics half of P27 can follow P30.

Deferrable: P24, the analytics half of P27, and the hardening drills in P30. Not deferrable: P12–P16, because history only accrues once capture runs and neither venue can backfill depth.

Parallel workstreams once P16 lands: backend on P20 and P25, database on P19 and P24, devops on P18, frontend starting the P22 queue UI against a stub API before P29 is final.

## Done

- Research finished and re-verified: Kalshi REST and WS surfaces, order-book encoding, pagination traps, settlement fields and fees; Polymarket Gamma, CLOB and Data surfaces, the identifier chain, WS framing, history limits, fees and resolution; data-stack fit for Dagster, dbt, Polars, Redis Streams, Postgres, object storage and Prometheus.
- Orchestrator re-ran five live probes to confirm the load-bearing claims: Kalshi markets, order book with `depth=3`, candlesticks; Gamma market object; CLOB book ordering.
- The three findings that changed the plan are recorded in D-09: dbt is not on the critical path, MinIO is frozen behind one endpoint variable, Polars is not a stream processor.
- Decisions D-01 to D-10 written with evidence, including the reversible dbt override.
- Data model, matching hard gates, the five-rung ladder with worked examples verified by exact integer arithmetic, the reason-code set, the risk register, the SLOs and the 30-phase roadmap with dependencies and milestones.
- Dashboard direction settled: four routes, edge ladder, `UNQUANTIFIED` rows, staleness refusal, dense monospace numerals.

## Remaining

1. Execution starts at P1. P11 is the first decision point and needs only P1–P10.
2. Two probes before P20 and P25, neither blocking design: whether Polymarket `price_change` frames carry a `hash` (affects gap detection), and whether Kalshi documents the fee rebate-alignment step (affects `fee_spec` parity).
3. Confirm the operator's cents-versus-percent preference before P30 locks the formatting table.
4. Confirm the depth retention window (proposed: full lake, 90 days for `book_snapshot_index`) before P16 ships its drop policy.
5. Decide whether one static token is enough for verification or two named verifiers are needed before P22; two verifiers change the audit table, not the gate logic.

## Blockers

None for planning. Three decisions are needed from the user before the phase that depends on them.

| Item | Blocks | Options |
|---|---|---|
| dbt: accept the deferral in D-09, or require a v1 `dbt-postgres` project | P19 | Accept the deferral (recommended: dbt v2 has no Postgres adapter and the layer is redundant here), or add a narrow v1 project for gold SQL only |
| Book-capture start date | P12 | Start now so executable-arbitrage history begins accruing (recommended), or wait for verified matching and leave history permanently short |
| Depth retention | P16 | Full lake indefinitely (recommended at this volume), or a 90-day lake with summaries kept |
