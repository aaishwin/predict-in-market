# predict-in-market

A cross-venue prediction-market mispricing engine. It ingests Kalshi and Polymarket
market data, matches equivalent markets across the two venues, and reports an edge
ladder from theoretical probability deviation down to executable edge after fees,
depth and settlement risk. Read-only: it never places an order.

**State: Phases 1-10 are implemented.** The scaffold, module boundaries, typed settings,
JSON logs, metrics, probes, the local stack, alerts and the restore drill exist and run in
CI. So do contracts, schema, migrations, the bronze writer with spill, both venue adapters,
the REST pollers with cursor checkpoints, and identity resolution, which fills
`venue_series`, `venue_event`, `market` and `outcome` on a complete cycle.

Silver normalization populates `market_version` from bronze and quarantines a refused
record in `dead_letter`. Matching, pricing, backtest and read routes are not built yet.

## Development

Run these in order, on a host with `uv` and a container runtime (Docker Desktop, or
Podman with the compose plugin):

```bash
docker compose up -d --wait    # exits 0 only when all four services are healthy
uv sync
uv run alembic upgrade head            # POSTGRES_DSN in the environment
uv run python -m pme.store.partitions  # today's and tomorrow's partitions
uv run python -m pme.api       # uvicorn on 127.0.0.1:8000, JSON logs
uv run pytest
uv run lint-imports
uv run mypy src
uv run ruff check .
```

`uv run pytest` passes with no containers running: the integration tests skip when
Postgres and Redis are unreachable.

`alembic upgrade head` and the partition step are both part of a deploy, not optional
follow-ups: the four `dt`-partitioned parents start childless, and an `INSERT` with no
partition fails with "no partition of relation … found for row". The partition step
creates today's and tomorrow's, so it needs to run at least daily (see the cron line in
`deploy/backup.md`).

`uv run python -m pme.api` refuses to start until the five fail-closed settings and
`API_STATIC_TOKEN` are set. `.env.example` lists every setting; copy it to `.env` and
fill in the blanks. The process serves `/metrics`, `/healthz` and `/readyz`. On a Linux
host whose Prometheus scrapes from the compose stack, run it with
`API_BIND_HOST=0.0.0.0`; the default binds loopback only.

Four checks need containers, so they only run in CI: `docker compose up -d --wait`,
`promtool check rules deploy/alerts.yml`, `deploy/restore_drill.sh`, and the whole
workflow in `.github/workflows/ci.yml`.

Backup and restore: `deploy/backup.md` states the RPO, the schedule, the destination
and the retention; `docs/runbooks/restore.md` is the operator runbook and the drill.

## Start here

| Path | What it is |
|---|---|
| `plans/task-architect-prediction-market-mispricing-engi-plan.md` | The full design and the 30-phase implementation plan. Decisions D-01…D-10, the data model, the pricing ladder, the risk register, and every phase's acceptance check. |
| `tests/venues/kalshi/fixtures/` and `tests/venues/polymarket/fixtures/` | Captured venue payloads with their provenance. |
| `tests/normalize/fixtures/` | The recorded top-500 market captures, poison and per-reason dead-letter fixtures, and the pinned OpenAPI manifests for the contract probe. |
| `docker-compose.yml` and `deploy/` | The local stack: Postgres 17 with pgBackRest, Redis 8, SeaweedFS, Prometheus, and the backup and restore scripts. |

## Where to begin

Phase 11 is the decision point and needs only P1, P2 and P3. It answers "after fees,
does any matched pair hold a positive edge for more than ten minutes?" with a
pre-registered rule. Build it first; the streaming pipeline is only worth building if
it says PROCEED.

Phases 1 through 10 are done: contracts, migrations, the bronze writer, both venue
adapters, the REST pollers, identity resolution and silver normalization exist.
`uv run python -m pme.normalize.runner run` fills `market_version` from the bronze
discovery frames and quarantines refused records in `dead_letter`;
`docs/runbooks/ingest.md` covers the pollers and the runner. Phase 11 is next.

## Open decisions before execution

Three answers change the plan, and each is listed in the plan's Blockers section: the
dbt deferral, the depth-retention window, and whether verification needs one static
token or two named verifiers. The last one changes the audit table, so it is needed
before Phase 29 freezes the API.

## Conventions

- Money is integer micros. Never float. `price_micros` is 0…1_000_000.
- Every quantity carries a `qty_basis`: contract, share, or notional_micros.
- A rung is a number or `NOT_COMPUTED` with a reason. An unknown cost is never zero.
- A number without a timestamp is a bug.

## Deviations from the design plan

- Dev object store is SeaweedFS 4.56, not MinIO (D-09 records MinIO as source-only) and
  not Garage (no object versioning or Object Lock, which anchor line 442 requires). The
  plain S3 API behind `S3_ENDPOINT_URL` keeps the swap open.

- `/metrics` is a plain FastAPI route over `generate_latest()`, not `app.mount` (anchor
  lines 432 and 523) and not `app.add_route`: `add_route("/metrics", make_asgi_app())`
  raises `TypeError: ... missing 2 required positional arguments: 'receive' and 'send'`
  at request time on prometheus-client 0.26.0, and `mount` answers 307 to `/metrics/`,
  which a scraper configured with `metrics_path: /metrics` should not have to follow.

- Python floor is 3.11 and `.python-version` pins 3.11, so the claimed floor is the
  interpreter that runs.

- Redis publishes on loopback (`127.0.0.1:6379`) although plan task 8 asked for no
  published port: the engine runs on the host in the documented dev path.

- Anchor line 535 says "Four" fail-closed settings and then lists five, once line 530
  fixes Polymarket conflation at 0. Five are implemented. `API_STATIC_TOKEN` is required
  as well, because it is the only barrier on the read routes (anchor line 438) and an
  empty default would ship an open API.

- Infrastructure acceptance runs in CI, not on a developer host: `docker` and `promtool`
  are absent here, so compose health, `promtool check rules` and the restore drill are
  proven by the `infra` job in `.github/workflows/ci.yml`.

- `pricing` arithmetic purity (no `float`, no `Fraction` for fee division, per D-02) is
  not expressible in import-linter. It is an AST scan in
  `tests/architecture/test_no_float_in_money_paths.py`, which covers
  `src/pme/contracts/**` and `src/pme/pricing/**`.

- `hypothesis` joined the `test` dependency group for Phase 3's property suites (anchor
  line 566). It is the only dependency Phase 3 added.

- `claim_hash` lives in `pme.contracts.market`, not in `pme.store`, which is where
  Phase 17's file list puts it. `pme.normalize` (phase 10) must hash a claim without
  importing `store`, and `store` is a sibling of `venues` in the layer contract. Phase 17
  keeps the SCD2 semantics and calls this function.

- `QtyBasis` is declared twice: `pme.contracts.enums.QtyBasis` is canonical and
  `pme.platform.settings.QtyBasis` keeps its own `Literal`, because the layer contract
  makes `contracts` and `platform` independent siblings that may not import each other.
  `tests/contracts/test_enums.py` asserts the two declarations agree in both directions.

- Kalshi fixtures under `tests/contracts/fixtures/` are `kind: doc-derived` until Phase 6:
  no Kalshi capture exists in this repo, so each fixture encodes one anchor fact and says
  so in `_provenance.yaml`. Phase 6 and 7 replace them with recorded 200 bodies.

- The shipped Phase 2 code spelled the third basis `notional`; anchor lines 126 and 237
  spell it `notional_micros`. The anchor wins, so `settings.py`, `.env.example` and
  `README.md` were corrected with no behaviour change.

- The dev bronze bucket has no object lock or versioning enabled. SeaweedFS supports
  both, and anchor line 442 requires them on the bronze prefix; it is a bucket setting,
  so `deploy/backup.md` records the flag and the stack leaves it off.

- `deploy/alerts.yml` carries nine rules: the five SLOs and two gap alerts plan task 9
  and anchor line 430 name, plus the two bronze writer rules from Phase 5. The anchor's
  metric table also marks `contract_validation_failures_total`,
  `redis_stream_pending_age_seconds` and `http_429_total` as "panel + alert", so those
  three alert obligations wait for the phase that emits them.

- The freshness alert compares against the 5000 ms floor of `max(5 s, 3 x conflation)`.
  A Prometheus rule cannot read the application setting, so above 1666 ms of configured
  conflation the threshold has to be raised by hand; the rule says so inline.

- `import-linter` is a static analysis. `importlib.import_module` and `__import__`
  inside a lower layer pass every contract, which is stated in `.importlinter`.

- Plan task 2 names `tests/architecture/test_contract_covers_modules.py`. The module
  coverage assertion lives in `tests/architecture/test_import_contract.py` instead, so
  one file holds all three import-contract proofs.

- `API_BIND_HOST` is a setting the plan's setting list does not name. It was added
  because a container cannot reach a loopback-bound host process on Linux, so the
  documented scrape path cannot work without it. Default `127.0.0.1`, so nothing is
  exposed unless an operator asks.

- No `up == 0` alert was added for a dead scrape target, because the plan fixes the
  alert set at the five SLOs plus two gap alerts (nine rules once the two Phase 5
  bronze rules are counted). A dead target therefore shows on the Prometheus targets
  page and nowhere else; adding another rule is a plan change, not a config tweak.

- The restore drill drops its `restore_probe` table on success, so running it against
  the dev stack no longer leaves 5000 rows in `pme` and in every later backup.

- Plan task 1 puts `plan_window`'s create span at "oldest existing or now". The span now
  starts at the earliest of the two, so a hand-created child in the future can no longer
  push the start past today and leave the current partition missing.

- `BookView.age_basis` and `assemble_view` default to `VENUE`, and `book_head.age_basis`
  defaults to `'VENUE'` from revision 0003. D-07 says receive time is not an age, so the
  default must not be the basis that makes the freshness gate vacuous.

- The standards pass added five runtime dependencies the plan table rejected or deferred:
  `more-itertools`, `toolz`, `sortedcontainers`, `boltons` and `rapidfuzz`.
- `rapidfuzz` only suggests the nearest known status or version in refusal details;
  market matching stays exact-fingerprint and does not use fuzzy matching.

- Phase 10 emits `contract_validation_failures_total` and `dlq_depth` from the
  normalization runner process, which exits after each command. `deploy/prometheus.yml`
  scrapes only the API process, so neither series reaches Prometheus and the
  `DlqNotDraining` rule has no series to fire on yet. Read pending dead letters from the
  `dead_letter` table until the runner metrics are exported.
