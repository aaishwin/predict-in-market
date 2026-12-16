# Phase 10 — Silver normalization, validation, dead-letter

## Goal

Normalize raw bronze discovery payloads from both venues into `market_version` rows, quarantine failed records in a dead-letter table with a replayable payload, and report venue field drift. Done when the top 500 markets by 24 h volume normalize at 99% or better with `dlq_rate <= 0.02` per reason code, a corrupted fixture reaches the DLQ with no partial canonical row, and a renamed field appears in the `contract_probe` report.

## Decisions

**Layer and vocabulary**

- **D1 layer**: `pme.normalize` is its own import layer between `pme.ingest` and `pme.identity | pme.book | pme.bronze`. It may import `contracts`, `platform`, `venues`, `store` and `bronze`; only layers above may import it.

- **D2 reuse parsers**: the venue normalizers wrap the shipped `parse_market`. `normalize/validate.py` owns record-level checks and maps parser refusals into `DeadLetterReason`.

- **D3 enum**: new closed `DeadLetterReason` in `pme.contracts.normalize`. It sits in `contracts` because `store/schema.py` renders it into a CHECK and `store` is below `normalize`.

- **D3 values**: `PAGE_NOT_DECODABLE`, `MISSING_REQUIRED_FIELD`, `WRONG_FIELD_TYPE`, `UNSUPPORTED_MARKET_TYPE`, `UNKNOWN_TICK`, `UNKNOWN_STATUS`, `INVALID_CLAIM`, `IDENTITY_UNRESOLVED`.

- **D3 mapping**: `SCALAR_OR_COMBO`, `TICK_UNKNOWN` and `MARKET_CLOSED` map to their namesake; every other parser refusal, including the default `TICK_OFF_GRID`, maps to `INVALID_CLAIM`, with the parser detail preserved.

**Dead letter**

- **D4 DLQ store**: a `dead_letter` table plus a `dlq/` object prefix. The record's canonical JSON bytes are copied there before the row insert.

- **D4 why copy**: one bronze page holds many records and `(market_id, ts_recv_ms)` is not unique, so a bronze pointer alone cannot address one record for replay. The row keeps both pointers for provenance.

- **D4 keys**: UNIQUE `(venue, payload_sha256)` makes a re-refusal an idempotent update. The table is not partitioned: volume is at most 2% of discovery.

- **D5 transaction**: one transaction per record. A refusal never opens a canonical write, and a missing `market` row returns `IDENTITY_UNRESOLVED`, never an exception. `replayed_at IS NULL` is `dlq_depth`, matching `DlqNotDraining`.

- **D6 retry**: validation refusals are deterministic and never retried. Object-store and database failures retry via `platform.retry.RetryPolicy`; when the budget is spent the run exits non-zero and writes no DLQ row.

**Clauses and versions**

- **D7 clause hash**: `clause_normalizer` and `clause_hash` live in `pme.contracts.clauses`. P17's `identity/amendments.py` and P21's `matcher` need them and neither may import `normalize`.

- **D7 recipe**: NFKC, casefold, collapse whitespace runs, strip, in that order, because case folding does not preserve normalization forms. `clause_hash` is `v1:<sha256(version + "\x00" + normalized)>`.

- **D7 scope**: P10 leaves the shipped `claim_hash` v2 untouched; P17 re-versions it onto `clause_normalizer`. Structured clause parsing stays in P21. `normalize/clauses.py` extracts clause text and delegates the hash.

- **D8 version writer**: `market_version` gains `clause_hash`. `write_market_version` closes and inserts when `claim_hash` differs, is a no-op when it matches, and keys `valid` on the frame's `ts_recv_ms`.

- **D8 why now**: discovery runs repeat, so a rules edit before P17 lands would trip `market_version_no_overlap` and become a false DLQ row. P17 owns the reaction: demotion, `RULE_AMENDMENT`, the diff.

- **D9 interim claim hash**: the shipped `claim_hash` requires a non-empty subject, which is P21's output, so P10 passes the canonical market id. The hash still moves on any claim change. P17 replaces the recipe and re-versions every market once.

**Probe and delivery**

- **D10 contract probe**: a pure key-path walker over recorded payloads, diffed against committed JSON manifests of the pinned OpenAPI property paths in `tests/normalize/fixtures/openapi/`. No YAML parser dependency. JSON report, non-zero exit on drift; nightly scheduling is P18.

- **D11 runner not pollers**: `python -m pme.normalize.runner run` normalizes from bronze and `replay` re-runs a DLQ batch. P18 schedules it. Bronze stays the system of record and normalization stays re-runnable.

- **D12 fixtures**: a `_capture.py` records the top 500 open markets by 24 h volume per venue (`volume_24h_fp` on Kalshi, `volume24hr` on Gamma, ranked client-side) into `tests/normalize/fixtures/` with `_provenance.yaml`. Tests read fixture bytes only.

## Tasks

**Foundation**

1. **Contracts**: add `src/pme/contracts/clauses.py` and `src/pme/contracts/normalize.py`, re-export from `src/pme/contracts/__init__.py`, update `src/pme/contracts/REPO.MD`. Tests `tests/contracts/test_clauses.py` (pinned vector, NBSP/case/whitespace stability) and `tests/contracts/test_normalize_reason.py`. Check: `uv run pytest tests/contracts -q`. Owner: `backend`.

2. **Import layer**: add `pme.normalize` to `.importlinter`; create `src/pme/normalize/__init__.py` and `src/pme/normalize/REPO.MD`; update root `REPO.md`. Check: `uv run lint-imports`; a planted `pme.identity -> pme.normalize` import fails the layers contract. Owner: `backend`.

3. **Migration 0006**: add `alembic/versions/0006_silver_normalization.py` and the declarations in `src/pme/store/schema.py` for `dead_letter` and `market_version.clause_hash`; update `alembic/versions/REPO.MD`, `tests/store/test_schema.py` (fourteen tables, enum entry) and `tests/store/test_migrations.py` (chain ends at 0006). Check: `uv run pytest tests/store -q` with Postgres up. Owner: `database`.

4. **Store writers**: add `src/pme/store/market_version.py` and `src/pme/store/dead_letter.py`; update `src/pme/store/REPO.MD`. Tests `tests/store/test_market_version.py` and `tests/store/test_dead_letter.py` reuse `tests/identity/_db.py`. Check: `uv run pytest tests/store -q`; idempotent re-write, close-and-insert, FK miss returns `IDENTITY_UNRESOLVED`. Owner: `database`.

**Normalize and prove**

5. **Normalizers**: add `src/pme/normalize/{kalshi.py,polymarket.py,validate.py,clauses.py}`. Each venue exposes `decode_page` and `normalize_market`; absent fields stay absent. Tests `tests/normalize/test_*.py`, a poison fixture per venue, one fixture per `DeadLetterReason` value. Check: `uv run pytest tests/normalize -q`; a missing `close_time` gives `MISSING_REQUIRED_FIELD`, a numeric `ticker` gives `WRONG_FIELD_TYPE`. Owner: `backend`.

6. **Runner**: add `src/pme/normalize/runner.py`, the `dlq_prefix` setting in `src/pme/platform/settings.py` and `.env.example`, and `tests/normalize/test_runner.py`. Per record: DLQ object put then row insert in one transaction, or `write_market_version`; emit `contract_validation_failures_total` and `dlq_depth`. Check: `uv run pytest tests/normalize -q`; corrupted fixture gives one DLQ row, zero versions; replay after fix sets `replayed_at`; a second run adds no rows. Owner: `backend`.

7. **Contract probe**: add `src/pme/normalize/contract_probe.py`, `tests/normalize/fixtures/openapi/*.json` with provenance, and `tests/normalize/test_contract_probe.py`. Check: a renamed `close_time` is reported as undeclared with `close_time` declared-absent, exit code 1. Owner: `backend`.

**Acceptance and wrap-up**

8. **Acceptance**: capture the top-500 fixtures with provenance; add `tests/normalize/test_acceptance.py` asserting per venue at least 495 normalize, `dlq_rate <= 0.02`, and per-reason counts. Record the measured numbers in `docs/runbooks/ingest.md`. Check: `uv run pytest tests/normalize/test_acceptance.py -q`. Owner: `qa`.

9. **Docs**: update `docs/runbooks/ingest.md` (normalization step, runner commands, DLQ table and prefix), `README.md` state paragraph, root `REPO.md`, `src/pme/store/REPO.MD`, `alembic/versions/REPO.MD`. Check: `uv run pytest tests/architecture -q`. Owner: `backend`.

10. **End-to-end**: with the stack up run `alembic upgrade head`, both pollers `--once`, `uv run python -m pme.normalize.runner run`, and report `market_version` and DLQ counts by reason; then `uv run pytest`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy src`, `uv run lint-imports`. Owner: `qa`.

## Dependencies

- P9 identity resolution: `market_version.market_id` has an FK to `market`, so identity must have run before a version row is written.

- P5 bronze writer and P8 pollers: `raw_segment.object_key` and the `rest_markets` channel are the runner's input.

- Later consumers: P17 reuses `clause_normalizer`, `clause_hash` and the close-and-insert primitive; P21 reuses `normalize.clauses`; P18 schedules the runner and the probe.

- Migration ids: the repo head is `0005_identity_columns`, so P10's new revision is `0006`, and the plan's reserved 0005-0011 table is stale for every later phase.

- Environment: Postgres for integration tests, the object store for runner acceptance, one network capture for fixtures. The repo floor is Python 3.11 with `unicodedata` 14.0.0; the `v1:` prefix keeps a Unicode-version hash change visible.

- Knowledge base: `backend` reads `architecture/error-handling-and-logging.md`, `apis/input-validation-and-contracts.md`, `integrations/webhooks-and-data-ingestion.md`. `database` reads `migrations/schema-evolution-and-migrations.md`, `modeling/schema-patterns.md`, `modeling/data-types-and-integrity.md`. `qa` reads `database-testing/integrity-and-transaction-testing.md`, `reliability/retries-timeouts-and-idempotency.md`, `methodology/test-design-techniques.md`.

## Done

Nothing implemented yet. This plan is awaiting approval.

## Remaining

- Tasks 1-10 above.

- P17 replaces the interim `claim_hash` recipe (D9) and re-versions every `market_version` row once.

- Poller-triggered normalization and the nightly `contract_probe` run belong to P18.

## Blockers

None.

Capture risk for task 8: neither venue documents a volume sort on its markets route, so the capture walks the open markets and ranks client-side. If a venue caps the walk below 500 open markets, the fixture records the population it saw and the acceptance states the real denominator instead of assuming 500.
