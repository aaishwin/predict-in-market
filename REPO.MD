# Repository guide

Cross-venue prediction-market mispricing engine. `README.md` is the operator guide. This file maps the tree and shared rules.

## Layout

- `src/pme/`: the `pme` package in a `src` layout with `py.typed` and a Python 3.11 floor.
- `tests/`: mirrors the package layout and holds architecture guards.
- `alembic/`: Postgres migrations and the Alembic environment.
- `deploy/`: local stack files, alert rules, backup and restore scripts.
- `docs/` holds ADRs and runbooks; `plans/` holds the design plan. `REPO.MD` files cover directories with three or more relevant files, except `tests/`.

## Import layers

`.importlinter` fixes the order, highest first: `api | orchestration` > `backtest | opportunity` > `matcher | pricing` > `ingest` > `normalize` > `identity | book | bronze` > `venues.kalshi | venues.polymarket | store` > `contracts | platform`.

Sibling layers never import each other; `contracts` and `platform` are both bottom. `pme.normalize` may import `contracts`, `platform`, `venues`, `store`, `bronze`, `identity` and `book`; only layers above it may import `pme.normalize`.

`tests/architecture/test_import_contract.py` checks the contract, and every source directory must appear in `.importlinter`.

## Identity pass

`src/pme/identity/` resolves one venue's teed discovery frames into canonical records through `resolve(venue, frames)`; `resolve` takes a structural `Frame` protocol instead of importing `pme.bronze.segment`, and `pme.identity` reaches `pme.contracts`. After a complete, non-resumed markets and events walk, `store.market.write_identity` upserts four canonical tables in one transaction: `venue_series`, `venue_event`, `market` (`market_id = f"{venue}:{venue_market_id}"`) and `outcome` (two rows per market).

`group_role`, `group_cardinality` and `group_semantics` come from `identity.groups.derive_group`: `WHOLE` with cardinality 1, or `MEMBER` with the event's market count and `one_yes` or `independent` semantics.

Cardinality is a per-cycle snapshot on `market`, not versioned history. Unresolved `IdentityReason` rows are returned in process, not persisted; `market_version` is written by the normalization runner, not by this pass.

## Silver normalization

`src/pme/normalize/` holds one pure normalizer per venue (`kalshi.py`, `polymarket.py`) wrapping the shipped venues' `parse_market`, with `validate.normalize_market` mapping parser refusals onto `DeadLetterReason` in `pme.contracts.normalize` so a refused record yields no partial row. `clauses.py` extracts the rules text and delegates the hash to `pme.contracts.clauses` (`CLAUSE_HASH_VERSION = "v1"`); `market_version` stores `clause_hash` beside `claim_hash`, built through `ClaimFields.from_market_version(version, subject=market_id)`.

`runner.py` is the shell. `python -m pme.normalize.runner run` scans every `raw_segment` row on channel `rest_markets` for both venues, keeps the latest record per market (later `ts_recv_ms` wins) and writes the market's version through `store.market_version.write_market_version`. Validation refusals are deterministic and never retried; object-store and database failures retry via `RetryPolicy`, and the command exits non-zero when the budget is spent. It is a job, not a poller; scheduling is P18.

A refused record becomes a `dead_letter` row, with its canonical JSON bytes (raw page bytes for a page refusal) copied to the object store under `DLQ_PREFIX` before the row insert. `python -m pme.normalize.runner replay` re-runs one pending batch (limit 1000) from the stored DLQ objects. `contract_probe.py` diffs the recorded top-500 capture field sets against the pinned OpenAPI manifests in `tests/normalize/fixtures/openapi/` and exits non-zero on drift.

Migration 0006 adds `market_version.clause_hash` and `cap_threshold_micros` with their checks, recreates `market_version_comparator_check` including `BETWEEN`, and creates `dead_letter`. `Comparator.BETWEEN` is a Kalshi bucket strike: `threshold_micros` is the floor and `cap_threshold_micros` the cap (`floor < cap`); a degenerate `between` with floor equal to cap ("Exactly 0") becomes `EQ` with that single threshold, and an absent `strike_type` is the identity strike `(EQ, None, None)`.

## Shared conventions

- Money is integer micros (`price_micros` 0..1_000_000). `contracts/` and `pricing/` hold no float or Fraction.
- Every quantity carries `qty_basis`: `contract`, `share` or `notional_micros`.
- Contract models are frozen pydantic models; parse failures return `Refusal`.
- Every number carries a timestamp (receive or exchange).
- Style: `ruff format` uses 2 blank lines between functions. That overrides the personal 5-blank-line rule because CI runs `ruff format --check`.

## Commands

- `uv sync`, `uv run alembic upgrade head`, `uv run python -m pme.store.partitions`.
- `uv run python -m pme.normalize.runner run|replay`, `uv run python -m pme.normalize.contract_probe`.
- `uv run pytest` (Postgres and Redis tests skip when the services are absent).
- `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy src`, `uv run lint-imports`.
