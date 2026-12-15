# Repository guide

Cross-venue prediction-market mispricing engine. `README.md` is the operator guide. This file maps the tree and shared rules.

## Layout

- `src/pme/`: the `pme` package in a `src` layout with `py.typed` and a Python 3.11 floor.
- `tests/`: mirrors the package layout and holds architecture guards.
- `alembic/`: Postgres migrations and the Alembic environment.
- `deploy/`: local stack files, alert rules, backup and restore scripts.
- `docs/` holds ADRs and runbooks; `plans/` holds the design plan. `REPO.MD` files cover directories with three or more relevant files, except `tests/`.

## Import layers

`.importlinter` fixes the order, highest first: `api | orchestration` > `backtest | opportunity` > `matcher | pricing` > `ingest` > `identity | book | bronze` > `venues.kalshi | venues.polymarket | store` > `contracts | platform`.

Sibling layers never import each other; `contracts` and `platform` are both bottom.

`tests/architecture/test_import_contract.py` checks the contract, and every source directory must appear in `.importlinter`.

## Shared conventions

- Money is integer micros (`price_micros` 0..1_000_000). `contracts/` and `pricing/` hold no float or Fraction.
- Every quantity carries `qty_basis`: `contract`, `share` or `notional_micros`.
- Contract models are frozen pydantic models; parse failures return `Refusal`.
- Every number carries a timestamp (receive or exchange).
- Style: `ruff format` uses 2 blank lines between functions. That overrides the personal 5-blank-line rule because CI runs `ruff format --check`.

## Commands

- `uv sync`, `uv run alembic upgrade head`, `uv run python -m pme.store.partitions`.
- `uv run pytest` (Postgres and Redis tests skip when the services are absent).
- `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy src`, `uv run lint-imports`.
