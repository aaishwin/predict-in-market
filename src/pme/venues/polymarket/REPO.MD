# Polymarket venue adapter

Polymarket clients for the Gamma, CLOB and Data surfaces, a multi-pool sliding-window budget, and parsers into `pme.contracts` models. Read-only.

## Client, limits and surfaces

- `client.py`: `PolymarketClient.request` validates the route, builds queries, takes budget, records duration, retries 425/429/5xx honouring `Retry-After`, and counts 429s. `classify_status` and `envelope` turn error JSON into `Retry` or `Fail`.
- `limits.py`: `Endpoint` (surface, method, ceilings, pools), `POOL_CAPS`, `window_allowance` (0.8 derate), and `InProcessBudget` with per-pool deques over a 10 s window.
- `gamma.py`: market and event listing and detail calls, the keyset walker on `pme.platform.pagination`, id validation and offset limits.
- `clob.py`: `get_book`, `get_books` (POST batch) and `get_price` with token-id validation.
- `data.py`: `get_tokens`, `get_resolutions`, `get_price_history` and `price_history_query` bounds.

## Parsing

- `parse.py`: facade re-exporting the public parse surface; `parse_fields.py` holds shared venue constants.
- `parse_market.py`: `Tradability`, `PolymarketEvent`, `EventMarket`, `read_tradability`, `token_version` (nearest-known hint), `parse_market`, `parse_event`, `parse_event_market`.
- `parse_book.py`: `parse_book`, `parse_books`.
- `parse_data.py`: tokens, price history, resolution, page items and cursor parsing.

## Relations

- Imports `pme.contracts` (plus `contracts.parsing` helpers) and `pme.platform.*`; no sibling venue or store package.
- Parsing stays pure; clients hold the side effects.
- Tests: `tests/venues/polymarket/` with captured fixtures and QA suites.
