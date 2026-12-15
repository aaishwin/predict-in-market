# Kalshi venue adapter

Kalshi REST client, request signing, token-bucket rate limiting and payload parsing into `pme.contracts` models. Read-only.

## Client, signing and limits

- `auth.py`: `Signer` (RSA-PSS-SHA256 or Ed25519) builds the `KALSHI-ACCESS-*` headers over `timestamp + METHOD + path`; `presign_string` requires an absolute path; `raise_for_clock_skew` maps the expired-timestamp 401 to `ClockSkew`.
- `client.py`: `KalshiClient.get` validates path and query values, clamps `limit` and `depth` through `Endpoint`, takes lane budget, signs when requested and retries 429/5xx via `RetryPolicy`; `classify_status` returns `Retry` or `Fail`.
- `limits.py`: `Endpoint` costs and ceilings, the endpoint registry, and `InProcessBudget` token bucket derated by 0.8 (`for_lane`).

## Parsing

- `parse.py`: facade re-exporting the public parse surface.
- `parse_fields.py`: epoch millisecond parsing and quantity decoding.
- `parse_market.py`: `KalshiStatus`, `kalshi_status` (nearest-status hint via `platform.suggestions.nearest_match`), strike and tick readers, `parse_market`.
- `parse_records.py`: `KalshiEvent`, `Candle`, `parse_event`, `parse_trade`, `parse_candlestick`, `parse_resolution`.
- `parse_book.py`: `parse_orderbook`, deriving asks from the `no_dollars` side.

## Relations

- Imports `pme.contracts` (plus `contracts.parsing` helpers) and `pme.platform.*`; no sibling venue or store package.
- Parsing functions are pure: payload in, contract or `Refusal` out.
- Tests: `tests/venues/kalshi/` with captured fixtures and QA suites.
