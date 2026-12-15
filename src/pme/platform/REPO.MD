# Platform services

Shared infrastructure: settings, clocks, HTTP, logging, metrics, pagination, retry and suggestions. Bottom layer beside `contracts`; it imports neither `contracts` nor higher packages.

## Settings, clock and HTTP

- `settings.py`: pydantic-settings `Settings` with fail-closed fields, URL validators and the Kalshi lane-share validator. `settings` is a module singleton, so importing it reads `.env` and the environment.
- `clock.py`: `Clock` protocol, `SystemClock`, `FakeClock` (rejects negative advances).
- `http.py`: cached `shared_client` per base URL (redirects off, `trust_env=False`) and `read_capped` with an 8 MiB default cap; `ResponseTooLarge` on overflow.

## Logging and metrics

- `logging.py`: structlog JSON setup. `redact_event_dict` masks by key; `mask` walks containers with `boltons.iterutils.remap` to depth 32 and keeps plain container types and namedtuples.
- `mask` redacts secret keys and `SecretStr`-like values, and falls back through `hashable` for unhashable set members.
- `metrics.py`: Prometheus counters, gauges and histograms named in the design plan.

## Pagination, retry and hints

- `pagination.py`: `Page`, `PaginationState`, `ExhaustedReason`, `advance` (fingerprint and no-new-id stall detection) and `canonical_query`.
- `retry.py`: `RetryPolicy.schedule` (full-jitter backoff as a comprehension) and `parse_retry_after` clamped to 300 s.
- `suggestions.py`: `nearest_match`, a rapidfuzz wrapper for refusal-detail hints.

## Relations

- Venue clients, bronze, store CLI and API import from here; contracts stay independent.
- Tests in `tests/platform/` pin the mask behaviour; `tests/architecture/test_packaging.py` pins client and body-cap rules.
