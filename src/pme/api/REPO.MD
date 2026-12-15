# HTTP API

FastAPI surface for probes, metrics and future read routes. Nothing places an order.

## Files

- `app.py`: builds `app` with docs and OpenAPI disabled, installs the duration middleware, and serves three routes.
- `/metrics` returns `generate_latest()` as a plain route, not `app.mount` (which redirects `/metrics/`).
- `/healthz` returns ok; `/readyz` probes Postgres and Redis with one-second timeouts and answers 503 on failure.
- Middleware records `http_request_duration_ms` by route template and method, with `unmatched` for unknown routes.
- `auth.py`: `require_static_token` checks the Bearer token against `settings.api_static_token` with `secrets.compare_digest`; `read_router` carries the dependency.
- `__main__.py`: `python -m pme.api` configures logging and starts uvicorn on `settings.api_bind_host` port 8000.

## Relations

- Imports `pme.platform.settings`, `pme.platform.logging` and `pme.platform.metrics`.
- `settings` is created at import time, so the process needs the fail-closed settings in the environment.
- `tests/platform/test_api.py` and `test_auth.py` cover the routes.
