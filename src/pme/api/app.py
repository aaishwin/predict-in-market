"""The operator-facing API surface for Phase 2: metrics, liveness, readiness.

`/metrics` serves the exposition text from a plain route rather than through
`app.mount` or `app.add_route`. Both anchor line 432 and line 523 prescribe `mount`,
but on the installed `prometheus-client` 0.26.0:

* `add_route("/metrics", make_asgi_app())` raises `TypeError: ... missing 2 required
  positional arguments: 'receive' and 'send'` at request time, because Starlette calls
  a route handler with one argument and the returned app takes three;
* `mount("/metrics", ...)` answers 307 to `/metrics/`, which a scraper configured with
  `metrics_path: /metrics` should not have to follow.

`generate_latest()` on the default registry is the same exposition text with neither
defect. One process per container, so the multiprocess registry is never needed.

Importing `pme.platform.metrics` is what registers the SLO families: a scrape of this
process before that import would expose only the interpreter defaults.
"""



import time

import redis
from fastapi import FastAPI, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg import connect
from starlette.middleware.base import RequestResponseEndpoint
from starlette.requests import Request

from pme.platform.metrics import http_request_duration_ms
from pme.platform.settings import settings

app = FastAPI(title="pme", version="0.1.0")


@app.middleware("http")
async def observe_request_duration(
    request: Request, call_next: RequestResponseEndpoint
) -> Response:
    """The only writer for the API latency SLO (anchor line 457)."""
    started = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", request.url.path)
    elapsed_ms = (time.perf_counter() - started) * 1000
    http_request_duration_ms.labels(route=path, method=request.method).observe(elapsed_ms)
    return response


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    """Process liveness only: no dependency is consulted."""
    return {"status": "ok"}


@app.get("/readyz")
def readyz(response: Response) -> dict[str, str]:
    """Postgres and Redis reachable, 503 and the failing dependency when not."""
    unreachable: list[str] = []

    try:
        with connect(settings.postgres_dsn, connect_timeout=1):
            pass
    except Exception:  # any failure means "not ready"; the name is the reason
        unreachable.append("postgres")

    try:
        redis.Redis.from_url(settings.redis_url, socket_connect_timeout=1).ping()
    except Exception:  # same contract as above
        unreachable.append("redis")


    if unreachable:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "not_ready", "unreachable": ",".join(unreachable)}
    return {"status": "ready"}
