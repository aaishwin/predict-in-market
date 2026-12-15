import time

from fastapi import FastAPI, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg import connect
from redis import Redis
from starlette.middleware.base import RequestResponseEndpoint as ResponseEndpoint
from starlette.requests import Request

from pme.api.auth import read_router
from pme.platform.metrics import http_request_duration_ms
from pme.platform.settings import settings

_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})

app = FastAPI(title="pme", version="0.1.0", docs_url=None, redoc_url=None, openapi_url=None)
app.include_router(read_router)


@app.middleware("http")
async def observe_request_duration(request: Request, call_next: ResponseEndpoint) -> Response:
    started = time.perf_counter()
    response = await call_next(request)
    path = getattr(request.scope.get("route"), "path", "unmatched")
    method = request.method if request.method in _METHODS else "other"
    elapsed_ms = (time.perf_counter() - started) * 1000
    http_request_duration_ms.labels(route=path, method=method).observe(elapsed_ms)
    return response


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
def readyz(response: Response) -> dict[str, str]:
    unreachable: list[str] = []
    for name, probe in (
        ("postgres", lambda: connect(settings.postgres_dsn, connect_timeout=1).close()),
        ("redis", lambda: Redis.from_url(settings.redis_url, socket_connect_timeout=1).ping()),
    ):
        try:
            probe()
        except Exception:
            unreachable.append(name)
    if unreachable:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "not_ready", "unreachable": ",".join(unreachable)}
    return {"status": "ready"}
