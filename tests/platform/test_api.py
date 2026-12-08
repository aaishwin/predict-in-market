"""Health and readiness probes (anchor line 540), with no containers running (§517).

The unmarked cases cover the no-container host. The `integration` case is the one that
proves readiness goes green only when *both* dependencies answer; `tests/conftest.py`
skips it when the service containers are absent. The no-container case is skipped on a
host where the containers *are* up, so a developer running the full stack does not get a
false red from a test whose subject is the absent case.
"""

import socket

import pytest
from fastapi.testclient import TestClient

# pytest imports tests/conftest.py by path, so it is not an importable distribution.
from conftest import SERVICE_PORTS, missing_services  # type: ignore[import-not-found]
from pme.api.app import app

MISSING_SERVICES = missing_services()
REACHABLE = sorted(set(SERVICE_PORTS) - set(MISSING_SERVICES))


@pytest.mark.skipif(
    len(MISSING_SERVICES) < len(SERVICE_PORTS),
    reason=f"not a no-container host; reachable: {REACHABLE}",
)
def test_readyz_reports_not_ready_without_containers() -> None:
    response = TestClient(app).get("/readyz")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    unreachable = body["unreachable"]
    assert "postgres" in unreachable
    assert "redis" in unreachable


def test_healthz_reports_process_liveness() -> None:
    response = TestClient(app).get("/healthz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.integration
def test_readyz_reports_ready_when_both_containers_answer() -> None:
    # Probe both dependencies directly: a 200 here can only mean each one answered.
    for name, port in SERVICE_PORTS.items():
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                pass
        except OSError:  # pragma: no cover - the conftest guard skips first
            pytest.fail(f"{name} is not reachable on 127.0.0.1:{port}")

    response = TestClient(app).get("/readyz")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


# --- the generated docs are closed on a token-gated API (audit finding 8) ----------------
# Every operator read route lives on `read_router` and carries the static token. `/openapi.json`
# handed an unauthenticated caller the whole surface that token exists to guard, including the
# route shapes and the security scheme -- a map of what to attack, from an anonymous request.


@pytest.mark.parametrize(
    "path",
    ["/docs", "/docs/", "/redoc", "/redoc/", "/openapi.json", "/openapi.json?format=json"],
)
def test_the_generated_docs_and_schema_are_not_served(path: str) -> None:
    """All three are 404, including the trailing-slash and query forms a redirect could serve."""
    response = TestClient(app).get(path)

    assert response.status_code == 404, f"{path} answered {response.status_code}"
    # The body must not be the schema either: a 200-with-no-route is not a pass.
    assert "openapi" not in response.text.lower()


def test_the_app_declares_no_docs_urls_at_all() -> None:
    """Pinned on the app object too, so a re-enabled doc route cannot hide behind a 404."""
    assert app.docs_url is None
    assert app.redoc_url is None
    assert app.openapi_url is None


def test_the_served_route_surface_is_only_the_three_open_operator_routes() -> None:
    """Every route this app serves is a probe or the exposition endpoint.

    The fix round removed the docs, but the durable claim is the surface: a route added
    later without `read_router` is another unauthenticated read, and this test is what
    fails when that happens. A router that never reached the app is invisible to a 404
    probe, so the claim is read off `app.routes`.
    """
    served = {
        str(getattr(route, "path", None))
        for route in app.routes
        if getattr(route, "path", None) is not None
    }

    assert served == {"/metrics", "/healthz", "/readyz"}


@pytest.mark.parametrize("path", ["/metrics", "/healthz", "/readyz"])
def test_the_operator_routes_still_answer(path: str) -> None:
    """The fix removes the docs, not the probes: each still returns one of its own statuses."""
    response = TestClient(app).get(path)

    if path == "/metrics":
        assert response.status_code == 200
        assert "http_request_duration_ms" in response.text
        return
    assert response.status_code in {200, 503}
    assert "status" in response.json()
