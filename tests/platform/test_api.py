import socket

import pytest
from fastapi.testclient import TestClient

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
    for name, port in SERVICE_PORTS.items():
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                pass
        except OSError:  # pragma: no cover - the conftest guard skips first
            pytest.fail(f"{name} is not reachable on 127.0.0.1:{port}")

    response = TestClient(app).get("/readyz")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


@pytest.mark.parametrize(
    "path",
    ["/docs", "/docs/", "/redoc", "/redoc/", "/openapi.json", "/openapi.json?format=json"],
)
def test_the_generated_docs_and_schema_are_not_served(path: str) -> None:
    response = TestClient(app).get(path)

    assert response.status_code == 404, f"{path} answered {response.status_code}"
    assert "openapi" not in response.text.lower()


def test_the_app_declares_no_docs_urls_at_all() -> None:
    assert app.docs_url is None
    assert app.redoc_url is None
    assert app.openapi_url is None


def test_the_served_route_surface_is_only_the_three_open_operator_routes() -> None:
    served = {
        str(getattr(route, "path", None))
        for route in app.routes
        if getattr(route, "path", None) is not None
    }

    assert served == {"/metrics", "/healthz", "/readyz"}


@pytest.mark.parametrize("path", ["/metrics", "/healthz", "/readyz"])
def test_the_operator_routes_still_answer(path: str) -> None:
    response = TestClient(app).get(path)

    if path == "/metrics":
        assert response.status_code == 200
        assert "http_request_duration_ms" in response.text
        return
    assert response.status_code in {200, 503}
    assert "status" in response.json()
