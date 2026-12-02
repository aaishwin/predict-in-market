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
from pme.api.app import app  # type: ignore[import-untyped]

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
