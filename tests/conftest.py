import os
import socket

import pytest

os.environ.setdefault("CONFLATION_INTERVAL_MS_KALSHI", "1000")
os.environ.setdefault("LADDER_CLIP_MICROS", "1000000")
os.environ.setdefault("LADDER_CLIP_BASIS", "contract")
os.environ.setdefault("FILL_RISK_MICROS", "5000")
os.environ.setdefault("OPPORTUNITY_DECAY_FLOOR_MICROS", "1000")
os.environ.setdefault("API_STATIC_TOKEN", "test-static-token")

PROBE_TIMEOUT_S = 0.3
SERVICE_PORTS = {"postgres": 5432, "redis": 6379}


def _reachable(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=PROBE_TIMEOUT_S):
            return True
    except OSError:
        return False


def missing_services() -> list[str]:
    return [name for name, port in SERVICE_PORTS.items() if not _reachable(port)]


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    integration_items = [item for item in items if "integration" in item.keywords]
    if not integration_items:
        return
    unavailable = missing_services()
    if not unavailable:
        return
    for item in integration_items:
        needed = ["postgres"] if "postgres" in item.keywords else list(SERVICE_PORTS)
        missing = [name for name in needed if name in unavailable]
        if not missing:
            continue
        item.add_marker(
            pytest.mark.skip(reason=f"service containers unreachable: {', '.join(missing)}")
        )
