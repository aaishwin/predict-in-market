"""Test harness environment, plus the container-integration skip guard.

The five required keys have no default in `Settings` on purpose (anchor line 535):
an unset key must kill the process. This module therefore supplies them at *harness*
import time so that `import pme.platform.settings` works during the test run. That is
the test harness providing an environment, not a default in `Settings`; a missing key
still fails the import of `pme.platform.settings`, which
`tests/platform/test_settings.py` proves in a child process (Decision 6).

`Settings()` is never instantiated here: collection must not depend on a valid
environment, or the settings tests could never observe a bad one.
"""

import os
import socket

import pytest

os.environ.setdefault("CONFLATION_INTERVAL_MS_KALSHI", "1000")
os.environ.setdefault("LADDER_CLIP_MICROS", "1000000")
os.environ.setdefault("LADDER_CLIP_BASIS", "contract")
os.environ.setdefault("FILL_RISK_MICROS", "5000")
os.environ.setdefault("OPPORTUNITY_DECAY_FLOOR_MICROS", "1000")
# Required too, and for the same reason: it is the only barrier on the read routes.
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
    """Names of the service containers that do not answer a TCP probe."""
    return [name for name, port in SERVICE_PORTS.items() if not _reachable(port)]


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip `integration` items when the services they need are unreachable (anchor line 517)."""
    integration_items = [item for item in items if "integration" in item.keywords]
    if not integration_items:
        return
    unavailable = missing_services()
    if not unavailable:
        return
    for item in integration_items:
        # A database test must not be gated on Redis: `postgres` items prove the schema and
        # need port 5432 only. Gating them on the cache would skip the whole schema suite on
        # a machine that has the database, and a skipped acceptance test proves nothing.
        needed = ["postgres"] if "postgres" in item.keywords else list(SERVICE_PORTS)
        missing = [name for name in needed if name in unavailable]
        if not missing:
            continue
        item.add_marker(
            pytest.mark.skip(reason=f"service containers unreachable: {', '.join(missing)}")
        )
