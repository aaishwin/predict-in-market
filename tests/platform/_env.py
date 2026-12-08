"""Child-process environments for the settings tests (Decision 6: never reload).

Imported as `from _env import ...`: there is no `__init__.py` under `tests/`, so
pytest's default import mode puts `tests/platform/` on `sys.path`.
"""

import os

# Anchor line 535: these refuse to default, so a missing key must crash the import.
REQUIRED_FAIL_CLOSED = (
    "CONFLATION_INTERVAL_MS_KALSHI",
    "LADDER_CLIP_MICROS",
    "LADDER_CLIP_BASIS",
    "FILL_RISK_MICROS",
    "OPPORTUNITY_DECAY_FLOOR_MICROS",
)

# Every field `pme.platform.settings.Settings` reads, set to a valid value.
_VALID: dict[str, str] = {
    "POSTGRES_DSN": "postgresql://postgres:postgres@127.0.0.1:5432/pme",
    "REDIS_URL": "redis://127.0.0.1:6379/0",
    "S3_ENDPOINT_URL": "http://127.0.0.1:8333",
    "S3_BUCKET": "pme-bronze",
    "S3_PREFIX": "bronze",
    "KALSHI_KEY_ID": "test-key-id",
    "KALSHI_PRIVATE_KEY_PATH": "secrets/kalshi.pem",
    "KALSHI_TIER_RPS": "10",
    "PM_GAMMA_URL": "https://gamma-api.polymarket.com",
    "PM_CLOB_URL": "https://clob.polymarket.com",
    "PM_DATA_URL": "https://data-api.polymarket.com",
    "CONFLATION_INTERVAL_MS_KALSHI": "1000",
    "CONFLATION_INTERVAL_MS_POLYMARKET": "0",
    "LADDER_CLIP_MICROS": "1000000",
    "LADDER_CLIP_BASIS": "contract",
    "OPPORTUNITY_DECAY_FLOOR_MICROS": "1000",
    "FILL_RISK_MICROS": "5000",
    # The anchor's windows (lines 259-263). The fixture mirrors `.env.example`: a value
    # here is what every other test sees, and a shorter one is a live drop policy.
    "RETENTION_DAYS_BOOK_INDEX": "90",
    "RETENTION_DAYS_TRADE": "365",
    "RETENTION_DAYS_EDGE_LADDER": "90",
    "API_STATIC_TOKEN": "test-static-token",
    "LOG_LEVEL": "INFO",
    "SPILL_BUFFER_BYTES": "524288",
}


def full_env() -> dict[str, str]:
    """A complete, valid environment for `pme.platform.settings`."""
    env = dict(os.environ)
    # A child that inherited these would resolve `pme` differently than this run does.
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    env.update(_VALID)
    return env


def child_env(**overrides: str | None) -> dict[str, str]:
    """`full_env()` with overrides applied; a value of `None` deletes that key."""
    env = full_env()
    for key, value in overrides.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env
