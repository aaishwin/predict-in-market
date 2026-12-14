import os

REQUIRED_FAIL_CLOSED = (
    "CONFLATION_INTERVAL_MS_KALSHI",
    "LADDER_CLIP_MICROS",
    "LADDER_CLIP_BASIS",
    "FILL_RISK_MICROS",
    "OPPORTUNITY_DECAY_FLOOR_MICROS",
)

_VALID: dict[str, str] = {
    "POSTGRES_DSN": "postgresql://postgres:postgres@127.0.0.1:5432/pme",
    "REDIS_URL": "redis://127.0.0.1:6379/0",
    "S3_ENDPOINT_URL": "http://127.0.0.1:8333",
    "S3_BUCKET": "pme-bronze",
    "S3_PREFIX": "bronze",
    "S3_ACCESS_KEY_ID": "pme",
    "S3_SECRET_ACCESS_KEY": "test-secret-access-key",
    "S3_REGION": "us-east-1",
    "KALSHI_KEY_ID": "test-key-id",
    "KALSHI_PRIVATE_KEY_PATH": "secrets/kalshi.pem",
    "KALSHI_TIER_TOKENS_PER_S": "200",
    "KALSHI_TIER_TOKENS_PER_S_CAPTURE": "120",
    "KALSHI_TIER_TOKENS_PER_S_REST": "40",
    "KALSHI_TIER_TOKENS_PER_S_BACKFILL": "40",
    "KALSHI_API_URL": "https://api.elections.kalshi.com/trade-api/v2",
    "PM_GAMMA_URL": "https://gamma-api.polymarket.com",
    "PM_CLOB_URL": "https://clob.polymarket.com",
    "PM_DATA_URL": "https://data-api.polymarket.com",
    "CONFLATION_INTERVAL_MS_KALSHI": "1000",
    "CONFLATION_INTERVAL_MS_POLYMARKET": "0",
    "LADDER_CLIP_MICROS": "1000000",
    "LADDER_CLIP_BASIS": "contract",
    "OPPORTUNITY_DECAY_FLOOR_MICROS": "1000",
    "FILL_RISK_MICROS": "5000",
    "RETENTION_DAYS_BOOK_INDEX": "90",
    "RETENTION_DAYS_TRADE": "365",
    "RETENTION_DAYS_EDGE_LADDER": "90",
    "API_STATIC_TOKEN": "test-static-token",
    "LOG_LEVEL": "INFO",
    "SPILL_BUFFER_BYTES": "524288",
    "BRONZE_ROTATE_BYTES": "4096",
    "BRONZE_ROTATE_SECONDS": "1.0",
    "BRONZE_BUFFER_BYTES": "1048576",
    "BRONZE_SPILL_DIR": "spill/bronze",
}


def full_env() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    env.update(_VALID)
    return env


def child_env(**overrides: str | None) -> dict[str, str]:
    env = full_env()
    for key, value in overrides.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env
