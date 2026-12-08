"""Typed configuration, instantiated at import so an unset fail-closed key kills
the process instead of producing a wrong number (anchor line 535).

Fail-closed fields carry no default: `CONFLATION_INTERVAL_MS_KALSHI`,
`LADDER_CLIP_MICROS`, `LADDER_CLIP_BASIS`, `FILL_RISK_MICROS`,
`OPPORTUNITY_DECAY_FLOOR_MICROS`. `CONFLATION_INTERVAL_MS_POLYMARKET` is fixed at 0
by anchor line 530, so its default is declared rather than required.
"""

from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# Canonical counterpart lives in `pme.contracts.enums.QtyBasis`; the sibling rule in
# `.importlinter` forbids `platform` importing `contracts`, so the `Literal` is declared
# twice and `tests/contracts/test_enums.py` asserts the two agree.
QtyBasis = Literal["contract", "share", "notional_micros"]


class Settings(BaseSettings):
    # hide_input_in_errors keeps a rejected secret out of the ValidationError text.
    model_config = SettingsConfigDict(env_file=".env", extra="forbid", hide_input_in_errors=True)

    postgres_dsn: str = "postgresql://postgres:postgres@localhost:5432/pme"
    redis_url: str = "redis://localhost:6379/0"
    s3_endpoint_url: str = "http://localhost:8333"
    s3_bucket: str = "pme-bronze"
    s3_prefix: str = "bronze"

    kalshi_key_id: str = ""
    # A path only: the key material is read at use and never stored here, so it
    # cannot reach a log through repr or model_dump.
    kalshi_private_key_path: Path = Path("secrets/kalshi.pem")
    kalshi_tier_rps: int = Field(default=10, ge=1)

    pm_gamma_url: str = "https://gamma-api.polymarket.com"
    pm_clob_url: str = "https://clob.polymarket.com"
    pm_data_url: str = "https://data-api.polymarket.com"

    conflation_interval_ms_kalshi: int = Field(ge=0)
    conflation_interval_ms_polymarket: int = Field(default=0, ge=0)

    ladder_clip_micros: int = Field(gt=0)
    ladder_clip_basis: QtyBasis
    # A zero here is the value anchor line 535 names as wrong: it inflates L4 and
    # leaves dead edges qualified, so it is rejected rather than accepted as "set".
    opportunity_decay_floor_micros: int = Field(gt=0)
    fill_risk_micros: int = Field(gt=0)

    # The drop window partition maintenance applies, from the anchor's PARTITION
    # INTERVAL AND RETENTION block (lines 259-263): 90 / 365 / 90. `book_snapshot_index`
    # is the only index into depth, and depth itself lives in the object store (D-03),
    # so a short book window destroys the only pointer to a month of it.
    retention_days_book_index: int = Field(default=90, ge=1)
    retention_days_trade: int = Field(default=365, ge=1)
    retention_days_edge_ladder: int = Field(default=90, ge=1)

    # The only barrier on the read routes (anchor line 438), so it fails closed on
    # absence, on an empty value and on a token short enough to guess.
    api_static_token: SecretStr = Field(min_length=16)
    # Loopback exposes nothing outside the host. A compose Prometheus scraping
    # host.docker.internal on a Linux host needs 0.0.0.0, where that name is the bridge.
    api_bind_host: str = Field(default="127.0.0.1", min_length=1)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    spill_buffer_bytes: int = Field(default=512 * 1024 * 1024, gt=0)


# Fail-closed by design: the required fields come from the environment, not arguments.
settings = Settings()  # type: ignore[call-arg]
