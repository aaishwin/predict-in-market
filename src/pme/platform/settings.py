from pathlib import Path
from typing import Literal, Self
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

QtyBasis = Literal["contract", "share", "notional_micros"]

KALSHI_API_PREFIX = "/trade-api/v2"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="forbid", hide_input_in_errors=True)

    postgres_dsn: str = "postgresql://postgres:postgres@localhost:5432/pme"
    redis_url: str = "redis://localhost:6379/0"
    s3_endpoint_url: str = "http://localhost:8333"
    s3_bucket: str = "pme-bronze"
    s3_prefix: str = "bronze"

    s3_access_key_id: str = ""
    s3_secret_access_key: SecretStr = SecretStr("")
    s3_region: str = "us-east-1"

    kalshi_key_id: str = ""
    kalshi_private_key_path: Path = Path("secrets/kalshi.pem")
    kalshi_tier_tokens_per_s: int = Field(default=200, ge=1)
    kalshi_tier_tokens_per_s_capture: int = Field(default=120, ge=0)
    kalshi_tier_tokens_per_s_rest: int = Field(default=40, ge=0)
    kalshi_tier_tokens_per_s_backfill: int = Field(default=40, ge=0)
    kalshi_api_url: str = Field(
        default=f"https://api.elections.kalshi.com{KALSHI_API_PREFIX}", min_length=1
    )

    pm_gamma_url: str = "https://gamma-api.polymarket.com"
    pm_clob_url: str = "https://clob.polymarket.com"
    pm_data_url: str = "https://data-api.polymarket.com"

    conflation_interval_ms_kalshi: int = Field(ge=0)
    conflation_interval_ms_polymarket: int = Field(default=0, ge=0)

    ladder_clip_micros: int = Field(gt=0)
    ladder_clip_basis: QtyBasis
    opportunity_decay_floor_micros: int = Field(gt=0)
    fill_risk_micros: int = Field(gt=0)

    retention_days_book_index: int = Field(default=90, ge=1)
    retention_days_trade: int = Field(default=365, ge=1)
    retention_days_edge_ladder: int = Field(default=90, ge=1)

    api_static_token: SecretStr = Field(min_length=16)
    api_bind_host: str = Field(default="127.0.0.1", min_length=1)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"

    bronze_rotate_bytes: int = Field(default=256 * 1024 * 1024, gt=0)
    bronze_rotate_seconds: float = Field(default=300.0, gt=0)
    bronze_buffer_bytes: int = Field(default=64 * 1024 * 1024, gt=0)
    bronze_spill_dir: Path = Path("spill/bronze")

    spill_buffer_bytes: int = Field(default=512 * 1024 * 1024, gt=0)

    @field_validator("kalshi_api_url")
    @classmethod
    def _kalshi_api_url_keeps_the_signed_prefix(cls, value: str) -> str:
        base = value.rstrip("/")
        parsed = urlsplit(base)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.query:
            raise ValueError(
                f"kalshi_api_url {value!r} is not an absolute http(s) base URL with no "
                f"query, so no request can be built from it and no signature over the "
                f"{KALSHI_API_PREFIX!r} prefix can be produced: an unprefixed or relative "
                "value ends in INVALID_API_KEY_SIGNATURE, which reads as a bad key"
            )
        if parsed.username is not None or parsed.password is not None:
            raise ValueError(
                "kalshi_api_url must not embed credentials: they would be sent as a Basic "
                "Authorization header on every request, and the venue's credentials are "
                "the KALSHI-ACCESS-KEY/-TIMESTAMP/-SIGNATURE headers"
            )
        if not parsed.path.endswith(KALSHI_API_PREFIX):
            tail = base.rsplit("/", 1)[-1]
            raise ValueError(
                f"kalshi_api_url ends with {tail!r}, but the request path is signed with "
                f"the {KALSHI_API_PREFIX!r} prefix in it, so a base URL without that "
                "prefix signs an unprefixed path and the venue answers "
                "INVALID_API_KEY_SIGNATURE, which reads as a bad key"
            )
        return base

    @field_validator("pm_gamma_url", "pm_clob_url", "pm_data_url")
    @classmethod
    def _polymarket_base_urls_are_bare_hosts(cls, value: str, info: ValidationInfo) -> str:
        name = info.field_name
        base = value.rstrip("/")
        parsed = urlsplit(base)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError(
                f"{name} {value!r} is not an absolute http(s) base URL: a relative value "
                "has no scheme or host, so no request can be built from it and the first "
                "call fails as an httpx.UnsupportedProtocol instead of here"
            )
        if parsed.query:
            raise ValueError(
                f"{name} {value!r} carries the query {parsed.query!r}, but every route's "
                "query is built by the adapter, so the operator's parameters would never "
                "reach the venue"
            )
        if parsed.username is not None or parsed.password is not None:
            raise ValueError(
                f"{name} must not embed credentials: httpx would send them as a Basic "
                "Authorization header on every request to the venue"
            )
        if parsed.path:
            raise ValueError(
                f"{name} carries the path {parsed.path!r}, but the config holds a bare "
                "host: every route path, including the Polymarket data adapter's '/v2' "
                "prefix, is appended by that adapter, so a base URL with a path doubles "
                "the segment"
            )
        return base

    @model_validator(mode="after")
    def _kalshi_lane_shares_fit_the_tier(self) -> Self:
        lanes = (
            self.kalshi_tier_tokens_per_s_capture
            + self.kalshi_tier_tokens_per_s_rest
            + self.kalshi_tier_tokens_per_s_backfill
        )
        if lanes > self.kalshi_tier_tokens_per_s:
            raise ValueError(
                "kalshi_tier_tokens_per_s_capture + kalshi_tier_tokens_per_s_rest + "
                f"kalshi_tier_tokens_per_s_backfill = {lanes} exceeds "
                f"kalshi_tier_tokens_per_s = {self.kalshi_tier_tokens_per_s}: the three "
                "lane shares divide one account budget, they are not three budgets"
            )
        return self


settings = Settings()  # type: ignore[call-arg]
