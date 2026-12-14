"""Typed configuration, instantiated at import so an unset fail-closed key kills
the process instead of producing a wrong number (anchor line 535).

Fail-closed fields carry no default: `CONFLATION_INTERVAL_MS_KALSHI`,
`LADDER_CLIP_MICROS`, `LADDER_CLIP_BASIS`, `FILL_RISK_MICROS`,
`OPPORTUNITY_DECAY_FLOOR_MICROS`. `CONFLATION_INTERVAL_MS_POLYMARKET` is fixed at 0
by anchor line 530, so its default is declared rather than required.
"""

from pathlib import Path
from typing import Literal, Self
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Canonical counterpart lives in `pme.contracts.enums.QtyBasis`; the sibling rule in
# `.importlinter` forbids `platform` importing `contracts`, so the `Literal` is declared
# twice and `tests/contracts/test_enums.py` asserts the two agree.
QtyBasis = Literal["contract", "share", "notional_micros"]

# Inside the signed string, not a routing detail: the signer signs the path of every
# request, so this prefix must sit on the base URL or every signature is wrong.
KALSHI_API_PREFIX = "/trade-api/v2"


class Settings(BaseSettings):
    # hide_input_in_errors keeps a rejected secret out of the ValidationError text.
    model_config = SettingsConfigDict(env_file=".env", extra="forbid", hide_input_in_errors=True)

    postgres_dsn: str = "postgresql://postgres:postgres@localhost:5432/pme"
    redis_url: str = "redis://localhost:6379/0"
    s3_endpoint_url: str = "http://localhost:8333"
    s3_bucket: str = "pme-bronze"
    s3_prefix: str = "bronze"

    # Injected at deploy (plan task 20). The id is not secret, so it stays a plain `str`,
    # unlike the key below.
    s3_access_key_id: str = ""
    # A `SecretStr`, never a `str`: `hide_input_in_errors` keeps it out of a
    # ValidationError, and pydantic masks it in repr and model_dump, so it cannot reach
    # a log through either. The empty default follows `kalshi_key_id`: an unset
    # credential must not stop the process from importing, so the first upload fails
    # visibly and the writer spills the segment instead (plan D-11, task 16).
    s3_secret_access_key: SecretStr = SecretStr("")
    # Part of the SigV4 credential scope, so the client needs one; the local SeaweedFS
    # does not check it.
    s3_region: str = "us-east-1"

    kalshi_key_id: str = ""
    # A path only: the key material is read at use and never stored here, so it
    # cannot reach a log through repr or model_dump.
    kalshi_private_key_path: Path = Path("secrets/kalshi.pem")
    # Kalshi documents its tiers in tokens per second, with 10 tokens the default cost
    # of one request, so the tier and its lane shares are in the venue's unit (P6-D6).
    # Capture, REST discovery and backfill are separate processes that each copy the
    # bucket, so the three shares are shares of one account budget and must sum to at
    # most the tier (P6-D7). The 0.8 derating is applied where the budget is built, not
    # here: the operator enters the true tier.
    kalshi_tier_tokens_per_s: int = Field(default=200, ge=1)
    kalshi_tier_tokens_per_s_capture: int = Field(default=120, ge=0)
    kalshi_tier_tokens_per_s_rest: int = Field(default=40, ge=0)
    kalshi_tier_tokens_per_s_backfill: int = Field(default=40, ge=0)
    # A plain `str`, not `AnyHttpUrl`: the value is used as an httpx `base_url`, and an
    # object type would leak into every caller for no extra safety here.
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

    # Plan D-11: a rotation window is what bounds a SIGKILL's loss to one window, so
    # both bounds are positive rather than "0 means unlimited".
    bronze_rotate_bytes: int = Field(default=256 * 1024 * 1024, gt=0)
    bronze_rotate_seconds: float = Field(default=300.0, gt=0)
    # One flush holds its batch in RAM whole (D-04), so this is a memory bound on the
    # process, not a hint.
    bronze_buffer_bytes: int = Field(default=64 * 1024 * 1024, gt=0)
    # On its own volume, never shared with Postgres, Redis or the object store: a spill
    # that fills the disk must not stop the database or the upload target (task 20).
    bronze_spill_dir: Path = Path("spill/bronze")

    spill_buffer_bytes: int = Field(default=512 * 1024 * 1024, gt=0)

    @field_validator("kalshi_api_url")
    @classmethod
    def _kalshi_api_url_keeps_the_signed_prefix(cls, value: str) -> str:
        """A base URL without the prefix produces a signature the venue reads as a bad key.

        The prefix is inside `timestamp + METHOD + path`, so an unprefixed base URL signs
        `/account/endpoint_costs` and the venue answers `INVALID_API_KEY_SIGNATURE` — a
        silent misconfiguration that looks like a credential problem. One trailing `/` is
        the same URL written another way, so it is tolerated and normalised away.
        """
        base = value.rstrip("/")
        parsed = urlsplit(base)
        # A suffix check alone accepts `trade-api/v2` and ` /trade-api/v2`, and both pass
        # import and then die on the first request as an `httpx.UnsupportedProtocol`: a
        # configuration fault that surfaces mid-capture instead of at start-up. The client
        # needs a scheme and a host, so they are required here.
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.query:
            raise ValueError(
                f"kalshi_api_url {value!r} is not an absolute http(s) base URL with no "
                f"query, so no request can be built from it and no signature over the "
                f"{KALSHI_API_PREFIX!r} prefix can be produced: an unprefixed or relative "
                "value ends in INVALID_API_KEY_SIGNATURE, which reads as a bad key"
            )
        # `https://user:pw@host/trade-api/v2` parses with a hostname, so it would pass the
        # check above and then httpx would put `Authorization: Basic ...` on every request
        # to the venue. The venue's credentials are the KALSHI-ACCESS-* headers, and a base
        # URL carrying its own is a second, invisible credential path.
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

    @model_validator(mode="after")
    def _kalshi_lane_shares_fit_the_tier(self) -> Self:
        """Three lane buckets sized at the full tier allow three times the account rate.

        Nothing downstream can detect the overrun: each process stays under its own
        limit and the venue sees a 429 storm instead. So the sum is refused here, where
        the operator can still see which numbers disagree (P6-D7).
        """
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


# Fail-closed by design: the required fields come from the environment, not arguments.
settings = Settings()  # type: ignore[call-arg]
