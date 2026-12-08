"""Trades, resolutions and fee specs (anchor lines 61-65, 92-97, 316).

Three venue facts shape this module:

- `proposed_price: 69` is the UNSET sentinel, not a price (anchor line 92). It
  decodes to `None`, so no downstream arithmetic can read it as $0.69;
- a resolution records its payout per share (0, 0.5 or 1) and
  `symmetric_payout` is a stored fact, not something a later reader infers
  (anchor line 316). A pair whose legs ever resolved differently is barred from
  AUTO;
- fees are versioned data. `fee_multiplier` is integer micros and the fee rate
  and exponent are `Decimal`: there is no float field anywhere in this module,
  because one float in a fee is a wrong L3 at every clip.
"""

from decimal import Decimal
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .enums import QtyBasis
from .quantity import Micros, PriceMicros, Refusal, StrictInt
from .scalars import _MAX_ADJUSTED_EXPONENT, _read_decimal

TakerSide = Literal["buy", "sell"]
UNSET_PROPOSED_PRICE = 69
# A binary market pays two sides. A longer array is a combo, and a combo is a
# refusal rather than an N-way payout this contract cannot price.
BINARY_PAYOUT_COUNT = 2


class Trade(BaseModel):
    """One venue print. `ts_exchange_ms` is never part of a key (anchor line 278)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    outcome_index: StrictInt = Field(ge=0)
    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis
    taker_side: TakerSide
    ts_exchange_ms: int | None = None
    ts_recv_ms: int = Field(ge=0)
    # Required, because `trade.venue_trade_id` is NOT NULL and part of the idempotency
    # key: a print with no venue id cannot be stored, so it must not validate here.
    venue_trade_id: str = Field(min_length=1)


class Resolution(BaseModel):
    """What the venue paid, per share, and which adjudicator said so."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    observed_at_ms: int = Field(ge=0)
    status: str = Field(min_length=1)
    # MICRO-USDC per share: 0, 500_000 or 1_000_000 for a binary market.
    payouts_micro_usdc: tuple[Micros, ...]
    settlement_value_micros: int | None = None
    settlement_ts_ms: int | None = Field(default=None, ge=0)
    # Stored, not inferred: `None` means "not yet observed", never "unknown, assume equal".
    symmetric_payout: bool | None = None
    resolution_source: str | None = None
    # StrictInt, so a JSON `true` is refused instead of becoming a 1 micro price. The
    # bounds mirror the column's CHECK: a price outside [0, 1_000_000] is refused here
    # rather than dying as a CheckViolation inside an ingest batch.
    proposed_price: Annotated[int, Field(strict=True, ge=0, le=1_000_000)] | None = None

    @field_validator("proposed_price", mode="before")
    @classmethod
    def _decode_unset_sentinel(cls, value: object) -> object:
        # Polymarket puts numbers in JSON strings (anchor line 76), so `"69"`,
        # `"69.0"` and `69` must decode alike. Without the string branch the
        # sentinel slips through to an int and reads as a real $0.000069 price.
        #
        # The parse is `scalars._read_decimal`, not a second `Decimal()` call: that is the
        # one place that bounds the exponent, and `"1e999998"` is 8 bytes of untrusted
        # venue input that otherwise builds a 3.3 Mbit int (measured: 22 s). A `Refusal`
        # here leaves the raw value to pydantic, which rejects it as a non-price.
        if isinstance(value, str):
            decoded = _read_decimal(value)
            if isinstance(decoded, Refusal):
                return value
            if decoded == UNSET_PROPOSED_PRICE:
                return None
            if decoded != decoded.to_integral_value():
                return value
            return int(decoded)
        return None if value == UNSET_PROPOSED_PRICE else value

    @field_validator("payouts_micro_usdc")
    @classmethod
    def _binary_payout_length(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if len(value) != BINARY_PAYOUT_COUNT:
            raise ValueError(
                f"a binary resolution carries {BINARY_PAYOUT_COUNT} payouts, got {len(value)}"
            )
        return value

    @model_validator(mode="after")
    def _symmetric_payout_follows_the_payouts(self) -> Self:
        if any(payout > 1_000_000 for payout in self.payouts_micro_usdc):
            raise ValueError("a payout per share cannot exceed 1_000_000 micros")
        observed = len(set(self.payouts_micro_usdc)) == 1
        if self.symmetric_payout is None:
            # `mode="after"` validators may not mutate a frozen model by attribute,
            # so the derived value is set through the model's own constructor path.
            object.__setattr__(self, "symmetric_payout", observed)
        elif self.symmetric_payout != observed:
            raise ValueError(
                "symmetric_payout contradicts payouts_micro_usdc: "
                f"stated {self.symmetric_payout}, payouts {self.payouts_micro_usdc}"
            )
        return self


class FeeSpec(BaseModel):
    """One versioned fee rule. `exponent != 1` is stored and refused later by P20."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    venue: str = Field(min_length=1)
    spec_hash: str = Field(min_length=1)
    fee_type: str = Field(min_length=1)
    # Kalshi's `M`, an integer multiplier in micros, never a float.
    fee_multiplier: StrictInt = Field(ge=0)
    rate: Decimal
    exponent: Decimal = Decimal(1)
    effective_from_ms: int = Field(ge=0)
    effective_to_ms: int | None = None
    market_class: str = Field(min_length=1)

    @field_validator("rate", "exponent", mode="before")
    @classmethod
    def _no_float_fee_math(cls, value: object) -> object:
        if isinstance(value, (float, bool)):
            raise TypeError(
                "fee rate and exponent are Decimal: a float here is imprecise before it is stored"
            )
        return value

    @field_validator("rate", "exponent")
    @classmethod
    def _fee_decimal_is_bounded(cls, value: Decimal) -> Decimal:
        """The same magnitude bound `scalars._read_decimal` applies, for the same reason.

        `rate` is venue data and is later multiplied by a clip. `1E+999998` passes parsing,
        then raises `decimal.Overflow` inside the L3 arithmetic, where an exception is a dead
        delta handler rather than a `NOT_COMPUTED` rung (anchor line 552).

        `value and` guards zero: `Decimal("0E+20").adjusted()` is 20 although the number is 0,
        so an exponent bound alone would refuse a legitimate zero fee. The same guard is in
        `scalars._read_decimal` and `scalars.parse_venue_float`, so the three agree.
        """
        if not value.is_finite():
            raise ValueError("fee rate and exponent must be finite")
        if value and value.adjusted() > _MAX_ADJUSTED_EXPONENT:
            raise ValueError(f"fee value magnitude is out of range: exponent {value.adjusted()}")
        return value
