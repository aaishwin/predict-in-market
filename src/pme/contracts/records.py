from decimal import Decimal
from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from .enums import QtyBasis
from .quantity import FrozenModel, Micros, PriceMicros, Refusal, StrictInt
from .scalars import MAX_ADJUSTED_EXPONENT, read_decimal

TakerSide = Literal["buy", "sell"]
UNSET_PROPOSED_PRICE = 69
BINARY_PAYOUT_COUNT = 2


class Trade(FrozenModel):
    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    outcome_index: StrictInt = Field(ge=0)
    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis
    taker_side: TakerSide
    ts_exchange_ms: int | None = None
    ts_recv_ms: int = Field(ge=0)
    venue_trade_id: str = Field(min_length=1)


class Resolution(FrozenModel):
    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    observed_at_ms: int = Field(ge=0)
    status: str = Field(min_length=1)
    payouts_micro_usdc: tuple[Micros, ...]
    settlement_value_micros: int | None = None
    settlement_ts_ms: int | None = Field(default=None, ge=0)
    symmetric_payout: bool | None = None
    resolution_source: str | None = None
    proposed_price: Annotated[int, Field(strict=True, ge=0, le=1_000_000)] | None = None

    @field_validator("proposed_price", mode="before")
    @classmethod
    def decode_unset_sentinel(cls, value: object) -> object:
        if not isinstance(value, str):
            return None if value == UNSET_PROPOSED_PRICE else value
        decoded = read_decimal(value)
        if isinstance(decoded, Refusal) or decoded != decoded.to_integral_value():
            return value
        return None if decoded == UNSET_PROPOSED_PRICE else int(decoded)

    @field_validator("payouts_micro_usdc")
    @classmethod
    def binary_payout_length(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if len(value) != BINARY_PAYOUT_COUNT:
            raise ValueError(
                f"a binary resolution carries {BINARY_PAYOUT_COUNT} payouts, got {len(value)}"
            )
        return value

    @model_validator(mode="after")
    def payouts_are_a_binary_pair(self) -> Self:
        payouts = self.payouts_micro_usdc
        if max(payouts) > 1_000_000:
            raise ValueError("a payout per share cannot exceed 1_000_000 micros")
        observed = len(set(payouts)) == 1
        if self.symmetric_payout is None:
            object.__setattr__(self, "symmetric_payout", observed)
        elif self.symmetric_payout != observed:
            raise ValueError(
                "symmetric_payout contradicts payouts_micro_usdc: "
                f"stated {self.symmetric_payout}, payouts {payouts}"
            )
        return self


class FeeSpec(FrozenModel):
    venue: str = Field(min_length=1)
    spec_hash: str = Field(min_length=1)
    fee_type: str = Field(min_length=1)
    fee_multiplier: StrictInt = Field(ge=0)
    rate: Decimal
    exponent: Decimal = Decimal(1)
    effective_from_ms: int = Field(ge=0)
    effective_to_ms: int | None = None
    market_class: str = Field(min_length=1)

    @field_validator("rate", "exponent", mode="before")
    @classmethod
    def no_float_fee_math(cls, value: object) -> object:
        if isinstance(value, (float, bool)):
            raise TypeError(
                "fee rate and exponent are Decimal: a float here is imprecise before it is stored"
            )
        return value

    @field_validator("rate", "exponent")
    @classmethod
    def fee_decimal_is_bounded(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("fee rate and exponent must be finite")
        if value and value.adjusted() > MAX_ADJUSTED_EXPONENT:
            raise ValueError(f"fee value magnitude is out of range: exponent {value.adjusted()}")
        return value
