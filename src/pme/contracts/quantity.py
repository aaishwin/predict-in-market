from typing import Annotated, Self, TypeVar

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import QtyBasis, ReasonCode, Unit

StrictInt = Annotated[int, Field(strict=True)]
Micros = Annotated[int, Field(strict=True, ge=0)]
PriceMicros = Annotated[int, Field(strict=True, ge=0, le=1_000_000)]


class BasketBasisMismatch(ValueError):
    pass


class FrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Quantified(FrozenModel):
    value: StrictInt
    unit: Unit
    qty_basis: QtyBasis


class Refusal(FrozenModel):
    reason: ReasonCode
    detail: str

    @model_validator(mode="after")
    def detail_must_say_something(self) -> Self:
        if not self.detail.strip():
            raise ValueError("Refusal.detail must be non-empty: a code alone is not evidence")
        return self


def refuse(detail: str, reason: ReasonCode = ReasonCode.TICK_OFF_GRID) -> Refusal:
    return Refusal(reason=reason, detail=detail)


class ParseRefused(Exception):
    def __init__(self, refusal: Refusal) -> None:
        super().__init__(refusal.detail)
        self.refusal = refusal


T = TypeVar("T")


def checked(value: T | Refusal) -> T:
    if isinstance(value, Refusal):
        raise ParseRefused(value)
    return value


def assert_same_basis(*quantities: Quantified) -> None:
    if len({quantity.qty_basis for quantity in quantities}) > 1:
        reported = ", ".join(f"{quantity.unit}={quantity.qty_basis}" for quantity in quantities)
        raise BasketBasisMismatch(f"basket legs disagree on qty_basis after conversion: {reported}")
