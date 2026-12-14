from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import QtyBasis, ReasonCode, Unit

StrictInt = Annotated[int, Field(strict=True)]
Micros = Annotated[int, Field(strict=True, ge=0)]
PriceMicros = Annotated[int, Field(strict=True, ge=0, le=1_000_000)]


class BasketBasisMismatch(ValueError):
    pass


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Quantified(_Frozen):
    value: StrictInt
    unit: Unit
    qty_basis: QtyBasis


class Refusal(_Frozen):
    reason: ReasonCode
    detail: str

    @model_validator(mode="after")
    def _detail_must_say_something(self) -> Self:
        if not self.detail.strip():
            raise ValueError("Refusal.detail must be non-empty: a code alone is not evidence")
        return self


def assert_same_basis(*quantities: Quantified) -> None:
    bases = {quantity.qty_basis for quantity in quantities}
    if len(bases) > 1:
        reported = ", ".join(f"{quantity.unit}={quantity.qty_basis}" for quantity in quantities)
        raise BasketBasisMismatch(f"basket legs disagree on qty_basis after conversion: {reported}")
