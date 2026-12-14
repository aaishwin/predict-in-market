"""The number object and the refusal value (anchor lines 126-128, 977).

Two rules decide every type here:

- a quantity is never a bare number: `{value, unit, qty_basis}` travels together,
  because adding "100" across a contract venue and a share venue is a silent bug;
- a value the engine cannot vouch for is a `Refusal` with a reason code, never a
  zero and never an exception. Exceptions are reserved for programmer errors
  (`BasketBasisMismatch`), which must fail a test rather than be logged.

The strict-int aliases live here so every other module imports them from one
place: a lax pydantic `int` turns the string `"10.00"` into `10`, which is a
number nobody published.
"""

from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import QtyBasis, ReasonCode, Unit

# Strict: rejects "10", "10.00", True and 10.5 alike. Venue strings must go
# through `pme.contracts.scalars.parse_fixed`, which checks the quantum.
StrictInt = Annotated[int, Field(strict=True)]
Micros = Annotated[int, Field(strict=True, ge=0)]
PriceMicros = Annotated[int, Field(strict=True, ge=0, le=1_000_000)]


class BasketBasisMismatch(ValueError):
    """Legs of one basket disagree on their basis after conversion (anchor line 128).

    A `ValueError` subclass so a caller that only knows about ordinary bad input
    still catches it, while the type stays specific enough to assert on.
    """


class _Frozen(BaseModel):
    """Every contract type derives from this.

    `frozen` makes an instance immutable, so a value that crossed a trust boundary cannot be
    retyped in place; `extra="forbid"` stops a field nobody modelled from travelling through
    silently.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")


class Quantified(_Frozen):
    """A number with its unit and its basis. Never a bare scalar (anchor line 977)."""

    value: StrictInt
    unit: Unit
    qty_basis: QtyBasis


class Refusal(_Frozen):
    """An observed state the engine will not price, with the code that says why.

    Returned, never raised: a validator that raises inside a delta handler kills
    capture (anchor line 552).
    """

    reason: ReasonCode
    detail: str

    @model_validator(mode="after")
    def _detail_must_say_something(self) -> Self:
        if not self.detail.strip():
            raise ValueError("Refusal.detail must be non-empty: a code alone is not evidence")
        return self


def assert_same_basis(*quantities: Quantified) -> None:
    """Raise `BasketBasisMismatch` unless every leg reports the same basis.

    Conversion happens at one place, the leg adapter (anchor line 128). This
    function therefore compares declared bases: it is the guard that catches a
    basket whose legs were never converted.
    """
    bases = {quantity.qty_basis for quantity in quantities}
    if len(bases) > 1:
        reported = ", ".join(f"{quantity.unit}={quantity.qty_basis}" for quantity in quantities)
        raise BasketBasisMismatch(f"basket legs disagree on qty_basis after conversion: {reported}")
