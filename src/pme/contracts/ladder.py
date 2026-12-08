"""The edge ladder as a stored row (anchor lines 330-347, 962-977).

A rung is a number or an explicit refusal, and the two never disagree: `value is
None` if and only if `status` is `NOT_COMPUTED`, and a refusal always carries a
non-empty reason. An unknown cost is never zero.

Two shape rules come straight from the anchor:

- `L0` is a rate in bps; `L1`-`L4` are totals in micros for the named clip
  (anchor line 341). Nothing may be compared across the two scales, so rung 0
  carries `bps` and rungs 1-4 carry `micros`;
- `clip_micros` and `clip_basis` live once on the row, not inside each number
  (anchor line 977), and every rung's basis must equal the clip's.
"""

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import QtyBasis, Realization, ReasonCode, RungStatus, Unit
from .quantity import Micros, PriceMicros, Refusal, StrictInt

Direction = Literal["D1", "D2"]


class Clip(BaseModel):
    """A clip is a quantity plus its basis. A bare number cannot cross venues."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    qty_micros: Micros = Field(gt=0)
    qty_basis: QtyBasis


class Rung(BaseModel):
    """One rung: a value with a unit, or a refusal with a reason."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    value: int | None = None
    unit: Unit
    qty_basis: QtyBasis
    status: RungStatus
    reason: ReasonCode | None = None

    @model_validator(mode="after")
    def _value_and_status_agree(self) -> Self:
        not_computed = self.status is RungStatus.NOT_COMPUTED
        if (self.value is None) != not_computed:
            raise ValueError(
                "a rung is a number or NOT_COMPUTED: value and status disagree "
                f"(value={self.value!r}, status={self.status})"
            )
        if not_computed and self.reason is None:
            raise ValueError("NOT_COMPUTED requires a reason code: an unknown cost is never zero")
        if not not_computed and self.reason is not None:
            raise ValueError(f"a computed rung cannot carry a reason: {self.reason}")
        return self


class EdgeLadder(BaseModel):
    """The row every later consumer reads. `rungs` is fixed at five by construction."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pair_id: str = Field(min_length=1)
    direction: Direction
    clip_micros: Micros = Field(gt=0)
    clip_basis: QtyBasis
    realization: Realization
    fee_spec_version: str = Field(min_length=1)
    haircut_spec_version: str = Field(min_length=1)
    # Anchor line 535: a zero here inflates L4, so it is rejected rather than defaulted.
    fill_risk_micros: StrictInt = Field(gt=0)
    market_version_a: str = Field(min_length=1)
    market_version_b: str = Field(min_length=1)
    snapshot_a: str = Field(min_length=1)
    snapshot_b: str = Field(min_length=1)
    rungs: tuple[Rung, Rung, Rung, Rung, Rung]
    computed_at_ms: int = Field(ge=0)

    @model_validator(mode="after")
    def _rung_units_follow_the_scale(self) -> Self:
        if self.rungs[0].unit is not Unit.BPS:
            raise ValueError(f"rung 0 is a rate in bps, got {self.rungs[0].unit}")
        offenders = [
            index
            for index, rung in enumerate(self.rungs[1:], start=1)
            if rung.unit is not Unit.MICROS
        ]
        if offenders:
            raise ValueError(f"rungs 1-4 are totals in micros; wrong unit at {offenders}")
        return self

    @model_validator(mode="after")
    def _rung_bases_match_the_clip(self) -> Self:
        offenders = [
            index for index, rung in enumerate(self.rungs) if rung.qty_basis is not self.clip_basis
        ]
        if offenders:
            raise ValueError(
                f"rung basis must equal clip_basis {self.clip_basis}; wrong at {offenders}"
            )
        return self


class PaperFill(BaseModel):
    """A simulated fill or an explicit rejection. Never a silent skip."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(min_length=1)
    ladder_id: str = Field(min_length=1)
    leg: int = Field(ge=1)
    qty_micros: Micros
    qty_basis: QtyBasis
    price_micros: PriceMicros
    fee_micros: Micros
    reject_reason: ReasonCode | None = None
    ts_ms: int = Field(ge=0)


def ladder_refusal(ladder: EdgeLadder) -> Refusal | None:
    """The row-level guard failure, or `None` when the row reached the rungs.

    Row-level guards run once per row, before any rung is attempted, and a
    failure short-circuits the row with one code (anchor line 318). So a
    row-level refusal is exactly the case where *every* rung is `NOT_COMPUTED`
    for the same reason. A row with any computed rung reached the arithmetic and
    has no row-level refusal.

    Mixed reasons across rungs is a contract violation, not a state: the caller
    built the row wrong. That check runs before the partial-row return, because
    `L2` refused for `FEE_UNKNOWN` cannot leave `L3` refused for something else.
    """

    refused = [rung for rung in ladder.rungs if rung.status == RungStatus.NOT_COMPUTED]
    if not refused:
        return None
    reasons = {rung.reason for rung in refused}
    if len(reasons) != 1:
        codes = sorted(reason.value for reason in reasons if reason)
        raise ValueError(f"a refused rung set must carry one code, got {codes}")
    if len(refused) != len(ladder.rungs):
        return None
    reason = refused[0].reason
    if not reason:  # pragma: no cover - Rung already forbids this
        raise ValueError("a refused rung always carries a reason")
    return Refusal(
        reason=reason,
        detail=f"row-level guard refused before any rung was attempted ({reason.value})",
    )
