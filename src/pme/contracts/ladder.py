from typing import Literal, Self

from pydantic import Field, model_validator

from .enums import QtyBasis, Realization, ReasonCode, RungStatus, Unit
from .quantity import FrozenModel, Micros, PriceMicros, Refusal, StrictInt, refuse

Direction = Literal["D1", "D2"]


class Clip(FrozenModel):
    qty_micros: Micros = Field(gt=0)
    qty_basis: QtyBasis


class Rung(FrozenModel):
    value: int | None = None
    unit: Unit
    qty_basis: QtyBasis
    status: RungStatus
    reason: ReasonCode | None = None

    @model_validator(mode="after")
    def value_and_status_agree(self) -> Self:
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


class EdgeLadder(FrozenModel):
    pair_id: str = Field(min_length=1)
    direction: Direction
    clip_micros: Micros = Field(gt=0)
    clip_basis: QtyBasis
    realization: Realization
    fee_spec_version: str = Field(min_length=1)
    haircut_spec_version: str = Field(min_length=1)
    fill_risk_micros: StrictInt = Field(gt=0)
    market_version_a: str = Field(min_length=1)
    market_version_b: str = Field(min_length=1)
    snapshot_a: str = Field(min_length=1)
    snapshot_b: str = Field(min_length=1)
    rungs: tuple[Rung, Rung, Rung, Rung, Rung]
    computed_at_ms: int = Field(ge=0)

    @model_validator(mode="after")
    def rungs_follow_the_scale(self) -> Self:
        if self.rungs[0].unit is not Unit.BPS:
            raise ValueError(f"rung 0 is a rate in bps, got {self.rungs[0].unit}")
        bad = [i for i, rung in enumerate(self.rungs[1:], start=1) if rung.unit is not Unit.MICROS]
        if bad:
            raise ValueError(f"rungs 1-4 are totals in micros; wrong unit at {bad}")
        basis = self.clip_basis
        bad = [index for index, rung in enumerate(self.rungs) if rung.qty_basis is not basis]
        if bad:
            raise ValueError(f"rung basis must equal clip_basis {basis}; wrong at {bad}")
        return self


class PaperFill(FrozenModel):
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
    return refuse(
        f"row-level guard refused before any rung was attempted ({reason.value})",
        reason=reason,
    )
