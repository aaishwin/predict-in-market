from typing import Any

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import ValidationError

from pme.contracts import (
    Clip,
    EdgeLadder,
    PaperFill,
    QtyBasis,
    Realization,
    ReasonCode,
    Refusal,
    Rung,
    RungStatus,
    Unit,
    ladder_refusal,
)

RUNG_COUNT = 5
CLIP = 100
FILL_RISK_MICROS = 10_000


def computed_rung(index: int, value: int) -> Rung:
    return Rung(
        value=value,
        unit=Unit.BPS if index == 0 else Unit.MICROS,
        qty_basis=QtyBasis.CONTRACT,
        status=RungStatus.COMPUTED,
    )


def refused_rung(index: int, reason: ReasonCode) -> Rung:
    return Rung(
        value=None,
        unit=Unit.BPS if index == 0 else Unit.MICROS,
        qty_basis=QtyBasis.CONTRACT,
        status=RungStatus.NOT_COMPUTED,
        reason=reason,
    )


def build_ladder(rungs: Any, **overrides: Any) -> EdgeLadder:
    fields: dict[str, Any] = {
        "pair_id": "pair-1",
        "direction": "D1",
        "clip_micros": CLIP,
        "clip_basis": QtyBasis.CONTRACT,
        "realization": Realization.SETTLEMENT,
        "fee_spec_version": "fee-v1",
        "haircut_spec_version": "haircut-v1",
        "fill_risk_micros": FILL_RISK_MICROS,
        "market_version_a": "mv-a",
        "market_version_b": "mv-b",
        "snapshot_a": "snap-a",
        "snapshot_b": "snap-b",
        "rungs": rungs,
        "computed_at_ms": 1_800_000_000_000,
    }
    fields.update(overrides)
    return EdgeLadder(**fields)


def computed_ladder() -> EdgeLadder:
    return build_ladder(
        (
            computed_rung(0, 0),
            computed_rung(1, 1_000_000),
            computed_rung(2, 1_000_000),
            computed_rung(3, -980_900),
            computed_rung(4, -1_980_900),
        )
    )


def test_worked_example_a_stores_negative_rungs() -> None:
    ladder = computed_ladder()

    assert ladder.rungs[3].value == -980_900
    assert ladder.rungs[3].status is RungStatus.COMPUTED
    assert ladder.rungs[4].value == -1_980_900


def test_worked_example_a_l4_follows_from_l3_and_fill_risk() -> None:
    ladder = computed_ladder()

    l3 = ladder.rungs[3].value
    l4 = ladder.rungs[4].value
    assert l3 is not None
    assert l4 is not None
    assert l4 == l3 - CLIP * ladder.fill_risk_micros


def test_not_computed_rung_rejects_a_value() -> None:
    with pytest.raises(ValidationError, match="value and status disagree"):
        Rung(
            value=5,
            unit=Unit.MICROS,
            qty_basis=QtyBasis.CONTRACT,
            status=RungStatus.NOT_COMPUTED,
            reason=ReasonCode.NO_BOOK,
        )


def test_computed_rung_requires_a_value() -> None:
    with pytest.raises(ValidationError, match="value and status disagree"):
        Rung(
            value=None,
            unit=Unit.MICROS,
            qty_basis=QtyBasis.CONTRACT,
            status=RungStatus.COMPUTED,
        )


def test_not_computed_rung_requires_a_reason() -> None:
    with pytest.raises(ValidationError, match="requires a reason code"):
        Rung(
            value=None,
            unit=Unit.MICROS,
            qty_basis=QtyBasis.CONTRACT,
            status=RungStatus.NOT_COMPUTED,
        )


def test_computed_rung_rejects_a_reason() -> None:
    with pytest.raises(ValidationError, match="cannot carry a reason"):
        Rung(
            value=5,
            unit=Unit.MICROS,
            qty_basis=QtyBasis.CONTRACT,
            status=RungStatus.COMPUTED,
            reason=ReasonCode.NO_BOOK,
        )


def test_four_rungs_rejected() -> None:
    with pytest.raises(ValidationError):
        build_ladder(
            (
                computed_rung(0, 0),
                computed_rung(1, 1),
                computed_rung(2, 2),
                computed_rung(3, 3),
            )
        )


def test_six_rungs_rejected() -> None:
    with pytest.raises(ValidationError):
        build_ladder(
            (
                computed_rung(0, 0),
                computed_rung(1, 1),
                computed_rung(2, 2),
                computed_rung(3, 3),
                computed_rung(4, 4),
                computed_rung(4, 5),
            )
        )


def test_bps_on_a_total_rung_rejected() -> None:
    rungs = list(computed_ladder().rungs)
    rungs[1] = Rung(
        value=1_000_000,
        unit=Unit.BPS,
        qty_basis=QtyBasis.CONTRACT,
        status=RungStatus.COMPUTED,
    )

    with pytest.raises(ValidationError, match="rungs 1-4 are totals in micros"):
        build_ladder(tuple(rungs))


def test_micros_on_the_rate_rung_rejected() -> None:
    rungs = list(computed_ladder().rungs)
    rungs[0] = Rung(
        value=10,
        unit=Unit.MICROS,
        qty_basis=QtyBasis.CONTRACT,
        status=RungStatus.COMPUTED,
    )

    with pytest.raises(ValidationError, match="rung 0 is a rate in bps"):
        build_ladder(tuple(rungs))


def test_rung_basis_must_equal_clip_basis() -> None:
    rungs = list(computed_ladder().rungs)
    rungs[1] = Rung(
        value=1_000_000,
        unit=Unit.MICROS,
        qty_basis=QtyBasis.SHARE,
        status=RungStatus.COMPUTED,
    )

    with pytest.raises(ValidationError, match="rung basis must equal clip_basis"):
        build_ladder(tuple(rungs))


def test_zero_fill_risk_rejected() -> None:
    with pytest.raises(ValidationError):
        build_ladder(computed_ladder().rungs, fill_risk_micros=0)


def test_clip_carries_its_basis() -> None:
    assert Clip(qty_micros=100, qty_basis=QtyBasis.CONTRACT) != Clip(
        qty_micros=100, qty_basis=QtyBasis.SHARE
    )


def test_all_rungs_refused_by_one_code_is_a_row_refusal() -> None:
    ladder = build_ladder(
        tuple(refused_rung(index, ReasonCode.CROSSED_BOOK) for index in range(RUNG_COUNT))
    )

    refusal = ladder_refusal(ladder)

    assert isinstance(refusal, Refusal)
    assert refusal.reason is ReasonCode.CROSSED_BOOK
    assert refusal.detail.strip()


def test_all_rungs_computed_is_not_a_row_refusal() -> None:
    assert ladder_refusal(computed_ladder()) is None


def test_mixed_rungs_is_not_a_row_refusal() -> None:
    rungs = list(computed_ladder().rungs)
    rungs[4] = refused_rung(4, ReasonCode.HAIRCUT_UNSET)

    assert ladder_refusal(build_ladder(tuple(rungs))) is None


@given(
    st.lists(st.sampled_from(list(RungStatus)), min_size=RUNG_COUNT, max_size=RUNG_COUNT),
    st.lists(st.sampled_from(list(ReasonCode)), min_size=RUNG_COUNT, max_size=RUNG_COUNT),
    st.lists(
        st.integers(min_value=-5_000_000, max_value=5_000_000),
        min_size=RUNG_COUNT,
        max_size=RUNG_COUNT,
    ),
)
@hyp_settings(max_examples=50, deadline=None)
def test_a_row_refusal_implies_every_rung_is_not_computed(
    statuses: list[RungStatus], reasons: list[ReasonCode], values: list[int]
) -> None:
    rungs = []
    for index, (status, value) in enumerate(zip(statuses, values, strict=True)):
        if status is RungStatus.COMPUTED:
            rungs.append(computed_rung(index, value))
        else:
            rungs.append(refused_rung(index, reasons[0]))
    ladder = build_ladder(tuple(rungs))

    refusal = ladder_refusal(ladder)

    if refusal is not None:
        assert all(rung.status is RungStatus.NOT_COMPUTED for rung in ladder.rungs)
        assert refusal.reason is rungs[0].reason


def test_mixed_reasons_across_a_fully_refused_row_raises() -> None:
    rungs = list(refused_rung(index, ReasonCode.CROSSED_BOOK) for index in range(RUNG_COUNT))
    rungs[2] = refused_rung(2, ReasonCode.STALE_BOOK)

    with pytest.raises(ValueError, match="one code"):
        ladder_refusal(build_ladder(tuple(rungs)))


def test_mixed_reasons_across_a_partly_refused_row_raise() -> None:
    rungs = [
        computed_rung(0, 250),
        computed_rung(1, 120_000),
        refused_rung(2, ReasonCode.FEE_UNKNOWN),
        refused_rung(3, ReasonCode.STALE_BOOK),
        refused_rung(4, ReasonCode.FEE_UNKNOWN),
    ]
    ladder = build_ladder(tuple(rungs))

    with pytest.raises(ValueError, match="one code"):
        ladder_refusal(ladder)


def test_a_partly_refused_row_with_one_shared_code_is_not_a_row_refusal() -> None:
    rungs = [computed_rung(0, 250)] + [
        refused_rung(index, ReasonCode.FEE_UNKNOWN) for index in range(1, RUNG_COUNT)
    ]

    assert ladder_refusal(build_ladder(tuple(rungs))) is None


def test_a_fully_refused_row_with_one_shared_code_is_still_a_row_refusal() -> None:
    ladder = build_ladder(
        tuple(refused_rung(index, ReasonCode.FEE_UNKNOWN) for index in range(RUNG_COUNT))
    )

    refusal = ladder_refusal(ladder)

    assert isinstance(refusal, Refusal)
    assert refusal.reason is ReasonCode.FEE_UNKNOWN


def paper_fill(**overrides: Any) -> PaperFill:
    fields: dict[str, Any] = {
        "run_id": "run-1",
        "ladder_id": "ladder-1",
        "leg": 1,
        "qty_micros": 100,
        "qty_basis": QtyBasis.CONTRACT,
        "price_micros": 450_000,
        "fee_micros": 1_732_500,
        "reject_reason": None,
        "ts_ms": 1_800_000_000_000,
    }
    fields.update(overrides)
    return PaperFill(**fields)


def test_paper_fill_accepts_a_fill_with_no_reject_reason() -> None:
    assert paper_fill().reject_reason is None


def test_paper_fill_accepts_a_reject_reason() -> None:
    fill = paper_fill(reject_reason=ReasonCode.PRICE_BELOW_TICK)

    assert fill.reject_reason is ReasonCode.PRICE_BELOW_TICK


def test_paper_fill_leg_zero_rejected() -> None:
    with pytest.raises(ValidationError):
        paper_fill(leg=0)


def test_paper_fill_price_above_one_dollar_rejected() -> None:
    with pytest.raises(ValidationError):
        paper_fill(price_micros=1_000_001)
