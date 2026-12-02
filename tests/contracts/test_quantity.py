"""`Quantified` and `Refusal`: the two shapes every number in the engine carries.

A quantity without a basis is a bare number, and a refusal without a detail is a
code with no evidence. Both are rejected at construction, not at use.
"""

from typing import Any

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import ValidationError

# src/pme carries no py.typed marker, so mypy skips it; the repo annotates that gap.
from pme.contracts.enums import QtyBasis, ReasonCode, Unit  # type: ignore[import-untyped]
from pme.contracts.quantity import (  # type: ignore[import-untyped]
    BasketBasisMismatch,
    Quantified,
    Refusal,
    assert_same_basis,
)


def _leg(basis: QtyBasis, unit: Unit = Unit.MICROS, value: int = 100) -> Quantified:
    return Quantified(value=value, unit=unit, qty_basis=basis)


def test_refusal_rejects_a_whitespace_only_detail() -> None:
    with pytest.raises(ValidationError):
        Refusal(reason=ReasonCode.NO_BOOK, detail="   ")


def test_refusal_accepts_a_non_empty_detail() -> None:
    refusal = Refusal(reason=ReasonCode.NO_BOOK, detail="x")
    assert refusal.detail == "x"


def test_assert_same_basis_accepts_two_contract_legs() -> None:
    assert_same_basis(_leg(QtyBasis.CONTRACT), _leg(QtyBasis.CONTRACT))


def test_assert_same_basis_raises_and_names_both_bases() -> None:
    with pytest.raises(BasketBasisMismatch) as excinfo:
        assert_same_basis(_leg(QtyBasis.CONTRACT), _leg(QtyBasis.SHARE))
    message = str(excinfo.value)
    assert "contract" in message
    assert "share" in message


def test_assert_same_basis_with_no_arguments_does_not_raise() -> None:
    assert_same_basis()


def test_quantified_rejects_a_string_value_rather_than_coercing_it() -> None:
    # `Any` because the whole point is to hand the field a type it must reject.
    bad_value: Any = "10"
    with pytest.raises(ValidationError):
        Quantified(value=bad_value, unit=Unit.MICROS, qty_basis=QtyBasis.CONTRACT)


@given(
    value=st.integers(0, 1_000_000),
    unit=st.sampled_from(list(Unit)),
    basis=st.sampled_from(list(QtyBasis)),
)
@hyp_settings(max_examples=50, deadline=None)
def test_quantified_round_trips_through_model_dump(value: int, unit: Unit, basis: QtyBasis) -> None:
    original = Quantified(value=value, unit=unit, qty_basis=basis)
    assert Quantified.model_validate(original.model_dump()) == original
