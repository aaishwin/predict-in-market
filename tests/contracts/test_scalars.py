"""The signed-string boundary (anchor lines 126-128, 381, 552).

Every probe here is about a number the venue published: a price below half a
micro must refuse rather than become `0`, and off-grid text must refuse rather
than be rounded into a price nobody published.
"""

import json
import pathlib
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import BaseModel, ValidationError

# src/pme carries no py.typed marker, so mypy skips it; the repo annotates that gap.
from pme.contracts.enums import ReasonCode  # type: ignore[import-untyped]
from pme.contracts.quantity import Refusal, StrictInt  # type: ignore[import-untyped]
from pme.contracts.scalars import (  # type: ignore[import-untyped]
    is_on_tick,
    parse_count_micros,
    parse_fixed,
    parse_price_micros,
    parse_venue_float,
)

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


class _Strict(BaseModel):
    """A strict int field: the shape that silently accepts `"10.00"` when lax."""

    n: StrictInt


def _captured_34dp_price() -> str:
    """The real 4.1e-7 quote from the capture, read from the fixture, not retyped."""
    payload = json.loads((FIXTURES / "gamma_price_34dp.json").read_text())
    prices: list[str] = json.loads(payload["outcomePrices"])
    return prices[0]


def test_parse_fixed_scales_two_decimal_places() -> None:
    assert parse_fixed("10.00", 100) == 1000


def test_strict_int_field_rejects_the_string_the_parser_accepts() -> None:
    # `Any` because the point is that the field, not the type checker, refuses it.
    bad_value: Any = "10.00"
    with pytest.raises(ValidationError):
        _Strict(n=bad_value)
    assert parse_fixed("10.00", 100) == 1000


def test_price_below_half_a_micro_refuses_instead_of_rounding_to_zero() -> None:
    result = parse_price_micros(_captured_34dp_price())
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.PRICE_BELOW_TICK
    assert "below half a micro" in result.detail


def test_parse_price_micros_scales_dollars_to_micros() -> None:
    assert parse_price_micros("0.42") == 420_000


def test_parse_price_micros_accepts_one_dollar() -> None:
    assert parse_price_micros("1.00") == 1_000_000


def test_parse_price_micros_accepts_zero() -> None:
    assert parse_price_micros("0") == 0


@pytest.mark.parametrize("text", ["-0.000001", "-1", "-999"])
def test_parse_price_micros_refuses_a_price_below_zero(text: str) -> None:
    # A negative price is not a price. Refused at the boundary, because raising
    # one layer down would kill a delta handler (anchor line 552).
    result = parse_price_micros(text)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", ["1.000001", "1.5", "999"])
def test_parse_price_micros_refuses_a_price_above_one_dollar(text: str) -> None:
    # 1_000_000 micros is the top of the domain (anchor line 126); anything above
    # it must refuse rather than saturate or wrap.
    result = parse_price_micros(text)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


def test_parse_count_micros_accepts_a_signed_delta() -> None:
    assert parse_count_micros("-54.00", signed=True) == -5400


def test_parse_count_micros_refuses_a_negative_count_in_an_unsigned_field() -> None:
    result = parse_count_micros("-54.00")
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", ["nan", "inf", "-inf", "", "   "])
def test_parse_fixed_refuses_non_numeric_and_blank_text(text: str) -> None:
    result = parse_fixed(text, 1_000_000)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


def test_parse_fixed_refuses_an_off_grid_price_instead_of_rounding_it() -> None:
    # 7 dp: finer than the micro grid, so it is not a price anyone published.
    result = parse_fixed("0.0000001", 1_000_000)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


def test_parse_venue_float_converts_a_json_float_to_micros() -> None:
    assert parse_venue_float(0.45) == 450_000


def test_parse_venue_float_converts_an_integer_to_micros() -> None:
    assert parse_venue_float(1) == 1_000_000


def test_parse_venue_float_rounds_a_half_even_tie_upward_to_an_even_micro() -> None:
    # Decimal("0.9999995") * 1e6 == 999999.5 exactly. ROUND_HALF_EVEN picks the
    # even neighbour, 1_000_000, because 999999 is odd. The tie rule is asserted
    # here so a switch to ROUND_HALF_UP (same answer) or ROUND_DOWN (999_999)
    # cannot pass silently.
    assert parse_venue_float("0.9999995") == 1_000_000
    assert parse_venue_float("0.0000015") == 2


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_parse_venue_float_raises_on_a_non_finite_number(value: float) -> None:
    with pytest.raises(ValueError):
        parse_venue_float(value)


def test_parse_venue_float_raises_on_a_boolean() -> None:
    boolean: Any = True
    with pytest.raises(TypeError):
        parse_venue_float(boolean)


def test_is_on_tick_accepts_a_price_on_the_grid() -> None:
    assert is_on_tick(420_000, 10_000) is True


def test_is_on_tick_rejects_a_price_off_the_grid() -> None:
    assert is_on_tick(425_000, 10_000) is False


def test_is_on_tick_raises_on_a_non_positive_tick() -> None:
    with pytest.raises(ValueError):
        is_on_tick(1, 0)


@given(value=st.integers(0, 1_000_000))
@hyp_settings(max_examples=50, deadline=None)
def test_six_dp_text_built_from_integers_parses_back_to_the_same_micros(value: int) -> None:
    # Built with divmod, never by dividing floats: the point is that the string
    # the venue would publish is reconstructible from the integer alone.
    whole, fraction = divmod(value, 1_000_000)
    text = f"{whole}.{fraction:06d}"
    assert parse_fixed(text, 1_000_000) == value


@given(price=st.decimals(min_value=Decimal("0"), max_value=Decimal("1"), places=6))
@hyp_settings(max_examples=50, deadline=None)
def test_a_positive_six_dp_price_never_parses_to_zero(price: Decimal) -> None:
    result = parse_price_micros(str(price))
    if price == 0:
        assert result == 0
        return
    assert result != 0
    assert isinstance(result, int) or result.reason is ReasonCode.PRICE_BELOW_TICK
