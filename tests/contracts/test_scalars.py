"""The signed-string boundary (anchor lines 126-128, 381, 552).

Every probe here is about a number the venue published: a price below half a
micro must refuse rather than become `0`, and off-grid text must refuse rather
than be rounded into a price nobody published.
"""

import json
import pathlib
import time
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import given
from hypothesis import settings as hyp_settings
from hypothesis import strategies as st
from pydantic import BaseModel, ValidationError

from pme.contracts.enums import ReasonCode
from pme.contracts.quantity import Refusal, StrictInt
from pme.contracts.scalars import (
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


# --- The magnitude bound: attacker-controlled text cannot buy time or an
# exception (anchor line 552) -------------------------------------------------
# `_read_decimal` costs whatever the text makes it cost: `"1e999998"` is 8 bytes
# that used to raise `decimal.Overflow` out of a function whose contract is to
# return a `Refusal`, and `"1e400000"` used to spend seconds building a 400k-digit
# int. Both are refusals now, and the wall clock below is the lock: a loose 2 s
# ceiling on 12 conversions, where the old path took ~21 s for a single one, so a
# loaded CI box cannot turn this green by being slow and cannot turn it red by
# being merely busy.

ABSURD_MAGNITUDES = ("1e999998", "-1e999998", "1e400000", "1e16")


@pytest.mark.parametrize("text", ABSURD_MAGNITUDES)
def test_parse_count_micros_refuses_an_absurd_magnitude(text: str) -> None:
    result = parse_count_micros(text)

    assert isinstance(result, Refusal), f"{text!r} returned {result!r} instead of a Refusal"
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", ABSURD_MAGNITUDES)
def test_parse_fixed_refuses_an_absurd_magnitude(text: str) -> None:
    result = parse_fixed(text, 1_000_000)

    assert isinstance(result, Refusal), f"{text!r} returned {result!r} instead of a Refusal"
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", ABSURD_MAGNITUDES)
def test_parse_price_micros_refuses_an_absurd_magnitude(text: str) -> None:
    result = parse_price_micros(text)

    assert isinstance(result, Refusal), f"{text!r} returned {result!r} instead of a Refusal"
    assert result.reason is ReasonCode.TICK_OFF_GRID


def test_the_absurd_magnitudes_cost_no_noticeable_time() -> None:
    """A refusal must also be cheap: the digits are the attacker's, the CPU is ours."""
    started = time.perf_counter()

    for text in ABSURD_MAGNITUDES:
        parse_count_micros(text)
        parse_fixed(text, 1_000_000)
        parse_price_micros(text)

    elapsed_s = time.perf_counter() - started
    assert elapsed_s < 2.0, f"{len(ABSURD_MAGNITUDES) * 3} refusals took {elapsed_s:.3f} s"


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


VENUE_ABSURD_MAGNITUDES: tuple[float | int | str | Decimal, ...] = (
    "1e100000",
    Decimal("1e100000"),
    10**16,
    # 5000 digits is past CPython's 4300-digit str/int conversion limit, so this
    # locks the two-step fix: the int branch must not go through `str`, and the
    # message must not repr the value either.
    10**5000,
)


# Explicit ids: pytest builds a parametrize id with `str(value)`, which is itself
# the 4300-digit limit this suite is locking. The ids must not be derived.
VENUE_ABSURD_IDS = ["1e100000-str", "1e100000-Decimal", "1e16-int", "1e5000-int"]


@pytest.mark.parametrize("value", VENUE_ABSURD_MAGNITUDES, ids=VENUE_ABSURD_IDS)
def test_parse_venue_float_raises_out_of_range_on_an_absurd_magnitude(
    value: float | int | str | Decimal,
) -> None:
    """The bound in `_read_decimal` applies here too, with a contract-shaped message.

    Without it, `value * 1e6` hits CPython's 4300-digit int/str limit and the
    caller sees a message about string digits rather than about the venue number.
    """
    with pytest.raises(ValueError, match="out of range"):
        parse_venue_float(value)


def test_the_absurd_venue_magnitudes_cost_no_noticeable_time() -> None:
    """The digits are the venue's, the CPU is ours: the bound must fire before scaling."""
    started = time.perf_counter()

    for value in VENUE_ABSURD_MAGNITUDES:
        with pytest.raises(ValueError, match="out of range"):
            parse_venue_float(value)

    elapsed_s = time.perf_counter() - started
    assert elapsed_s < 2.0, f"{len(VENUE_ABSURD_MAGNITUDES)} refusals took {elapsed_s:.3f} s"


def test_parse_venue_float_range_message_names_the_exponent_not_the_value() -> None:
    """A 5001-digit value must be reported by exponent, never by repr.

    `{value!r}` on `10**5000` raises the CPython 4300-digit `ValueError` itself,
    so the range message would arrive as a complaint about string digits instead
    of a complaint about the venue number. Both halves are asserted: the contract
    shape, and the absence of the digit-limit text.
    """
    started = time.perf_counter()

    with pytest.raises(ValueError) as raised:
        parse_venue_float(10**5000)

    elapsed_s = time.perf_counter() - started
    message = str(raised.value)
    assert "out of range" in message, message
    assert "exponent 5000" in message, message
    assert "exceeds the limit" not in message.lower(), message
    assert "digits" not in message.lower(), message
    assert elapsed_s < 1.0, f"one refusal took {elapsed_s:.3f} s"


def test_parse_venue_float_holds_the_boundary_on_both_sides() -> None:
    """1e15 converts, 1e16 does not: the bound is a boundary, not a mood."""
    assert parse_venue_float(10**15) == 10**21
    assert parse_venue_float("1e15") == 10**21

    for refused in (10**16, "1e16"):
        with pytest.raises(ValueError, match="out of range"):
            parse_venue_float(refused)


def test_parse_venue_float_keeps_the_non_finite_message_apart_from_the_range_one() -> None:
    """Two structural faults, two messages: a caller must not confuse them."""
    with pytest.raises(ValueError, match="not finite"):
        parse_venue_float(str(float("nan")))
    with pytest.raises(ValueError, match="out of range"):
        parse_venue_float("1e100000")


def test_parse_venue_float_accepts_the_largest_venue_magnitude() -> None:
    """The bound sits above every real field: 1e15 micros still converts."""
    assert parse_venue_float("1e15") == 10**21
    assert parse_venue_float(0.45) == 450_000
    assert parse_venue_float(1) == 1_000_000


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
