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
    _MAX_NUMERIC_CHARS,
    is_on_tick,
    parse_count_micros,
    parse_fixed,
    parse_price_micros,
    parse_venue_float,
    shown,
)

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


class Strict(BaseModel):
    n: StrictInt


def captured_34dp_price() -> str:
    payload = json.loads((FIXTURES / "gamma_price_34dp.json").read_text())
    prices: list[str] = json.loads(payload["outcomePrices"])
    return prices[0]


def test_parse_fixed_scales_two_decimal_places() -> None:
    assert parse_fixed("10.00", 100) == 1000


def test_strict_int_field_rejects_the_string_the_parser_accepts() -> None:
    bad_value: Any = "10.00"
    with pytest.raises(ValidationError):
        Strict(n=bad_value)
    assert parse_fixed("10.00", 100) == 1000


def test_price_below_half_a_micro_refuses_instead_of_rounding_to_zero() -> None:
    result = parse_price_micros(captured_34dp_price())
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
    result = parse_price_micros(text)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", ["1.000001", "1.5", "999"])
def test_parse_price_micros_refuses_a_price_above_one_dollar(text: str) -> None:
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
    result = parse_fixed("0.0000001", 1_000_000)
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID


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
    assert parse_venue_float("0.9999995") == 1_000_000
    assert parse_venue_float("0.0000015") == 2


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_parse_venue_float_raises_on_a_non_finite_number(value: float) -> None:
    with pytest.raises(ValueError):
        parse_venue_float(value)


@pytest.mark.parametrize("text", ["abc", "", "1,5", "0x10", "30000 dollars"])
def test_parse_venue_float_raises_a_value_error_on_a_non_numeric_string(text: str) -> None:
    with pytest.raises(ValueError, match="not usable") as raised:
        parse_venue_float(text)

    assert not isinstance(raised.value, ArithmeticError)


def test_parse_venue_float_raises_on_a_boolean() -> None:
    boolean: Any = True
    with pytest.raises(TypeError):
        parse_venue_float(boolean)


VENUE_ABSURD_MAGNITUDES: tuple[float | int | str | Decimal, ...] = (
    "1e100000",
    Decimal("1e100000"),
    10**16,
    10**5000,
)


VENUE_ABSURD_IDS = ["1e100000-str", "1e100000-Decimal", "1e16-int", "1e5000-int"]


@pytest.mark.parametrize("value", VENUE_ABSURD_MAGNITUDES, ids=VENUE_ABSURD_IDS)
def test_parse_venue_float_raises_out_of_range_on_an_absurd_magnitude(
    value: float | int | str | Decimal,
) -> None:
    with pytest.raises(ValueError, match="out of range"):
        parse_venue_float(value)


def test_the_absurd_venue_magnitudes_cost_no_noticeable_time() -> None:
    started = time.perf_counter()

    for value in VENUE_ABSURD_MAGNITUDES:
        with pytest.raises(ValueError, match="out of range"):
            parse_venue_float(value)

    elapsed_s = time.perf_counter() - started
    assert elapsed_s < 2.0, f"{len(VENUE_ABSURD_MAGNITUDES)} refusals took {elapsed_s:.3f} s"


def test_parse_venue_float_range_message_names_the_exponent_not_the_value() -> None:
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
    assert parse_venue_float(10**15) == 10**21
    assert parse_venue_float("1e15") == 10**21

    for refused in (10**16, "1e16"):
        with pytest.raises(ValueError, match="out of range"):
            parse_venue_float(refused)


def test_parse_venue_float_keeps_the_non_finite_message_apart_from_the_range_one() -> None:
    with pytest.raises(ValueError, match="not finite"):
        parse_venue_float(str(float("nan")))
    with pytest.raises(ValueError, match="out of range"):
        parse_venue_float("1e100000")


def test_parse_venue_float_accepts_the_largest_venue_magnitude() -> None:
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


LONG_TEXT_PARSERS = [
    pytest.param(lambda text: parse_fixed(text, 1_000_000), id="parse_fixed"),
    pytest.param(parse_count_micros, id="parse_count_micros"),
    pytest.param(parse_price_micros, id="parse_price_micros"),
]


def test_the_numeric_length_bound_is_64_and_digits_at_bound_still_parse() -> None:
    assert _MAX_NUMERIC_CHARS == 64

    at_bound = "0" * 62 + ".0"
    assert len(at_bound) == 64
    assert parse_fixed(at_bound, 100) == 0
    assert parse_price_micros("0.42") == 420_000
    assert parse_count_micros("13.00") == 1_300


def test_a_65_char_numeric_string_is_refused_naming_its_length_and_not_the_input() -> None:
    text = "1234567890" * 6 + "12345"
    assert len(text) == 65

    result = parse_price_micros(text)

    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID
    assert "65" in result.detail and str(_MAX_NUMERIC_CHARS) in result.detail, result.detail
    assert text not in result.detail
    assert len(result.detail) < 120, result.detail


@pytest.mark.parametrize("parse", LONG_TEXT_PARSERS)
def test_a_million_char_digit_string_is_refused_quickly(
    parse: Any,
) -> None:
    huge = "9" * 1_000_000

    started = time.perf_counter()
    result = parse(huge)
    elapsed_s = time.perf_counter() - started

    assert len(huge) == 1_000_000
    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID
    assert "1000000" in result.detail and str(_MAX_NUMERIC_CHARS) in result.detail
    assert huge not in result.detail
    assert elapsed_s < 1.0, f"a million-digit refusal took {elapsed_s:.3f} s"


@pytest.mark.parametrize("text", ["not-a-number", "z" * 64], ids=["short", "at-bound"])
def test_an_invalid_string_within_the_bound_keeps_the_not_a_decimal_wording(text: str) -> None:
    assert len(text) <= _MAX_NUMERIC_CHARS

    result = parse_fixed(text, 100)

    assert isinstance(result, Refusal)
    assert result.reason is ReasonCode.TICK_OFF_GRID
    assert result.detail == f"not a decimal: {text!r}"
    assert shown(text) == repr(text)


def test_the_shown_value_is_bounded_past_the_numeric_length_limit() -> None:
    long_text = "x" * 100

    rendered = shown(long_text)

    assert rendered == f"{'x' * 16!r}... (100 chars)"
    assert long_text not in rendered
    assert shown("x" * 64) == repr("x" * 64)
    assert shown("x" * 65) == f"{'x' * 16!r}... (65 chars)"
    assert shown("") == "''"
