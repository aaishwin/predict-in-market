from decimal import Decimal, InvalidOperation, Overflow
from typing import Any

import pytest

from pme.contracts.enums import ReasonCode
from pme.contracts.quantity import Refusal
from pme.contracts.scalars import (
    _HALF_MICRO,
    _MAX_ADJUSTED_EXPONENT,
    parse_count_micros,
    parse_fixed,
    parse_price_micros,
    parse_venue_float,
)

COUNT = 100
PRICE = 1_000_000


def _read_decimal_before_fix(text: str) -> Decimal | Refusal:
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="blank numeric string")
    try:
        value = Decimal(stripped)
    except InvalidOperation:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"not a decimal: {stripped!r}")
    if not value.is_finite():
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"non-finite decimal: {stripped!r}")
    if value.adjusted() > _MAX_ADJUSTED_EXPONENT:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="magnitude")
    return value


def _parse_fixed_before_fix(text: str, quantum: int) -> int | Refusal:
    if quantum <= 0:
        raise ValueError(f"quantum must be positive, got {quantum}")
    value = _read_decimal_before_fix(text)
    if isinstance(value, Refusal):
        return value
    scaled = value * quantum
    if scaled != scaled.to_integral_value():
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="not a multiple")
    return int(scaled)


def _parse_count_before_fix(text: str, *, signed: bool = False) -> int | Refusal:
    value = _read_decimal_before_fix(text)
    if isinstance(value, Refusal):
        return value
    if value < 0 and not signed:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="negative")
    return _parse_fixed_before_fix(text, COUNT)


UNDERFLOW = [
    pytest.param(COUNT, "1E-1000030", id="count-1E-1000030"),
    pytest.param(COUNT, "9E-1000030", id="count-9E-1000030"),
    pytest.param(COUNT, "2E-999999999999999999", id="count-2E-999999999999999999"),
    pytest.param(PRICE, "2E-999999999999999999", id="price-2E-999999999999999999"),
]


@pytest.mark.parametrize(("quantum", "text"), UNDERFLOW)
def test_the_scaled_value_really_underflows_to_zero(quantum: int, text: str) -> None:
    assert Decimal(text) != 0
    assert Decimal(text) * quantum == 0


@pytest.mark.parametrize(("quantum", "text"), UNDERFLOW)
def test_the_pre_fix_body_returned_zero_for_that_input(quantum: int, text: str) -> None:
    assert _parse_fixed_before_fix(text, quantum) == 0
    assert isinstance(parse_fixed(text, quantum), Refusal)


@pytest.mark.parametrize(
    "text",
    ["2E-999999999999999999", "2E-1000027", "1E-1000027", "1E-1000030", "9E-1000030"],
)
def test_a_count_or_fixed_value_that_would_scale_to_zero_is_refused(text: str) -> None:
    for result in (
        parse_count_micros(text),
        parse_count_micros(text, signed=True),
        parse_fixed(text, COUNT),
        parse_fixed(text, PRICE),
    ):
        assert isinstance(result, Refusal), f"{text!r} returned {result!r}"
        assert result.reason is ReasonCode.TICK_OFF_GRID, result


def test_the_underflow_refusal_carries_a_detail_naming_the_input() -> None:
    result = parse_fixed("2E-999999999999999999", PRICE)

    assert isinstance(result, Refusal)
    assert "2E-999999999999999999" in result.detail, result.detail


def test_a_negative_value_that_underflows_is_refused_too() -> None:
    result = parse_count_micros("-2E-999999999999999999", signed=True)

    assert isinstance(result, Refusal), result


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("0", 0),
        ("-0", 0),
        ("0.0", 0),
        ("0E+20", 0),
        ("0E-20", 0),
        ("0.01", 1),
        ("100", 10_000),
        ("1", 100),
        ("0.5", 50),
        ("-1.5", -150),
    ],
)
def test_a_count_still_parses_to_the_hand_computed_hundredths(text: str, expected: int) -> None:
    assert parse_count_micros(text, signed=True) == expected


@pytest.mark.parametrize("text", ["0.001", "0.0001", "1E-3"])
def test_an_off_grid_count_is_still_refused(text: str) -> None:
    assert isinstance(parse_count_micros(text), Refusal)


def test_a_padded_zero_price_is_zero_and_a_sub_tick_price_is_named() -> None:
    assert parse_price_micros("0E+20") == 0
    below = parse_price_micros("4E-7")
    assert isinstance(below, Refusal)
    assert below.reason is ReasonCode.PRICE_BELOW_TICK
    assert Decimal("4E-7") < _HALF_MICRO


def test_a_venue_float_of_zero_with_a_padding_exponent_is_zero() -> None:
    assert parse_venue_float("0E+20") == 0
    assert parse_venue_float(Decimal("0E+20")) == 0


CORPUS = [
    "0",
    "-0",
    "0.0",
    "0.00",
    "0E+20",
    "-0E+20",
    "0E-20",
    "1",
    "1.0",
    "0.01",
    "0.010",
    "100",
    "250000",
    "0.5",
    "1.5",
    "1e-7",
    "4e-7",
    "0.0000004",
    "9.9999",
    "1000000",
    "1000000.0",
    "-1",
    "-1.5",
    "0.001",
    "1E-1000030",
    "9E-1000030",
    "2E-999999999999999999",
    "1E+15",
    "1E+16",
    "1e999999",
    "1e400000",
    "NaN",
    "Infinity",
    "-Infinity",
    "",
    "   ",
    "abc",
    "10.00",
    "1E-1000",
    "0.0000005",
    "1e-40",
    "1E+20",
    "0.30000000000000004",
]


def _scales_to_zero(text: str, quantum: int) -> bool:
    try:
        value = Decimal(text)
    except InvalidOperation:
        return False
    if value == 0 or not value.is_finite():
        return False
    try:
        return value * quantum == 0
    except (InvalidOperation, Overflow):
        return False


@pytest.mark.parametrize("quantum", [COUNT, PRICE])
def test_nothing_that_parsed_before_is_refused_now(quantum: int) -> None:
    newly_refused: list[str] = []
    for text in CORPUS:
        before = _parse_fixed_before_fix(text, quantum)
        now = parse_fixed(text, quantum)
        if isinstance(before, int):
            if isinstance(now, int):
                assert now == before, f"{text!r}: {now} != {before}"
            else:
                newly_refused.append(text)

    expected = [text for text in CORPUS if _scales_to_zero(text, quantum)]
    assert newly_refused == expected, newly_refused


def test_the_only_inputs_that_became_accepted_are_numerically_zero() -> None:
    widened: list[str] = []
    for text in CORPUS:
        if isinstance(_parse_fixed_before_fix(text, PRICE), Refusal) and isinstance(
            parse_fixed(text, PRICE), int
        ):
            widened.append(text)

    assert widened == ["0E+20", "-0E+20"], widened
    for text in widened:
        assert Decimal(text) == 0


def test_nothing_in_the_corpus_raises() -> None:
    for text in CORPUS:
        for result in (
            parse_count_micros(text),
            parse_price_micros(text),
            parse_fixed(text, COUNT),
        ):
            assert isinstance(result, (int, Refusal)), (text, result)


BOUNDARY = [
    (Decimal("0.01"), True),
    (Decimal("0.009"), False),
    (Decimal("0.005"), False),
    (Decimal("0.015"), False),
]


@pytest.mark.parametrize(("value", "accepted"), BOUNDARY)
def test_the_count_grid_boundary(value: Decimal, accepted: bool) -> None:
    result: Any = parse_count_micros(str(value))

    assert isinstance(result, int) is accepted, (value, result)
    if accepted:
        assert result == int(value * COUNT)
