"""The underflow refusal in `parse_fixed`, and the direction that matters: nothing lost.

Oracle: `src/pme/contracts/scalars.py`'s module docstring -- unparseable or off-grid text is a
`Refusal`, never an exception -- plus `quantity.py`'s rule that a value the engine cannot vouch
for is "a `Refusal` ... never a zero".

Two claims are tested separately, because they need different evidence:

1. **The new refusal fires** on input whose *scaled* value underflows to exact zero. Note the
   arithmetic: a tiny value does not necessarily underflow, because the product with the
   quantum can still be a subnormal. `1E-1000030 * 1e6` is `1.00E-1000024`, not zero, so it was
   already refused pre-change by the grid test. The input that actually reproduced F-3 is an
   exponent large enough that the product is `0E-1000026`.
2. **No value accepted before is now refused**, proved by a differential against the pre-change
   bodies reproduced verbatim below, over a corpus of what a venue sends and what it does not.
   The reverse direction is checked too: the only inputs that changed from refused to accepted
   are numerically zero, which is the `0E+20` padding-exponent case and not a widening of the
   value domain.
"""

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

COUNT = 100  # the 2 dp count quantum `parse_count_micros` uses
PRICE = 1_000_000


# --- the pre-change bodies, verbatim, as the differential oracle ------------------------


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


# --- 1. the arithmetic the refusal is about --------------------------------------------
# Whether a tiny value underflows depends on the quantum: the product carries the exponent.
# `1E-1000030 * 100` is `0E-1000026` (below Etiny, so zero), while `1E-1000030 * 1e6` is
# `1.00E-1000024` (a subnormal, not zero) and so was already refused by the grid test.
UNDERFLOW = [
    pytest.param(COUNT, "1E-1000030", id="count-1E-1000030"),
    pytest.param(COUNT, "9E-1000030", id="count-9E-1000030"),
    pytest.param(COUNT, "2E-999999999999999999", id="count-2E-999999999999999999"),
    pytest.param(PRICE, "2E-999999999999999999", id="price-2E-999999999999999999"),
]


@pytest.mark.parametrize(("quantum", "text"), UNDERFLOW)
def test_the_scaled_value_really_underflows_to_zero(quantum: int, text: str) -> None:
    """The premise, asserted directly: a refusal for the wrong reason would still pass below."""
    assert Decimal(text) != 0
    assert Decimal(text) * quantum == 0


@pytest.mark.parametrize(("quantum", "text"), UNDERFLOW)
def test_the_pre_fix_body_returned_zero_for_that_input(quantum: int, text: str) -> None:
    """The defect itself, reproduced on the pre-change body: a count the venue never sent."""
    assert _parse_fixed_before_fix(text, quantum) == 0
    assert isinstance(parse_fixed(text, quantum), Refusal)


# --- 2. the refusal --------------------------------------------------------------------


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
    """The check is on `value != 0`, not on positivity, so a signed field cannot pass."""
    result = parse_count_micros("-2E-999999999999999999", signed=True)

    assert isinstance(result, Refusal), result


# --- 3. still accepted, with the value written out --------------------------------------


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
    """Micro-quantum fields accept these; the 2 dp count quantum does not."""
    assert isinstance(parse_count_micros(text), Refusal)


def test_a_padded_zero_price_is_zero_and_a_sub_tick_price_is_named() -> None:
    """The two cases the brief names, unchanged by the underflow check."""
    assert parse_price_micros("0E+20") == 0
    below = parse_price_micros("4E-7")
    assert isinstance(below, Refusal)
    assert below.reason is ReasonCode.PRICE_BELOW_TICK
    assert Decimal("4E-7") < _HALF_MICRO


def test_a_venue_float_of_zero_with_a_padding_exponent_is_zero() -> None:
    """`parse_venue_float` was widened the same way; 0 is a history point, not a magnitude."""
    assert parse_venue_float("0E+20") == 0
    assert parse_venue_float(Decimal("0E+20")) == 0


# --- 4. no value accepted before is now refused ----------------------------------------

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
    """True when `text * quantum` is exactly zero for a non-zero finite `text`.

    The multiply is guarded because a huge exponent raises `Overflow`; `parse_fixed` never
    reaches that multiply, since the magnitude bound refuses it first.
    """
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
    """The regression direction that matters: a stricter validator rejecting real payloads.

    The only allowed change in this direction is the class the fix targets: a non-zero value
    whose product with the quantum underflows to zero. That set is computed from the arithmetic
    here, not from the implementation, and compared by equality so a second, unreported class
    of newly-refused input fails the test.
    """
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
    """A widening is a behaviour change too, so it is enumerated rather than assumed.

    `0E+20` and friends carry a padding exponent above the magnitude bound. They parse now and
    did not before; the claim allowed here is exactly "the value is zero", never "the bound
    moved".
    """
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
    """The module contract: a `Refusal`, never an exception, for any text input."""
    for text in CORPUS:
        for result in (
            parse_count_micros(text),
            parse_price_micros(text),
            parse_fixed(text, COUNT),
        ):
            assert isinstance(result, (int, Refusal)), (text, result)


# --- 5. the boundary between refused and accepted on the count path ---------------------

BOUNDARY = [
    (Decimal("0.01"), True),  # 1 hundredth: the smallest accepted positive count
    (Decimal("0.009"), False),
    (Decimal("0.005"), False),  # half a hundredth is off grid, not rounded in
    (Decimal("0.015"), False),
]


@pytest.mark.parametrize(("value", "accepted"), BOUNDARY)
def test_the_count_grid_boundary(value: Decimal, accepted: bool) -> None:
    result: Any = parse_count_micros(str(value))

    assert isinstance(result, int) is accepted, (value, result)
    if accepted:
        assert result == int(value * COUNT)
