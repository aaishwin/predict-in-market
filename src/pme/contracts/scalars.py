"""The signed-string boundary: `Decimal` in, checked `int` out (anchor lines 126-128).

Every venue number that arrives as text goes through one of these functions.
Two failure modes are designed out:

- a lax `int` field turns `"10.00"` into `10` without checking the quantum, so a
  7 dp price silently becomes a price nobody published;
- a price below half a micro quantizes to `0`, and `L1 = 1e6 - (0 + ask_b)`
  then reads as a fabricated edge. Anchor line 381 names the observed
  `0.0000004113679809846114013590098187297978` for this case: it refuses as
  `PRICE_BELOW_TICK` and is never rounded down to zero.

Unparseable or off-grid text is an observed venue state, so it returns a
`Refusal`, never an exception (anchor line 552).
"""

from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

from .enums import ReasonCode
from .quantity import Refusal

# Half a micro: the smallest positive decimal that still has a non-zero micro.
_HALF_MICRO = Decimal("0.0000005")
_MICROS = 1_000_000
# Largest decimal exponent any venue field can legitimately carry: micros are
# 1e6, hundredths of a contract are 1e2, so 1e15 is already six orders of slack.
_MAX_ADJUSTED_EXPONENT = 15


def _read_decimal(text: str) -> Decimal | Refusal:
    """`Decimal(text)` with the non-numbers and the absurd magnitudes refused.

    The magnitude bound is here because the text is untrusted venue input and the
    cost of converting it is attacker-controlled: `"1e999998"` is 8 bytes that
    make `value * quantum` raise `decimal.Overflow`, and `"1e400000"` spends
    seconds building a 400k-digit int. Both must be a `Refusal`, not an exception
    escaping a function whose contract is to return one (anchor line 552).
    """
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="blank numeric string")
    try:
        value = Decimal(stripped)
    except InvalidOperation:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"not a decimal: {stripped!r}")
    if not value.is_finite():
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"non-finite decimal: {stripped!r}")
    # `value` guards the zero case: `Decimal("0E+20").adjusted()` is 20, but zero has no
    # magnitude, so a bound on the exponent would refuse a legitimate 0 written with a padding
    # exponent. Anchor line 567 names "validators too strict and rejecting real payloads".
    if value and value.adjusted() > _MAX_ADJUSTED_EXPONENT:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"magnitude {stripped!r} has exponent {value.adjusted()}, "
                f"above the {_MAX_ADJUSTED_EXPONENT} a venue field can carry"
            ),
        )
    return value


def parse_fixed(text: str, quantum: int) -> int | Refusal:
    """Parse `text` into integer units of `1 / quantum`, refusing an off-grid value.

    `quantum` is units per whole number: `1_000_000` for prices, `100` for the
    2 dp count fields. A value that does not land on the grid is refused rather
    than rounded, because rounding a price is the bug this boundary exists to
    stop.
    """
    if quantum <= 0:
        raise ValueError(f"quantum must be positive, got {quantum}")

    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value

    scaled = value * quantum
    if scaled != scaled.to_integral_value():
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{text!r} is not a multiple of 1/{quantum}",
        )
    # A value below the decimal context's Etiny underflows to exact zero, and `0` is its own
    # integral value, so the grid test above cannot see it: `parse_count_micros("1E-1000030")`
    # returned `0` for a count the venue never sent. `quantity.py` is explicit that a value the
    # engine cannot vouch for is a `Refusal`, never a zero.
    if scaled == 0 and value != 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{text!r} is too small for 1/{quantum} and would scale to 0",
        )
    return int(scaled)


def parse_price_micros(text: str) -> int | Refusal:
    """A venue price string as micros in 0..1_000_000.

    A positive price below half a micro returns `PRICE_BELOW_TICK` before the
    grid test, so a real 4.1e-7 quote never becomes `0` (anchor line 381).

    The domain is checked here, not left to the model that consumes the result: a
    price outside `[0, 1_000_000]` is a refusal, because raising one layer down
    would kill a delta handler (anchor line 552).
    """
    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if 0 < value < _HALF_MICRO:
        return Refusal(
            reason=ReasonCode.PRICE_BELOW_TICK,
            detail=f"price {text!r} is positive but below half a micro; quantizing gives 0",
        )
    if value < 0 or value > 1:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"price {text!r} is outside [0, 1_000_000] micros",
        )
    return parse_fixed(text, _MICROS)


def parse_count_micros(text: str, *, signed: bool = False) -> int | Refusal:
    """A Kalshi `_fp` / `delta_fp` count as hundredths of a contract.

    `delta_fp` is signed by definition (anchor line 64 block), so `signed=True`
    is the signedness of the *field*, not a permissive option: an unsigned field
    refuses a negative count instead of storing it.
    """
    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if value < 0 and not signed:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"negative count {text!r} in an unsigned field",
        )
    return parse_fixed(text, 100)


def parse_venue_float(value: float | int | str | Decimal) -> int:
    """Convert one of the three float-typed spec fields to micros.

    The venue publishes these as JSON numbers, not strings: `/prices-history.p`,
    `floor_strike` / `cap_strike`, and `/v2/resolutions.final_price`. Rounding is
    `ROUND_HALF_EVEN` and it is stated here, at the only place it happens.

    This function rounds, so a positive value below half a micro yields `0`. That
    is correct for its three fields, which are history points and strikes rather
    than leg prices. A price that a rung will subtract goes through
    `parse_price_micros`, which refuses instead of rounding (anchor line 381).

    Structural fault, so it raises: a non-finite number in a settlement field is
    not an observed state with a reason code, it is a caller that must be fixed.
    """
    if isinstance(value, bool):
        raise TypeError("a boolean is not a venue number")
    # `Decimal(int)` is exact and never goes through `str`, whose 4300-digit limit
    # raises a message about string digits instead of the magnitude contract below.
    if isinstance(value, Decimal):
        decimal = value
    elif isinstance(value, int):
        decimal = Decimal(value)
    else:
        decimal = Decimal(str(value))
    if not decimal.is_finite():
        raise ValueError(f"venue number is not finite: {value!r}")
    # Same bound as `_read_decimal`: an exponent past it is not a strike or a
    # history point, so it is refused here rather than scaled into a wrong micro.
    # The message names the exponent, never `value`: a repr of a large int hits the
    # same 4300-digit limit it is meant to report.
    if decimal and decimal.adjusted() > _MAX_ADJUSTED_EXPONENT:
        raise ValueError(f"venue number magnitude is out of range: exponent {decimal.adjusted()}")
    scaled = decimal * _MICROS
    return int(scaled.to_integral_value(rounding=ROUND_HALF_EVEN))


def is_on_tick(price_micros: int, tick_micros: int) -> bool:
    """True when `price_micros` sits on the market's tick grid (anchor line 322)."""
    if tick_micros <= 0:
        raise ValueError(f"tick_micros must be positive, got {tick_micros}")
    return price_micros % tick_micros == 0
