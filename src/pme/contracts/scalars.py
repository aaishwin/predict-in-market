from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

from .enums import ReasonCode
from .quantity import Refusal

_HALF_MICRO = Decimal("0.0000005")
_MICROS = 1_000_000
_MAX_ADJUSTED_EXPONENT = 15
_MAX_NUMERIC_CHARS = 64


def _shown(text: str) -> str:
    if len(text) > _MAX_NUMERIC_CHARS:
        return f"{text[:16]!r}... ({len(text)} chars)"
    return repr(text)


def _read_decimal(text: str) -> Decimal | Refusal:
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="blank numeric string")
    if len(text) > _MAX_NUMERIC_CHARS:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"numeric string of {len(text)} chars exceeds the "
                f"{_MAX_NUMERIC_CHARS} a venue field can carry"
            ),
        )
    try:
        value = Decimal(stripped)
    except InvalidOperation:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"not a decimal: {_shown(stripped)}")
    if not value.is_finite():
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID, detail=f"non-finite decimal: {_shown(stripped)}"
        )
    if value and value.adjusted() > _MAX_ADJUSTED_EXPONENT:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"magnitude {_shown(stripped)} has exponent {value.adjusted()}, "
                f"above the {_MAX_ADJUSTED_EXPONENT} a venue field can carry"
            ),
        )
    return value


def parse_fixed(text: str, quantum: int) -> int | Refusal:
    if quantum <= 0:
        raise ValueError(f"quantum must be positive, got {quantum}")

    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value

    scaled = value * quantum
    if scaled != scaled.to_integral_value():
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{_shown(text)} is not a multiple of 1/{quantum}",
        )
    if scaled == 0 and value != 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{_shown(text)} is too small for 1/{quantum} and would scale to 0",
        )
    return int(scaled)


def parse_price_micros(text: str) -> int | Refusal:
    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if 0 < value < _HALF_MICRO:
        return Refusal(
            reason=ReasonCode.PRICE_BELOW_TICK,
            detail=f"price {_shown(text)} is positive but below half a micro; quantizing gives 0",
        )
    if value < 0 or value > 1:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"price {_shown(text)} is outside [0, 1_000_000] micros",
        )
    return parse_fixed(text, _MICROS)


def parse_count_micros(text: str, *, signed: bool = False) -> int | Refusal:
    value = _read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if value < 0 and not signed:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"negative count {_shown(text)} in an unsigned field",
        )
    return parse_fixed(text, 100)


def parse_venue_float(value: float | int | str | Decimal) -> int:
    if isinstance(value, bool):
        raise TypeError("a boolean is not a venue number")
    if isinstance(value, Decimal):
        decimal = value
    elif isinstance(value, int):
        decimal = Decimal(value)
    else:
        decimal = Decimal(str(value))
    if not decimal.is_finite():
        raise ValueError(f"venue number is not finite: {value!r}")
    if decimal and decimal.adjusted() > _MAX_ADJUSTED_EXPONENT:
        raise ValueError(f"venue number magnitude is out of range: exponent {decimal.adjusted()}")
    scaled = decimal * _MICROS
    return int(scaled.to_integral_value(rounding=ROUND_HALF_EVEN))


def is_on_tick(price_micros: int, tick_micros: int) -> bool:
    if tick_micros <= 0:
        raise ValueError(f"tick_micros must be positive, got {tick_micros}")
    return price_micros % tick_micros == 0
