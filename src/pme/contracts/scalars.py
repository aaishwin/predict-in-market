from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

from .enums import ReasonCode
from .quantity import Refusal, refuse

_HALF_MICRO = Decimal("0.0000005")
_MICROS = 1_000_000
MAX_ADJUSTED_EXPONENT = 15
_MAX_NUMERIC_CHARS = 64


def shown(text: str) -> str:
    if len(text) > _MAX_NUMERIC_CHARS:
        return f"{text[:16]!r}... ({len(text)} chars)"
    return repr(text)


def read_decimal(text: str) -> Decimal | Refusal:
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return refuse("blank numeric string")
    if len(text) > _MAX_NUMERIC_CHARS:
        return refuse(
            f"numeric string of {len(text)} chars exceeds the "
            f"{_MAX_NUMERIC_CHARS} a venue field can carry"
        )
    try:
        value = Decimal(stripped)
    except InvalidOperation:
        return refuse(f"not a decimal: {shown(stripped)}")
    if not value.is_finite():
        return refuse(f"non-finite decimal: {shown(stripped)}")
    if value and value.adjusted() > MAX_ADJUSTED_EXPONENT:
        return refuse(
            f"magnitude {shown(stripped)} has exponent {value.adjusted()}, "
            f"above the {MAX_ADJUSTED_EXPONENT} a venue field can carry"
        )
    return value


def parse_fixed(text: str, quantum: int) -> int | Refusal:
    if quantum <= 0:
        raise ValueError(f"quantum must be positive, got {quantum}")
    value = read_decimal(text)
    if isinstance(value, Refusal):
        return value
    scaled = value * quantum
    if scaled != scaled.to_integral_value():
        return refuse(f"{shown(text)} is not a multiple of 1/{quantum}")
    if scaled == 0 and value != 0:
        return refuse(f"{shown(text)} is too small for 1/{quantum} and would scale to 0")
    return int(scaled)


def parse_price_micros(text: str) -> int | Refusal:
    value = read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if 0 < value < _HALF_MICRO:
        return refuse(
            f"price {shown(text)} is positive but below half a micro; quantizing gives 0",
            reason=ReasonCode.PRICE_BELOW_TICK,
        )
    if value < 0 or value > 1:
        return refuse(f"price {shown(text)} is outside [0, 1_000_000] micros")
    return parse_fixed(text, _MICROS)


def parse_count_micros(text: str, *, signed: bool = False) -> int | Refusal:
    value = read_decimal(text)
    if isinstance(value, Refusal):
        return value
    if value < 0 and not signed:
        return refuse(f"negative count {shown(text)} in an unsigned field")
    return parse_fixed(text, 100)


def parse_venue_float(value: float | int | str | Decimal) -> int:
    if isinstance(value, bool):
        raise TypeError("a boolean is not a venue number")
    if isinstance(value, Decimal):
        decimal = value
    else:
        try:
            decimal = Decimal(value if isinstance(value, int) else str(value))
        except InvalidOperation as exc:
            raise ValueError(f"venue number is not usable: {value!r}") from exc
    if not decimal.is_finite():
        raise ValueError(f"venue number is not finite: {value!r}")
    if decimal and decimal.adjusted() > MAX_ADJUSTED_EXPONENT:
        raise ValueError(f"venue number magnitude is out of range: exponent {decimal.adjusted()}")
    return int((decimal * _MICROS).to_integral_value(rounding=ROUND_HALF_EVEN))


def is_on_tick(price_micros: int, tick_micros: int) -> bool:
    if tick_micros <= 0:
        raise ValueError(f"tick_micros must be positive, got {tick_micros}")
    return price_micros % tick_micros == 0
