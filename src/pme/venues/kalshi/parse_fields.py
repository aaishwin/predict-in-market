from datetime import UTC, datetime

from pme.contracts import Refusal, parse_fixed
from pme.contracts.parsing import shown
from pme.contracts.quantity import refuse

_VENUE = "kalshi"
_MICROS = 1_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def epoch_ms(value: object) -> int | Refusal | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return refuse(f"timestamp is a {type(value).__name__}, not a string")
    text = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return refuse("timestamp is not ISO 8601")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    delta = parsed - _EPOCH
    return delta.days * 86_400_000 + delta.seconds * 1_000 + delta.microseconds // 1_000


def contract_qty_micros(text: str) -> int | Refusal:
    parsed = parse_fixed(text, _MICROS)
    if isinstance(parsed, Refusal):
        return parsed
    if parsed < 0:
        return refuse(f"negative count {shown(text)} in an unsigned field")
    return parsed


def qty_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return refuse(f"{field} is a {type(value).__name__}, not a count string")
    return contract_qty_micros(value)
