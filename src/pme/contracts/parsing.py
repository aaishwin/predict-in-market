from collections.abc import Callable, Mapping
from functools import wraps
from typing import Any, ParamSpec, TypeVar

from .quantity import ParseRefused as ParseRefused
from .quantity import Refusal
from .quantity import checked as checked
from .quantity import refuse as refuse
from .scalars import parse_price_micros

SHOWN_CHARS = 64
_P = ParamSpec("_P")
_T = TypeVar("_T")


def refusing(fn: Callable[_P, _T | Refusal]) -> Callable[_P, _T | Refusal]:
    @wraps(fn)
    def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _T | Refusal:
        try:
            return fn(*args, **kwargs)
        except ParseRefused as exc:
            return exc.refusal

    return wrapper


def shown(value: object) -> str:
    text = repr(value)
    if len(text) > SHOWN_CHARS:
        return f"<{type(value).__name__} of {len(text)} chars>"
    return text


def object_payload(payload: object, *, expected: str) -> Mapping[str, Any] | Refusal:
    if not isinstance(payload, Mapping):
        return refuse(f"{expected} is a {type(payload).__name__}, not a JSON object")
    if not payload:
        return refuse(f"{expected} is an empty {type(payload).__name__}")
    return payload


def required_text(payload: Mapping[str, Any], field: str, *, where: str = "") -> str | Refusal:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        path = f"{where}.{field}" if where else field
        return refuse(f"{path} is absent, empty or not a string")
    return value


def optional_text(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    return value if isinstance(value, str) else None


def price_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return refuse(f"{field} is a {type(value).__name__}, not a price string")
    return parse_price_micros(value)


def wrong_type(value: object, where: str, expected: str) -> Refusal:
    return refuse(f"{where} is a {type(value).__name__}, not {expected}")


def as_mapping(value: object, where: str, expected: str) -> Mapping[str, Any] | Refusal:
    return value if isinstance(value, Mapping) else wrong_type(value, where, expected)


def as_list(value: object, where: str, expected: str) -> list[Any] | Refusal:
    return value if isinstance(value, list) else wrong_type(value, where, expected)


def as_int(
    value: object, where: str, expected: str = "a non-negative integer", minimum: int | None = 0
) -> int | Refusal:
    if isinstance(value, bool) or not isinstance(value, int):
        return wrong_type(value, where, expected)
    return value if minimum is None or value >= minimum else wrong_type(value, where, expected)
