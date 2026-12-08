"""`_mask` container handling: namedtuples survive, plain containers are unchanged.

Oracle discipline: the pre-change implementation is reproduced verbatim below as
`_mask_before_namedtuple_fix`, taken from the code under review, and used as a
differential oracle. "No regression" then means the two functions agree, instead of
meaning "the new behaviour matches whatever I assumed the old behaviour was".
"""

import json
import os
import time
from collections import namedtuple
from collections.abc import MutableMapping
from typing import Any, NamedTuple

import pytest
import structlog
from pydantic import SecretStr

from pme.platform.logging import (
    _SECRET_KEYS,
    REDACTED,
    _mask,
    configure_logging,
)

Point = namedtuple("Point", "x y")


class TypedPoint(NamedTuple):
    x: Any
    y: Any


class DefaultedPoint(namedtuple("DefaultedPoint", "x y")):
    """Namedtuple subclass with field defaults and `__new__` overridden."""

    __slots__ = ()

    def __new__(cls, x: Any = 0, y: Any = 0) -> "DefaultedPoint":
        return super().__new__(cls, x, y)


Wrap = namedtuple("Wrap", "inner label")


def _mask_before_fix(value: Any) -> Any:
    """The body `_mask` had before the change, per the code under review."""
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, MutableMapping):
        return {key: _mask_before_fix_key(key, item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_mask_before_fix(item) for item in value)
    return value


def _mask_before_fix_key(key: object, value: Any) -> Any:
    normalised = str(key).lower().replace("_", "-")
    if normalised in _SECRET_KEYS:
        return REDACTED
    return _mask_before_fix(value)


def outcome(fn: Any, value: Any) -> tuple[str, Any]:
    try:
        result = fn(value)
    except BaseException as exc:
        return ("raised", type(exc).__name__)
    return ("returned", (type(result), result))


# ---------------------------------------------------------------- 1. namedtuples

NAMEDTUPLE_FORMS = [
    pytest.param(Point(SecretStr("x-secret"), "y-visible"), id="collections.namedtuple"),
    pytest.param(TypedPoint(SecretStr("x-secret"), "y-visible"), id="typing.NamedTuple"),
    pytest.param(DefaultedPoint(SecretStr("x-secret"), "y-visible"), id="defaults+__new__"),
]


@pytest.mark.parametrize("value", NAMEDTUPLE_FORMS)
def test_namedtuple_keeps_its_type_with_every_field_masked(value: Any) -> None:
    masked = _mask(value)

    assert type(masked) is type(value), f"type changed: {type(value)} -> {type(masked)}"
    assert masked._fields == value._fields
    assert masked[0] == REDACTED, f"secret field survived: {masked!r}"
    assert masked[1] == "y-visible", f"non-secret field was over-redacted: {masked!r}"


def test_defaulted_namedtuple_was_silently_corrupted_before_the_fix() -> None:
    """The reported crash is not the only old symptom: defaults hid a generator in a field."""
    before = _mask_before_fix(DefaultedPoint(SecretStr("x-secret"), "y-visible"))

    assert type(before) is DefaultedPoint, "pre-fix path left the type alone"
    assert before.x != REDACTED, (
        f"pre-fix behaviour changed; the differential claim needs re-deriving: {before!r}"
    )
    assert _mask(DefaultedPoint(SecretStr("x-secret"), "y-visible")).x == REDACTED


def test_namedtuple_nested_in_dict_list_and_namedtuple() -> None:
    value = {
        "direct": Point(SecretStr("s1"), "keep"),
        "in_list": [Point(SecretStr("s2"), "keep"), {"deeper": Point(SecretStr("s3"), "keep")}],
        "in_tuple": (Point(SecretStr("s4"), "keep"),),
        "in_namedtuple": Wrap(Point(SecretStr("s5"), "keep"), "label"),
    }

    masked = _mask(value)

    assert isinstance(masked["direct"], Point)
    assert masked["direct"] == Point(REDACTED, "keep")
    assert masked["in_list"][0] == Point(REDACTED, "keep")
    assert masked["in_list"][1]["deeper"] == Point(REDACTED, "keep")
    assert isinstance(masked["in_tuple"], tuple)
    assert masked["in_tuple"] == (Point(REDACTED, "keep"),)
    assert isinstance(masked["in_namedtuple"], Wrap)
    assert masked["in_namedtuple"].inner == Point(REDACTED, "keep")
    assert masked["in_namedtuple"].label == "label"
    assert "s1" not in repr(masked) and "s5" not in repr(masked)


# -------------------------------------------------- 2. plain container regression

PLAIN_CONTAINERS = [
    pytest.param([1, "a"], list, id="list"),
    pytest.param((1, "a"), tuple, id="tuple"),
    pytest.param({"k": 1}, dict, id="dict"),
    pytest.param([], list, id="empty-list"),
    pytest.param((), tuple, id="empty-tuple"),
    pytest.param({}, dict, id="empty-dict"),
]


@pytest.mark.parametrize(("value", "expected_type"), PLAIN_CONTAINERS)
def test_plain_containers_keep_their_type(value: Any, expected_type: type) -> None:
    masked = _mask(value)

    assert type(masked) is expected_type, f"{expected_type} became {type(masked)}"
    assert masked == value
    assert outcome(_mask, value) == outcome(_mask_before_fix, value)


def test_nested_plain_container_combinations_are_unchanged() -> None:
    value = {"a": [(1,), [2, {"b": ([], ())}]]}

    assert _mask(value) == _mask_before_fix(value) == value
    assert type(_mask(value)["a"]) is list
    assert type(_mask(value)["a"][1]) is list
    assert type(_mask(value)["a"][1][1]["b"]) is tuple


# --------------------------------------------------------------- 3. redaction


def test_secretstr_inside_namedtuple_and_list_inside_namedtuple() -> None:
    masked = _mask(Point(SecretStr("top-secret"), [SecretStr("list-secret"), 1]))

    assert masked == Point(REDACTED, [REDACTED, 1])
    assert "secret" not in repr(masked)


@pytest.mark.parametrize("key", sorted(_SECRET_KEYS))
def test_every_declared_secret_key_is_masked_in_three_shapes(key: Any) -> None:
    secret = "raw-value"
    nested = {"env": {key: secret}, "kept": "visible"}

    top = _mask({key: secret})
    deep = _mask(nested)
    boxed = _mask(Wrap({key: secret}, "label"))

    assert top == {key: REDACTED}, f"top-level {key!r} not masked: {top!r}"
    assert deep["env"] == {key: REDACTED}
    assert deep["kept"] == "visible"
    assert boxed.inner == {key: REDACTED}
    assert secret not in repr((top, deep, boxed))


def test_underscore_spelling_of_a_secret_key_is_masked_too() -> None:
    assert _mask({"KALSHI_ACCESS_SIGNATURE": "raw"}) == {"KALSHI_ACCESS_SIGNATURE": REDACTED}
    assert _mask({"Private_Key": "raw"}) == {"Private_Key": REDACTED}


# ------------------------------------ 4. differential against the pre-fix body


class Pairs(tuple[Any, ...]):
    """Tuple subclass with no `_fields` and a two-argument constructor."""

    __slots__ = ()

    def __new__(cls, left: Any, right: Any) -> "Pairs":
        return super().__new__(cls, (left, right))


class ExtraArgTuple(namedtuple("ExtraArgTuple", "x y")):
    """Namedtuple whose reconstruction needs an argument that is not a field."""

    def __new__(cls, x: Any, y: Any, tag: Any) -> "ExtraArgTuple":
        instance = super().__new__(cls, x, y)
        instance.tag = tag  # type: ignore[attr-defined]
        return instance


class FieldsOnAList(list):  # type: ignore[type-arg]
    """Not a namedtuple, but it carries the marker the heuristic looks for."""

    _fields = ("a", "b")


DIFFERENTIAL_CASES = [
    pytest.param(os.stat_result([1, 2, 3, 4, 5, 6.0, 7, 8.0, 9.0, 10.0]), id="os.stat_result"),
    pytest.param(time.gmtime(0), id="time.struct_time"),
    pytest.param(range(3), id="range"),
    pytest.param("abc", id="str"),
    pytest.param(b"abc", id="bytes"),
    pytest.param(32, id="int"),
    pytest.param(None, id="None"),
    # `Pairs` and `ExtraArgTuple` are deliberately absent: both are rebuilt as a masked list
    # now, so they diverge from the pre-fix body by design. Each has its own test below.
]


def test_fields_marker_on_a_non_namedtuple_falls_back_to_a_list() -> None:
    """`_fields` is a heuristic: a list subclass can carry it and still not be a namedtuple.

    The old body forwarded one iterable to the constructor and returned; splatting N fields
    raises, so the rebuild is guarded and the masked list comes back. The line survives.
    """
    assert outcome(_mask_before_fix, FieldsOnAList([1, 2]))[0] == "returned"
    assert outcome(_mask, FieldsOnAList([1, 2])) == ("returned", (list, [1, 2]))


@pytest.mark.parametrize("value", DIFFERENTIAL_CASES)
def test_behaviour_matches_the_pre_fix_implementation(value: Any) -> None:
    """Any divergence, raised or returned, is reported as a regression, not fixed here."""
    assert outcome(_mask, value) == outcome(_mask_before_fix, value)


def test_no_fields_tuple_subclass_falls_back_to_a_list_instead_of_raising() -> None:
    """`Pairs` carries no `_fields` marker, so it cannot be rebuilt from one iterable.

    The pre-fix body raised `TypeError` and dropped the whole log line. `_mask` now returns
    the redacted values as a list: a redaction processor that loses the line has failed the
    thing it exists for, so the container type is the cheaper thing to give up.
    """
    assert _mask(Pairs(1, 2)) == [1, 2]
    with pytest.raises(TypeError):
        _mask_before_fix(Pairs(1, 2))


def test_namedtuple_with_extra_constructor_arg_falls_back_to_a_list() -> None:
    """`__new__` wants an argument that is not a field, so the rebuild cannot work."""
    assert _mask(ExtraArgTuple(1, 2, "t")) == [1, 2]


# ---------------------------------------------------- 5. end to end through structlog


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def test_a_namedtuple_in_a_log_field_does_not_kill_the_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().bind(
        point=Point(SecretStr("point-secret"), "visible"),
        points=[Point(3, 4)],
    ).info("with namedtulles")

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"log call did not emit exactly one line: {payloads!r}"
    assert payloads[0]["point"] == [REDACTED, "visible"]
    assert payloads[0]["points"] == [[3, 4]]
    assert "point-secret" not in json.dumps(payloads)


def test_container_values_survive_the_renderer_unchanged() -> None:
    """The renderer's own view of plain containers must not move with this change."""
    rendered = json.loads(
        structlog.processors.JSONRenderer()(None, "info", {"l": [1, (2, 3)], "t": (4, 5)})
    )

    assert rendered["l"] == [1, [2, 3]]
    assert rendered["t"] == [4, 5]
