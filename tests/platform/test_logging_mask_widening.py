"""`_mask` widening: `Mapping`, sets, and the tuple-subclass fallback.

Oracles, in order of authority:

* `src/pme/platform/logging.py`'s own stated scope -- redaction works on field names (a fixed
  secret-key set) and on values exposing `get_secret_value()`, recursively; it does not scan
  free text. A `set` of plain strings must therefore stay unchanged: that is the documented
  boundary, and a test asserting otherwise would be asserting a contract that does not exist.
* the pre-change body, reproduced verbatim below as `_mask_before_fix`, for the
  no-regression direction. "No regression" means the two agree, not that the new behaviour
  matches an assumption about the old one.
* `configure_logging()`'s promise that a secret in a field never reaches the sink, for the
  end-to-end cases.

The last two sections pin the residues rather than pass over them: a `_fields` marker on a
non-namedtuple now raises where it used to return, which drops the whole log line -- the exact
failure the fallback exists to prevent. Both are characterisations of observed behaviour.
"""

import json
import logging
import types
from collections import namedtuple
from collections.abc import Mapping, MutableMapping
from typing import Any

import pytest
import structlog
from pydantic import BaseModel, SecretStr

from pme.platform.logging import REDACTED, _mask, configure_logging

SECRET = "raw-secret-value"


class Point(namedtuple("Point", "x y")):
    __slots__ = ()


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


class ReadOnlyMapping(Mapping[str, Any]):
    """A `Mapping` with no `MutableMapping` in its MRO: the shape the widening is for."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Any:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class Model(BaseModel):
    authorization: str = SECRET
    kept: str = "visible"


def _mask_before_fix(value: Any) -> Any:
    """The body `_mask` had before the change, per the code under review."""
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, MutableMapping):
        return {key: _mask_before_key(key, item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_mask_before_fix(item) for item in value)
    return value


def _mask_before_key(key: object, value: Any) -> Any:
    from pme.platform.logging import _SECRET_KEYS

    if str(key).lower().replace("_", "-") in _SECRET_KEYS:
        return REDACTED
    return _mask_before_fix(value)


def _outcome(fn: Any, value: Any) -> tuple[str, Any]:
    try:
        result = fn(value)
    except BaseException as exc:
        return ("raised", type(exc).__name__)
    return ("returned", (type(result), result))


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


# --- 1. `Mapping` widening -------------------------------------------------------------


def test_a_mapping_proxy_is_redacted() -> None:
    """`MappingProxyType` is read-only, so `MutableMapping` walked straight past it.

    It is not exotic: `SomeClass.__dict__` is a mappingproxy, and `vars()` of a frozen
    config is the usual way one arrives in a debug field.
    """
    headers = types.MappingProxyType({"authorization": f"Bearer {SECRET}", "x-real": "keep"})

    masked = _mask(headers)

    assert masked == {"authorization": REDACTED, "x-real": "keep"}
    assert SECRET not in repr(masked)


def test_a_custom_read_only_mapping_is_redacted() -> None:
    masked = _mask(ReadOnlyMapping({"Private-Key": SECRET, "kept": "visible"}))

    assert masked == {"Private-Key": REDACTED, "kept": "visible"}
    assert SECRET not in repr(masked)


def test_a_mapping_proxy_nested_inside_a_list_is_redacted() -> None:
    """Recursion still reaches it: the widening must not only apply at the top level."""
    masked = _mask([types.MappingProxyType({"api-key": SECRET})])

    assert masked == [{"api-key": REDACTED}]
    assert SECRET not in repr(masked)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("authorization: Bearer raw-secret-value", id="str"),
        pytest.param(b"authorization: Bearer raw-secret-value", id="bytes"),
        pytest.param(42, id="int"),
        pytest.param(None, id="none"),
        pytest.param(Model(), id="pydantic-model"),
        pytest.param(logging.LogRecord("x", 20, "p.py", 1, "msg", (), None), id="log-record"),
    ],
)
def test_nothing_that_is_not_a_mapping_is_treated_as_one(value: Any) -> None:
    """The widening must not start traversing values it used to return untouched."""
    masked = _mask(value)

    assert masked is value, f"{type(value)} was rebuilt as {type(masked)}"
    assert _outcome(_mask, value) == _outcome(_mask_before_fix, value)


def test_a_plain_dict_still_becomes_a_plain_dict() -> None:
    data = {"authorization": SECRET, "kept": [1, 2]}

    masked = _mask(data)

    assert type(masked) is dict
    assert masked == {"authorization": REDACTED, "kept": [1, 2]}


# --- 2. `set` / `frozenset` -------------------------------------------------------------


@pytest.mark.parametrize("factory", [set, frozenset])
def test_a_set_of_secretstr_is_redacted_and_keeps_its_type(factory: Any) -> None:
    value = factory({SecretStr(SECRET), "visible"})

    masked = _mask(value)

    assert type(masked) is factory, f"type changed: {factory} -> {type(masked)}"
    assert masked == factory({REDACTED, "visible"})
    assert SECRET not in repr(masked)


@pytest.mark.parametrize("factory", [set, frozenset])
def test_an_empty_set_keeps_its_type(factory: Any) -> None:
    masked = _mask(factory())

    assert type(masked) is factory
    assert masked == factory()


@pytest.mark.parametrize("factory", [set, frozenset])
def test_a_set_of_plain_strings_is_unchanged_because_redaction_is_key_based(factory: Any) -> None:
    """Documented scope, confirmed rather than assumed: no free-text scanning anywhere.

    The same string in a `list` or as a dict value is left alone too, so the set case creates
    no new leak -- and a caller who needs it redacted passes a field name or a `SecretStr`.
    """
    value = factory({"authorization: Bearer " + SECRET, "visible"})

    assert _mask(value) == value
    assert _mask([*value]) == [*value]
    assert _mask({"k": "authorization: Bearer " + SECRET}) == {
        "k": "authorization: Bearer " + SECRET
    }


# --- 3. tuple subclasses and the list fallback -----------------------------------------


def test_a_tuple_subclass_without_fields_falls_back_to_a_list() -> None:
    """`Pairs` cannot be rebuilt from one iterable; the values matter more than the type."""
    assert _mask(Pairs(SecretStr(SECRET), 2)) == [REDACTED, 2]


def test_the_pre_fix_body_raises_on_that_subclass() -> None:
    """Evidence the fallback is new behaviour and not a coincidence of both bodies."""
    with pytest.raises(TypeError):
        _mask_before_fix(Pairs(1, 2))


def test_a_plain_tuple_stays_a_tuple_and_an_empty_one_stays_empty() -> None:
    assert _mask((1, SecretStr(SECRET))) == (1, REDACTED)
    assert type(_mask((1, 2))) is tuple
    assert type(_mask(())) is tuple
    assert type(_mask([])) is list


def test_a_namedtuple_stays_a_namedtuple() -> None:
    masked = _mask(Point(SecretStr(SECRET), "visible"))

    assert type(masked) is Point
    assert masked == (REDACTED, "visible")
    assert SECRET not in repr(masked)


def test_a_namedtuple_needing_an_extra_constructor_argument_falls_back_to_a_list() -> None:
    """`ExtraArgTuple.__new__` wants an argument that is not a field, so it cannot be rebuilt.

    The pre-fix body raised `TypeError` and dropped the whole log line; the rebuild is now
    guarded and the masked list comes back.
    """
    assert _mask(ExtraArgTuple(1, 2, "t")) == [1, 2]


def test_a_fields_marker_on_a_list_subclass_falls_back_to_a_list() -> None:
    """`_fields` is only a heuristic: a list subclass can carry it and still not be a namedtuple.

    Splatting into `list.__init__` raises, so the rebuild is guarded and the masked list is
    returned. The line survives; that is the trade-off the fallback makes.
    """
    assert _outcome(_mask_before_fix, FieldsOnAList([1, 2]))[0] == "returned"
    assert _outcome(_mask, FieldsOnAList([1, 2])) == ("returned", (list, [1, 2]))


# --- 4. a set of tuple subclasses: the two changes interact ---------------------------


def test_a_set_of_a_non_rebuildable_tuple_subclass_stays_hashable_and_redacts() -> None:
    """DEFECT F1, fixed: the set traversal met the list fallback and raised on a set member.

    A list is unhashable, so rebuilding the set from the masked elements raised `TypeError:
    unhashable type: 'list'` and dropped the whole log call -- inverting the trade-off the
    fallback exists to make. The set branch now rebuilds an unhashable result as a tuple, so
    the member stays hashable and the secret is still masked.
    """
    element = Pairs(SecretStr(SECRET), 2)

    assert hash(element) is not None
    assert _mask(element) == [REDACTED, 2]
    assert _mask({element}) == {(REDACTED, 2)}
    assert _mask(frozenset({element})) == frozenset({(REDACTED, 2)})


def test_a_set_of_a_namedtuple_with_an_extra_constructor_arg_stays_hashable() -> None:
    """Same class, reached through the `_fields` branch: `ExtraArgTuple` is hashable."""
    element = ExtraArgTuple(1, 2, "t")

    assert hash(element) is not None
    assert _mask(frozenset({element})) == frozenset({(1, 2)})


def test_end_to_end_a_set_of_tuple_subclasses_still_emits_one_redacted_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """F1's consequence, now closed: one JSON line, and the secret never reaches the renderer.

    The renderer stringifies a set rather than emitting a list, so the assertion is on the
    secret's absence and the masked value's presence, not on the container's shape.
    """
    configure_logging()

    structlog.get_logger().info("set field", keys={Pairs(SecretStr(SECRET), 2)})

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1, f"expected exactly one line, got {lines!r}"
    payload = json.loads(lines[0])
    assert SECRET not in json.dumps(payload), "the secret reached the renderer"
    assert REDACTED in payload["keys"], payload["keys"]


# --- 5. end to end through structlog ---------------------------------------------------


def test_a_frozenset_field_renders_on_one_line_with_the_secret_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info("set field", keys=frozenset({SecretStr(SECRET), "visible"}))

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    rendered = payloads[0]["keys"]
    assert SECRET not in json.dumps(payloads), payloads
    assert REDACTED in str(rendered), rendered


def test_a_mapping_proxy_field_renders_on_one_line_with_the_secret_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info(
        "proxy field", headers=types.MappingProxyType({"authorization": f"Bearer {SECRET}"})
    )

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert payloads[0]["headers"] == {"authorization": REDACTED}
    assert SECRET not in json.dumps(payloads)


def test_a_deeply_nested_mixed_container_still_redacts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The shapes together: proxy inside a frozenset inside a list inside a dict."""
    configure_logging()

    structlog.get_logger().info(
        "mixed",
        payload={
            "layers": [
                frozenset({SecretStr(SECRET)}),
                (types.MappingProxyType({"token": SECRET}),),
                Pairs(types.MappingProxyType({"password": SECRET}), 1),
            ]
        },
    )

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert SECRET not in json.dumps(payloads), payloads
