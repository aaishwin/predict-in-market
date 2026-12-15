import json
import logging
import types
from collections import namedtuple
from collections.abc import Mapping, MutableMapping
from typing import Any

import pytest
import structlog
from pydantic import BaseModel, SecretStr

from pme.platform.logging import _MAX_DEPTH, REDACTED, configure_logging, hashable, mask

SECRET = "raw-secret-value"


class Point(namedtuple("Point", "x y")):
    __slots__ = ()


class Pairs(tuple[Any, ...]):
    __slots__ = ()

    def __new__(cls, left: Any, right: Any) -> "Pairs":
        return super().__new__(cls, (left, right))


class ExtraArgTuple(namedtuple("ExtraArgTuple", "x y")):
    def __new__(cls, x: Any, y: Any, tag: Any) -> "ExtraArgTuple":
        instance = super().__new__(cls, x, y)
        instance.tag = tag  # type: ignore[attr-defined]
        return instance


class FieldsOnAList(list):  # type: ignore[type-arg]
    _fields = ("a", "b")


class ReadOnlyMapping(Mapping[str, Any]):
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


def mask_before_fix(value: Any) -> Any:
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, MutableMapping):
        return {key: mask_before_key(key, item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(mask_before_fix(item) for item in value)
    return value


def mask_before_key(key: object, value: Any) -> Any:
    from pme.platform.logging import _SECRET_KEYS

    if str(key).lower().replace("_", "-") in _SECRET_KEYS:
        return REDACTED
    return mask_before_fix(value)


def outcome(fn: Any, value: Any) -> tuple[str, Any]:
    try:
        result = fn(value)
    except BaseException as exc:
        return ("raised", type(exc).__name__)
    return ("returned", (type(result), result))


def lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def test_a_mapping_proxy_is_redacted() -> None:
    headers = types.MappingProxyType({"authorization": f"Bearer {SECRET}", "x-real": "keep"})

    masked = mask(headers)

    assert masked == {"authorization": REDACTED, "x-real": "keep"}
    assert SECRET not in repr(masked)


def test_a_custom_read_only_mapping_is_redacted() -> None:
    masked = mask(ReadOnlyMapping({"Private-Key": SECRET, "kept": "visible"}))

    assert masked == {"Private-Key": REDACTED, "kept": "visible"}
    assert SECRET not in repr(masked)


def test_a_mapping_proxy_nested_inside_a_list_is_redacted() -> None:
    masked = mask([types.MappingProxyType({"api-key": SECRET})])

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
    masked = mask(value)

    assert masked is value, f"{type(value)} was rebuilt as {type(masked)}"
    assert outcome(mask, value) == outcome(mask_before_fix, value)


def test_a_plain_dict_still_becomes_a_plain_dict() -> None:
    data = {"authorization": SECRET, "kept": [1, 2]}

    masked = mask(data)

    assert type(masked) is dict
    assert masked == {"authorization": REDACTED, "kept": [1, 2]}


@pytest.mark.parametrize("factory", [set, frozenset])
def test_a_set_of_secretstr_is_redacted_and_keeps_its_type(factory: Any) -> None:
    value = factory({SecretStr(SECRET), "visible"})

    masked = mask(value)

    assert type(masked) is factory, f"type changed: {factory} -> {type(masked)}"
    assert masked == factory({REDACTED, "visible"})
    assert SECRET not in repr(masked)


@pytest.mark.parametrize("factory", [set, frozenset])
def test_an_empty_set_keeps_its_type(factory: Any) -> None:
    masked = mask(factory())

    assert type(masked) is factory
    assert masked == factory()


@pytest.mark.parametrize("factory", [set, frozenset])
def test_a_set_of_plain_strings_is_unchanged_because_redaction_is_key_based(factory: Any) -> None:
    value = factory({"authorization: Bearer " + SECRET, "visible"})

    assert mask(value) == value
    assert mask([*value]) == [*value]
    assert mask({"k": "authorization: Bearer " + SECRET}) == {
        "k": "authorization: Bearer " + SECRET
    }


@pytest.mark.parametrize(
    ("value", "expected", "before_raises"),
    [
        pytest.param(
            Pairs(SecretStr(SECRET), 2), [REDACTED, 2], True, id="tuple-subclass-no-fields"
        ),
        pytest.param(ExtraArgTuple(1, 2, "t"), [1, 2], True, id="namedtuple-extra-arg"),
        pytest.param(FieldsOnAList([1, 2]), [1, 2], False, id="fields-marker-on-list"),
    ],
)
def test_a_not_rebuildable_container_falls_back_to_a_list(
    value: Any, expected: list[Any], before_raises: bool
) -> None:
    masked = mask(value)

    assert masked == expected
    assert type(masked) is list, f"type changed: {type(value)} -> {type(masked)}"
    if before_raises:
        with pytest.raises(TypeError):
            mask_before_fix(value)
    else:
        assert outcome(mask_before_fix, value)[0] == "returned"


def test_a_plain_tuple_stays_a_tuple_and_an_empty_one_stays_empty() -> None:
    assert mask((1, SecretStr(SECRET))) == (1, REDACTED)
    assert type(mask((1, 2))) is tuple
    assert type(mask(())) is tuple
    assert type(mask([])) is list


def test_a_namedtuple_stays_a_namedtuple() -> None:
    masked = mask(Point(SecretStr(SECRET), "visible"))

    assert type(masked) is Point
    assert masked == (REDACTED, "visible")
    assert SECRET not in repr(masked)


def test_a_set_of_a_non_rebuildable_tuple_subclass_stays_hashable_and_redacts() -> None:
    element = Pairs(SecretStr(SECRET), 2)

    assert hash(element) is not None
    assert mask(element) == [REDACTED, 2]
    assert mask({element}) == {(REDACTED, 2)}
    assert mask(frozenset({element})) == frozenset({(REDACTED, 2)})


def test_a_set_of_a_namedtuple_with_an_extra_constructor_arg_stays_hashable() -> None:
    element = ExtraArgTuple(1, 2, "t")

    assert hash(element) is not None
    assert mask(frozenset({element})) == frozenset({(1, 2)})


def test_end_to_end_a_set_of_tuple_subclasses_still_emits_one_redacted_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info("set field", keys={Pairs(SecretStr(SECRET), 2)})

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1, f"expected exactly one line, got {lines!r}"
    payload = json.loads(lines[0])
    assert SECRET not in json.dumps(payload), "the secret reached the renderer"
    assert REDACTED in payload["keys"], payload["keys"]


def test_a_frozenset_field_renders_on_one_line_with_the_secret_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info("set field", keys=frozenset({SecretStr(SECRET), "visible"}))

    payloads = lines(capsys)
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

    payloads = lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert payloads[0]["headers"] == {"authorization": REDACTED}
    assert SECRET not in json.dumps(payloads)


def test_a_deeply_nested_mixed_container_still_redacts(
    capsys: pytest.CaptureFixture[str],
) -> None:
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

    payloads = lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert SECRET not in json.dumps(payloads), payloads


def nest(container: type, depth: int, leaf: Any) -> Any:
    value: Any = leaf
    for _ in range(depth):
        value = {"inner": value} if container is dict else [value]
    return value


def test_the_depth_bound_is_32() -> None:
    assert _MAX_DEPTH == 32


def test_a_200_level_nested_dict_with_a_secret_at_the_bottom_leaks_nothing() -> None:
    deep = nest(dict, 200, {"authorization": SECRET})

    masked = mask(deep)

    assert type(masked) is dict
    assert REDACTED in repr(masked)
    assert SECRET not in repr(masked)
    assert masked == nest(dict, _MAX_DEPTH, REDACTED)


def test_hashable_truncates_a_200_level_nested_dict_at_the_bound() -> None:
    deep = nest(dict, 200, {"authorization": SECRET})

    converted = hashable(deep)

    assert SECRET not in repr(converted)
    assert hash(converted) is not None
    assert converted == hashable(nest(dict, _MAX_DEPTH, REDACTED))


@pytest.mark.parametrize("container", [dict, list], ids=["dict-chain", "list-chain"])
@pytest.mark.parametrize("depth", [_MAX_DEPTH - 1, _MAX_DEPTH], ids=["under-bound", "at-bound"])
def test_a_nesting_depth_just_under_the_bound_still_masks_by_key_name(
    container: type, depth: int
) -> None:
    leaf = "authorization" if container is dict else "secret"
    nested = nest(container, depth, {leaf: SECRET})
    expected_leaf = {leaf: REDACTED} if depth < _MAX_DEPTH else REDACTED

    masked = mask(nested)

    assert masked == nest(container, depth, expected_leaf)
    assert SECRET not in repr(masked)


def test_a_shallow_structure_keeps_its_shape_and_container_types() -> None:
    value = {"a": [1, {"authorization": SECRET}, (2, 3)], "b": {"c": SecretStr(SECRET)}}

    masked = mask(value)

    assert masked == {"a": [1, {"authorization": REDACTED}, (2, 3)], "b": {"c": REDACTED}}
    assert type(masked) is dict
    assert type(masked["a"]) is list
    assert type(masked["a"][1]) is dict
    assert type(masked["a"][2]) is tuple
    assert type(masked["b"]) is dict
