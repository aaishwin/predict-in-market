import os
import time
from collections import deque, namedtuple
from collections.abc import Iterator, Mapping
from typing import Any

import pytest
import structlog
from pydantic import SecretStr

import pme.platform.logging as logging_module
from pme.platform.logging import REDACTED, _hashable, _mask, configure_logging

SECRET = "raw-secret-value-8f3c"


class HashableMapping(Mapping[str, Any]):
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __hash__(self) -> int:
        return 7


class Pairs(tuple[Any, ...]):
    __slots__ = ()

    def __new__(cls, left: Any, right: Any) -> "Pairs":
        return super().__new__(cls, (left, right))


class Point(namedtuple("Point", "x y")):
    pass


def _mask_pre_f1b(value: Any) -> Any:
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, Mapping):
        return {key: _mask_pre_f1b_key(key, item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        masked = [_mask_pre_f1b(item) for item in value]
        try:
            return type(value)(masked)
        except TypeError:
            return type(value)(tuple(item) if isinstance(item, list) else item for item in masked)
    if isinstance(value, (list, tuple)):
        masked = [_mask_pre_f1b(item) for item in value]
        if hasattr(value, "_fields"):
            try:
                return type(value)(*masked)
            except TypeError:
                return masked
        try:
            return type(value)(masked)
        except TypeError:
            return masked
    return value


def _mask_pre_f1b_key(key: object, value: Any) -> Any:
    if str(key).lower().replace("_", "-") in logging_module._SECRET_KEYS:
        return REDACTED
    return _mask_pre_f1b(value)


@pytest.mark.parametrize(
    ("factory", "key"),
    [
        pytest.param(frozenset, "authorization", id="frozenset-authorization"),
        pytest.param(set, "token", id="set-token"),
    ],
)
def test_f1b_a_set_of_a_hashable_mapping_masks_to_a_hashable_tuple(factory: Any, key: str) -> None:
    member = HashableMapping({key: SECRET, "kept": "visible"})

    masked = _mask(factory({member}))

    assert type(masked) is factory
    assert masked == factory({((key, REDACTED), ("kept", "visible"))}), masked
    assert SECRET not in repr(masked)


def test_f1b_a_mapping_nested_two_levels_deep_inside_a_frozenset() -> None:
    inner = HashableMapping({"password": SECRET, "n": 1})
    outer = HashableMapping({"child": inner, "authorization": SECRET})

    masked = _mask(frozenset({outer}))

    assert type(masked) is frozenset
    assert isinstance(next(iter(masked)), tuple)
    hash(masked)
    assert SECRET not in repr(masked)
    assert REDACTED in repr(masked)


@pytest.mark.parametrize(
    "member",
    [
        pytest.param(HashableMapping({"authorization": SECRET}), id="mapping-member"),
        pytest.param(HashableMapping({"roles": [SECRET, "b"]}), id="mapping-with-list-value"),
        pytest.param(
            HashableMapping({"tags": frozenset({"a"}), "authorization": SECRET}),
            id="mapping-with-set-value",
        ),
        pytest.param(Pairs(SecretStr(SECRET), 2), id="tuple-subclass-not-rebuildable"),
        pytest.param(
            Pairs(HashableMapping({"authorization": SECRET}), 2),
            id="tuple-subclass-holding-a-mapping",
        ),
        pytest.param(Point(HashableMapping({"authorization": SECRET}), 2), id="namedtuple"),
        pytest.param(
            HashableMapping({"deep": HashableMapping({"authorization": SECRET})}),
            id="mapping-in-mapping",
        ),
        pytest.param(
            HashableMapping({"inner": Pairs(SecretStr(SECRET), 1)}),
            id="mapping-holding-a-not-rebuildable-tuple",
        ),
    ],
)
def test_a_hashable_member_that_masks_to_an_unhashable_form_does_not_raise(
    member: Any,
) -> None:
    assert len(frozenset({member})) == 1

    masked = _mask(frozenset({member}))

    assert type(masked) is frozenset
    hash(masked)


F1C = (
    "F1c: `_hashable` returns an unknown value unchanged, so an unhashable leaf inside a "
    "masked mapping member still raises from inside the set branch's `except` and the log "
    "line is lost"
)


@pytest.mark.parametrize(
    "leaf",
    [
        pytest.param(bytearray(b"x"), id="bytearray"),
        pytest.param(memoryview(b"x"), id="memoryview-readonly"),
        pytest.param(memoryview(bytearray(b"x")), id="memoryview-writable"),
        pytest.param(deque([1]), id="deque"),
    ],
)
def test_an_unhashable_leaf_inside_a_mapping_member_does_not_raise(leaf: Any) -> None:
    masked = _mask(frozenset({HashableMapping({"k": leaf})}))

    hash(masked)


def test_a_bytearray_through_the_whole_log_chain_does_not_lose_the_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info(
        "set of mappings", keys=frozenset({HashableMapping({"blob": bytearray(b"x")})})
    )

    out = capsys.readouterr().out
    assert out.strip(), f"the log line was lost: {out!r}"


def test_regression_a_not_rebuildable_tuple_member_still_masks_to_a_tuple() -> None:
    masked = _mask(frozenset({Pairs(SecretStr(SECRET), 2)}))

    assert masked == frozenset({(REDACTED, 2)})
    assert type(masked) is frozenset


def test_regression_plain_containers_are_unchanged() -> None:
    assert _mask(frozenset({(1, 2)})) == frozenset({(1, 2)})
    assert _mask(frozenset({"a", "b"})) == frozenset({"a", "b"})
    assert _mask({"a", "b"}) == {"a", "b"}
    assert _mask([1, 2]) == [1, 2]
    assert _mask((1, 2)) == (1, 2)
    assert _mask({"a": 1}) == {"a": 1}
    assert _mask(Point(1, 2)) == Point(1, 2)
    assert type(_mask(Point(1, 2))) is Point


def test_regression_stat_result_and_struct_time_keep_their_type() -> None:
    stat = os.stat_result((0, 0, 0, 0, 0, 0, 0, 0, 0, 0))
    stamp = time.struct_time((2024, 1, 1, 0, 0, 0, 0, 1, 0))

    assert type(_mask(stat)) is os.stat_result
    assert type(_mask(stamp)) is time.struct_time


def test_regression_scalars_are_unchanged() -> None:
    for value in (range(3), SECRET, b"abc", 7, None, 3.5, True):
        assert _mask(value) == value or _mask(value) is value, value


def test_a_secret_key_name_with_a_secret_value_leaks_nothing() -> None:
    member = HashableMapping({"authorization": SecretStr(SECRET)})

    masked = _mask(frozenset({member}))

    assert masked == frozenset({(("authorization", REDACTED),)}), masked
    assert SECRET not in repr(masked), repr(masked)
    assert _mask({"authorization": [SecretStr(SECRET)]}) == {"authorization": REDACTED}
    assert _mask(frozenset({("authorization", SECRET)})) == frozenset({("authorization", SECRET)})


def test_a_nested_frozenset_inside_a_frozenset_leaks_nothing() -> None:
    inner = frozenset({Pairs(SecretStr(SECRET), 1)})
    outer = frozenset({HashableMapping({"inner": inner})})

    masked = _mask(outer)

    assert SECRET not in repr(masked), repr(masked)
    hash(masked)


def test_hashable_never_invents_secret_material() -> None:
    data = HashableMapping({"a": [1, (2, 3)], "b": frozenset({4})})

    converted = _hashable(data)

    assert SECRET not in repr(converted)
    assert REDACTED not in repr(converted)
    assert repr(converted) == repr((("a", (1, (2, 3))), ("b", frozenset({4}))))


def test_the_rewritten_f1b_unit_test_fails_against_the_pre_f1b_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import test_logging_mask_qa_remediation as remediation

    test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple = (
        remediation.test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple
    )

    monkeypatch.setattr(logging_module, "_mask", _mask_pre_f1b)
    monkeypatch.setattr(remediation, "_mask", _mask_pre_f1b, raising=False)

    with pytest.raises(TypeError):
        test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple()


def test_the_rewritten_f1b_log_line_test_fails_against_the_pre_f1b_body(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import test_logging_mask_qa_remediation as remediation

    test_f1b_the_log_line_is_emitted_with_the_secret_masked = (
        remediation.test_f1b_the_log_line_is_emitted_with_the_secret_masked
    )

    monkeypatch.setattr(logging_module, "_mask", _mask_pre_f1b)
    monkeypatch.setattr(remediation, "_mask", _mask_pre_f1b, raising=False)

    with pytest.raises(TypeError):
        test_f1b_the_log_line_is_emitted_with_the_secret_masked(capsys)


def test_control_the_real_body_passes_the_rewritten_unit_test() -> None:
    from test_logging_mask_qa_remediation import (
        test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple,
    )

    assert _mask is logging_module._mask
    test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple()
