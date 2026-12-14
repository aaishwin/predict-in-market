import json
from collections import namedtuple
from collections.abc import Mapping
from typing import Any

import pytest
import structlog
from pydantic import SecretStr

from pme.platform.logging import REDACTED, _mask, configure_logging

SECRET = "raw-secret-value"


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


class HashableMapping(Mapping[str, Any]):
    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Any:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __hash__(self) -> int:
        return hash(frozenset(self._data))


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]


def test_claim_a_set_member_rebuilt_as_a_list_becomes_a_tuple() -> None:
    masked = _mask({Pairs(SecretStr("x"), 2)})

    assert masked == {(REDACTED, 2)}
    assert type(masked) is set


def test_claim_a_frozenset_of_a_namedtuple_with_an_extra_arg_stays_hashable() -> None:
    masked = _mask(frozenset({ExtraArgTuple(1, 2, "t")}))

    assert masked == frozenset({(1, 2)})
    assert type(masked) is frozenset


def test_claim_a_fields_marker_on_a_list_subclass_yields_the_masked_list() -> None:
    assert _mask(FieldsOnAList([1, 2])) == [1, 2]


def test_claim_end_to_end_one_json_line_with_the_secret_absent(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info("set field", keys={Pairs(SecretStr(SECRET), 2)})

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert SECRET not in json.dumps(payloads), "the secret reached the renderer"


def test_the_obvious_collision_cannot_be_constructed_at_all() -> None:
    members = [1, True]
    source = frozenset(members)

    assert members == [1, True]
    assert len(source) == 1
    assert _mask(source) == frozenset({1})


def test_masking_two_distinct_members_can_collapse_them_into_one() -> None:
    source = frozenset({Pairs(SecretStr("first-secret"), 2), Pairs(SecretStr("second"), 2)})
    masked = _mask(source)

    assert len(source) == 2
    assert len(masked) == 1, masked
    assert masked == frozenset({(REDACTED, 2)})
    assert "first-secret" not in repr(masked) and "second" not in repr(masked)


def test_a_collision_with_an_already_masked_literal_cannot_resurrect_a_secret() -> None:
    source = frozenset({Pairs(SecretStr(SECRET), 2), (REDACTED, 2)})
    masked = _mask(source)

    assert SECRET not in repr(masked)
    assert masked == frozenset({(REDACTED, 2)})


def test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple() -> None:
    member = HashableMapping({"authorization": SECRET, "kept": "visible"})

    assert _mask(member) == {"authorization": REDACTED, "kept": "visible"}
    assert _mask(frozenset({member})) == frozenset(
        {(("authorization", REDACTED), ("kept", "visible"))}
    )
    assert SECRET not in repr(_mask(frozenset({member})))


def test_f1b_the_log_line_is_emitted_with_the_secret_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info(
        "set of mappings", keys=frozenset({HashableMapping({"authorization": SECRET})})
    )

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1, f"expected exactly one line, got {lines!r}"
    assert SECRET not in lines[0], lines[0]
    assert REDACTED in lines[0], lines[0]
