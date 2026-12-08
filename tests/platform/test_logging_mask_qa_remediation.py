"""Independent verification of the F1 remediation in `src/pme/platform/logging.py`.

Three things are checked here, and nothing else:

1. **The exact claims the remediation made.** Each asserted value is copied from the
   remediation message, so a mismatch is a false claim rather than a preference.
2. **The collision risk the remediation asked to be hunted.** Masking a set member into a
   hashable shape can make two distinct members compare equal, so the collection can
   shrink. The question is whether that can hide or leak anything.
3. **Residues of the same failure class.** The fallback guards `TypeError` from a *sequence*
   rebuild and rebuilds a *list* member as a tuple. A member that masks to an unhashable
   shape other than a list is not covered by either, so it is probed directly.

The oracle is the docstring in `logging.py`, which now states the contract: redaction
recurses through every `Mapping`, `set`, `frozenset`, `list` and `tuple`, and a container it
cannot rebuild is "rebuilt as a list or a tuple, never dropped".
"""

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
    """Tuple subclass, no `_fields`, two-argument constructor: not rebuildable."""

    __slots__ = ()

    def __new__(cls, left: Any, right: Any) -> "Pairs":
        return super().__new__(cls, (left, right))


class ExtraArgTuple(namedtuple("ExtraArgTuple", "x y")):
    """Namedtuple whose `__new__` needs a third argument that is not a field."""

    def __new__(cls, x: Any, y: Any, tag: Any) -> "ExtraArgTuple":
        instance = super().__new__(cls, x, y)
        instance.tag = tag  # type: ignore[attr-defined]
        return instance


class FieldsOnAList(list):  # type: ignore[type-arg]
    """A list subclass carrying the `_fields` marker without being a namedtuple."""

    _fields = ("a", "b")


class HashableMapping(Mapping[str, Any]):
    """A `Mapping` that is also hashable, so it can sit inside a `set`.

    `frozendict`/`immutables.Map`-style containers are exactly this shape, and a `dict`
    subclass with `__hash__` is the one-liner form.
    """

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


# --- 1. the three claims the remediation made, verbatim --------------------------------


def test_claim_a_set_member_rebuilt_as_a_list_becomes_a_tuple() -> None:
    """Remediation claim: `_mask({Pairs(SecretStr("x"), 2)})` -> `{("***", 2)}`."""
    masked = _mask({Pairs(SecretStr("x"), 2)})

    assert masked == {(REDACTED, 2)}
    assert type(masked) is set


def test_claim_a_frozenset_of_a_namedtuple_with_an_extra_arg_stays_hashable() -> None:
    """Remediation claim: `_mask(frozenset({ExtraArgTuple(1,2,"t")}))` -> `{(1, 2)}`."""
    masked = _mask(frozenset({ExtraArgTuple(1, 2, "t")}))

    assert masked == frozenset({(1, 2)})
    assert type(masked) is frozenset


def test_claim_a_fields_marker_on_a_list_subclass_yields_the_masked_list() -> None:
    """Remediation claim: `_mask(FieldsOnAList([1,2]))` -> `[1, 2]`."""
    assert _mask(FieldsOnAList([1, 2])) == [1, 2]


def test_claim_end_to_end_one_json_line_with_the_secret_absent(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info("set field", keys={Pairs(SecretStr(SECRET), 2)})

    payloads = _lines(capsys)
    assert len(payloads) == 1, f"the log call did not emit exactly one line: {payloads!r}"
    assert SECRET not in json.dumps(payloads), "the secret reached the renderer"


# --- 2. the collision hunt: masking changes equality inside a set -----------------------


def test_the_obvious_collision_cannot_be_constructed_at_all() -> None:
    """`{1, True}` never holds two members: the collapse happens at construction, not in `_mask`.

    Recorded so the collision question is answered from the language, not from a guess:
    `hash(1) == hash(True)` and `1 == True`, so the second member is never stored. The value
    pair is built from a list so the linter does not fold it for us.
    """
    members = [1, True]
    source = frozenset(members)

    assert members == [1, True]
    assert len(source) == 1
    assert _mask(source) == frozenset({1})


def test_masking_two_distinct_members_can_collapse_them_into_one() -> None:
    """Confirmed: two secret-bearing members both mask to `("***", 2)` and the set shrinks.

    Measured, not suspected: the input holds two members, the output holds one. The
    consequence is bounded: the two masked values are identical, so nothing that masking
    preserved is lost, and no unmasked value becomes reachable. The count is the only thing
    that moves, in a log line, in the direction of less information.
    """
    source = frozenset({Pairs(SecretStr("first-secret"), 2), Pairs(SecretStr("second"), 2)})
    masked = _mask(source)

    assert len(source) == 2
    assert len(masked) == 1, masked
    assert masked == frozenset({(REDACTED, 2)})
    assert "first-secret" not in repr(masked) and "second" not in repr(masked)


def test_a_collision_with_an_already_masked_literal_cannot_resurrect_a_secret() -> None:
    """The mask direction only ever replaces a secret with `***`, so a collision cannot leak.

    A caller-supplied literal `("***", 2)` collides with a masked `Pairs`, and the union
    loses a member. The important half: the redacted value stays redacted either way.
    """
    source = frozenset({Pairs(SecretStr(SECRET), 2), (REDACTED, 2)})
    masked = _mask(source)

    assert SECRET not in repr(masked)
    assert masked == frozenset({(REDACTED, 2)})


# --- 3. residues: a member that masks to an unhashable shape that is not a list --------
#
# F1b is CLOSED: `_mask` now rebuilds a member that masked to a non-list unhashable value
# (a mapping, a set) through `_hashable`, which gives it a tuple form. The two cases below
# were characterisations of the open defect and now assert the fix.


def test_f1b_a_hashable_mapping_member_masks_to_a_hashable_tuple() -> None:
    """F1b: a `Mapping` member of a set masks to a plain `dict`, which is unhashable.

    The set branch caught the `TypeError` and rebuilt members that came back as a **list**.
    A `dict` is not a list, so it went back into `frozenset(...)` unchanged and raised again
    from inside the `except`. `_hashable` gives any unhashable masked container a tuple form,
    so the redaction survives and only the member's container type is given up.
    """
    member = HashableMapping({"authorization": SECRET, "kept": "visible"})

    assert _mask(member) == {"authorization": REDACTED, "kept": "visible"}
    assert _mask(frozenset({member})) == frozenset(
        {(("authorization", REDACTED), ("kept", "visible"))}
    )
    assert SECRET not in repr(_mask(frozenset({member})))


def test_f1b_the_log_line_is_emitted_with_the_secret_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The consequence F1b used to have, now closed: one line, and no secret in it."""
    configure_logging()

    structlog.get_logger().info(
        "set of mappings", keys=frozenset({HashableMapping({"authorization": SECRET})})
    )

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1, f"expected exactly one line, got {lines!r}"
    assert SECRET not in lines[0], lines[0]
    assert REDACTED in lines[0], lines[0]
