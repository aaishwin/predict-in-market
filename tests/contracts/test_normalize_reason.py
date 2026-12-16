"""Phase 10 task 1: the closed dead-letter reason enum and the contracts re-exports.

The oracle is D3 of the Phase 10 plan: exactly the eight named reasons, each a string whose
value is its own name, exported from `pme.contracts` alongside the clause-hash helpers.
"""

import pytest

import pme.contracts as contracts
import pme.contracts.clauses as clauses
import pme.contracts.normalize as normalize
from pme.contracts import CLAUSE_HASH_VERSION, DeadLetterReason, clause_hash, clause_normalizer

EXPECTED_MEMBERS = (
    "PAGE_NOT_DECODABLE",
    "MISSING_REQUIRED_FIELD",
    "WRONG_FIELD_TYPE",
    "UNSUPPORTED_MARKET_TYPE",
    "UNKNOWN_TICK",
    "UNKNOWN_STATUS",
    "INVALID_CLAIM",
    "IDENTITY_UNRESOLVED",
)

NEW_EXPORTS = ("CLAUSE_HASH_VERSION", "clause_hash", "clause_normalizer", "DeadLetterReason")


def test_the_reason_enum_is_a_str_enum_with_exactly_eight_members() -> None:
    assert list(DeadLetterReason) == [DeadLetterReason[name] for name in EXPECTED_MEMBERS]
    assert len(DeadLetterReason) == len(EXPECTED_MEMBERS) == 8
    assert set(DeadLetterReason.__members__) == set(EXPECTED_MEMBERS)


def test_no_reason_value_is_an_alias_of_another() -> None:
    values = [member.value for member in DeadLetterReason]
    assert len(values) == len(set(values)) == 8


@pytest.mark.parametrize("name", EXPECTED_MEMBERS)
def test_every_member_is_a_string_whose_value_is_its_own_name(name: str) -> None:
    member = DeadLetterReason(name)
    assert isinstance(member, str)
    assert member.name == member.value == name
    assert member == name


def test_lookup_round_trips_for_known_values() -> None:
    assert DeadLetterReason("UNKNOWN_TICK") is DeadLetterReason.UNKNOWN_TICK
    assert DeadLetterReason(DeadLetterReason.INVALID_CLAIM) is DeadLetterReason.INVALID_CLAIM


@pytest.mark.parametrize(
    "value",
    [
        "",
        "BOGUS",
        "unknown_tick",
        "UNKNOWN_TICK ",
        " UNKNOWN_TICK",
        "UNKNOWNTICK",
        "TICK_OFF_GRID",
        "SCALAR_OR_COMBO",
        "MARKET_CLOSED",
    ],
)
def test_an_unknown_value_raises_value_error(value: str) -> None:
    with pytest.raises(ValueError):
        DeadLetterReason(value)


def test_the_reason_enum_is_the_one_defined_in_the_normalize_module() -> None:
    assert DeadLetterReason is normalize.DeadLetterReason


@pytest.mark.parametrize("name", NEW_EXPORTS)
def test_every_new_name_is_listed_in_all_and_resolves(name: str) -> None:
    assert name in contracts.__all__, f"{name} missing from pme.contracts.__all__"
    assert hasattr(contracts, name), f"{name} is listed but does not resolve"
    assert getattr(contracts, name) is not None


def test_the_new_exports_are_the_same_objects_as_the_defining_modules() -> None:
    assert contracts.CLAUSE_HASH_VERSION is clauses.CLAUSE_HASH_VERSION
    assert contracts.clause_hash is clauses.clause_hash
    assert contracts.clause_normalizer is clauses.clause_normalizer
    assert contracts.DeadLetterReason is normalize.DeadLetterReason


def test_the_clause_helpers_are_the_v1_surface() -> None:
    assert CLAUSE_HASH_VERSION == "v1"
    assert clause_hash("hello world").startswith("v1:")
    assert callable(clause_hash)
    assert callable(clause_normalizer)
