"""Plan Decision 8 / Task 3: the one shared group rule from (member_count, one_yes)."""

import pytest

from pme.contracts.enums import GroupRole, GroupSemantics
from pme.identity.groups import GroupRule, derive_group


def test_a_single_market_event_is_whole_cardinality_one_and_independent() -> None:
    rule = derive_group(member_count=1, one_yes=False)

    assert rule == GroupRule(
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    assert rule.group_role is GroupRole.WHOLE
    assert rule.group_cardinality == 1
    assert rule.group_semantics is GroupSemantics.INDEPENDENT


def test_a_single_market_event_ignores_one_yes() -> None:
    # one_yes names a relation between several markets; a lone market has no relation.
    rule = derive_group(member_count=1, one_yes=True)

    assert rule == GroupRule(
        group_role=GroupRole.WHOLE,
        group_cardinality=1,
        group_semantics=GroupSemantics.INDEPENDENT,
    )
    assert rule.group_semantics is not GroupSemantics.ONE_YES


@pytest.mark.parametrize("member_count", [2, 3, 5, 12])
def test_a_multi_market_event_with_one_yes_is_member_one_yes(member_count: int) -> None:
    rule = derive_group(member_count=member_count, one_yes=True)

    assert rule == GroupRule(
        group_role=GroupRole.MEMBER,
        group_cardinality=member_count,
        group_semantics=GroupSemantics.ONE_YES,
    )


@pytest.mark.parametrize("member_count", [2, 3, 5, 12])
def test_a_multi_market_event_without_one_yes_is_member_independent(member_count: int) -> None:
    rule = derive_group(member_count=member_count, one_yes=False)

    assert rule == GroupRule(
        group_role=GroupRole.MEMBER,
        group_cardinality=member_count,
        group_semantics=GroupSemantics.INDEPENDENT,
    )


@pytest.mark.parametrize("member_count", [0, -1, -12])
def test_a_non_positive_member_count_is_rejected(member_count: int) -> None:
    with pytest.raises(ValueError):
        derive_group(member_count=member_count, one_yes=False)

    with pytest.raises(ValueError):
        derive_group(member_count=member_count, one_yes=True)
