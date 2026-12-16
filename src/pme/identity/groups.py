"""One group rule from event membership and flags, shared by both venues.

Plan Decision 8: the event payload from the same cycle is the only source of membership
and cardinality. Nothing else derives group values.
"""

from dataclasses import dataclass

from pme.contracts.enums import GroupRole, GroupSemantics


@dataclass(frozen=True)
class GroupRule:
    group_role: GroupRole
    group_cardinality: int
    group_semantics: GroupSemantics


def derive_group(*, member_count: int, one_yes: bool) -> GroupRule:
    if member_count < 1:
        raise ValueError(f"member_count must be at least 1, got {member_count}")
    if member_count == 1:
        return GroupRule(
            group_role=GroupRole.WHOLE,
            group_cardinality=1,
            group_semantics=GroupSemantics.INDEPENDENT,
        )
    return GroupRule(
        group_role=GroupRole.MEMBER,
        group_cardinality=member_count,
        group_semantics=GroupSemantics.ONE_YES if one_yes else GroupSemantics.INDEPENDENT,
    )
