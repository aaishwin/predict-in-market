"""Clause text extraction and hashing for normalized market versions."""

from pme.contracts import Comparator, GroupRole, MarketVersion, clause_hash
from pme.normalize.clauses import clause_hash_for, clause_text


def version(rules_primary: str, rules_secondary: str | None = None) -> MarketVersion:
    return MarketVersion(
        venue="kalshi",
        venue_market_id="TEST-MARKET",
        market_type="binary",
        group_role=GroupRole.WHOLE,
        comparator=Comparator.EQ,
        time_basis="instant",
        tick_micros=10_000,
        rules_primary=rules_primary,
        rules_secondary=rules_secondary,
    )


def test_clause_text_is_primary_when_secondary_is_absent() -> None:
    assert clause_text(version("Primary rules")) == "Primary rules"


def test_clause_text_joins_primary_and_secondary_with_a_newline() -> None:
    assert clause_text(version("Primary rules", "Secondary rules")) == (
        "Primary rules\nSecondary rules"
    )


def test_clause_text_is_empty_when_both_parts_are_empty_or_absent() -> None:
    assert clause_text(version("")) == ""
    assert clause_text(version("", "")) == ""
    assert clause_text(version("", None)) == ""


def test_clause_hash_for_delegates_to_contract_clause_hash() -> None:
    subject = version("Primary rules", "Secondary rules")
    assert clause_hash_for(subject) == clause_hash(clause_text(subject))
    assert clause_hash_for(subject).startswith("v1:")


def test_whitespace_and_case_only_rule_changes_keep_the_same_clause_hash() -> None:
    original = version("The market resolves to YES if the team wins.", "Second part.")
    edited = version(
        "  the   MARKET\nresolves to yes if   the team wins.  ",
        "  SECOND   part. ",
    )
    assert clause_hash_for(edited) == clause_hash_for(original)


def test_a_material_rule_change_changes_the_clause_hash() -> None:
    original = version("The market resolves to YES if the team wins.")
    changed = version("The market resolves to NO if the team wins.")
    assert clause_hash_for(changed) != clause_hash_for(original)
