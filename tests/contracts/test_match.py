from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts.enums import Tier
from pme.contracts.match import (
    REQUIRED_GATES,
    GateId,
    GateOutcome,
    GateResult,
    MatchEvidence,
)


def gates(outcome: GateOutcome = GateOutcome.PASS) -> tuple[GateResult, ...]:
    return tuple(GateResult(gate=gate, outcome=outcome) for gate in REQUIRED_GATES)


def gates_with_fail_and_unknown() -> tuple[GateResult, ...]:
    outcomes = (
        GateOutcome.PASS,
        GateOutcome.FAIL,
        GateOutcome.UNKNOWN,
        GateOutcome.PASS,
        GateOutcome.PASS,
    )
    return tuple(
        GateResult(gate=gate, outcome=outcome)
        for gate, outcome in zip(REQUIRED_GATES, outcomes, strict=True)
    )


def evidence(**overrides: Any) -> MatchEvidence:
    fields: dict[str, Any] = {
        "a_version": "mv-a-1",
        "b_version": "mv-b-1",
        "scorer_version": "scorer-1",
        "gates": gates(),
        "tier": Tier.AUTO,
        "claim_hash_a": "sha256:aaaa",
        "claim_hash_b": "sha256:bbbb",
    }
    fields.update(overrides)
    return MatchEvidence(**fields)


def test_the_required_gate_set_is_h1_to_h5() -> None:
    assert tuple(gate.value for gate in REQUIRED_GATES) == ("H1", "H2", "H3", "H4", "H5")


def test_four_gates_with_h5_missing_are_refused() -> None:
    with pytest.raises(ValidationError):
        evidence(gates=gates()[:-1])


def test_a_duplicated_gate_with_h5_missing_is_refused() -> None:
    duplicated = (
        GateResult(gate=GateId.H1, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H1, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H2, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H3, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H4, outcome=GateOutcome.PASS),
    )
    with pytest.raises(ValidationError):
        evidence(gates=duplicated)


def test_a_sixth_gate_result_is_refused_even_when_all_five_are_present() -> None:
    duplicated = (*gates(), GateResult(gate=GateId.H1, outcome=GateOutcome.PASS))
    with pytest.raises(ValidationError):
        evidence(gates=duplicated)


def test_no_gates_at_all_are_refused() -> None:
    with pytest.raises(ValidationError):
        evidence(gates=())


def test_auto_with_one_undecidable_gate_is_refused() -> None:
    replaced = list(gates())
    replaced[2] = GateResult(gate=GateId.H3, outcome=GateOutcome.UNKNOWN)
    with pytest.raises(ValidationError):
        evidence(gates=tuple(replaced))


def test_auto_with_one_failing_gate_is_refused() -> None:
    replaced = list(gates())
    replaced[0] = GateResult(gate=GateId.H1, outcome=GateOutcome.FAIL)
    with pytest.raises(ValidationError):
        evidence(gates=tuple(replaced))


def test_auto_with_all_five_gates_passing_constructs() -> None:
    built = evidence(tier=Tier.AUTO, gates=gates())

    assert built.tier is Tier.AUTO
    assert [result.outcome for result in built.gates] == [GateOutcome.PASS] * 5


def test_review_accepts_a_failing_and_an_undecidable_gate() -> None:
    built = evidence(tier=Tier.REVIEW, gates=gates_with_fail_and_unknown())

    assert built.tier is Tier.REVIEW
    assert [result.gate for result in built.gates] == list(REQUIRED_GATES)
    assert [result.outcome for result in built.gates] == [
        GateOutcome.PASS,
        GateOutcome.FAIL,
        GateOutcome.UNKNOWN,
        GateOutcome.PASS,
        GateOutcome.PASS,
    ]


def test_per_rule_soft_components_construct() -> None:
    built = evidence(soft_components={"subject": 30, "threshold": 20})

    assert built.soft_components == {"subject": 30, "threshold": 20}


@pytest.mark.parametrize("aggregate_name", ["score", "total", "similarity", "SOFT_SCORE"])
def test_one_opaque_soft_number_is_refused(aggregate_name: str) -> None:
    with pytest.raises(ValidationError):
        evidence(soft_components={aggregate_name: 80})


def test_mixing_a_per_rule_component_and_an_aggregate_is_refused() -> None:
    with pytest.raises(ValidationError):
        evidence(soft_components={"subject": 30, "score": 50})


def test_a_missing_claim_hash_is_refused() -> None:
    with pytest.raises(ValidationError):
        evidence(claim_hash_a="")


def test_a_missing_second_claim_hash_is_refused() -> None:
    with pytest.raises(ValidationError):
        evidence(claim_hash_b="")


def test_both_claim_hashes_are_readable_back() -> None:
    built = evidence(claim_hash_a="sha256:aaaa", claim_hash_b="sha256:bbbb")

    assert built.claim_hash_a == "sha256:aaaa"
    assert built.claim_hash_b == "sha256:bbbb"
