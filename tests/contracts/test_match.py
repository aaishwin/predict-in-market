"""Matching evidence: five hard gates, and AUTO is a conjunction (anchor lines 152, 282-307).

The oracle is the anchor, not `src/pme/contracts/match.py`:

- "A pair is equivalent only when every hard gate passes. Gates read canonical
  fields; no scores." (line 282)
- "`AUTO` needs every hard gate true ... Soft scores are stored as per-rule
  components, never one opaque number." (line 152)

So the only constructor that may reach `Tier.AUTO` is one carrying all five gates
exactly once and all of them `PASS`, and the only legal soft evidence is a mapping
of rule name to score.
"""

from typing import Any

import pytest
from pydantic import ValidationError

# `src/pme/py.typed` does not exist, so mypy cannot read the first-party package
# and every `from pme...` import needs this ignore. The fix is one empty marker
# file under `src/`, a src change owned by the backend agent, not a test change.
from pme.contracts.enums import Tier  # type: ignore[import-untyped]
from pme.contracts.match import (  # type: ignore[import-untyped]
    REQUIRED_GATES,
    GateId,
    GateOutcome,
    GateResult,
    MatchEvidence,
)


def _gates(outcome: GateOutcome = GateOutcome.PASS) -> tuple[GateResult, ...]:
    """One `GateResult` per required gate, all carrying the chosen outcome."""
    return tuple(GateResult(gate=gate, outcome=outcome) for gate in REQUIRED_GATES)


def _gates_with_fail_and_unknown() -> tuple[GateResult, ...]:
    """H2 fails, H3 is undecidable, the rest pass: the REVIEW shape."""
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


def _evidence(**overrides: Any) -> MatchEvidence:
    fields: dict[str, Any] = {
        "a_version": "mv-a-1",
        "b_version": "mv-b-1",
        "scorer_version": "scorer-1",
        "gates": _gates(),
        "tier": Tier.AUTO,
        "claim_hash_a": "sha256:aaaa",
        "claim_hash_b": "sha256:bbbb",
    }
    fields.update(overrides)
    return MatchEvidence(**fields)


def test_the_required_gate_set_is_h1_to_h5() -> None:
    assert tuple(gate.value for gate in REQUIRED_GATES) == ("H1", "H2", "H3", "H4", "H5")


# --- exactly once, no more, no less ------------------------------------------


def test_four_gates_with_h5_missing_are_refused() -> None:
    with pytest.raises(ValidationError):
        _evidence(gates=_gates()[:-1])


def test_a_duplicated_gate_with_h5_missing_is_refused() -> None:
    duplicated = (
        GateResult(gate=GateId.H1, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H1, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H2, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H3, outcome=GateOutcome.PASS),
        GateResult(gate=GateId.H4, outcome=GateOutcome.PASS),
    )
    with pytest.raises(ValidationError):
        _evidence(gates=duplicated)


def test_a_sixth_gate_result_is_refused_even_when_all_five_are_present() -> None:
    duplicated = (*_gates(), GateResult(gate=GateId.H1, outcome=GateOutcome.PASS))
    with pytest.raises(ValidationError):
        _evidence(gates=duplicated)


def test_no_gates_at_all_are_refused() -> None:
    with pytest.raises(ValidationError):
        _evidence(gates=())


# --- AUTO is a conjunction ---------------------------------------------------


def test_auto_with_one_undecidable_gate_is_refused() -> None:
    gates = list(_gates())
    gates[2] = GateResult(gate=GateId.H3, outcome=GateOutcome.UNKNOWN)
    with pytest.raises(ValidationError):
        _evidence(gates=tuple(gates))


def test_auto_with_one_failing_gate_is_refused() -> None:
    gates = list(_gates())
    gates[0] = GateResult(gate=GateId.H1, outcome=GateOutcome.FAIL)
    with pytest.raises(ValidationError):
        _evidence(gates=tuple(gates))


def test_auto_with_all_five_gates_passing_constructs() -> None:
    evidence = _evidence(tier=Tier.AUTO, gates=_gates())

    assert evidence.tier is Tier.AUTO
    assert [result.outcome for result in evidence.gates] == [GateOutcome.PASS] * 5


# --- REVIEW keeps every gate readable ---------------------------------------


def test_review_accepts_a_failing_and_an_undecidable_gate() -> None:
    evidence = _evidence(tier=Tier.REVIEW, gates=_gates_with_fail_and_unknown())

    assert evidence.tier is Tier.REVIEW
    assert [result.gate for result in evidence.gates] == list(REQUIRED_GATES)
    assert [result.outcome for result in evidence.gates] == [
        GateOutcome.PASS,
        GateOutcome.FAIL,
        GateOutcome.UNKNOWN,
        GateOutcome.PASS,
        GateOutcome.PASS,
    ]


# --- soft components stay per rule ------------------------------------------


def test_per_rule_soft_components_construct() -> None:
    evidence = _evidence(soft_components={"subject": 30, "threshold": 20})

    assert evidence.soft_components == {"subject": 30, "threshold": 20}


@pytest.mark.parametrize("aggregate_name", ["score", "total", "similarity", "SOFT_SCORE"])
def test_one_opaque_soft_number_is_refused(aggregate_name: str) -> None:
    # Anchor line 152: per-rule components, never one opaque number. The guard is
    # case-insensitive, so a capitalised aggregate must fail too.
    with pytest.raises(ValidationError):
        _evidence(soft_components={aggregate_name: 80})


def test_mixing_a_per_rule_component_and_an_aggregate_is_refused() -> None:
    with pytest.raises(ValidationError):
        _evidence(soft_components={"subject": 30, "score": 50})


# --- both claim hashes are mandatory ----------------------------------------


def test_a_missing_claim_hash_is_refused() -> None:
    with pytest.raises(ValidationError):
        _evidence(claim_hash_a="")


def test_a_missing_second_claim_hash_is_refused() -> None:
    with pytest.raises(ValidationError):
        _evidence(claim_hash_b="")


def test_both_claim_hashes_are_readable_back() -> None:
    evidence = _evidence(claim_hash_a="sha256:aaaa", claim_hash_b="sha256:bbbb")

    assert evidence.claim_hash_a == "sha256:aaaa"
    assert evidence.claim_hash_b == "sha256:bbbb"
