"""Matching evidence: five hard gates and no score in the gate path (anchor lines 282-307).

A pair is equivalent only when every hard gate passes. `tier == AUTO` therefore
implies every gate is `PASS`, and this module refuses to construct evidence that
claims otherwise: `AUTO` is a conjunction, not a threshold (anchor line 152, D-05).

Soft similarity is stored per rule, never as one opaque number, so a reviewer can
see which component carried the score and a rule change can be diffed.
"""

from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import Tier
from .quantity import StrictInt


class GateOutcome(StrEnum):
    """A gate is decided, or it is undecidable. `UNKNOWN` forces REVIEW, never AUTO."""

    PASS = "PASS"
    FAIL = "FAIL"
    UNKNOWN = "UNKNOWN"


class GateId(StrEnum):
    """H1 type, H2 predicate, H3 deadline, H4 source, H5 group (anchor lines 285-290)."""

    H1 = "H1"
    H2 = "H2"
    H3 = "H3"
    H4 = "H4"
    H5 = "H5"


REQUIRED_GATES = (GateId.H1, GateId.H2, GateId.H3, GateId.H4, GateId.H5)


class GateResult(BaseModel):
    """One gate's verdict and the fact it was judged on."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gate: GateId
    outcome: GateOutcome
    detail: str | None = None


class MatchEvidence(BaseModel):
    """Everything a reviewer needs to re-judge one pair, and nothing derived."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    a_version: str = Field(min_length=1)
    b_version: str = Field(min_length=1)
    scorer_version: str = Field(min_length=1)
    gates: tuple[GateResult, ...]
    soft_components: dict[str, StrictInt] = Field(default_factory=dict)
    tier: Tier
    claim_hash_a: str = Field(min_length=1)
    claim_hash_b: str = Field(min_length=1)

    @model_validator(mode="after")
    def _all_five_gates_exactly_once(self) -> Self:
        present = [result.gate.value for result in self.gates]
        if sorted(present) != sorted(gate.value for gate in REQUIRED_GATES):
            raise ValueError(f"evidence must carry H1..H5 exactly once, got {present}")
        return self

    @model_validator(mode="after")
    def _auto_is_a_conjunction(self) -> Self:
        if self.tier == Tier.AUTO:
            offenders = [
                result.gate.value for result in self.gates if result.outcome is not GateOutcome.PASS
            ]
            if offenders:
                raise ValueError(f"tier=AUTO requires every gate PASS; not PASS: {offenders}")
        return self

    @model_validator(mode="after")
    def _soft_components_stay_per_rule(self) -> Self:
        aggregated = {"score", "total", "soft_total", "soft_score", "similarity"}
        collapse = aggregated & {name.lower() for name in self.soft_components}
        if collapse:
            raise ValueError(f"soft components must be per rule, not one aggregate: {collapse}")
        return self
