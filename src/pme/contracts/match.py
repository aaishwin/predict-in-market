from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from .enums import Tier
from .quantity import FrozenModel, StrictInt


class GateOutcome(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    UNKNOWN = "UNKNOWN"


class GateId(StrEnum):
    H1 = "H1"
    H2 = "H2"
    H3 = "H3"
    H4 = "H4"
    H5 = "H5"


REQUIRED_GATES = (GateId.H1, GateId.H2, GateId.H3, GateId.H4, GateId.H5)
AGGREGATE_NAMES = frozenset({"score", "total", "soft_total", "soft_score", "similarity"})


class GateResult(FrozenModel):
    gate: GateId
    outcome: GateOutcome
    detail: str | None = None


class MatchEvidence(FrozenModel):
    a_version: str = Field(min_length=1)
    b_version: str = Field(min_length=1)
    scorer_version: str = Field(min_length=1)
    gates: tuple[GateResult, ...]
    soft_components: dict[str, StrictInt] = Field(default_factory=dict)
    tier: Tier
    claim_hash_a: str = Field(min_length=1)
    claim_hash_b: str = Field(min_length=1)

    @model_validator(mode="after")
    def gates_and_soft_components_agree(self) -> Self:
        present = [result.gate.value for result in self.gates]
        if sorted(present) != sorted(gate.value for gate in REQUIRED_GATES):
            raise ValueError(f"evidence must carry H1..H5 exactly once, got {present}")
        not_pass = [r.gate.value for r in self.gates if r.outcome is not GateOutcome.PASS]
        if self.tier == Tier.AUTO and not_pass:
            raise ValueError(f"tier=AUTO requires every gate PASS; not PASS: {not_pass}")
        collapse = AGGREGATE_NAMES & {name.lower() for name in self.soft_components}
        if collapse:
            raise ValueError(f"soft components must be per rule, not one aggregate: {collapse}")
        return self
