from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from .enums import Tier
from .quantity import StrictInt, _Frozen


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


class GateResult(_Frozen):
    gate: GateId
    outcome: GateOutcome
    detail: str | None = None


class MatchEvidence(_Frozen):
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
