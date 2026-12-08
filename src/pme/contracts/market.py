"""Market identity: the observed state, the claim, and the token ids (anchor lines 777-790).

A market *version* is the observed state. A *claim* is the subset of that state
a human verified, and only a change to the claim may create a new version.

`claim_hash` lives here rather than in `pme.store` because `pme.normalize`
(phase 10) must hash without importing `store`, and `store` is a sibling of
`venues` in the layer contract. Phase 17 keeps the SCD2 semantics and calls
this function.

Exclusion is structural, not a filter: `ClaimFields` has no field for `status`,
`active`, `closed`, `last_price`, `volume`, `liquidity`, `open_interest`, best
bid/ask or venue `updated_at` (anchor line 782). A routine close therefore
cannot fire an amendment, which is what keeps the amendment signal meaningful.
"""

import hashlib
import json
from collections import Counter
from collections.abc import Mapping
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .enums import Comparator, GroupRole, MarketStatus
from .quantity import StrictInt

# v2 adds the outcome labels to the hash. v1 hashed only the outcome indices, so a
# venue that relabelled YES/NO hashed identically and a swap never created a new
# version. The prefix keeps an old digest visibly a different version.
CLAIM_HASH_VERSION = "v2"
TimeBasis = Literal["instant", "close_of_period"]


class Outcome(BaseModel):
    """One side of a market. Index 0 is YES by convention (anchor line 78)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    index: StrictInt = Field(ge=0)
    label: str = Field(min_length=1)
    token_id: str | None = None


class MarketVersion(BaseModel):
    """The observed state of a market at one version.

    Deliberately carries the facts that are *not* part of the claim (status,
    rules text, series) so phase 17 can store them without re-deriving them.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    venue: str = Field(min_length=1)
    venue_market_id: str = Field(min_length=1)
    market_type: str = Field(min_length=1)
    group_role: GroupRole
    comparator: Comparator
    threshold_micros: int | None = None
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0)
    # Anchor line 315: a proxied source never reaches AUTO.
    settlement_authority: str | None = None
    settlement_authority_proxied: bool = False
    rules_primary: str = ""
    rules_secondary: str | None = None
    series_id: str | None = None
    market_status: MarketStatus = MarketStatus.ACTIVE
    outcomes: tuple[Outcome, ...] = ()

    @model_validator(mode="after")
    def _outcome_indices_are_unique(self) -> Self:
        """Two outcomes at one index is a broken market, and it would hash silently."""
        # `Counter`, not `indices.count(...)` per element: `outcomes` is venue input, so a
        # list-only spelling of this test is O(n^2) on a value the venue chooses (measured:
        # 8k outcomes = 399 ms, four times per doubling). One pass, same message.
        counts = Counter(outcome.index for outcome in self.outcomes)
        duplicated = sorted(index for index, count in counts.items() if count > 1)
        if duplicated:
            raise ValueError(f"outcome index appears more than once: {duplicated}")
        return self


class ClaimFields(BaseModel):
    """The hash subset and nothing else. No excluded name has a field here."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    subject: str = Field(min_length=1)
    comparator: Comparator
    threshold_micros: int | None = None
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0)
    outcomes: tuple[str, ...] = Field(min_length=1)
    # Normalized before it is stored, so a venue re-serializing identical rules
    # with different whitespace does not churn a version (anchor line 789).
    rules_normalized: str = ""

    @field_validator("rules_normalized")
    @classmethod
    def _collapse_whitespace(cls, value: str) -> str:
        return " ".join(value.split())

    @classmethod
    def from_market_version(cls, version: MarketVersion, *, subject: str) -> Self:
        """Project a `MarketVersion` onto the claim subset.

        `subject` is passed in because the clause parser (phase 21) owns it;
        this projection only carries what the version already holds.
        """
        return cls(
            subject=subject,
            comparator=version.comparator,
            threshold_micros=version.threshold_micros,
            deadline_ms=version.deadline_ms,
            time_basis=version.time_basis,
            tick_micros=version.tick_micros,
            # The label, not the index: the claim covers the outcome set, so a label
            # swap must produce a new version (anchor line 782).
            outcomes=tuple(
                outcome.label for outcome in sorted(version.outcomes, key=lambda o: o.index)
            ),
            rules_normalized=" ".join(
                part for part in (version.rules_primary, version.rules_secondary or "") if part
            ),
        )


def _normalize(value: Any) -> Any:
    """Empty string and absent field hash the same; tuples hash as lists."""
    if value is None or value == "":
        return None
    if isinstance(value, tuple):
        return [_normalize(item) for item in value]
    if isinstance(value, list):
        return [_normalize(item) for item in value]
    return value


def claim_hash(fields: ClaimFields) -> str:
    """`f"{CLAIM_HASH_VERSION}:" + sha256` over canonical JSON: sorted keys, no floats.

    The version rides inside the string, so re-canonicalising re-versions
    instead of silently producing a different digest under the same name. v2
    differs from v1 by hashing outcome labels rather than indices.
    """
    canonical = _normalize(fields.model_dump(mode="json"))
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return f"{CLAIM_HASH_VERSION}:{hashlib.sha256(encoded.encode('utf-8')).hexdigest()}"


def parse_token_ids(
    payload: Mapping[str, Any], *, version: Literal["v1", "v2"]
) -> tuple[str, str] | None:
    """Read the YES/NO token ids for the requested payload version.

    `v1` is the Gamma `clobTokenIds` JSON string; `v2` is the `positionIds`
    array. Both can be present and presence proves nothing (anchor line 79), so
    the caller states which version it is parsing.

    Returns `None` when that version's key is absent (the market carries the
    other shape). A present-but-malformed value raises, because two ids that are
    not two ids is a parser bug rather than a venue state.
    """
    key = "clobTokenIds" if version == "v1" else "positionIds"
    raw = payload.get(key)
    if raw is None:
        return None
    decoded: Any = raw
    if isinstance(raw, str):
        decoded = json.loads(raw)
    if not isinstance(decoded, list) or len(decoded) != 2:
        raise ValueError(f"{key} did not decode to exactly two token ids: {raw!r}")
    yes_id, no_id = decoded
    if not isinstance(yes_id, str) or not isinstance(no_id, str) or not yes_id or not no_id:
        raise ValueError(f"{key} elements must be non-empty strings: {raw!r}")
    return yes_id, no_id
