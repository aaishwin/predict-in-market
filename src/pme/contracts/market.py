import hashlib
import json
from collections import Counter
from collections.abc import Mapping
from itertools import pairwise
from typing import Any, Literal, Self

from pydantic import Field, field_validator, model_validator

from .enums import Comparator, GroupRole, MarketStatus, ReasonCode
from .quantity import FrozenModel, PriceMicros, Refusal, StrictInt, refuse

CLAIM_HASH_VERSION = "v2"
TimeBasis = Literal["instant", "close_of_period"]
_FULL_PRICE_MICROS = 1_000_000
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


class Outcome(FrozenModel):
    index: StrictInt = Field(ge=0)
    label: str = Field(min_length=1)
    token_id: str | None = None


class TickRange(FrozenModel):
    start_micros: PriceMicros
    end_micros: PriceMicros
    step_micros: int = Field(gt=0)

    @model_validator(mode="after")
    def band_covers_a_price(self) -> Self:
        if self.start_micros >= self.end_micros:
            raise ValueError(
                f"tick band [{self.start_micros}, {self.end_micros}) is empty: "
                "start_micros must be below end_micros"
            )
        return self


class MarketVersion(FrozenModel):
    venue: str = Field(min_length=1)
    venue_market_id: str = Field(min_length=1)
    market_type: str = Field(min_length=1)
    group_role: GroupRole
    comparator: Comparator
    threshold_micros: int | None = Field(default=None, ge=_INT64_MIN, le=_INT64_MAX)
    cap_threshold_micros: int | None = Field(default=None, ge=_INT64_MIN, le=_INT64_MAX)
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0, le=_INT64_MAX)
    tick_ranges: tuple[TickRange, ...] = ()
    venue_status_raw: str | None = None
    settlement_authority: str | None = None
    settlement_authority_proxied: bool = False
    rules_primary: str = ""
    rules_secondary: str | None = None
    series_id: str | None = None
    market_status: MarketStatus = MarketStatus.ACTIVE
    outcomes: tuple[Outcome, ...] = ()

    @model_validator(mode="after")
    def outcomes_and_tick_ranges_are_consistent(self) -> Self:
        repeated = sorted(i for i, n in Counter(o.index for o in self.outcomes).items() if n > 1)
        if repeated:
            raise ValueError(f"outcome index appears more than once: {repeated}")
        for previous, band in pairwise(self.tick_ranges):
            if band.start_micros < previous.start_micros:
                raise ValueError(
                    f"tick_ranges must be ascending: band [{band.start_micros}, "
                    f"{band.end_micros}) follows [{previous.start_micros}, {previous.end_micros})"
                )
            if band.start_micros < previous.end_micros:
                raise ValueError(
                    f"tick_ranges overlap: band [{band.start_micros}, {band.end_micros}) "
                    f"starts below the previous band's end at {previous.end_micros}"
                )
        smallest = min((band.step_micros for band in self.tick_ranges), default=self.tick_micros)
        if self.tick_micros != smallest:
            raise ValueError(
                f"tick_micros {self.tick_micros} is not the smallest band step "
                f"{smallest} of tick_ranges"
            )
        return self

    @model_validator(mode="after")
    def strike_bounds_match_the_comparator(self) -> Self:
        if self.comparator is Comparator.BETWEEN:
            if self.threshold_micros is None or self.cap_threshold_micros is None:
                raise ValueError(
                    "comparator BETWEEN needs both threshold_micros and cap_threshold_micros"
                )
            if self.threshold_micros >= self.cap_threshold_micros:
                raise ValueError(
                    f"comparator BETWEEN needs threshold_micros {self.threshold_micros} "
                    f"below cap_threshold_micros {self.cap_threshold_micros}"
                )
            return self
        if self.cap_threshold_micros is not None:
            raise ValueError(
                f"cap_threshold_micros {self.cap_threshold_micros} is only valid for "
                f"comparator BETWEEN, not {self.comparator.value}"
            )
        return self

    def tick_at(self, price_micros: int) -> int | Refusal:
        if not (ranges := self.tick_ranges):
            return self.tick_micros
        band = next((r for r in ranges if r.start_micros <= price_micros < r.end_micros), None)
        if band is not None:
            return band.step_micros
        if price_micros == (top := ranges[-1]).end_micros == _FULL_PRICE_MICROS:
            return top.step_micros
        bands = ", ".join(f"[{r.start_micros}, {r.end_micros})" for r in ranges)
        return refuse(
            f"price {price_micros} is in no tick band: tick_ranges are {bands}",
            reason=ReasonCode.TICK_UNKNOWN,
        )


class ClaimFields(FrozenModel):
    subject: str = Field(min_length=1)
    comparator: Comparator
    threshold_micros: int | None = None
    cap_threshold_micros: int | None = None
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0)
    outcomes: tuple[str, ...] = Field(min_length=1)
    rules_normalized: str = ""

    @field_validator("rules_normalized")
    @classmethod
    def collapse_whitespace(cls, value: str) -> str:
        return " ".join(value.split())

    @classmethod
    def from_market_version(cls, version: MarketVersion, *, subject: str) -> Self:
        shared = {
            "comparator",
            "threshold_micros",
            "cap_threshold_micros",
            "deadline_ms",
            "time_basis",
            "tick_micros",
        }
        ordered = sorted(version.outcomes, key=lambda outcome: outcome.index)
        rules = (version.rules_primary, version.rules_secondary or "")
        return cls(
            subject=subject,
            **version.model_dump(include=shared),
            outcomes=tuple(outcome.label for outcome in ordered),
            rules_normalized=" ".join(part for part in rules if part),
        )


def normalize(value: Any) -> Any:
    if value is None or value == "":
        return None
    return [normalize(item) for item in value] if isinstance(value, (tuple, list)) else value


def claim_hash(fields: ClaimFields) -> str:
    canonical = normalize(fields.model_dump(mode="json"))
    # Shipped v2 hashes predate BETWEEN: a None cap must encode byte-identically to before.
    # P17 re-versions every claim onto clause_normalizer.
    if canonical.get("cap_threshold_micros") is None:
        canonical.pop("cap_threshold_micros", None)
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return f"{CLAIM_HASH_VERSION}:{hashlib.sha256(encoded.encode('utf-8')).hexdigest()}"


def parse_token_ids(
    payload: Mapping[str, Any], *, version: Literal["v1", "v2"]
) -> tuple[str, str] | None:
    key = "clobTokenIds" if version == "v1" else "positionIds"
    raw = payload.get(key)
    if raw is None:
        return None
    decoded: Any = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(decoded, list) or len(decoded) != 2:
        raise ValueError(f"{key} did not decode to exactly two token ids: {raw!r}")
    yes_id, no_id = decoded
    if not isinstance(yes_id, str) or not isinstance(no_id, str) or not yes_id or not no_id:
        raise ValueError(f"{key} elements must be non-empty strings: {raw!r}")
    return yes_id, no_id
