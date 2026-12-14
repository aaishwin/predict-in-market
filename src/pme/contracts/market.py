import hashlib
import json
from collections import Counter
from collections.abc import Mapping
from itertools import pairwise
from typing import Any, Literal, Self

from pydantic import Field, field_validator, model_validator

from .enums import Comparator, GroupRole, MarketStatus, ReasonCode
from .quantity import PriceMicros, Refusal, StrictInt, _Frozen

CLAIM_HASH_VERSION = "v2"
TimeBasis = Literal["instant", "close_of_period"]
_FULL_PRICE_MICROS = 1_000_000


class Outcome(_Frozen):
    index: StrictInt = Field(ge=0)
    label: str = Field(min_length=1)
    token_id: str | None = None


class TickRange(_Frozen):
    start_micros: PriceMicros
    end_micros: PriceMicros
    step_micros: int = Field(gt=0)

    @model_validator(mode="after")
    def _band_covers_a_price(self) -> Self:
        if self.start_micros >= self.end_micros:
            raise ValueError(
                f"tick band [{self.start_micros}, {self.end_micros}) is empty: "
                "start_micros must be below end_micros"
            )
        return self


class MarketVersion(_Frozen):
    venue: str = Field(min_length=1)
    venue_market_id: str = Field(min_length=1)
    market_type: str = Field(min_length=1)
    group_role: GroupRole
    comparator: Comparator
    threshold_micros: int | None = None
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0)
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
    def _outcome_indices_are_unique(self) -> Self:
        counts = Counter(outcome.index for outcome in self.outcomes)
        duplicated = sorted(index for index, count in counts.items() if count > 1)
        if duplicated:
            raise ValueError(f"outcome index appears more than once: {duplicated}")
        return self

    @model_validator(mode="after")
    def _tick_ranges_are_ordered_and_agree_with_the_scalar(self) -> Self:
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
        if self.tick_ranges:
            smallest = min(band.step_micros for band in self.tick_ranges)
            if self.tick_micros != smallest:
                raise ValueError(
                    f"tick_micros {self.tick_micros} is not the smallest band step "
                    f"{smallest} of tick_ranges"
                )
        return self

    def tick_at(self, price_micros: int) -> int | Refusal:
        if not self.tick_ranges:
            return self.tick_micros
        for band in self.tick_ranges:
            if band.start_micros <= price_micros < band.end_micros:
                return band.step_micros
        top = self.tick_ranges[-1]
        if price_micros == _FULL_PRICE_MICROS and top.end_micros == _FULL_PRICE_MICROS:
            return top.step_micros
        bands = ", ".join(f"[{band.start_micros}, {band.end_micros})" for band in self.tick_ranges)
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail=f"price {price_micros} is in no tick band: tick_ranges are {bands}",
        )


class ClaimFields(_Frozen):
    subject: str = Field(min_length=1)
    comparator: Comparator
    threshold_micros: int | None = None
    deadline_ms: int | None = None
    time_basis: TimeBasis
    tick_micros: int = Field(gt=0)
    outcomes: tuple[str, ...] = Field(min_length=1)
    rules_normalized: str = ""

    @field_validator("rules_normalized")
    @classmethod
    def _collapse_whitespace(cls, value: str) -> str:
        return " ".join(value.split())

    @classmethod
    def from_market_version(cls, version: MarketVersion, *, subject: str) -> Self:
        return cls(
            subject=subject,
            comparator=version.comparator,
            threshold_micros=version.threshold_micros,
            deadline_ms=version.deadline_ms,
            time_basis=version.time_basis,
            tick_micros=version.tick_micros,
            outcomes=tuple(
                outcome.label for outcome in sorted(version.outcomes, key=lambda o: o.index)
            ),
            rules_normalized=" ".join(
                part for part in (version.rules_primary, version.rules_secondary or "") if part
            ),
        )


def _normalize(value: Any) -> Any:
    if value is None or value == "":
        return None
    if isinstance(value, tuple):
        return [_normalize(item) for item in value]
    if isinstance(value, list):
        return [_normalize(item) for item in value]
    return value


def claim_hash(fields: ClaimFields) -> str:
    canonical = _normalize(fields.model_dump(mode="json"))
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return f"{CLAIM_HASH_VERSION}:{hashlib.sha256(encoded.encode('utf-8')).hexdigest()}"


def parse_token_ids(
    payload: Mapping[str, Any], *, version: Literal["v1", "v2"]
) -> tuple[str, str] | None:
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
