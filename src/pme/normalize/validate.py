"""Record-level validation and dead-letter mapping shared by the venue normalizers.

Pure: no I/O, no clock, no settings. Every refusal becomes a `DeadLetter` so a malformed
record is quarantined rather than dropped or invented.
"""

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from pme.contracts import (
    ClaimFields,
    DeadLetterReason,
    MarketVersion,
    ReasonCode,
    Refusal,
    claim_hash,
)
from pme.contracts.identity import market_id_for
from pme.contracts.parsing import shown
from pme.normalize.clauses import clause_hash_for

_REFUSAL_DEAD_LETTER_REASONS: Mapping[ReasonCode, DeadLetterReason] = {
    ReasonCode.SCALAR_OR_COMBO: DeadLetterReason.UNSUPPORTED_MARKET_TYPE,
    ReasonCode.TICK_UNKNOWN: DeadLetterReason.UNKNOWN_TICK,
    ReasonCode.MARKET_CLOSED: DeadLetterReason.UNKNOWN_STATUS,
}


@dataclass(frozen=True)
class NormalizedMarket:
    venue: str
    venue_market_id: str
    market_id: str
    version: MarketVersion
    claim_hash: str
    clause_hash: str


@dataclass(frozen=True)
class DeadLetter:
    reason: DeadLetterReason
    detail: str
    venue_market_id: str | None = None


@dataclass(frozen=True)
class VenueSpec:
    venue: str
    id_field: str
    required: Mapping[str, tuple[type, ...]]
    parse: Callable[..., MarketVersion | Refusal]
    binary_market_type_field: str | None = None


def dead_letter_reason(refusal: Refusal) -> DeadLetterReason:
    """Map a parser refusal onto the closed dead-letter reason set."""
    return _REFUSAL_DEAD_LETTER_REASONS.get(refusal.reason, DeadLetterReason.INVALID_CLAIM)


def decode_markets_page(body: bytes) -> tuple[Mapping[str, Any], ...] | DeadLetter:
    """Decode a discovery page into its market records, or one page-level dead letter."""
    try:
        payload: object = json.loads(body.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        return DeadLetter(
            DeadLetterReason.PAGE_NOT_DECODABLE,
            f"body is not decodable UTF-8 JSON ({type(exc).__name__})",
        )
    if not isinstance(payload, Mapping):
        return DeadLetter(
            DeadLetterReason.PAGE_NOT_DECODABLE,
            f"page is a {type(payload).__name__}, not an object",
        )
    if "markets" not in payload:
        return DeadLetter(DeadLetterReason.PAGE_NOT_DECODABLE, "markets is absent, not a list")
    markets = payload["markets"]
    if not isinstance(markets, list):
        return DeadLetter(
            DeadLetterReason.PAGE_NOT_DECODABLE,
            f"markets is a {type(markets).__name__}, not a list",
        )
    records: list[Mapping[str, Any]] = []
    for index, record in enumerate(markets):
        if not isinstance(record, Mapping):
            return DeadLetter(
                DeadLetterReason.PAGE_NOT_DECODABLE,
                f"markets[{index}] is a {type(record).__name__}, not an object",
            )
        records.append(record)
    return tuple(records)


def normalize_market(
    spec: VenueSpec, record: Mapping[str, Any], *, ts_recv_ms: int
) -> NormalizedMarket | DeadLetter:
    """Validate one market record, call the venue parser, and build the canonical version."""
    candidate: object = record
    if not isinstance(candidate, Mapping):
        return DeadLetter(
            DeadLetterReason.WRONG_FIELD_TYPE,
            f"record is a {type(candidate).__name__}, not an object",
        )
    if not record:
        return DeadLetter(DeadLetterReason.MISSING_REQUIRED_FIELD, "record is empty")

    raw_id = record.get(spec.id_field)
    if raw_id is None or raw_id == "":
        return DeadLetter(
            DeadLetterReason.MISSING_REQUIRED_FIELD,
            f"{spec.id_field} is absent or empty",
        )
    if not isinstance(raw_id, str):
        return DeadLetter(
            DeadLetterReason.WRONG_FIELD_TYPE,
            f"{spec.id_field} is a {type(raw_id).__name__}, not str",
        )
    venue_market_id = raw_id

    for field, types in spec.required.items():
        if field == spec.id_field:
            continue
        value = record.get(field)
        if value is None:
            return DeadLetter(
                DeadLetterReason.MISSING_REQUIRED_FIELD,
                f"{field} is absent",
                venue_market_id,
            )
        if not isinstance(value, types):
            expected = " or ".join(kind.__name__ for kind in types)
            return DeadLetter(
                DeadLetterReason.WRONG_FIELD_TYPE,
                f"{field} is a {type(value).__name__}, not {expected}",
                venue_market_id,
            )

    if spec.binary_market_type_field is not None:
        observed = record.get(spec.binary_market_type_field)
        if observed != "binary":
            return DeadLetter(
                DeadLetterReason.UNSUPPORTED_MARKET_TYPE,
                f"{spec.binary_market_type_field} is {shown(observed)}, not 'binary'",
                venue_market_id,
            )

    parsed = spec.parse(record, ts_recv_ms=ts_recv_ms)
    if isinstance(parsed, Refusal):
        return DeadLetter(dead_letter_reason(parsed), parsed.detail, venue_market_id)

    market_id = market_id_for(spec.venue, venue_market_id)
    claim = ClaimFields.from_market_version(parsed, subject=market_id)
    return NormalizedMarket(
        venue=spec.venue,
        venue_market_id=venue_market_id,
        market_id=market_id,
        version=parsed,
        claim_hash=claim_hash(claim),
        clause_hash=clause_hash_for(parsed),
    )
