from collections.abc import Mapping
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import ValidationError

from pme.contracts import (
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    Outcome,
    ReasonCode,
    Refusal,
    TickRange,
    parse_venue_float,
)
from pme.contracts.parsing import (
    ParseRefused,
    checked,
    object_payload,
    optional_text,
    price_micros,
    refusing,
    required_text,
    shown,
)
from pme.contracts.quantity import refuse
from pme.platform.suggestions import nearest_match
from pme.venues.kalshi.parse_fields import _VENUE, epoch_ms

_STRIKE_FIELDS: Mapping[str, tuple[Comparator, str]] = {
    "greater": (Comparator.GT, "floor_strike"),
    "greater_or_equal": (Comparator.GE, "floor_strike"),
    "less": (Comparator.LT, "cap_strike"),
    "less_or_equal": (Comparator.LE, "cap_strike"),
}
_IDENTITY_STRIKE_TYPES = frozenset({"custom", "structured", ""})


class KalshiStatus(StrEnum):
    INITIALIZED = "initialized"
    INACTIVE = "inactive"
    CLOSED = "closed"
    DISPUTED = "disputed"
    AMENDED = "amended"
    ACTIVE = "active"
    DETERMINED = "determined"
    FINALIZED = "finalized"


_STATUS_MAP: Mapping[KalshiStatus, MarketStatus] = {
    KalshiStatus.INITIALIZED: MarketStatus.CLOSED,
    KalshiStatus.INACTIVE: MarketStatus.CLOSED,
    KalshiStatus.CLOSED: MarketStatus.CLOSED,
    KalshiStatus.DISPUTED: MarketStatus.CLOSED,
    KalshiStatus.AMENDED: MarketStatus.CLOSED,
    KalshiStatus.ACTIVE: MarketStatus.ACTIVE,
    KalshiStatus.DETERMINED: MarketStatus.RESOLVED,
    KalshiStatus.FINALIZED: MarketStatus.RESOLVED,
}


def kalshi_status(raw: str) -> MarketStatus | Refusal:
    try:
        status = KalshiStatus(raw)
    except ValueError:
        detail = f"unrecognised venue status {shown(raw)}; the lifecycle is unknown"
        match = nearest_match(raw, [member.value for member in KalshiStatus])
        if match is not None:
            detail = f"{detail}; nearest known status {match!r}"
        return refuse(detail, reason=ReasonCode.MARKET_CLOSED)
    return _STATUS_MAP[status]


def read_strike_value(
    payload: Mapping[str, Any], *, field: str, strike_type: object
) -> int | Refusal:
    value = payload.get(field)
    if value is None:
        return refuse(f"strike_type {shown(strike_type)} needs {field} and it is absent")
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return refuse(f"{field} {shown(value)} is not a venue number")
    try:
        return parse_venue_float(value)
    except ValueError as exc:
        return refuse(f"{field} {shown(value)} is not a usable strike: {exc}")


def read_strike(
    payload: Mapping[str, Any],
) -> tuple[Comparator, int | None, int | None] | Refusal:
    strike_type = payload.get("strike_type")
    identity = strike_type is None or (
        isinstance(strike_type, str) and strike_type in _IDENTITY_STRIKE_TYPES
    )
    if identity:
        return Comparator.EQ, None, None
    if strike_type == "between":
        floor_micros = read_strike_value(payload, field="floor_strike", strike_type=strike_type)
        if isinstance(floor_micros, Refusal):
            return floor_micros
        cap_micros = read_strike_value(payload, field="cap_strike", strike_type=strike_type)
        if isinstance(cap_micros, Refusal):
            return cap_micros
        # "Exactly 0" arrives as between with floor == cap; that is a point claim, not a band.
        if floor_micros == cap_micros:
            return Comparator.EQ, floor_micros, None
        return Comparator.BETWEEN, floor_micros, cap_micros
    strike = _STRIKE_FIELDS.get(strike_type) if isinstance(strike_type, str) else None
    if strike is None:
        return refuse(
            f"strike_type {shown(strike_type)} is not a readable binary strike",
            reason=ReasonCode.SCALAR_OR_COMBO,
        )
    comparator, field = strike
    threshold_micros = read_strike_value(payload, field=field, strike_type=strike_type)
    if isinstance(threshold_micros, Refusal):
        return threshold_micros
    return comparator, threshold_micros, None


def read_tick(payload: Mapping[str, Any]) -> tuple[tuple[TickRange, ...], int] | Refusal:
    ranges = payload.get("price_ranges")
    if not isinstance(ranges, list) or not ranges:
        return refuse(
            "no price_ranges: an unknown tick must never default to 1 cent",
            reason=ReasonCode.TICK_UNKNOWN,
        )
    bands: list[TickRange] = []
    for entry in ranges:
        if not isinstance(entry, Mapping):
            return refuse(f"price_ranges entry {shown(entry)} is not an object")
        try:
            start, end, step = (
                checked(price_micros(entry.get(field), field=f"price_ranges {field}"))
                for field in ("start", "end", "step")
            )
        except ParseRefused as exc:
            return exc.refusal
        if start >= end or step <= 0:
            return refuse(f"price_ranges band start={start} end={end} step={step} names no price")
        bands.append(TickRange(start_micros=start, end_micros=end, step_micros=step))
    tick_ranges = tuple(bands)
    return tick_ranges, min(band.step_micros for band in tick_ranges)


@refusing
def parse_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> MarketVersion | Refusal:
    fields = checked(object_payload(payload, expected="market object"))
    venue_market_id = checked(required_text(fields, "ticker"))
    market_type = fields.get("market_type")
    if market_type != "binary":
        return refuse(
            f"market_type {shown(market_type)} is not binary",
            reason=ReasonCode.SCALAR_OR_COMBO,
        )
    comparator, threshold_micros, cap_threshold_micros = checked(read_strike(fields))
    tick_ranges, tick_micros = checked(read_tick(fields))
    deadline_ms = checked(epoch_ms(fields.get("close_time")))
    venue_status_raw = checked(required_text(fields, "status"))
    market_status = checked(kalshi_status(venue_status_raw))
    try:
        return MarketVersion(
            venue=_VENUE,
            venue_market_id=venue_market_id,
            market_type=market_type,
            group_role=(
                GroupRole.MEMBER if fields.get("mve_collection_ticker") else GroupRole.WHOLE
            ),
            comparator=comparator,
            threshold_micros=threshold_micros,
            cap_threshold_micros=cap_threshold_micros,
            deadline_ms=deadline_ms,
            time_basis="instant",
            tick_micros=tick_micros,
            tick_ranges=tick_ranges,
            venue_status_raw=venue_status_raw,
            rules_primary=optional_text(fields, "rules_primary") or "",
            rules_secondary=optional_text(fields, "rules_secondary"),
            market_status=market_status,
            outcomes=(Outcome(index=0, label="YES"), Outcome(index=1, label="NO")),
        )
    except ValidationError as exc:
        rejected = ", ".join(".".join(map(str, error["loc"])) for error in exc.errors())
        return refuse(
            f"{venue_market_id} did not form a valid MarketVersion: field(s) rejected: {rejected}"
        )
