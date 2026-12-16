import json
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal

from pydantic import ValidationError

from pme.contracts import (
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    Outcome,
    ReasonCode,
    Refusal,
    parse_token_ids,
    parse_venue_float,
)
from pme.contracts.parsing import (
    as_mapping,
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
from pme.venues.polymarket.parse_fields import _BINARY_COUNT, _VENUE

_MAX_DECODED_CHARS = 8_192
_TICK_FIELDS = ("orderPriceMinTickSize", "tickSize")


def decoded_list(payload: Mapping[str, Any], field: str) -> list[Any] | Refusal:
    raw = payload.get(field)
    if not isinstance(raw, str):
        return refuse(f"{field} is a {type(raw).__name__}, not the declared JSON string")
    if len(raw) > _MAX_DECODED_CHARS:
        return refuse(
            f"{field} is {len(raw)} characters, above the {_MAX_DECODED_CHARS} cap this "
            "parser decodes"
        )
    try:
        decoded = json.loads(raw)
    except ValueError:
        return refuse(f"{field} is not decodable JSON text")
    if not isinstance(decoded, list):
        return refuse(f"{field} decodes to a {type(decoded).__name__}, not a list")
    return decoded


def token_version(payload: Mapping[str, Any]) -> Literal["v1", "v2"] | Refusal:
    raw = payload.get("version")
    if raw == "v1":
        return "v1"
    if raw == "v2":
        return "v2"
    detail = f"version is a {type(raw).__name__}, not 'v1' or 'v2'; the token field depends on it"
    if isinstance(raw, str) and raw.strip():
        match = nearest_match(raw, ["v1", "v2"])
        if match is not None:
            detail = f"{detail}; nearest known version {match!r}"
    return refuse(detail)


def token_pair(
    payload: Mapping[str, Any], *, version: Literal["v1", "v2"]
) -> tuple[str, str] | Refusal | None:
    key = "clobTokenIds" if version == "v1" else "positionIds"
    raw = payload.get(key)
    if isinstance(raw, str) and len(raw) > _MAX_DECODED_CHARS:
        return refuse(
            f"{key} is {len(raw)} characters, above the {_MAX_DECODED_CHARS} cap this "
            "parser decodes"
        )
    try:
        return parse_token_ids(payload, version=version)
    except ValueError as exc:
        return refuse(f"{key} did not decode to two token ids ({type(exc).__name__})")


def tick_value(payload: Mapping[str, Any]) -> object | None:
    for field in _TICK_FIELDS:
        value: object | None = payload.get(field)
        if value is not None:
            return value
    return None


def tick_micros(payload: Mapping[str, Any]) -> int | Refusal:
    value = tick_value(payload)
    if value is None:
        return refuse(
            "no orderPriceMinTickSize or tickSize: an unknown tick must never default",
            reason=ReasonCode.TICK_UNKNOWN,
        )
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return refuse(
            f"tick is a {type(value).__name__}, not a venue number",
            reason=ReasonCode.TICK_UNKNOWN,
        )
    try:
        tick = parse_venue_float(value)
    except (TypeError, ValueError) as exc:
        return refuse(
            f"tick {shown(value)} is not a usable number: {exc}",
            reason=ReasonCode.TICK_UNKNOWN,
        )
    if tick <= 0:
        return refuse(f"tick {tick} micros names no grid", reason=ReasonCode.TICK_UNKNOWN)
    return tick


def market_status(payload: Mapping[str, Any]) -> MarketStatus | Refusal:
    closed = payload.get("closed")
    if not isinstance(closed, bool):
        return refuse("closed is absent or not a JSON boolean; the lifecycle is unknown")
    return MarketStatus.CLOSED if closed else MarketStatus.ACTIVE


class Tradability(StrEnum):
    TRADABLE = "TRADABLE"
    UNTRADABLE = "UNTRADABLE"
    INCOMPLETE = "INCOMPLETE"


@dataclass(frozen=True)
class TradabilityReport:
    tradability: Tradability
    incomplete_fields: tuple[str, ...] = ()


def read_tradability(
    payload: object, *, nested_in_event: bool = False
) -> TradabilityReport | Refusal:
    market = object_payload(payload, expected="market object")
    if isinstance(market, Refusal):
        return market
    accepting = market.get("acceptingOrders")
    closed = market.get("closed")
    missing = [
        name
        for name, present in (
            ("acceptingOrders", isinstance(accepting, bool)),
            ("orderMinSize", market.get("orderMinSize") is not None),
            (_TICK_FIELDS[0], tick_value(market) is not None),
            ("closed", isinstance(closed, bool)),
        )
        if not present
    ]
    incomplete = tuple(missing) or (("event_nested_market",) if nested_in_event else ())
    if incomplete:
        return TradabilityReport(Tradability.INCOMPLETE, incomplete)
    tradability = Tradability.UNTRADABLE if closed or not accepting else Tradability.TRADABLE
    return TradabilityReport(tradability)


@dataclass(frozen=True)
class PolymarketEvent:
    event_id: str
    ticker: str
    title: str
    description: str
    category: str
    closed: bool
    neg_risk: bool
    market_ids: tuple[str, ...]


@dataclass(frozen=True)
class EventMarket:
    venue_market_id: str
    condition_id: str | None
    group_item_title: str | None
    tradability: TradabilityReport


@refusing
def parse_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> MarketVersion | Refusal:
    fields = checked(object_payload(payload, expected="market object"))
    venue_market_id = checked(required_text(fields, "id"))
    version: Literal["v1", "v2"] = checked(token_version(fields))

    labels = checked(decoded_list(fields, "outcomes"))
    prices = checked(decoded_list(fields, "outcomePrices"))
    if len(labels) != _BINARY_COUNT or len(prices) != _BINARY_COUNT:
        return refuse(
            f"{venue_market_id}: outcomes={len(labels)} outcomePrices={len(prices)}, "
            f"and a binary market has {_BINARY_COUNT} of each",
            reason=ReasonCode.SCALAR_OR_COMBO,
        )
    for index, label in enumerate(labels):
        if not isinstance(label, str) or not label:
            return refuse(f"outcomes[{index}] is a {type(label).__name__}, not a non-empty label")
    for index, price in enumerate(prices):
        checked(price_micros(price, field=f"outcomePrices[{index}]"))

    tokens = checked(token_pair(fields, version=version))

    if "umaResolutionStatuses" in fields:
        checked(decoded_list(fields, "umaResolutionStatuses"))

    tick_micros_value = checked(tick_micros(fields))
    lifecycle = checked(market_status(fields))

    group_item_title = optional_text(fields, "groupItemTitle")
    try:
        return MarketVersion(
            venue=_VENUE,
            venue_market_id=venue_market_id,
            market_type=optional_text(fields, "marketType") or "binary",
            group_role=GroupRole.MEMBER if group_item_title else GroupRole.WHOLE,
            comparator=Comparator.EQ,
            time_basis="instant",
            tick_micros=tick_micros_value,
            rules_primary=optional_text(fields, "description") or "",
            market_status=lifecycle,
            outcomes=tuple(
                Outcome(
                    index=index,
                    label=label,
                    token_id=tokens[index] if tokens is not None else None,
                )
                for index, label in enumerate(labels)
            ),
        )
    except ValidationError as exc:
        rejected = ", ".join(".".join(map(str, error["loc"])) for error in exc.errors())
        return refuse(
            f"{venue_market_id} did not form a valid MarketVersion: field(s) rejected: {rejected}"
        )


@refusing
def parse_event(payload: Mapping[str, Any], *, ts_recv_ms: int) -> PolymarketEvent | Refusal:
    fields = checked(object_payload(payload, expected="event object"))
    event_id = checked(required_text(fields, "id"))

    market_ids: list[str] = []
    markets = fields.get("markets")
    if isinstance(markets, list):
        for index, market in enumerate(markets):
            entry = checked(as_mapping(market, f"markets[{index}]", "an object"))
            market_ids.append(checked(required_text(entry, "id", where=f"markets[{index}]")))

    return PolymarketEvent(
        event_id=event_id,
        ticker=optional_text(fields, "ticker") or "",
        title=optional_text(fields, "title") or "",
        description=optional_text(fields, "description") or "",
        category=optional_text(fields, "category") or "",
        closed=fields.get("closed") is True,
        neg_risk=fields.get("enableNegRisk") is True,
        market_ids=tuple(market_ids),
    )


@refusing
def parse_event_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> EventMarket | Refusal:
    fields = checked(object_payload(payload, expected="event market object"))
    venue_market_id = checked(required_text(fields, "id"))
    report = checked(read_tradability(fields, nested_in_event=True))
    return EventMarket(
        venue_market_id=venue_market_id,
        condition_id=optional_text(fields, "conditionId"),
        group_item_title=optional_text(fields, "groupItemTitle") or None,
        tradability=report,
    )
