import json
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any, Literal

from pydantic import ValidationError

from pme.contracts import (
    UNSET_PROPOSED_PRICE,
    BookLevel,
    BookView,
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    Outcome,
    QtyBasis,
    ReasonCode,
    Refusal,
    Resolution,
    assemble_view,
    parse_fixed,
    parse_price_micros,
    parse_token_ids,
    parse_venue_float,
)

__all__ = [
    "EventMarket",
    "PolymarketEvent",
    "PricePoint",
    "TokenMapping",
    "Tradability",
    "TradabilityReport",
    "next_cursor",
    "page_items",
    "parse_book",
    "parse_books",
    "parse_event",
    "parse_event_market",
    "parse_market",
    "parse_price_history",
    "parse_resolution",
    "parse_tokens",
    "proposed_price_micros",
    "read_tradability",
]

_VENUE = "polymarket"
_MICROS = 1_000_000
_MAX_DECODED_CHARS = 8_192
_MAX_PRICE_CHARS = 64
_TICK_FIELDS = ("orderPriceMinTickSize", "tickSize")
_BINARY_COUNT = 2
_SHOWN_CHARS = 64


def _shown(value: object) -> str:
    text = repr(value)
    if len(text) > _SHOWN_CHARS:
        return f"<{type(value).__name__} of {len(text)} chars>"
    return text


def _object_payload(payload: object, *, expected: str) -> Mapping[str, Any] | Refusal:
    if not isinstance(payload, Mapping):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{expected} is a {type(payload).__name__}, not a JSON object",
        )
    if not payload:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{expected} is an empty {type(payload).__name__}",
        )
    return payload


def _required_text(payload: Mapping[str, Any], field: str, *, where: str = "") -> str | Refusal:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        path = f"{where}.{field}" if where else field
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{path} is absent, empty or not a string",
        )
    return value


def _optional_text(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    return value if isinstance(value, str) else None


def _optional_identifier(payload: Mapping[str, Any], field: str) -> str | Refusal | None:
    if field not in payload:
        return None
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is present but not a non-empty string",
        )
    return value


def _decoded_list(payload: Mapping[str, Any], field: str) -> list[Any] | Refusal:
    raw = payload.get(field)
    if not isinstance(raw, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(raw).__name__}, not the declared JSON string",
        )
    if len(raw) > _MAX_DECODED_CHARS:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{field} is {len(raw)} characters, above the {_MAX_DECODED_CHARS} cap "
                "this parser decodes"
            ),
        )
    try:
        decoded = json.loads(raw)
    except ValueError:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is not decodable JSON text",
        )
    if not isinstance(decoded, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} decodes to a {type(decoded).__name__}, not a list",
        )
    return decoded


def _version(payload: Mapping[str, Any]) -> Literal["v1", "v2"] | Refusal:
    raw = payload.get("version")
    if raw == "v1":
        return "v1"
    if raw == "v2":
        return "v2"
    return Refusal(
        reason=ReasonCode.TICK_OFF_GRID,
        detail=(
            f"version is a {type(raw).__name__}, not 'v1' or 'v2'; the token field depends on it"
        ),
    )


def _token_pair(
    payload: Mapping[str, Any], *, version: Literal["v1", "v2"]
) -> tuple[str, str] | Refusal | None:
    key = "clobTokenIds" if version == "v1" else "positionIds"
    raw = payload.get(key)
    if isinstance(raw, str) and len(raw) > _MAX_DECODED_CHARS:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{key} is {len(raw)} characters, above the {_MAX_DECODED_CHARS} cap "
                "this parser decodes"
            ),
        )
    try:
        return parse_token_ids(payload, version=version)
    except ValueError as exc:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{key} did not decode to two token ids ({type(exc).__name__})",
        )


def _price_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(value).__name__}, not a price string",
        )
    return parse_price_micros(value)


def _share_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(value).__name__}, not a size string",
        )
    parsed = parse_fixed(value, _MICROS)
    if isinstance(parsed, Refusal):
        return parsed
    if parsed < 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"negative size {_shown(value)} in an unsigned field",
        )
    return parsed


def _epoch_ms(value: object, *, field: str) -> int | Refusal | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"{field} is a boolean")
    if isinstance(value, int):
        return (
            value
            if value >= 0
            else Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"{field} is negative")
        )
    if isinstance(value, str):
        text = value.strip()
        if not text.isdigit():
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{field} is not a string of epoch milliseconds",
            )
        return int(text)
    return Refusal(
        reason=ReasonCode.TICK_OFF_GRID,
        detail=f"{field} is a {type(value).__name__}, not epoch milliseconds",
    )


def _epoch_ms_from_seconds(value: object, *, field: str) -> int | Refusal:
    if isinstance(value, bool) or not isinstance(value, int):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(value).__name__}, not epoch seconds",
        )
    if value < 0:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"{field} is negative")
    return value * 1_000


def _tick_value(payload: Mapping[str, Any]) -> object | None:
    for field in _TICK_FIELDS:
        value: object | None = payload.get(field)
        if value is not None:
            return value
    return None


def _tick_micros(payload: Mapping[str, Any]) -> int | Refusal:
    value = _tick_value(payload)
    if value is None:
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail="no orderPriceMinTickSize or tickSize: an unknown tick must never default",
        )
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail=f"tick is a {type(value).__name__}, not a venue number",
        )
    try:
        tick = parse_venue_float(value)
    except (TypeError, ValueError) as exc:
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail=f"tick {_shown(value)} is not a usable number: {exc}",
        )
    if tick <= 0:
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail=f"tick {tick} micros names no grid",
        )
    return tick


def _market_status(payload: Mapping[str, Any]) -> MarketStatus | Refusal:
    closed = payload.get("closed")
    if not isinstance(closed, bool):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail="closed is absent or not a JSON boolean; the lifecycle is unknown",
        )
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
    checked = _object_payload(payload, expected="market object")
    if isinstance(checked, Refusal):
        return checked
    accepting = checked.get("acceptingOrders")
    closed = checked.get("closed")
    missing: list[str] = []
    if not isinstance(accepting, bool):
        missing.append("acceptingOrders")
    if checked.get("orderMinSize") is None:
        missing.append("orderMinSize")
    if _tick_value(checked) is None:
        missing.append(_TICK_FIELDS[0])
    if not isinstance(closed, bool):
        missing.append("closed")
    if missing:
        return TradabilityReport(
            tradability=Tradability.INCOMPLETE, incomplete_fields=tuple(missing)
        )
    if nested_in_event:
        return TradabilityReport(
            tradability=Tradability.INCOMPLETE, incomplete_fields=("event_nested_market",)
        )
    if closed:
        return TradabilityReport(tradability=Tradability.UNTRADABLE)
    if not accepting:
        return TradabilityReport(tradability=Tradability.UNTRADABLE)
    return TradabilityReport(tradability=Tradability.TRADABLE)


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


@dataclass(frozen=True)
class TokenMapping:
    token_id: str
    condition_id: str
    outcome_index: int
    version: Literal["v1", "v2"]


@dataclass(frozen=True)
class PricePoint:
    ts_ms: int
    price_micros: int
    resolution_seconds: int


def parse_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> MarketVersion | Refusal:
    checked = _object_payload(payload, expected="market object")
    if isinstance(checked, Refusal):
        return checked
    venue_market_id = _required_text(checked, "id")
    if isinstance(venue_market_id, Refusal):
        return venue_market_id
    version = _version(checked)
    if isinstance(version, Refusal):
        return version

    labels = _decoded_list(checked, "outcomes")
    if isinstance(labels, Refusal):
        return labels
    prices = _decoded_list(checked, "outcomePrices")
    if isinstance(prices, Refusal):
        return prices
    if len(labels) != _BINARY_COUNT or len(prices) != _BINARY_COUNT:
        return Refusal(
            reason=ReasonCode.SCALAR_OR_COMBO,
            detail=(
                f"{venue_market_id}: outcomes={len(labels)} outcomePrices={len(prices)}, "
                f"and a binary market has {_BINARY_COUNT} of each"
            ),
        )
    for index, label in enumerate(labels):
        if not isinstance(label, str) or not label:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"outcomes[{index}] is a {type(label).__name__}, not a non-empty label",
            )
    for index, price in enumerate(prices):
        parsed_price = _price_micros(price, field=f"outcomePrices[{index}]")
        if isinstance(parsed_price, Refusal):
            return parsed_price

    tokens = _token_pair(checked, version=version)
    if isinstance(tokens, Refusal):
        return tokens

    if "umaResolutionStatuses" in checked:
        statuses = _decoded_list(checked, "umaResolutionStatuses")
        if isinstance(statuses, Refusal):
            return statuses

    tick_micros = _tick_micros(checked)
    if isinstance(tick_micros, Refusal):
        return tick_micros
    market_status = _market_status(checked)
    if isinstance(market_status, Refusal):
        return market_status

    group_item_title = _optional_text(checked, "groupItemTitle")
    try:
        return MarketVersion(
            venue=_VENUE,
            venue_market_id=venue_market_id,
            market_type=_optional_text(checked, "marketType") or "binary",
            group_role=GroupRole.MEMBER if group_item_title else GroupRole.WHOLE,
            comparator=Comparator.EQ,
            threshold_micros=None,
            deadline_ms=None,
            time_basis="instant",
            tick_micros=tick_micros,
            tick_ranges=(),
            venue_status_raw=None,
            settlement_authority=None,
            settlement_authority_proxied=False,
            rules_primary=_optional_text(checked, "description") or "",
            rules_secondary=None,
            series_id=None,
            market_status=market_status,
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
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{venue_market_id} did not form a valid MarketVersion: "
                f"{exc.error_count()} field(s) rejected"
            ),
        )


def parse_event(payload: Mapping[str, Any], *, ts_recv_ms: int) -> PolymarketEvent | Refusal:
    checked = _object_payload(payload, expected="event object")
    if isinstance(checked, Refusal):
        return checked
    event_id = _required_text(checked, "id")
    if isinstance(event_id, Refusal):
        return event_id

    market_ids: list[str] = []
    markets = checked.get("markets")
    if isinstance(markets, list):
        for index, market in enumerate(markets):
            if not isinstance(market, Mapping):
                return Refusal(
                    reason=ReasonCode.TICK_OFF_GRID,
                    detail=f"markets[{index}] is a {type(market).__name__}, not an object",
                )
            market_id = _required_text(market, "id", where=f"markets[{index}]")
            if isinstance(market_id, Refusal):
                return market_id
            market_ids.append(market_id)

    return PolymarketEvent(
        event_id=event_id,
        ticker=_optional_text(checked, "ticker") or "",
        title=_optional_text(checked, "title") or "",
        description=_optional_text(checked, "description") or "",
        category=_optional_text(checked, "category") or "",
        closed=checked.get("closed") is True,
        neg_risk=checked.get("enableNegRisk") is True,
        market_ids=tuple(market_ids),
    )


def parse_event_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> EventMarket | Refusal:
    checked = _object_payload(payload, expected="event market object")
    if isinstance(checked, Refusal):
        return checked
    venue_market_id = _required_text(checked, "id")
    if isinstance(venue_market_id, Refusal):
        return venue_market_id
    report = read_tradability(checked, nested_in_event=True)
    if isinstance(report, Refusal):
        return report
    return EventMarket(
        venue_market_id=venue_market_id,
        condition_id=_optional_text(checked, "conditionId"),
        group_item_title=_optional_text(checked, "groupItemTitle") or None,
        tradability=report,
    )


def _book_market_id(payload: Mapping[str, Any]) -> str | Refusal:
    for field in ("market", "asset_id"):
        value = payload.get(field)
        if isinstance(value, str) and value:
            return value
    return Refusal(
        reason=ReasonCode.NO_BOOK,
        detail="the book carries neither market nor asset_id, so it cannot be attributed",
    )


def _book_side(payload: Mapping[str, Any], *, field: str) -> tuple[BookLevel, ...] | Refusal:
    entries = payload.get(field)
    if entries is None:
        return ()
    if not isinstance(entries, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(entries).__name__}, not an array of levels",
        )
    levels: list[BookLevel] = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{field}[{index}] is a {type(entry).__name__}, not a price/size object",
            )
        price = _price_micros(entry.get("price"), field=f"{field}[{index}].price")
        if isinstance(price, Refusal):
            return price
        qty = _share_micros(entry.get("size"), field=f"{field}[{index}].size")
        if isinstance(qty, Refusal):
            return qty
        if qty == 0:
            continue
        levels.append(BookLevel(price_micros=price, qty_micros=qty, qty_basis=QtyBasis.SHARE))
    return tuple(levels)


def parse_book(payload: Mapping[str, Any], *, ts_recv_ms: int) -> BookView | Refusal:
    checked = _object_payload(payload, expected="book body")
    if isinstance(checked, Refusal):
        return checked
    market_id = _book_market_id(checked)
    if isinstance(market_id, Refusal):
        return market_id
    levels_bid = _book_side(checked, field="bids")
    if isinstance(levels_bid, Refusal):
        return levels_bid
    levels_ask = _book_side(checked, field="asks")
    if isinstance(levels_ask, Refusal):
        return levels_ask
    seq_or_hash = _optional_identifier(checked, "hash")
    if isinstance(seq_or_hash, Refusal):
        return seq_or_hash
    ts_exchange_ms = _epoch_ms(checked.get("timestamp"), field="timestamp")
    if isinstance(ts_exchange_ms, Refusal):
        return ts_exchange_ms
    return assemble_view(
        venue=_VENUE,
        market_id=market_id,
        levels_bid=levels_bid,
        levels_ask=levels_ask,
        seq_or_hash=seq_or_hash,
        ts_exchange_ms=ts_exchange_ms,
        ts_recv_ms=ts_recv_ms,
        now_ms=ts_recv_ms,
        age_basis="VENUE",
    )


def parse_books(payload: object, *, ts_recv_ms: int) -> tuple[tuple[str, BookView], ...] | Refusal:
    if not isinstance(payload, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"book batch is a {type(payload).__name__}, not a JSON array",
        )
    if not payload:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail="book batch is an empty array: no token was answered",
        )
    books: list[tuple[str, BookView]] = []
    for index, entry in enumerate(payload):
        if not isinstance(entry, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"books[{index}] is a {type(entry).__name__}, not an object",
            )
        token_id = _required_text(entry, "asset_id", where=f"books[{index}]")
        if isinstance(token_id, Refusal):
            return token_id
        view = parse_book(entry, ts_recv_ms=ts_recv_ms)
        if isinstance(view, Refusal):
            return view
        books.append((token_id, view))
    return tuple(books)


def parse_price_history(
    payload: Mapping[str, Any], *, ts_recv_ms: int
) -> tuple[PricePoint, ...] | Refusal:
    checked = _object_payload(payload, expected="price history body")
    if isinstance(checked, Refusal):
        return checked
    history = checked.get("history")
    if not isinstance(history, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"history is a {type(history).__name__}, not an array of points",
        )
    points: list[PricePoint] = []
    for index, entry in enumerate(history):
        if not isinstance(entry, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"history[{index}] is a {type(entry).__name__}, not an object",
            )
        ts_ms = _epoch_ms_from_seconds(entry.get("t"), field=f"history[{index}].t")
        if isinstance(ts_ms, Refusal):
            return ts_ms
        raw_price: object | None = entry.get("p")
        if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float, str, Decimal)):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"history[{index}].p is a {type(raw_price).__name__}, not a venue number",
            )
        try:
            price_micros = parse_venue_float(raw_price)
        except (TypeError, ValueError) as exc:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"history[{index}].p is not a usable price: {exc}",
            )
        if not 0 <= price_micros <= _MICROS:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"history[{index}].p is outside [0, {_MICROS}] micros: {price_micros}",
            )
        interval = entry.get("resolution_seconds")
        if isinstance(interval, bool) or not isinstance(interval, int) or interval < 0:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=(
                    f"history[{index}].resolution_seconds is a {type(interval).__name__}, "
                    "not a non-negative integer"
                ),
            )
        points.append(
            PricePoint(ts_ms=ts_ms, price_micros=price_micros, resolution_seconds=interval)
        )
    if points and points[-1].resolution_seconds == 0:
        points = points[:-1]
    return tuple(points)


def parse_tokens(payload: object, *, ts_recv_ms: int) -> tuple[TokenMapping, ...] | Refusal:
    if not isinstance(payload, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"token page is a {type(payload).__name__}, not a JSON array",
        )
    if not payload:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail="token page is an empty array: no token was answered",
        )
    mappings: list[TokenMapping] = []
    for index, entry in enumerate(payload):
        if not isinstance(entry, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"tokens[{index}] is a {type(entry).__name__}, not an object",
            )
        token_id = _required_text(entry, "token_id", where=f"tokens[{index}]")
        if isinstance(token_id, Refusal):
            return token_id
        condition_id = _required_text(entry, "condition_id", where=f"tokens[{index}]")
        if isinstance(condition_id, Refusal):
            return condition_id
        outcome_index = entry.get("outcome_index")
        if (
            isinstance(outcome_index, bool)
            or not isinstance(outcome_index, int)
            or outcome_index < 0
        ):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=(
                    f"tokens[{index}].outcome_index is a {type(outcome_index).__name__}, "
                    "not a non-negative integer"
                ),
            )
        version = entry.get("version")
        if version != "v1" and version != "v2":
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=(f"tokens[{index}].version is a {type(version).__name__}, not 'v1' or 'v2'"),
            )
        mappings.append(
            TokenMapping(
                token_id=token_id,
                condition_id=condition_id,
                outcome_index=outcome_index,
                version=version,
            )
        )
    return tuple(mappings)


def proposed_price_micros(value: object) -> int | Refusal | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"proposed_price is a {type(value).__name__}, not a venue price",
        )
    text = value if isinstance(value, str) else str(value)
    if len(text) > _MAX_PRICE_CHARS:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"proposed_price is {len(text)} characters, which no price is",
        )
    stripped = text.strip()
    try:
        decoded = Decimal(stripped)
    except InvalidOperation:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail="proposed_price is not a decimal",
        )
    if decoded == UNSET_PROPOSED_PRICE:
        return None
    return parse_price_micros(stripped)


def parse_resolution(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Resolution | Refusal:
    checked = _object_payload(payload, expected="resolution object")
    if isinstance(checked, Refusal):
        return checked
    market_id = _required_text(checked, "condition_id")
    if isinstance(market_id, Refusal):
        return market_id
    status = _required_text(checked, "status")
    if isinstance(status, Refusal):
        return status
    payouts = checked.get("payouts")
    if not isinstance(payouts, list) or len(payouts) != _BINARY_COUNT:
        return Refusal(
            reason=ReasonCode.SCALAR_OR_COMBO,
            detail=(
                f"{market_id}: payouts is not the {_BINARY_COUNT}-sided pair a binary "
                "resolution carries"
            ),
        )
    for index, payout in enumerate(payouts):
        if isinstance(payout, bool) or not isinstance(payout, int):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=(f"payouts[{index}] is a {type(payout).__name__}, not integer micro-USDC"),
            )
    proposed_price = proposed_price_micros(checked.get("proposed_price"))
    if isinstance(proposed_price, Refusal):
        return proposed_price
    settlement_value_micros: int | None = None
    final_price = checked.get("final_price")
    if final_price is not None:
        try:
            converted = parse_venue_float(final_price)
        except (TypeError, ValueError) as exc:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{market_id}: final_price is not a usable price: {exc}",
            )
        if not 0 <= converted <= _MICROS:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{market_id}: final_price is outside [0, {_MICROS}] micros: {converted}",
            )
        settlement_value_micros = converted
    try:
        return Resolution(
            venue=_VENUE,
            market_id=market_id,
            observed_at_ms=ts_recv_ms,
            status=status,
            payouts_micro_usdc=(payouts[0], payouts[1]),
            settlement_value_micros=settlement_value_micros,
            settlement_ts_ms=None,
            symmetric_payout=None,
            resolution_source=None,
            proposed_price=proposed_price,
        )
    except ValidationError as exc:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{market_id} did not form a valid Resolution: {exc.error_count()} field(s) "
                "rejected"
            ),
        )


def page_items(payload: Mapping[str, Any]) -> tuple[Mapping[str, Any], ...] | Refusal:
    checked = _object_payload(payload, expected="keyset page")
    if isinstance(checked, Refusal):
        return checked
    items = checked.get("markets")
    if not isinstance(items, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"keyset page markets is a {type(items).__name__}, not an array",
        )
    page: list[Mapping[str, Any]] = []
    for index, item in enumerate(items):
        if not isinstance(item, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"markets[{index}] is a {type(item).__name__}, not an object",
            )
        page.append(item)
    return tuple(page)


def next_cursor(payload: Mapping[str, Any]) -> str | Refusal | None:
    checked = _object_payload(payload, expected="keyset page")
    if isinstance(checked, Refusal):
        return checked
    value = checked.get("next_cursor")
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"next_cursor is a {type(value).__name__}, not a string",
        )
    return value
