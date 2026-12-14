from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import ValidationError

from pme.contracts import (
    BookLevel,
    BookSource,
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
    TakerSide,
    TickRange,
    Trade,
    assemble_view,
    parse_fixed,
    parse_price_micros,
    parse_venue_float,
)

_VENUE = "kalshi"
_MICROS = 1_000_000
_FULL_PRICE_MICROS = 1_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_BINARY_PAYOUTS: Mapping[str, tuple[int, int]] = {
    "yes": (1_000_000, 0),
    "no": (0, 1_000_000),
}
_STRIKE_FIELDS: Mapping[str, tuple[Comparator, str]] = {
    "greater": (Comparator.GT, "floor_strike"),
    "greater_or_equal": (Comparator.GE, "floor_strike"),
    "less": (Comparator.LT, "cap_strike"),
    "less_or_equal": (Comparator.LE, "cap_strike"),
}
_IDENTITY_STRIKE_TYPES = frozenset({"custom", "structured", ""})
_TAKER_OUTCOME_INDEX: Mapping[str, int] = {"yes": 0, "no": 1}
_TAKER_SIDE: Mapping[str, TakerSide] = {"bid": "sell", "ask": "buy"}
_SHOWN_CHARS = 64


def _shown(value: object) -> str:
    text = repr(value)
    if len(text) > _SHOWN_CHARS:
        return f"<{type(value).__name__} of {len(text)} chars>"
    return text


def _epoch_ms(value: object) -> int | Refusal | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"timestamp is a {type(value).__name__}, not a string",
        )
    text = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail="timestamp is not ISO 8601",
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    delta = parsed - _EPOCH
    return delta.days * 86_400_000 + delta.seconds * 1_000 + delta.microseconds // 1_000


def _required_text(payload: Mapping[str, Any], field: str) -> str | Refusal:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is absent, empty or not a string",
        )
    return value


def _optional_text(payload: Mapping[str, Any], field: str) -> str | None:
    value = payload.get(field)
    return value if isinstance(value, str) else None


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


def contract_qty_micros(text: str) -> int | Refusal:
    parsed = parse_fixed(text, _MICROS)
    if isinstance(parsed, Refusal):
        return parsed
    if parsed < 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"negative count {_shown(text)} in an unsigned field",
        )
    return parsed


def _price_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(value).__name__}, not a price string",
        )
    return parse_price_micros(value)


def _qty_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is a {type(value).__name__}, not a count string",
        )
    return contract_qty_micros(value)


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
        return Refusal(
            reason=ReasonCode.MARKET_CLOSED,
            detail=f"unrecognised venue status {_shown(raw)}; the lifecycle is unknown",
        )
    return _STATUS_MAP[status]


@dataclass(frozen=True)
class KalshiEvent:
    event_ticker: str
    series_ticker: str
    title: str
    mutually_exclusive: bool
    collateral_return_type: str
    category: str
    strike_period: str
    last_updated_ms: int | None


@dataclass(frozen=True)
class Candle:
    market_id: str
    end_period_ms: int
    yes_bid_close_micros: int | None
    yes_ask_close_micros: int | None
    price_close_micros: int | None
    volume_micros: int
    open_interest_micros: int


def _strike(payload: Mapping[str, Any]) -> tuple[Comparator, int | None] | Refusal:
    strike_type = payload.get("strike_type")
    if isinstance(strike_type, str) and strike_type in _IDENTITY_STRIKE_TYPES:
        return Comparator.EQ, None
    strike = _STRIKE_FIELDS.get(strike_type) if isinstance(strike_type, str) else None
    if strike is None:
        return Refusal(
            reason=ReasonCode.SCALAR_OR_COMBO,
            detail=f"strike_type {_shown(strike_type)} is not a readable binary strike",
        )
    comparator, field = strike
    value = payload.get(field)
    if value is None:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"strike_type {_shown(strike_type)} needs {field} and it is absent",
        )
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {_shown(value)} is not a venue number",
        )
    try:
        threshold = parse_venue_float(value)
    except ValueError as exc:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {_shown(value)} is not a usable strike: {exc}",
        )
    return comparator, threshold


def _tick(payload: Mapping[str, Any]) -> tuple[tuple[TickRange, ...], int] | Refusal:
    ranges = payload.get("price_ranges")
    if not isinstance(ranges, list) or not ranges:
        return Refusal(
            reason=ReasonCode.TICK_UNKNOWN,
            detail="no price_ranges: an unknown tick must never default to 1 cent",
        )
    bands: list[TickRange] = []
    for entry in ranges:
        if not isinstance(entry, Mapping):
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"price_ranges entry {_shown(entry)} is not an object",
            )
        bounds: list[int] = []
        for field in ("start", "end", "step"):
            parsed = _price_micros(entry.get(field), field=f"price_ranges {field}")
            if isinstance(parsed, Refusal):
                return parsed
            bounds.append(parsed)
        start, end, step = bounds
        if start >= end or step <= 0:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"price_ranges band start={start} end={end} step={step} names no price",
            )
        bands.append(TickRange(start_micros=start, end_micros=end, step_micros=step))
    tick_ranges = tuple(bands)
    return tick_ranges, min(band.step_micros for band in tick_ranges)


def parse_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> MarketVersion | Refusal:
    checked = _object_payload(payload, expected="market object")
    if isinstance(checked, Refusal):
        return checked
    venue_market_id = _required_text(checked, "ticker")
    if isinstance(venue_market_id, Refusal):
        return venue_market_id
    market_type = checked.get("market_type")
    if market_type != "binary":
        return Refusal(
            reason=ReasonCode.SCALAR_OR_COMBO,
            detail=f"market_type {_shown(market_type)} is not binary",
        )
    strike = _strike(checked)
    if isinstance(strike, Refusal):
        return strike
    comparator, threshold_micros = strike
    tick = _tick(checked)
    if isinstance(tick, Refusal):
        return tick
    tick_ranges, tick_micros = tick
    deadline_ms = _epoch_ms(checked.get("close_time"))
    if isinstance(deadline_ms, Refusal):
        return deadline_ms
    venue_status_raw = _required_text(checked, "status")
    if isinstance(venue_status_raw, Refusal):
        return venue_status_raw
    market_status = kalshi_status(venue_status_raw)
    if isinstance(market_status, Refusal):
        return market_status
    try:
        return MarketVersion(
            venue=_VENUE,
            venue_market_id=venue_market_id,
            market_type=market_type,
            group_role=(
                GroupRole.MEMBER if checked.get("mve_collection_ticker") else GroupRole.WHOLE
            ),
            comparator=comparator,
            threshold_micros=threshold_micros,
            deadline_ms=deadline_ms,
            time_basis="instant",
            tick_micros=tick_micros,
            tick_ranges=tick_ranges,
            venue_status_raw=venue_status_raw,
            rules_primary=_optional_text(checked, "rules_primary") or "",
            rules_secondary=_optional_text(checked, "rules_secondary"),
            series_id=None,
            settlement_authority=None,
            settlement_authority_proxied=False,
            market_status=market_status,
            outcomes=(Outcome(index=0, label="YES"), Outcome(index=1, label="NO")),
        )
    except ValidationError as exc:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{venue_market_id} did not form a valid MarketVersion: "
                f"{exc.error_count()} field(s) rejected"
            ),
        )


def parse_event(payload: Mapping[str, Any], *, ts_recv_ms: int) -> KalshiEvent | Refusal:
    checked = _object_payload(payload, expected="event object")
    if isinstance(checked, Refusal):
        return checked
    event_ticker = _required_text(checked, "event_ticker")
    if isinstance(event_ticker, Refusal):
        return event_ticker
    last_updated_ms = _epoch_ms(checked.get("last_updated_ts"))
    if isinstance(last_updated_ms, Refusal):
        return last_updated_ms
    return KalshiEvent(
        event_ticker=event_ticker,
        series_ticker=_optional_text(checked, "series_ticker") or "",
        title=_optional_text(checked, "title") or "",
        mutually_exclusive=checked.get("mutually_exclusive") is True,
        collateral_return_type=_optional_text(checked, "collateral_return_type") or "",
        category=_optional_text(checked, "category") or "",
        strike_period=_optional_text(checked, "strike_period") or "",
        last_updated_ms=last_updated_ms,
    )


def _book_side(entries: object, *, field: str, derive_ask: bool) -> tuple[BookLevel, ...] | Refusal:
    if entries is None:
        return ()
    if not isinstance(entries, list):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is not a list of [price, count] pairs",
        )
    levels: list[BookLevel] = []
    for entry in entries:
        if not isinstance(entry, list) or len(entry) != 2:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"{field} entry {_shown(entry)} is not a [price, count] pair",
            )
        price_text, count_text = entry
        price_micros = _price_micros(price_text, field=f"{field} price")
        if isinstance(price_micros, Refusal):
            return price_micros
        qty_micros = _qty_micros(count_text, field=f"{field} count")
        if isinstance(qty_micros, Refusal):
            return qty_micros
        if qty_micros == 0:
            continue
        levels.append(
            BookLevel(
                price_micros=_FULL_PRICE_MICROS - price_micros if derive_ask else price_micros,
                qty_micros=qty_micros,
                qty_basis=QtyBasis.CONTRACT,
            )
        )
    return tuple(levels)


def parse_orderbook(
    payload: Mapping[str, Any], *, market_id: str, ts_recv_ms: int
) -> BookView | Refusal:
    checked = _object_payload(payload, expected="orderbook body")
    if isinstance(checked, Refusal):
        return checked
    book = checked.get("orderbook_fp")
    if not isinstance(book, Mapping):
        return Refusal(
            reason=ReasonCode.NO_BOOK,
            detail=f"{market_id}: payload carries no orderbook_fp",
        )
    levels_bid = _book_side(book.get("yes_dollars"), field="yes_dollars", derive_ask=False)
    if isinstance(levels_bid, Refusal):
        return levels_bid
    levels_ask = _book_side(book.get("no_dollars"), field="no_dollars", derive_ask=True)
    if isinstance(levels_ask, Refusal):
        return levels_ask
    return assemble_view(
        venue=_VENUE,
        market_id=market_id,
        levels_bid=levels_bid,
        levels_ask=levels_ask,
        seq_or_hash=None,
        ts_exchange_ms=None,
        ts_recv_ms=ts_recv_ms,
        now_ms=None,
        source=BookSource.KEYFRAME,
    )


def parse_trade(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Trade | Refusal:
    checked = _object_payload(payload, expected="trade object")
    if isinstance(checked, Refusal):
        return checked
    market_id = _required_text(checked, "ticker")
    if isinstance(market_id, Refusal):
        return market_id
    venue_trade_id = _required_text(checked, "trade_id")
    if isinstance(venue_trade_id, Refusal):
        return venue_trade_id
    taker_outcome = checked.get("taker_side")
    outcome_index = (
        _TAKER_OUTCOME_INDEX.get(taker_outcome) if isinstance(taker_outcome, str) else None
    )
    if outcome_index is None:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"taker_side {_shown(taker_outcome)} is neither 'yes' nor 'no'",
        )
    resting_side = checked.get("taker_book_side")
    taker_side = _TAKER_SIDE.get(resting_side) if isinstance(resting_side, str) else None
    if taker_side is None:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"taker_book_side {_shown(resting_side)} is neither 'bid' nor 'ask'",
        )
    price_field = "yes_price_dollars" if outcome_index == 0 else "no_price_dollars"
    price_micros = _price_micros(checked.get(price_field), field=price_field)
    if isinstance(price_micros, Refusal):
        return price_micros
    qty_micros = _qty_micros(checked.get("count_fp"), field="count_fp")
    if isinstance(qty_micros, Refusal):
        return qty_micros
    ts_exchange_ms = _epoch_ms(checked.get("created_time"))
    if isinstance(ts_exchange_ms, Refusal):
        return ts_exchange_ms
    return Trade(
        venue=_VENUE,
        market_id=market_id,
        outcome_index=outcome_index,
        price_micros=price_micros,
        qty_micros=qty_micros,
        qty_basis=QtyBasis.CONTRACT,
        taker_side=taker_side,
        ts_exchange_ms=ts_exchange_ms,
        ts_recv_ms=ts_recv_ms,
        venue_trade_id=venue_trade_id,
    )


def _close_micros(section: object, *, field: str) -> int | Refusal | None:
    if not isinstance(section, Mapping):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"candle {field} is not an OHLC object",
        )
    close = section.get("close_dollars")
    if close is None:
        return None
    return _price_micros(close, field=f"{field} close_dollars")


def parse_candlestick(payload: Mapping[str, Any], *, market_id: str) -> Candle | Refusal:
    checked = _object_payload(payload, expected="candlestick object")
    if isinstance(checked, Refusal):
        return checked
    end_period_ts = checked.get("end_period_ts")
    if isinstance(end_period_ts, bool) or not isinstance(end_period_ts, int):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{market_id}: end_period_ts {_shown(end_period_ts)} is not epoch seconds",
        )
    if end_period_ts < 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{market_id}: end_period_ts {end_period_ts} is negative",
        )
    volume_micros = _qty_micros(checked.get("volume_fp"), field="volume_fp")
    if isinstance(volume_micros, Refusal):
        return volume_micros
    open_interest_micros = _qty_micros(checked.get("open_interest_fp"), field="open_interest_fp")
    if isinstance(open_interest_micros, Refusal):
        return open_interest_micros
    price_close_micros = _close_micros(checked.get("price"), field="price")
    if isinstance(price_close_micros, Refusal):
        return price_close_micros
    yes_bid_close_micros = _close_micros(checked.get("yes_bid"), field="yes_bid")
    if isinstance(yes_bid_close_micros, Refusal):
        return yes_bid_close_micros
    yes_ask_close_micros = _close_micros(checked.get("yes_ask"), field="yes_ask")
    if isinstance(yes_ask_close_micros, Refusal):
        return yes_ask_close_micros
    return Candle(
        market_id=market_id,
        end_period_ms=end_period_ts * 1_000,
        yes_bid_close_micros=yes_bid_close_micros,
        yes_ask_close_micros=yes_ask_close_micros,
        price_close_micros=price_close_micros,
        volume_micros=volume_micros,
        open_interest_micros=open_interest_micros,
    )


def parse_resolution(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Resolution | Refusal | None:
    checked = _object_payload(payload, expected="market object")
    if isinstance(checked, Refusal):
        return checked
    market_id = _required_text(checked, "ticker")
    if isinstance(market_id, Refusal):
        return market_id
    status = _required_text(checked, "status")
    if isinstance(status, Refusal):
        return status
    result = checked.get("result")
    if result is None or result == "":
        return None
    if not isinstance(result, str) or result not in _BINARY_PAYOUTS:
        return Refusal(
            reason=ReasonCode.SETTLEMENT_DIVERGENCE,
            detail=f"{market_id}: result {_shown(result)} is not a binary resolution",
        )
    settlement_value_micros: int | None = None
    settlement_value = checked.get("settlement_value_dollars")
    if settlement_value is not None:
        parsed_value = _price_micros(settlement_value, field="settlement_value_dollars")
        if isinstance(parsed_value, Refusal):
            return parsed_value
        settlement_value_micros = parsed_value
    settlement_ts_ms = _epoch_ms(checked.get("latest_expiration_time") or checked.get("close_time"))
    if isinstance(settlement_ts_ms, Refusal):
        return settlement_ts_ms
    return Resolution(
        venue=_VENUE,
        market_id=market_id,
        observed_at_ms=ts_recv_ms,
        status=status,
        payouts_micro_usdc=_BINARY_PAYOUTS[result],
        settlement_value_micros=settlement_value_micros,
        settlement_ts_ms=settlement_ts_ms,
        symmetric_payout=None,
        resolution_source=None,
    )
