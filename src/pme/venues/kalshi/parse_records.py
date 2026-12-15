from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pme.contracts import QtyBasis, ReasonCode, Refusal, Resolution, TakerSide, Trade
from pme.contracts.parsing import (
    checked,
    object_payload,
    optional_text,
    price_micros,
    refusing,
    required_text,
    shown,
)
from pme.contracts.quantity import refuse
from pme.venues.kalshi.parse_fields import _VENUE, epoch_ms, qty_micros

_BINARY_PAYOUTS: Mapping[str, tuple[int, int]] = {"yes": (1_000_000, 0), "no": (0, 1_000_000)}
_TAKER_OUTCOME_INDEX: Mapping[str, int] = {"yes": 0, "no": 1}
_TAKER_SIDE: Mapping[str, TakerSide] = {"bid": "sell", "ask": "buy"}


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


@refusing
def parse_event(payload: Mapping[str, Any], *, ts_recv_ms: int) -> KalshiEvent | Refusal:
    fields = checked(object_payload(payload, expected="event object"))
    event_ticker = checked(required_text(fields, "event_ticker"))
    last_updated_ms = checked(epoch_ms(fields.get("last_updated_ts")))
    return KalshiEvent(
        event_ticker=event_ticker,
        series_ticker=optional_text(fields, "series_ticker") or "",
        title=optional_text(fields, "title") or "",
        mutually_exclusive=fields.get("mutually_exclusive") is True,
        collateral_return_type=optional_text(fields, "collateral_return_type") or "",
        category=optional_text(fields, "category") or "",
        strike_period=optional_text(fields, "strike_period") or "",
        last_updated_ms=last_updated_ms,
    )


@refusing
def parse_trade(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Trade | Refusal:
    fields = checked(object_payload(payload, expected="trade object"))
    market_id = checked(required_text(fields, "ticker"))
    venue_trade_id = checked(required_text(fields, "trade_id"))
    taker_outcome = fields.get("taker_side")
    outcome_index = (
        _TAKER_OUTCOME_INDEX.get(taker_outcome) if isinstance(taker_outcome, str) else None
    )
    if outcome_index is None:
        return refuse(f"taker_side {shown(taker_outcome)} is neither 'yes' nor 'no'")
    resting_side = fields.get("taker_book_side")
    taker_side = _TAKER_SIDE.get(resting_side) if isinstance(resting_side, str) else None
    if taker_side is None:
        return refuse(f"taker_book_side {shown(resting_side)} is neither 'bid' nor 'ask'")
    price_field = "yes_price_dollars" if outcome_index == 0 else "no_price_dollars"
    price = checked(price_micros(fields.get(price_field), field=price_field))
    qty = checked(qty_micros(fields.get("count_fp"), field="count_fp"))
    ts_exchange_ms = checked(epoch_ms(fields.get("created_time")))
    return Trade(
        venue=_VENUE,
        market_id=market_id,
        outcome_index=outcome_index,
        price_micros=price,
        qty_micros=qty,
        qty_basis=QtyBasis.CONTRACT,
        taker_side=taker_side,
        ts_exchange_ms=ts_exchange_ms,
        ts_recv_ms=ts_recv_ms,
        venue_trade_id=venue_trade_id,
    )


def close_micros(section: object, *, field: str) -> int | Refusal | None:
    if not isinstance(section, Mapping):
        return refuse(f"candle {field} is not an OHLC object")
    close = section.get("close_dollars")
    if close is None:
        return None
    return price_micros(close, field=f"{field} close_dollars")


@refusing
def parse_candlestick(payload: Mapping[str, Any], *, market_id: str) -> Candle | Refusal:
    fields = checked(object_payload(payload, expected="candlestick object"))
    end_period_ts = fields.get("end_period_ts")
    if isinstance(end_period_ts, bool) or not isinstance(end_period_ts, int):
        return refuse(f"{market_id}: end_period_ts {shown(end_period_ts)} is not epoch seconds")
    if end_period_ts < 0:
        return refuse(f"{market_id}: end_period_ts {end_period_ts} is negative")
    volume_micros = checked(qty_micros(fields.get("volume_fp"), field="volume_fp"))
    open_interest_micros = checked(
        qty_micros(fields.get("open_interest_fp"), field="open_interest_fp")
    )
    price_close_micros = checked(close_micros(fields.get("price"), field="price"))
    yes_bid_close_micros = checked(close_micros(fields.get("yes_bid"), field="yes_bid"))
    yes_ask_close_micros = checked(close_micros(fields.get("yes_ask"), field="yes_ask"))
    return Candle(
        market_id=market_id,
        end_period_ms=end_period_ts * 1_000,
        yes_bid_close_micros=yes_bid_close_micros,
        yes_ask_close_micros=yes_ask_close_micros,
        price_close_micros=price_close_micros,
        volume_micros=volume_micros,
        open_interest_micros=open_interest_micros,
    )


@refusing
def parse_resolution(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Resolution | Refusal | None:
    fields = checked(object_payload(payload, expected="market object"))
    market_id = checked(required_text(fields, "ticker"))
    status = checked(required_text(fields, "status"))
    result = fields.get("result")
    if result is None or result == "":
        return None
    if not isinstance(result, str) or result not in _BINARY_PAYOUTS:
        return refuse(
            f"{market_id}: result {shown(result)} is not a binary resolution",
            reason=ReasonCode.SETTLEMENT_DIVERGENCE,
        )
    settlement_value_micros: int | None = None
    settlement_value = fields.get("settlement_value_dollars")
    if settlement_value is not None:
        settlement_value_micros = checked(
            price_micros(settlement_value, field="settlement_value_dollars")
        )
    settlement_ts_ms = checked(
        epoch_ms(fields.get("latest_expiration_time") or fields.get("close_time"))
    )
    return Resolution(
        venue=_VENUE,
        market_id=market_id,
        observed_at_ms=ts_recv_ms,
        status=status,
        payouts_micro_usdc=_BINARY_PAYOUTS[result],
        settlement_value_micros=settlement_value_micros,
        settlement_ts_ms=settlement_ts_ms,
    )
