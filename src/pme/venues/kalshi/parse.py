"""Kalshi payloads to `pme.contracts` values, purely and without `httpx`.

Every function here is a function of its arguments: no clock, no client, no I/O. The
receive instant arrives as `ts_recv_ms` because only the caller knows it. An observed
venue state that the contract cannot hold is returned as a `Refusal`, never raised: a
raise inside a capture loop kills the capture (anchor line 552).

Five venue facts decide the shape and none of them is guessable from a field name:

* prices are fixed-point **dollar strings** (`_dollars`, up to 6 dp) and counts are `_fp`
  at 2 dp. `parse_count_micros` answers in hundredths, so it is the wrong helper for
  `BookLevel.qty_micros`; `contract_qty_micros` is the one place that conversion happens;
* the tick is piecewise per market (`price_ranges`) and keyed on price, so a version
  carries the bands and the scalar is their minimum step (P6-D3);
* the eight venue statuses map onto four shared ones and the raw string is kept beside
  the mapped value (P6-D5);
* the order book is **bids only for both sides, ascending**, so a yes entry is a bid and
  a no entry is the ask side `1 - no_bid`; the best price is therefore the last element;
* the venue has no ask side and no absent-price sentinel: a missing side is an empty
  array, which stays an empty tuple and reads `INCOMPLETE`, never `0` (anchor line 565).
"""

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
# Canonical micros per whole contract. A `_fp` count is `13.00` contracts, and
# `qty_micros` wants micros, so the quantum is 1e6 and not the 100 `parse_count_micros`
# uses (Remaining item 2: that helper's name does not say it answers in hundredths).
_MICROS = 1_000_000
# $1.00 in micros: the derived ask is `1 - no_bid`, so the top of the price domain.
_FULL_PRICE_MICROS = 1_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_BINARY_PAYOUTS: Mapping[str, tuple[int, int]] = {
    "yes": (1_000_000, 0),
    "no": (0, 1_000_000),
}
# `strike_type` -> (comparator, the strike field that carries the bound).
_STRIKE_FIELDS: Mapping[str, tuple[Comparator, str]] = {
    "greater": (Comparator.GT, "floor_strike"),
    "greater_or_equal": (Comparator.GE, "floor_strike"),
    "less": (Comparator.LT, "cap_strike"),
    "less_or_equal": (Comparator.LE, "cap_strike"),
}
# An identity proposition rather than a numeric bound: the strike is a named outcome, so
# there is no threshold to read and `EQ` is the comparator.
_IDENTITY_STRIKE_TYPES = frozenset({"custom", "structured", ""})
# `taker_side` is the outcome the taker took; index 0 is YES by convention.
_TAKER_OUTCOME_INDEX: Mapping[str, int] = {"yes": 0, "no": 1}
# `taker_book_side` is the resting side the taker crossed: a resting bid is hit, so the
# taker sold; a resting ask is lifted, so the taker bought.
_TAKER_SIDE: Mapping[str, TakerSide] = {"bid": "sell", "ask": "buy"}


def _epoch_ms(value: object) -> int | Refusal | None:
    """An ISO 8601 timestamp as epoch milliseconds; `None` when the field is absent.

    Kalshi writes UTC with a trailing `Z`. Python 3.11's `fromisoformat` accepts it, but
    the replacement is explicit so the timezone never depends on the interpreter. A naive
    result is UTC, which is what the venue means by a bare timestamp.

    The conversion is integer arithmetic on the `timedelta`, not `timestamp() * 1000`:
    a float would round `...T19:07:17.145437Z` to the neighbouring millisecond.
    """
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"timestamp {value!r} is not a string",
        )
    text = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"timestamp {value!r} is not ISO 8601",
        )
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    delta = parsed - _EPOCH
    return delta.days * 86_400_000 + delta.seconds * 1_000 + delta.microseconds // 1_000


def _required_text(payload: Mapping[str, Any], field: str) -> str | Refusal:
    """A venue field the contract cannot hold empty, or a `Refusal` naming it.

    `TICK_OFF_GRID` is this closed set's bucket for a field that does not parse; the
    `detail` says which field, because the metric label alone cannot.
    """
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} is absent, empty or not a string: {value!r}",
        )
    return value


def _optional_text(payload: Mapping[str, Any], field: str) -> str | None:
    """The field verbatim when it is a string, `None` otherwise. No whitespace edits."""
    value = payload.get(field)
    return value if isinstance(value, str) else None


def _object_payload(payload: object, *, expected: str) -> Mapping[str, Any] | Refusal:
    """The payload as a non-empty mapping, or a `Refusal` whenever it is not one.

    `TICK_OFF_GRID` is this closed set's bucket for venue data that does not parse, and a
    body that is not a JSON object is the same kind of defect: there is nothing to read and
    it is not a caller bug worth raising, because a raise inside a capture loop kills the
    capture (anchor line 552). The `detail` names the type and never the value: a payload
    can be megabytes of untrusted bytes, and `repr` would put them in a log line.
    """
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
    """A Kalshi `_fp` count as canonical micros, unsigned.

    `parse_fixed(text, 1_000_000)`, plus the negative check `parse_fixed` does not do.
    `pme.contracts.parse_count_micros` returns *hundredths* of a contract because it
    parses the same field with quantum 100, so it is the wrong helper for
    `BookLevel.qty_micros` and mixing the two is a silent factor of 10^4. This function is
    the containment for that trap (plan "Remaining" item 2).

    `contract_qty_micros("13.00") == 13_000_000`.
    """
    parsed = parse_fixed(text, _MICROS)
    if isinstance(parsed, Refusal):
        return parsed
    if parsed < 0:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"negative count {text!r} in an unsigned field",
        )
    return parsed


def _price_micros(value: object, *, field: str) -> int | Refusal:
    """A `_dollars` string as micros; a non-string is venue data, so it is refused."""
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {value!r} is not a price string",
        )
    return parse_price_micros(value)


def _qty_micros(value: object, *, field: str) -> int | Refusal:
    """A `_fp` count string as micros, through the one conversion in this module."""
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {value!r} is not a count string",
        )
    return contract_qty_micros(value)


class KalshiStatus(StrEnum):
    """The venue's own eight lifecycle strings, kept verbatim (P6-D5)."""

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
    """One venue status string onto the four shared values, or a `Refusal`.

    `MarketStatus.ARCHIVED` is not reachable from this venue. An unrecognised string is
    refused rather than defaulted to `CLOSED`: a status the venue added is not evidence
    that the market is shut, and refusing keeps the metric label honest about the fact
    that the lifecycle is unknown. `MARKET_CLOSED` is the closed set's "do not price
    this" code; the `detail` carries the raw string the venue actually sent.
    """
    try:
        status = KalshiStatus(raw)
    except ValueError:
        return Refusal(
            reason=ReasonCode.MARKET_CLOSED,
            detail=f"unrecognised venue status {raw!r}; the lifecycle is unknown",
        )
    return _STATUS_MAP[status]


@dataclass(frozen=True)
class KalshiEvent:
    """One `/events` object. Venue-local: `pme.contracts` has no event type.

    Phase 9's MECNET grouping reads `mutually_exclusive` and `collateral_return_type`
    off this record, and `series_ticker` names the series a market payload does not
    carry. Nothing here is hashed, so a venue re-title does not churn a claim.
    """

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
    """One candlestick. Venue-local, because `pme.contracts` has no candle type.

    The OHLC sections reduce to their closes. A close the venue omitted (the first candle
    of a window carries only `previous_dollars`) is `None`, never `0`: a zero close is a
    real price and would make an unstarted candle look like a free leg.
    """

    market_id: str
    end_period_ms: int
    yes_bid_close_micros: int | None
    yes_ask_close_micros: int | None
    price_close_micros: int | None
    volume_micros: int
    open_interest_micros: int


def _strike(payload: Mapping[str, Any]) -> tuple[Comparator, int | None] | Refusal:
    """`(comparator, threshold_micros)` from `strike_type` and its bound."""
    strike_type = payload.get("strike_type")
    if isinstance(strike_type, str) and strike_type in _IDENTITY_STRIKE_TYPES:
        return Comparator.EQ, None
    strike = _STRIKE_FIELDS.get(strike_type) if isinstance(strike_type, str) else None
    if strike is None:
        return Refusal(
            reason=ReasonCode.SCALAR_OR_COMBO,
            detail=f"strike_type {strike_type!r} is not a readable binary strike",
        )
    comparator, field = strike
    value = payload.get(field)
    if value is None:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"strike_type {strike_type!r} needs {field} and it is absent",
        )
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {value!r} is not a venue number",
        )
    try:
        threshold = parse_venue_float(value)
    except ValueError as exc:
        # The strikes are JSON numbers, so a non-finite or absurd magnitude is venue
        # data rather than a caller bug, and it must not raise out of a parser.
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{field} {value!r} is not a usable strike: {exc}",
        )
    return comparator, threshold


def _tick(payload: Mapping[str, Any]) -> tuple[tuple[TickRange, ...], int] | Refusal:
    """`(tick_ranges, tick_micros)` from `price_ranges`; the scalar is the minimum step.

    A payload with no bands is a `Refusal` and not a 1-cent default: the tick is per
    market, and a guessed 1 cent validates an off-grid price against a coarse grid.
    """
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
                detail=f"price_ranges entry {entry!r} is not an object",
            )
        bounds: list[int] = []
        for field in ("start", "end", "step"):
            parsed = _price_micros(entry.get(field), field=f"price_ranges {field}")
            if isinstance(parsed, Refusal):
                return parsed
            bounds.append(parsed)
        start, end, step = bounds
        # `TickRange` raises on an empty band and on a zero step. Both are venue data, so
        # they are refused here where the reason code can still say which band.
        if start >= end or step <= 0:
            return Refusal(
                reason=ReasonCode.TICK_OFF_GRID,
                detail=f"price_ranges band start={start} end={end} step={step} names no price",
            )
        bands.append(TickRange(start_micros=start, end_micros=end, step_micros=step))
    tick_ranges = tuple(bands)
    return tick_ranges, min(band.step_micros for band in tick_ranges)


def parse_market(payload: Mapping[str, Any], *, ts_recv_ms: int) -> MarketVersion | Refusal:
    """One `/markets` page object or one `/markets/{ticker}` body as a `MarketVersion`.

    `ts_recv_ms` is accepted so every parser in this module takes the same triple; the
    version has no receive instant of its own, so it is not stored.

    Field decisions:

    * `market_type` other than `binary` is `SCALAR_OR_COMBO`: a scalar or combo payout is
      beyond what a two-outcome contract can price;
    * `group_role` is `MEMBER` exactly when the payload carries `mve_collection_ticker`,
      which is the leg-of-a-collection evidence the market object itself gives. Phase 9
      owns real MECNET grouping;
    * `status` is mapped to four and kept raw on `venue_status_raw`, so `disputed` and
      `amended` survive to the phases that raise their codes (P6-D5);
    * the outcomes are labelled `YES`/`NO` rather than from `yes_sub_title` /
      `no_sub_title`: those are venue prose, they change without an amendment, and they
      are in `claim_hash`, so a title edit would churn an SCD2 version (P6-D4's spirit);
    * `series_id` is `None`: no market payload carries a series ticker, and Phase 9
      resolves it from the event.
    """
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
            detail=f"market_type {market_type!r} is not binary",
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
        # Bands that overlap, or a scalar tick its bands contradict, are a shape the venue
        # could send. The model is the one home of that rule; here it becomes a refusal
        # instead of an exception that would kill a capture (anchor line 552).
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=(
                f"{venue_market_id} did not form a valid MarketVersion: "
                f"{exc.error_count()} field(s) rejected"
            ),
        )


def parse_event(payload: Mapping[str, Any], *, ts_recv_ms: int) -> KalshiEvent | Refusal:
    """One `/events` object (or the `event` half of one) as a `KalshiEvent`.

    Phase 9's MECNET grouping reads `mutually_exclusive` and `collateral_return_type`
    off the result, so both are carried by name and unmodified. `ts_recv_ms` is taken for
    signature symmetry with the other parsers and is not stored.
    """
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
    """One `[price, count]` list as best-agnostic levels; `assemble_view` orders them.

    `derive_ask` is the venue having no ask side at all: a `no_dollars` bid at `p` is a
    yes ask at `1 - p`, which is the same contract from the other side.
    """
    if entries is None:
        # An empty side is omitted in some captures and `[]` in others. Both are the same
        # absence, and both must stay empty so the view reports `INCOMPLETE` (anchor 565).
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
                detail=f"{field} entry {entry!r} is not a [price, count] pair",
            )
        price_text, count_text = entry
        price_micros = _price_micros(price_text, field=f"{field} price")
        if isinstance(price_micros, Refusal):
            return price_micros
        qty_micros = _qty_micros(count_text, field=f"{field} count")
        if isinstance(qty_micros, Refusal):
            return qty_micros
        if qty_micros == 0:
            # A zero-size level is absent, not zero depth: keeping it would make it a best bid.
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
    """One `/markets/{ticker}/orderbook` body as a `BookView` with both sides derived.

    `orderbook_fp` is bids only and ascending on both sides, so the best bid is the last
    element and the ask side is `1 - no_bid`. Ordering, the best prices and the crossed
    flag are `assemble_view`'s job; nothing is computed by hand here.

    `now_ms=None` because a parser has no clock, so the view carries no age. An unknown
    ticker answers 200 with empty arrays: that is `INCOMPLETE`, not a refusal.
    """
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
    """One `/markets/trades` object as a `Trade`.

    The direction is read from `taker_book_side`, the resting side the taker crossed, not
    guessed: a resting bid is hit (the taker sold), a resting ask is lifted (the taker
    bought). A missing value is a `Refusal`, because a guessed direction is a wrong taker
    fee at every later clip.

    `price_micros` is the `_dollars` string on the side the taker took, which keeps a
    print's price the price the venue published rather than a subtraction.
    """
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
            detail=f"taker_side {taker_outcome!r} is neither 'yes' nor 'no'",
        )
    resting_side = checked.get("taker_book_side")
    taker_side = _TAKER_SIDE.get(resting_side) if isinstance(resting_side, str) else None
    if taker_side is None:
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"taker_book_side {resting_side!r} is neither 'bid' nor 'ask'",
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
    """The `close_dollars` of one OHLC section, `None` when the venue omitted it."""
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
    """One `/candlesticks` object as a `Candle`.

    `end_period_ts` is epoch **seconds** while every other venue timestamp is ISO, so it is
    scaled here once. `volume_fp` and `open_interest_fp` are `_fp` counts, so they go
    through `contract_qty_micros` like every other count.
    """
    checked = _object_payload(payload, expected="candlestick object")
    if isinstance(checked, Refusal):
        return checked
    end_period_ts = checked.get("end_period_ts")
    if isinstance(end_period_ts, bool) or not isinstance(end_period_ts, int):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"{market_id}: end_period_ts {end_period_ts!r} is not epoch seconds",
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
    """A settled market object as a `Resolution`, or `None` when it is not resolved yet.

    `result` of `""` or `None` means the venue has not resolved the market. That is an
    absence and not a refusal: no reason code describes "not resolved yet", and inventing
    one would lie about the state that was observed. A caller therefore sees three
    outcomes and must handle each — resolved, not yet resolved, refused.

    `result` other than `yes`/`no` is `SETTLEMENT_DIVERGENCE`: a scalar or fractional
    payout cannot be read as a binary resolution. `symmetric_payout` is left `None` so the
    contract derives it from the payouts it just received.

    `resolution_source` is `None` because the sources live on Event and Series, which this
    payload does not carry.
    """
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
            detail=f"{market_id}: result {result!r} is not a binary resolution",
        )
    settlement_value_micros: int | None = None
    settlement_value = checked.get("settlement_value_dollars")
    if settlement_value is not None:
        parsed_value = _price_micros(settlement_value, field="settlement_value_dollars")
        if isinstance(parsed_value, Refusal):
            return parsed_value
        settlement_value_micros = parsed_value
    # `latest_expiration_time` is the venue's own settlement instant; `close_time` is the
    # fallback because a settled market always carries one of the two.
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
