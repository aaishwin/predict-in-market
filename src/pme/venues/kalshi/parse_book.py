from collections.abc import Mapping
from typing import Any

from pme.contracts import (
    BookLevel,
    BookSource,
    BookView,
    QtyBasis,
    ReasonCode,
    Refusal,
    assemble_view,
)
from pme.contracts.parsing import (
    checked,
    object_payload,
    price_micros,
    refusing,
    shown,
)
from pme.contracts.quantity import refuse
from pme.venues.kalshi.parse_fields import _VENUE, qty_micros

_FULL_PRICE_MICROS = 1_000_000


@refusing
def book_level(entry: object, *, field: str, derive_ask: bool) -> BookLevel | Refusal | None:
    if not isinstance(entry, list) or len(entry) != 2:
        return refuse(f"{field} entry {shown(entry)} is not a [price, count] pair")
    price_text, count_text = entry
    price = checked(price_micros(price_text, field=f"{field} price"))
    qty = checked(qty_micros(count_text, field=f"{field} count"))
    if qty == 0:
        return None
    return BookLevel(
        price_micros=_FULL_PRICE_MICROS - price if derive_ask else price,
        qty_micros=qty,
        qty_basis=QtyBasis.CONTRACT,
    )


@refusing
def book_side(entries: object, *, field: str, derive_ask: bool) -> tuple[BookLevel, ...] | Refusal:
    if entries is None:
        return ()
    if not isinstance(entries, list):
        return refuse(f"{field} is not a list of [price, count] pairs")
    parsed = [checked(book_level(entry, field=field, derive_ask=derive_ask)) for entry in entries]
    return tuple(level for level in parsed if level is not None)


@refusing
def parse_orderbook(
    payload: Mapping[str, Any], *, market_id: str, ts_recv_ms: int
) -> BookView | Refusal:
    fields = checked(object_payload(payload, expected="orderbook body"))
    book = fields.get("orderbook_fp")
    if not isinstance(book, Mapping):
        return refuse(f"{market_id}: payload carries no orderbook_fp", reason=ReasonCode.NO_BOOK)
    levels_bid = checked(book_side(book.get("yes_dollars"), field="yes_dollars", derive_ask=False))
    levels_ask = checked(book_side(book.get("no_dollars"), field="no_dollars", derive_ask=True))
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
