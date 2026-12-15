from collections.abc import Mapping
from typing import Any

from pme.contracts import (
    BookLevel,
    BookView,
    QtyBasis,
    ReasonCode,
    Refusal,
    assemble_view,
    parse_fixed,
)
from pme.contracts.parsing import (
    as_list,
    as_mapping,
    checked,
    object_payload,
    price_micros,
    refusing,
    required_text,
    shown,
)
from pme.contracts.quantity import refuse
from pme.venues.polymarket.parse_fields import _MICROS, _VENUE


def optional_identifier(payload: Mapping[str, Any], field: str) -> str | Refusal | None:
    if field not in payload:
        return None
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        return refuse(f"{field} is present but not a non-empty string")
    return value


def share_micros(value: object, *, field: str) -> int | Refusal:
    if not isinstance(value, str):
        return refuse(f"{field} is a {type(value).__name__}, not a size string")
    parsed = parse_fixed(value, _MICROS)
    if isinstance(parsed, Refusal):
        return parsed
    if parsed < 0:
        return refuse(f"negative size {shown(value)} in an unsigned field")
    return parsed


def epoch_ms(value: object, *, field: str) -> int | Refusal | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return refuse(f"{field} is a boolean")
    if isinstance(value, int):
        return value if value >= 0 else refuse(f"{field} is negative")
    if isinstance(value, str):
        text = value.strip()
        if not text.isdigit():
            return refuse(f"{field} is not a string of epoch milliseconds")
        return int(text)
    return refuse(f"{field} is a {type(value).__name__}, not epoch milliseconds")


def book_market_id(payload: Mapping[str, Any]) -> str | Refusal:
    for field in ("market", "asset_id"):
        value = payload.get(field)
        if isinstance(value, str) and value:
            return value
    return refuse(
        "the book carries neither market nor asset_id, so it cannot be attributed",
        reason=ReasonCode.NO_BOOK,
    )


@refusing
def book_level(entry: object, *, field: str, index: int) -> BookLevel | Refusal | None:
    entry = checked(as_mapping(entry, f"{field}[{index}]", "a price/size object"))
    price = checked(price_micros(entry.get("price"), field=f"{field}[{index}].price"))
    qty = checked(share_micros(entry.get("size"), field=f"{field}[{index}].size"))
    if qty == 0:
        return None
    return BookLevel(price_micros=price, qty_micros=qty, qty_basis=QtyBasis.SHARE)


@refusing
def book_side(payload: Mapping[str, Any], *, field: str) -> tuple[BookLevel, ...] | Refusal:
    entries = payload.get(field)
    if entries is None:
        return ()
    entries = checked(as_list(entries, field, "an array of levels"))
    parsed = [
        checked(book_level(entry, field=field, index=index)) for index, entry in enumerate(entries)
    ]
    return tuple(level for level in parsed if level is not None)


@refusing
def parse_book(payload: Mapping[str, Any], *, ts_recv_ms: int) -> BookView | Refusal:
    fields = checked(object_payload(payload, expected="book body"))
    market_id = checked(book_market_id(fields))
    levels_bid = checked(book_side(fields, field="bids"))
    levels_ask = checked(book_side(fields, field="asks"))
    seq_or_hash = checked(optional_identifier(fields, "hash"))
    ts_exchange_ms = checked(epoch_ms(fields.get("timestamp"), field="timestamp"))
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


@refusing
def parse_books(payload: object, *, ts_recv_ms: int) -> tuple[tuple[str, BookView], ...] | Refusal:
    payload = checked(as_list(payload, "book batch", "a JSON array"))
    if not payload:
        return refuse("book batch is an empty array: no token was answered")
    books: list[tuple[str, BookView]] = []
    for index, entry in enumerate(payload):
        mapping = checked(as_mapping(entry, f"books[{index}]", "an object"))
        token_id = checked(required_text(mapping, "asset_id", where=f"books[{index}]"))
        books.append((token_id, checked(parse_book(mapping, ts_recv_ms=ts_recv_ms))))
    return tuple(books)
