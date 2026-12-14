from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pme.contracts import BookView, ReasonCode, Refusal, parse_price_micros
from pme.platform.clock import Clock
from pme.venues.polymarket.client import PolymarketClient, VenueResponse, decode_body, recv_ms
from pme.venues.polymarket.limits import CLOB_BOOK, CLOB_BOOKS, CLOB_PRICE
from pme.venues.polymarket.parse import parse_book, parse_books

__all__ = [
    "SIDES",
    "BookResult",
    "BooksResult",
    "PriceResult",
    "get_book",
    "get_books",
    "get_price",
]

SIDES = frozenset({"BUY", "SELL"})
"""The two sides `/price` documents: `BUY` for the best bid, `SELL` for the best ask."""

_TOKEN_ID = re.compile(r"[0-9]{1,78}")
"""A CLOB token id: a `uint256` written in decimal, at most 78 digits (2**256 has 78).

Enforced at the boundary because the id becomes a query value: a value carrying `&`, `=`, `/`,
whitespace or a control character never names a token, and httpx would otherwise encode a
parameter shape nobody chose.
"""


@dataclass(frozen=True)
class BookResult:
    book: BookView | Refusal
    response: VenueResponse


@dataclass(frozen=True)
class BooksResult:
    books: tuple[tuple[str, BookView], ...] | Refusal
    response: VenueResponse


@dataclass(frozen=True)
class PriceResult:
    price_micros: int | Refusal
    response: VenueResponse


def _token_id(value: object) -> str:
    if not isinstance(value, str) or not _TOKEN_ID.fullmatch(value):
        raise ValueError(f"token id {value!r} is not decimal digits, which is a CLOB token id")
    return value


def _side(value: object) -> str:
    if not isinstance(value, str) or value not in SIDES:
        raise ValueError(f"side must be one of {sorted(SIDES)}, got {value!r}")
    return value


def _price_micros(payload: Mapping[str, Any]) -> int | Refusal:
    value = payload.get("price")
    if not isinstance(value, str):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"price is a {type(value).__name__}, not a price string",
        )
    return parse_price_micros(value)


async def get_book(client: PolymarketClient, *, clock: Clock, token_id: str) -> BookResult:
    query = (("token_id", _token_id(token_id)),)
    response = await client.request(CLOB_BOOK, path=CLOB_BOOK.name, query=query)
    book = parse_book(response.payload, ts_recv_ms=recv_ms(clock))
    return BookResult(book=book, response=response)


async def get_books(
    client: PolymarketClient, *, clock: Clock, token_ids: Sequence[str]
) -> BooksResult:
    ids = tuple(_token_id(value) for value in token_ids)
    if not ids:
        raise ValueError("a batch read needs at least one token id")
    body: list[dict[str, str]] = [{"token_id": token_id} for token_id in ids]
    response = await client.request(CLOB_BOOKS, path=CLOB_BOOKS.name, body=body, items=len(ids))
    books = parse_books(decode_body(response.raw), ts_recv_ms=recv_ms(clock))
    return BooksResult(books=books, response=response)


async def get_price(client: PolymarketClient, *, token_id: str, side: str) -> PriceResult:
    query = (("token_id", _token_id(token_id)), ("side", _side(side)))
    response = await client.request(CLOB_PRICE, path=CLOB_PRICE.name, query=query)
    return PriceResult(price_micros=_price_micros(response.payload), response=response)
