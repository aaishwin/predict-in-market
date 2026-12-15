from typing import Literal, Self

from pydantic import Field, model_validator

from .enums import BookSource, BookStatus, QtyBasis, ReasonCode
from .quantity import FrozenModel, Micros, PriceMicros

Side = Literal["bid", "ask"]
AgeBasis = Literal["VENUE", "RECEIVE"]


class BookLevel(FrozenModel):
    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis


Levels = tuple[BookLevel, ...] | list[BookLevel]


class BookView(FrozenModel):
    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    status: BookStatus
    best_bid: PriceMicros | None = None
    best_ask: PriceMicros | None = None
    levels_bid: tuple[BookLevel, ...] = ()
    levels_ask: tuple[BookLevel, ...] = ()
    seq_or_hash: str | None = None
    ts_exchange_ms: int | None = None
    ts_recv_ms: int = Field(ge=0)
    age_ms: int | None = None
    age_basis: AgeBasis = "VENUE"
    crossed: bool = False
    source: BookSource = BookSource.KEYFRAME
    reason: ReasonCode | None = None

    @model_validator(mode="after")
    def levels_are_the_source_of_truth(self) -> Self:
        expected_bid = best(self.levels_bid)
        expected_ask = best(self.levels_ask, descending=False)
        if self.best_bid != expected_bid:
            raise ValueError(
                f"best_bid {self.best_bid} contradicts levels_bid (best is {expected_bid})"
            )
        if self.best_ask != expected_ask:
            raise ValueError(
                f"best_ask {self.best_ask} contradicts levels_ask (best is {expected_ask})"
            )
        if self.crossed != is_crossed(expected_bid, expected_ask):
            raise ValueError(
                "crossed contradicts the levels: "
                f"crossed={self.crossed}, best_bid={expected_bid}, best_ask={expected_ask}"
            )
        if self.age_ms is not None and self.age_ms < 0:
            raise ValueError(f"age_ms must not be negative, got {self.age_ms}")
        return self


class BookDelta(FrozenModel):
    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    side: Side
    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis
    seq: int | None = None
    prev_seq: int | None = None
    ts_exchange_ms: int | None = None
    ts_recv_ms: int = Field(ge=0)


def normalize_best_first(levels: Levels, *, descending: bool) -> tuple[BookLevel, ...]:
    return tuple(sorted(levels, key=lambda level: level.price_micros, reverse=descending))


def best(levels: Levels, *, descending: bool = True) -> int | None:
    return (max if descending else min)((level.price_micros for level in levels), default=None)


def is_crossed(best_bid: int | None, best_ask: int | None) -> bool:
    return best_bid >= best_ask if best_bid is not None and best_ask is not None else False


def age_and_status(
    *,
    has_both_sides: bool,
    status: BookStatus | None,
    now_ms: int | None,
    age_basis: AgeBasis,
    ts_exchange_ms: int | None,
    ts_recv_ms: int,
) -> tuple[BookStatus, ReasonCode | None, int | None]:
    resolved_status = status if status is not None else BookStatus.LIVE
    if not has_both_sides:
        return BookStatus.INCOMPLETE, ReasonCode.MISSING_SIDE, None
    if now_ms is None:
        return resolved_status, None, None
    reference_ms = ts_exchange_ms if age_basis == "VENUE" else ts_recv_ms
    if reference_ms is None:
        return resolved_status, ReasonCode.AGE_UNVERIFIABLE, None
    if now_ms < reference_ms:
        return BookStatus.STALE, ReasonCode.CLOCK_REGRESSION, None
    return resolved_status, None, now_ms - reference_ms


def assemble_view(
    *,
    venue: str,
    market_id: str,
    levels_bid: Levels,
    levels_ask: Levels,
    seq_or_hash: str | None,
    ts_exchange_ms: int | None,
    ts_recv_ms: int,
    now_ms: int | None = None,
    age_basis: AgeBasis = "VENUE",
    source: BookSource = BookSource.KEYFRAME,
    status: BookStatus | None = None,
) -> BookView:
    normalized_bid = normalize_best_first(levels_bid, descending=True)
    normalized_ask = normalize_best_first(levels_ask, descending=False)
    best_bid = best(normalized_bid)
    best_ask = best(normalized_ask, descending=False)
    resolved_status, expected_reason, age_ms = age_and_status(
        has_both_sides=best_bid is not None and best_ask is not None,
        status=status,
        now_ms=now_ms,
        age_basis=age_basis,
        ts_exchange_ms=ts_exchange_ms,
        ts_recv_ms=ts_recv_ms,
    )
    return BookView(
        venue=venue,
        market_id=market_id,
        status=resolved_status,
        best_bid=best_bid,
        best_ask=best_ask,
        levels_bid=normalized_bid,
        levels_ask=normalized_ask,
        seq_or_hash=seq_or_hash,
        ts_exchange_ms=ts_exchange_ms,
        ts_recv_ms=ts_recv_ms,
        age_ms=age_ms,
        age_basis=age_basis,
        crossed=is_crossed(best_bid, best_ask),
        source=source,
        reason=expected_reason,
    )
