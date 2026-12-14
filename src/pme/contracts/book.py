from typing import Literal, Self

from pydantic import Field, model_validator

from .enums import BookSource, BookStatus, QtyBasis, ReasonCode
from .quantity import Micros, PriceMicros, _Frozen

Side = Literal["bid", "ask"]
AgeBasis = Literal["VENUE", "RECEIVE"]


class BookLevel(_Frozen):
    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis


class BookView(_Frozen):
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
    def _levels_are_the_source_of_truth(self) -> Self:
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
        return self

    @model_validator(mode="after")
    def _age_is_never_negative(self) -> Self:
        if self.age_ms is not None and self.age_ms < 0:
            raise ValueError(f"age_ms must not be negative, got {self.age_ms}")
        return self


class BookDelta(_Frozen):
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


def normalize_best_first(
    levels: tuple[BookLevel, ...] | list[BookLevel], *, descending: bool
) -> tuple[BookLevel, ...]:
    return tuple(sorted(levels, key=lambda level: level.price_micros, reverse=descending))


def best(levels: tuple[BookLevel, ...] | list[BookLevel], *, descending: bool = True) -> int | None:
    if not levels:
        return None
    if descending:
        return max(level.price_micros for level in levels)
    return min(level.price_micros for level in levels)


def is_crossed(best_bid: int | None, best_ask: int | None) -> bool:
    return best_bid >= best_ask if best_bid is not None and best_ask is not None else False


def assemble_view(
    *,
    venue: str,
    market_id: str,
    levels_bid: tuple[BookLevel, ...] | list[BookLevel],
    levels_ask: tuple[BookLevel, ...] | list[BookLevel],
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

    expected_reason: ReasonCode | None = None
    resolved_status = status if status is not None else BookStatus.LIVE
    age_ms: int | None = None
    if best_bid is None or best_ask is None:
        expected_reason = ReasonCode.MISSING_SIDE
        resolved_status = BookStatus.INCOMPLETE
    elif now_ms is None:
        pass
    elif age_basis == "VENUE" and ts_exchange_ms is None:
        expected_reason = ReasonCode.AGE_UNVERIFIABLE
    else:
        reference_ms = ts_exchange_ms if age_basis == "VENUE" else ts_recv_ms
        if reference_ms is not None and now_ms < reference_ms:
            expected_reason = ReasonCode.CLOCK_REGRESSION
            resolved_status = BookStatus.STALE
        elif reference_ms is not None:
            age_ms = now_ms - reference_ms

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
