"""Order-book shapes and the pure ordering helpers (anchor lines 735-737).

Two venue quirks are encoded here rather than in an adapter:

- Polymarket sends bids ascending with the best bid LAST (anchor line 81), so
  "the first element is the best price" is wrong for half the payloads. Every
  consumer normalizes with `normalize_best_first` instead;
- an absent side is not a zero. Anchor line 565: an absent side yields
  `best_bid=None`, `status=INCOMPLETE`, "never 0". A zero would price as a free
  leg and fabricate an edge.

`BookDelta` carries the shape only. Applying deltas, gap detection and the
staleness machine belong to phase 14; nothing here mutates a book.
"""

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .enums import BookSource, BookStatus, QtyBasis, ReasonCode
from .quantity import Micros, PriceMicros

Side = Literal["bid", "ask"]
# Anchor line 968: an age is only meaningful with the clock it was measured against.
AgeBasis = Literal["VENUE", "RECEIVE"]


class BookLevel(BaseModel):
    """One price level. Depth lives in the object store, never in Postgres (D-03)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    price_micros: PriceMicros
    qty_micros: Micros
    qty_basis: QtyBasis


class BookView(BaseModel):
    """A point-in-time view of both sides, with the provenance the dashboard reads."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    venue: str = Field(min_length=1)
    market_id: str = Field(min_length=1)
    status: BookStatus
    # None, never 0, when a side is absent (anchor line 565).
    best_bid: PriceMicros | None = None
    best_ask: PriceMicros | None = None
    levels_bid: tuple[BookLevel, ...] = ()
    levels_ask: tuple[BookLevel, ...] = ()
    seq_or_hash: str | None = None
    ts_exchange_ms: int | None = None
    ts_recv_ms: int = Field(ge=0)
    age_ms: int | None = None
    # D-07: receive time is not an age, so the safe default is the venue's own clock. A
    # payload with no venue timestamp then reads `AGE_UNVERIFIABLE`, not age 0.
    age_basis: AgeBasis = "VENUE"
    crossed: bool = False
    source: BookSource = BookSource.KEYFRAME
    reason: ReasonCode | None = None

    @model_validator(mode="after")
    def _levels_are_the_source_of_truth(self) -> Self:
        """The best prices and the crossed flag are derived, and a contradiction is refused.

        The four fields carry the same fact twice, so a book can arrive through
        `model_validate` of a stored row or a JSON body with a benign `best_ask`
        beside a crossed ladder. Anchor line 318 makes a crossed book a row-level
        guard for L1-L4 equally, so the ladder wins and a disagreeing scalar is a
        contradiction rather than a stored state. This also keeps an absent side at
        `None`: `0` would price as a free leg (anchor line 565).
        """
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
        """A negative age is a clock regression, and it is flagged rather than stored.

        A negative age passes every freshness gate (`age <= 5 s` is true), so it
        must never reach a row: `assemble_view` reports `CLOCK_REGRESSION`
        instead (anchor line 168).
        """
        if self.age_ms is not None and self.age_ms < 0:
            raise ValueError(f"age_ms must not be negative, got {self.age_ms}")
        return self


class BookDelta(BaseModel):
    """The delta shape only. `apply`, gap detection and the state machine are P14."""

    model_config = ConfigDict(frozen=True, extra="forbid")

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
    """Return levels sorted so the best price is first.

    `descending=True` for bids (best bid is the highest), `False` for asks.
    Idempotent: sorting an already-sorted sequence returns the same order. The
    sort is stable on price, so equal-price levels keep their input order.
    """
    return tuple(sorted(levels, key=lambda level: level.price_micros, reverse=descending))


def best(levels: tuple[BookLevel, ...] | list[BookLevel], *, descending: bool = True) -> int | None:
    """The best price on one side, or `None` when the side is absent.

    `None` is the whole point: an absent side must never read as `0`.
    """
    if not levels:
        return None
    prices = [level.price_micros for level in levels]
    return max(prices) if descending else min(prices)


def is_crossed(best_bid: int | None, best_ask: int | None) -> bool:
    """A book is crossed when the best bid reaches the best ask.

    Antisymmetric, not symmetric: bid and ask are roles, so `is_crossed(1, 0)` is
    true while `is_crossed(0, 1)` is false. False when either side is unknown, as a
    missing side is an absence rather than a crossing.
    """
    if best_bid is None or best_ask is None:
        return False
    return best_bid >= best_ask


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
    """Build a `BookView` from raw levels, deriving best prices and the crossed flag.

    An absent side forces `INCOMPLETE` with `MISSING_SIDE`, because a book the
    engine cannot price on both legs is not LIVE: a caller-supplied `status`
    cannot override that. A level priced `0` micros is a price, not an absent
    side, so only `None` means missing.

    `now_ms` is supplied rather than read from the clock so the same call is
    replayable. The age follows this precedence, first match wins:

    1. a missing side: `MISSING_SIDE`, `INCOMPLETE`, `age_ms=None`;
    2. `now_ms is None`: `age_ms=None` and no age reason, as no clock was given;
    3. `age_basis="VENUE"` with no `ts_exchange_ms`: `AGE_UNVERIFIABLE` and
       `age_ms=None`, because a payload with no timestamp is unverifiable rather
       than age 0 (anchor line 164);
    4. `now_ms < reference_ms`: `CLOCK_REGRESSION` and `STALE`, because a clock
       regression is flagged and never corrected (anchor line 168);
    5. otherwise `age_ms = now_ms - reference_ms`.
    """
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
