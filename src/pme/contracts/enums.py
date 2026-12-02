"""Every closed set in the canonical vocabulary (anchor line 549).

One enum per closed set, each named for what it closes over, never a bare
`Status`: four different things have a status and a shared name makes the wrong
one compile.

`pme.platform.settings` declares its own `QtyBasis` `Literal` because the layer
contract forbids a `contracts` <-> `platform` import in either direction.
`tests/contracts/test_enums.py` asserts the two declarations agree.
"""

from enum import StrEnum


class MarketStatus(StrEnum):
    """Lifecycle of a market. `closed` is not `resolved` (anchor line 98)."""

    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"
    RESOLVED = "RESOLVED"
    ARCHIVED = "ARCHIVED"


class BookStatus(StrEnum):
    """The `LIVE/RESYNCING/INCOMPLETE/STALE/CLOSED` machine (anchor line 735)."""

    LIVE = "LIVE"
    RESYNCING = "RESYNCING"
    INCOMPLETE = "INCOMPLETE"
    STALE = "STALE"
    CLOSED = "CLOSED"


class RungStatus(StrEnum):
    """A rung is a number or an explicit refusal. There is no third state."""

    COMPUTED = "COMPUTED"
    NOT_COMPUTED = "NOT_COMPUTED"


class OpportunityState(StrEnum):
    """Anchor line 224 indexes the upsert on `detected` and `qualified`."""

    DETECTED = "DETECTED"
    QUALIFIED = "QUALIFIED"
    EXPIRED = "EXPIRED"
    CLOSED = "CLOSED"


class Tier(StrEnum):
    """Matching outcome (anchor line 840). Only AUTO may be called arbitrage."""

    AUTO = "AUTO"
    REVIEW = "REVIEW"
    REJECT = "REJECT"


class Comparator(StrEnum):
    """Parsed at the adapter, never inferred from prose (anchor line 292)."""

    EQ = "EQ"
    GE = "GE"
    GT = "GT"
    LE = "LE"
    LT = "LT"


class GroupRole(StrEnum):
    """H1 compares roles: member-to-member or whole-to-whole (anchor line 285)."""

    MEMBER = "MEMBER"
    WHOLE = "WHOLE"


class GroupSemantics(StrEnum):
    """H5 compares group semantics (anchor line 289)."""

    ONE_YES = "one_yes"
    INDEPENDENT = "independent"


class Realization(StrEnum):
    """Only SETTLEMENT fits the two-leg signature (anchor line 240)."""

    SETTLEMENT = "SETTLEMENT"
    CONVERSION = "CONVERSION"


class BookSource(StrEnum):
    """Which capture path produced a book view (anchor line 968)."""

    KEYFRAME = "KEYFRAME"
    DELTA = "DELTA"


class Decision(StrEnum):
    """A verification is append-only; STALE is the amendment demotion (anchor line 304)."""

    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    STALE = "STALE"


class Unit(StrEnum):
    """Units in use, and nothing else (anchor line 977)."""

    MICROS = "micros"
    PRICE_MICROS = "price_micros"
    BPS = "bps"
    MS = "ms"
    S = "s"


class QtyBasis(StrEnum):
    """Every quantity carries its basis (anchor lines 126 and 128).

    A 100-contract Kalshi clip and a 100-share Polymarket clip must not collide,
    so a number without a basis is not a quantity.
    """

    CONTRACT = "contract"
    SHARE = "share"
    NOTIONAL_MICROS = "notional_micros"


class ReasonCode(StrEnum):
    """The 26 ladder codes at anchor line 379 plus the three at line 383.

    Each value is also a legal metric label for
    `contract_validation_failures_total{venue,reason_code}`.

    The set is closed by the anchor, so `TICK_OFF_GRID` carries three causes that
    have no code of their own: a price off the market's tick grid, numeric text
    that does not parse, and a value outside the `price_micros` domain. The
    `Refusal.detail` distinguishes them; the metric label does not.
    """

    NO_BOOK = "NO_BOOK"
    MISSING_SIDE = "MISSING_SIDE"
    SEQ_GAP = "SEQ_GAP"
    HASH_MISMATCH = "HASH_MISMATCH"
    RESYNCING = "RESYNCING"
    STALE_BOOK = "STALE_BOOK"
    STALE_SKEW = "STALE_SKEW"
    CROSSED_BOOK = "CROSSED_BOOK"
    TICK_UNKNOWN = "TICK_UNKNOWN"
    FEE_UNKNOWN = "FEE_UNKNOWN"
    UNKNOWN_FEE_SCHEME = "UNKNOWN_FEE_SCHEME"
    UNKNOWN_CONVERSION_FEE = "UNKNOWN_CONVERSION_FEE"
    CLIP_EXCEEDS_DEPTH = "CLIP_EXCEEDS_DEPTH"
    MARKET_CLOSED = "MARKET_CLOSED"
    SCALAR_OR_COMBO = "SCALAR_OR_COMBO"
    MATCH_TIER_NOT_AUTO = "MATCH_TIER_NOT_AUTO"
    RULE_AMENDED = "RULE_AMENDED"
    CLOCK_REGRESSION = "CLOCK_REGRESSION"
    VENUE_MAINTENANCE = "VENUE_MAINTENANCE"
    POST_PROPOSAL_CHALLENGE = "POST_PROPOSAL_CHALLENGE"
    PRICE_BELOW_TICK = "PRICE_BELOW_TICK"
    TICK_OFF_GRID = "TICK_OFF_GRID"
    SETTLEMENT_DIVERGENCE = "SETTLEMENT_DIVERGENCE"
    LEG_SEQUENCE_RISK = "LEG_SEQUENCE_RISK"
    HAIRCUT_UNSET = "HAIRCUT_UNSET"
    AGE_UNVERIFIABLE = "AGE_UNVERIFIABLE"
    # Raised outside the ladder, same enum (anchor line 383).
    RULE_AMENDMENT = "RULE_AMENDMENT"
    ENGINE_RESTART = "ENGINE_RESTART"
    DEADLINE_INFERRED = "DEADLINE_INFERRED"
