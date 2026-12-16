from enum import StrEnum


class MarketStatus(StrEnum):
    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"
    RESOLVED = "RESOLVED"
    ARCHIVED = "ARCHIVED"


class PipelineMode(StrEnum):
    LIVE = "LIVE"
    DELAYED = "DELAYED"
    REPLAY = "REPLAY"
    BACKFILL = "BACKFILL"


class BookStatus(StrEnum):
    LIVE = "LIVE"
    RESYNCING = "RESYNCING"
    INCOMPLETE = "INCOMPLETE"
    STALE = "STALE"
    CLOSED = "CLOSED"


class RungStatus(StrEnum):
    COMPUTED = "COMPUTED"
    NOT_COMPUTED = "NOT_COMPUTED"


class OpportunityState(StrEnum):
    DETECTED = "DETECTED"
    QUALIFIED = "QUALIFIED"
    EXPIRED = "EXPIRED"
    CLOSED = "CLOSED"


class Tier(StrEnum):
    AUTO = "AUTO"
    REVIEW = "REVIEW"
    REJECT = "REJECT"


class Comparator(StrEnum):
    EQ = "EQ"
    GE = "GE"
    GT = "GT"
    LE = "LE"
    LT = "LT"
    # floor <= value < cap: threshold_micros is the floor, cap_threshold_micros the cap
    BETWEEN = "BETWEEN"


class GroupRole(StrEnum):
    MEMBER = "MEMBER"
    WHOLE = "WHOLE"


class GroupSemantics(StrEnum):
    ONE_YES = "one_yes"
    INDEPENDENT = "independent"


class Realization(StrEnum):
    SETTLEMENT = "SETTLEMENT"
    CONVERSION = "CONVERSION"


class BookSource(StrEnum):
    KEYFRAME = "KEYFRAME"
    DELTA = "DELTA"


class Decision(StrEnum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    STALE = "STALE"


class Unit(StrEnum):
    MICROS = "micros"
    PRICE_MICROS = "price_micros"
    BPS = "bps"
    MS = "ms"
    S = "s"


class QtyBasis(StrEnum):
    CONTRACT = "contract"
    SHARE = "share"
    NOTIONAL_MICROS = "notional_micros"


class ReasonCode(StrEnum):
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
    RULE_AMENDMENT = "RULE_AMENDMENT"
    ENGINE_RESTART = "ENGINE_RESTART"
    DEADLINE_INFERRED = "DEADLINE_INFERRED"
