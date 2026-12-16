"""Kalshi market normalizer: decode a discovery page and normalize each market record."""

from collections.abc import Mapping
from typing import Any

from pme.normalize import validate
from pme.normalize.validate import DeadLetter, NormalizedMarket, VenueSpec
from pme.venues.kalshi.parse_market import parse_market

VENUE = "kalshi"

SPEC = VenueSpec(
    venue=VENUE,
    id_field="ticker",
    required={
        "market_type": (str,),
        "close_time": (str,),
        "status": (str,),
    },
    parse=parse_market,
    binary_market_type_field="market_type",
)


def decode_page(body: bytes) -> tuple[Mapping[str, Any], ...] | DeadLetter:
    """Decode a Kalshi markets page into its records, or one page-level dead letter."""
    return validate.decode_markets_page(body)


def normalize_market(
    record: Mapping[str, Any], *, ts_recv_ms: int
) -> NormalizedMarket | DeadLetter:
    """Normalize one Kalshi market record or quarantine it with a dead-letter reason."""
    return validate.normalize_market(SPEC, record, ts_recv_ms=ts_recv_ms)
