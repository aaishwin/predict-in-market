"""Polymarket market normalizer: decode a discovery page and normalize each market record."""

from collections.abc import Mapping
from typing import Any

from pme.normalize import validate
from pme.normalize.validate import DeadLetter, NormalizedMarket, VenueSpec
from pme.venues.polymarket.parse_market import parse_market

VENUE = "polymarket"

SPEC = VenueSpec(
    venue=VENUE,
    id_field="id",
    required={
        "version": (str,),
        "outcomes": (str,),
        "outcomePrices": (str,),
        "closed": (bool,),
    },
    parse=parse_market,
)


def decode_page(body: bytes) -> tuple[Mapping[str, Any], ...] | DeadLetter:
    """Decode a Polymarket markets page into its records, or a page-level dead letter."""
    return validate.decode_markets_page(body)


def normalize_market(
    record: Mapping[str, Any], *, ts_recv_ms: int
) -> NormalizedMarket | DeadLetter:
    """Normalize one Polymarket record or quarantine it with a dead-letter reason."""
    return validate.normalize_market(SPEC, record, ts_recv_ms=ts_recv_ms)
