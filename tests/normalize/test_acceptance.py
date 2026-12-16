"""Phase 10 task 8: acceptance over the recorded top-500 open-market captures.

Every test reads fixture bytes only: no network, no clock, no database. The two captures are
`{"markets": [...]}` envelopes assembled verbatim from the pages
`tests/normalize/fixtures/_capture.py` walked, in rank order:

- `kalshi_markets_top500.json`: 500 records, the top 500 of 141,295 open Kalshi markets
  walked with `status=open&limit=1000&mve_filter=exclude` over 142 pages, ranked by
  `volume_24h_fp` descending then `ticker` ascending. Denominator: 500.
- `polymarket_markets_top500.json`: 500 records, the top 500 of 1,500 records walked with
  `closed=false&active=true&order=volume24hr&ascending=false` over 15 keyset pages (the full
  open population exceeds 80,000 markets and was not walked); one duplicate `id` was dropped
  from the 1,500 walked records before ranking. Ranked by `volume24hr` descending then `id`
  ascending. Denominator: 500.

The acceptance clause: per venue at least 99% (>= math.ceil(0.99 * 500) = 495) normalize and
`dlq_rate <= 0.02`, with the dead-letter reasons pinned to the measured distribution. The
measured distribution is empty for both venues: 500 of 500 normalize, dlq_rate 0.0. If a
future capture's real open population is below 500, the total comes from the fixture and
these thresholds are applied to that total; today both fixtures hold 500 records.
"""

import hashlib
import json
import math
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from pme.contracts import DeadLetterReason
from pme.normalize import kalshi, polymarket
from pme.normalize.validate import DeadLetter, NormalizedMarket

FIXTURES = Path(__file__).parent / "fixtures"
PROVENANCE = FIXTURES / "_provenance.yaml"
TS_RECV_MS = 1_766_000_000_000

NORMALIZE_FLOOR_RATE = 0.99
DLQ_RATE_CEILING = 0.02
CAPTURED_TOTAL = 500

KALSHI_CAPTURE = "kalshi_markets_top500.json"
POLYMARKET_CAPTURE = "polymarket_markets_top500.json"

# Dead-letter reasons measured on the captured fixture (pinned, so a classification
# regression fails). Both venues normalize every captured record: Kalshi's 21 records that
# omit `strike_type` and its 17 `strike_type: between` records (one of them degenerate,
# floor == cap) are accepted, so the pinned distribution is empty for both venues.
KALSHI_REASONS: dict[str, int] = {}
POLYMARKET_REASONS: dict[str, int] = {}


@dataclass(frozen=True)
class Venue:
    name: str
    module: Any
    capture: str
    id_field: str
    volume_field: str
    reasons: dict[str, int]


KALSHI = Venue("kalshi", kalshi, KALSHI_CAPTURE, "ticker", "volume_24h_fp", KALSHI_REASONS)
POLYMARKET = Venue(
    "polymarket", polymarket, POLYMARKET_CAPTURE, "id", "volume24hr", POLYMARKET_REASONS
)
VENUES = [pytest.param(KALSHI, id="kalshi"), pytest.param(POLYMARKET, id="polymarket")]


@dataclass(frozen=True)
class Measured:
    total: int
    normalized: list[NormalizedMarket]
    dead_letters: list[DeadLetter]

    @property
    def refused(self) -> int:
        return len(self.dead_letters)

    @property
    def dlq_rate(self) -> float:
        return self.refused / self.total

    @property
    def reasons(self) -> Counter[str]:
        return Counter(dead.reason.value for dead in self.dead_letters)


def fixture_bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def fixture_json(name: str) -> Any:
    return json.loads(fixture_bytes(name))


def provenance_entry(name: str) -> dict[str, str]:
    """The line-parsed `_provenance.yaml` entry for `name` (no YAML library)."""
    fields: dict[str, str] = {}
    current: str | None = None
    for line in PROVENANCE.read_text(encoding="utf-8").splitlines():
        if line.startswith("  - file: "):
            current = line.removeprefix("  - file: ").strip()
            continue
        if current != name:
            continue
        if line and not line[0].isspace():
            break
        if line.startswith("      ") or not line.strip() or line.lstrip().startswith("#"):
            continue
        key, _, value = line.strip().partition(":")
        fields[key.strip()] = value.strip().strip('"')
    return fields


def decode(venue: Venue) -> tuple[tuple[Mapping[str, Any], ...], bytes]:
    body = fixture_bytes(venue.capture)
    decoded = venue.module.decode_page(body)
    assert isinstance(decoded, tuple), (
        f"{venue.capture}: decode_page returned a {type(decoded).__name__}: {decoded}"
    )
    return decoded, body


def measure(venue: Venue, records: tuple[Mapping[str, Any], ...]) -> Measured:
    normalized: list[NormalizedMarket] = []
    dead_letters: list[DeadLetter] = []
    unexpected: list[str] = []
    for index, record in enumerate(records):
        try:
            outcome = venue.module.normalize_market(record, ts_recv_ms=TS_RECV_MS)
        except Exception as exc:
            unexpected.append(f"markets[{index}]: {type(exc).__name__}: {exc}")
            continue
        if isinstance(outcome, NormalizedMarket):
            normalized.append(outcome)
        elif isinstance(outcome, DeadLetter):
            dead_letters.append(outcome)
        else:
            unexpected.append(f"markets[{index}]: returned {type(outcome).__name__}")
    assert not unexpected, (
        f"{venue.capture}: normalize_market raised or returned an unknown type for "
        f"{len(unexpected)} record(s): {unexpected[:5]}"
    )
    return Measured(len(records), normalized, dead_letters)


def volume(record: Mapping[str, Any], field: str) -> Decimal:
    value = record.get(field)
    return Decimal(0) if value is None or value == "" else Decimal(str(value))


# ------------------------------------------------------------------ fixture shape and order


@pytest.mark.parametrize("venue", VENUES)
def test_the_capture_decodes_into_the_captured_denominator(venue: Venue) -> None:
    records, _ = decode(venue)
    assert len(records) == CAPTURED_TOTAL, (
        f"{venue.capture}: {len(records)} records, the capture says {CAPTURED_TOTAL}"
    )
    raw_ids = [record.get(venue.id_field) for record in records]
    missing = [
        index for index, ident in enumerate(raw_ids) if not isinstance(ident, str) or not ident
    ]
    assert not missing, f"{venue.capture}: records without {venue.id_field}: {missing[:5]}"
    id_texts = [str(ident) for ident in raw_ids]
    duplicated = sorted(ident for ident, count in Counter(id_texts).items() if count > 1)
    assert not duplicated, (
        f"{venue.capture}: duplicate {venue.id_field} values in the capture: {duplicated[:5]}"
    )


@pytest.mark.parametrize("venue", VENUES)
def test_the_capture_is_in_24_hour_volume_rank_order(venue: Venue) -> None:
    records, _ = decode(venue)
    keys = [
        (-volume(record, venue.volume_field), str(record[venue.id_field])) for record in records
    ]
    wrong = [
        (index, str(keys[index]), str(keys[index - 1]))
        for index in range(1, len(keys))
        if keys[index] < keys[index - 1]
    ]
    assert not wrong, (
        f"{venue.capture}: rank order broken at {wrong[:5]} (key is "
        f"{venue.volume_field} descending, {venue.id_field} ascending)"
    )
    assert volume(records[0], venue.volume_field) >= volume(records[-1], venue.volume_field)


@pytest.mark.parametrize("venue", VENUES)
def test_the_capture_matches_the_population_accounting_it_records(venue: Venue) -> None:
    body = fixture_bytes(venue.capture)
    records, _ = decode(venue)
    entry = provenance_entry(venue.capture)
    assert entry.get("kind") == "recorded", f"{venue.capture}: provenance entry is {entry}"
    assert int(entry["records"]) == len(records), (
        f"{venue.capture}: provenance records={entry['records']}, on disk {len(records)}"
    )
    assert int(entry["population_walked"]) >= len(records), (
        f"{venue.capture}: walked {entry['population_walked']} < the {len(records)} captured"
    )
    assert int(entry["pages_fetched"]) >= 1
    assert int(entry["bytes"]) == len(body), (
        f"{venue.capture}: provenance bytes={entry['bytes']}, on disk {len(body)}"
    )
    assert entry["sha256"] == hashlib.sha256(body).hexdigest()


# ------------------------------------------------------------------ acceptance bar


@pytest.mark.parametrize("venue", VENUES)
def test_the_capture_clears_the_99_percent_bar_and_the_dlq_rate_ceiling(venue: Venue) -> None:
    records, _ = decode(venue)
    measured = measure(venue, records)
    floor = math.ceil(NORMALIZE_FLOOR_RATE * measured.total)
    first_refusals = [
        (dead.venue_market_id, dead.reason.value, dead.detail) for dead in measured.dead_letters[:3]
    ]
    message = (
        f"{venue.capture}: normalized {len(measured.normalized)} of {measured.total} "
        f"(floor {floor}), refused {measured.refused}, dlq_rate "
        f"{measured.dlq_rate:.4f} (ceiling {DLQ_RATE_CEILING}), reasons "
        f"{dict(sorted(measured.reasons.items()))}, first refusals {first_refusals}"
    )
    assert measured.refused + len(measured.normalized) == measured.total, (
        f"{venue.capture}: accounting lost a record: {message}"
    )
    assert len(measured.normalized) >= floor, message
    assert measured.dlq_rate <= DLQ_RATE_CEILING, message


@pytest.mark.parametrize("venue", VENUES)
def test_the_dead_letter_reason_distribution_is_pinned(venue: Venue) -> None:
    records, _ = decode(venue)
    measured = measure(venue, records)
    assert dict(sorted(measured.reasons.items())) == dict(sorted(venue.reasons.items())), (
        f"{venue.capture}: dead-letter reasons {dict(sorted(measured.reasons.items()))}, "
        f"pinned {dict(sorted(venue.reasons.items()))}"
    )
    assert all(isinstance(dead.reason, DeadLetterReason) for dead in measured.dead_letters), (
        f"{venue.capture}: a dead letter carries no DeadLetterReason"
    )
    assert all(dead.detail.strip() for dead in measured.dead_letters), (
        f"{venue.capture}: a dead letter carries no detail"
    )


# ------------------------------------------------------------------ normalized records


@pytest.mark.parametrize("venue", VENUES)
def test_every_normalized_market_is_unique_and_has_an_outcome_pair(venue: Venue) -> None:
    records, _ = decode(venue)
    measured = measure(venue, records)
    market_ids = [market.market_id for market in measured.normalized]
    duplicated = sorted(market_id for market_id, count in Counter(market_ids).items() if count > 1)
    assert not duplicated, (
        f"{venue.capture}: normalized market_ids collide, the later record would overwrite: "
        f"{duplicated[:5]}"
    )
    raw_ids = {str(record[venue.id_field]) for record in records}
    reported = {str(market.venue_market_id) for market in measured.normalized}
    reported |= {
        str(dead.venue_market_id) for dead in measured.dead_letters if dead.venue_market_id
    }
    assert reported <= raw_ids, (
        f"{venue.capture}: normalize reported ids outside the capture: "
        f"{sorted(reported - raw_ids)[:5]}"
    )
    for market in measured.normalized:
        assert market.venue == venue.name, f"{market.market_id}: venue {market.venue}"
        assert market.market_id == f"{venue.name}:{market.venue_market_id}"
        assert len(market.version.outcomes) >= 2, (
            f"{market.market_id}: {len(market.version.outcomes)} outcomes"
        )
