"""Kalshi normalization: valid records, refusals, and absent-field preservation."""

import copy
import json
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from pme.contracts import Comparator, DeadLetterReason
from pme.normalize import kalshi
from pme.normalize.validate import DeadLetter, NormalizedMarket

FIXTURES = Path(__file__).parent / "fixtures"
IDENTITY_FIXTURES = Path(__file__).parent.parent / "identity" / "fixtures"
TS_RECV_MS = 1_766_000_000_000


def page(name: str) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads((FIXTURES / name).read_bytes())
    return payload


def identity_page(name: str) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads((IDENTITY_FIXTURES / name).read_bytes())
    return payload


def normalize_fixture(name: str) -> tuple[dict[str, Any], NormalizedMarket | DeadLetter]:
    record: dict[str, Any] = page(name)["markets"][0]
    return record, kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)


def test_valid_record_from_the_recorded_page() -> None:
    body = (IDENTITY_FIXTURES / "kalshi_poll1_markets.json").read_bytes()
    decoded = kalshi.decode_page(body)
    assert isinstance(decoded, tuple)
    expected_records = identity_page("kalshi_poll1_markets.json")["markets"]
    assert len(decoded) == len(expected_records)

    record: Mapping[str, Any] = decoded[0]
    outcome = kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, NormalizedMarket)
    assert outcome.venue == "kalshi"
    assert outcome.venue_market_id == record["ticker"]
    assert outcome.market_id == f"kalshi:{record['ticker']}"
    assert outcome.claim_hash.startswith("v2:")
    assert outcome.clause_hash.startswith("v1:")
    assert outcome.version.deadline_ms == 1_797_719_400_000
    assert outcome.version.rules_secondary == record["rules_secondary"]
    assert [(item.index, item.label) for item in outcome.version.outcomes] == [
        (0, "YES"),
        (1, "NO"),
    ]


def test_absent_rules_secondary_stays_none() -> None:
    record, outcome = normalize_fixture("kalshi_rules_secondary_absent.json")
    assert "rules_secondary" not in record
    assert isinstance(outcome, NormalizedMarket)
    assert outcome.version.rules_secondary is None


BASE_TICKER = identity_page("kalshi_poll1_markets.json")["markets"][0]["ticker"]

REFUSALS = [
    ("missing_required_field.json", DeadLetterReason.MISSING_REQUIRED_FIELD, True, None),
    ("wrong_field_type.json", DeadLetterReason.WRONG_FIELD_TYPE, False, None),
    ("unsupported_market_type.json", DeadLetterReason.UNSUPPORTED_MARKET_TYPE, True, None),
    ("unknown_tick.json", DeadLetterReason.UNKNOWN_TICK, True, None),
    ("unknown_status.json", DeadLetterReason.UNKNOWN_STATUS, True, None),
    ("invalid_claim.json", DeadLetterReason.INVALID_CLAIM, True, "ISO 8601"),
]


@pytest.mark.parametrize(("fixture", "reason", "readable_id", "detail_fragment"), REFUSALS)
def test_refusal_fixtures_map_to_their_dead_letter_reason(
    fixture: str,
    reason: DeadLetterReason,
    readable_id: bool,
    detail_fragment: str | None,
) -> None:
    record, outcome = normalize_fixture(fixture)
    assert isinstance(outcome, DeadLetter)
    assert outcome.reason is reason
    assert outcome.venue_market_id == (BASE_TICKER if readable_id else None)
    assert outcome.detail.strip()
    if detail_fragment is not None:
        assert detail_fragment in outcome.detail
    assert record is not None


def test_missing_price_ranges_refuses_as_unknown_tick() -> None:
    record = copy.deepcopy(identity_page("kalshi_poll1_markets.json")["markets"][0])
    del record["price_ranges"]
    outcome = kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, DeadLetter)
    assert outcome.reason is DeadLetterReason.UNKNOWN_TICK


CAPTURE = FIXTURES / "kalshi_markets_top500.json"


def capture_records() -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = json.loads(CAPTURE.read_text())["markets"]
    return records


def micros(value: Any) -> int:
    return int((Decimal(str(value)) * 1_000_000).to_integral_value())


def normalized(record: Mapping[str, Any]) -> NormalizedMarket:
    outcome = kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, NormalizedMarket), outcome
    return outcome


def test_the_capture_holds_a_widening_between_a_degenerate_between_and_absent_strikes() -> None:
    records = capture_records()
    between = [record for record in records if record.get("strike_type") == "between"]

    assert len(between) == 17, len(between)
    assert [r["ticker"] for r in between if r["floor_strike"] == r["cap_strike"]] == [
        "KXRATECUTCOUNT-26DEC31-T0"
    ]
    assert len([record for record in records if "strike_type" not in record]) == 21
    assert len(records) == 500


def test_a_live_between_record_normalizes_to_a_bucket_with_both_bounds() -> None:
    record = next(
        record
        for record in capture_records()
        if record.get("strike_type") == "between" and record["floor_strike"] != record["cap_strike"]
    )

    version = normalized(record).version

    assert version.comparator is Comparator.BETWEEN
    assert version.threshold_micros == micros(record["floor_strike"])
    assert version.cap_threshold_micros == micros(record["cap_strike"])
    assert version.threshold_micros is not None and version.cap_threshold_micros is not None
    assert version.threshold_micros < version.cap_threshold_micros
    assert record["ticker"] == "KXBTCY-27JAN0100-B32500"


def test_the_live_degenerate_between_normalizes_to_a_point_claim() -> None:
    record = next(
        record
        for record in capture_records()
        if record.get("strike_type") == "between" and record["floor_strike"] == record["cap_strike"]
    )

    version = normalized(record).version

    assert record["ticker"] == "KXRATECUTCOUNT-26DEC31-T0"
    assert version.comparator is Comparator.EQ
    assert version.threshold_micros == micros(record["floor_strike"]) == 0
    assert version.cap_threshold_micros is None


def test_a_live_record_without_strike_type_normalizes_to_an_unbounded_point() -> None:
    record = next(record for record in capture_records() if "strike_type" not in record)

    version = normalized(record).version

    assert version.comparator is Comparator.EQ
    assert version.threshold_micros is None
    assert version.cap_threshold_micros is None


def test_every_one_sided_and_identity_record_in_the_capture_keeps_a_null_cap() -> None:
    records = [record for record in capture_records() if record.get("strike_type") != "between"]
    outcomes = [normalized(record) for record in records]

    assert len(outcomes) == 483
    assert [
        outcome.venue_market_id
        for outcome in outcomes
        if outcome.version.cap_threshold_micros is not None
    ] == []
    assert {outcome.version.comparator for outcome in outcomes} == {
        Comparator.EQ,
        Comparator.GT,
        Comparator.GE,
        Comparator.LT,
    }


def test_the_capture_normalizes_every_record_with_no_dead_letter() -> None:
    records = capture_records()
    outcomes = [kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS) for record in records]

    dead = [outcome for outcome in outcomes if isinstance(outcome, DeadLetter)]
    assert dead == [], f"{len(dead)} dead letter(s): {dead[:3]}"
    assert len(outcomes) == 500
    assert all(isinstance(outcome, NormalizedMarket) for outcome in outcomes)


def test_a_non_numeric_strike_bound_is_dead_lettered_and_never_escapes() -> None:
    record = copy.deepcopy(identity_page("kalshi_poll1_markets.json")["markets"][0])
    record.update(strike_type="between", floor_strike="abc", cap_strike=1)

    outcome = kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)

    assert isinstance(outcome, DeadLetter)
    assert outcome.reason is DeadLetterReason.INVALID_CLAIM
