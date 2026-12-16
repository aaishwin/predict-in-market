"""Polymarket normalization: token-id versions, refusals, and absent-field preservation."""

import copy
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from pme.contracts import DeadLetterReason
from pme.normalize import polymarket
from pme.normalize.validate import DeadLetter, NormalizedMarket

IDENTITY_FIXTURES = Path(__file__).parent.parent / "identity" / "fixtures"
TS_RECV_MS = 1_766_000_000_000


def identity_page(name: str) -> dict[str, Any]:
    payload: dict[str, Any] = json.loads((IDENTITY_FIXTURES / name).read_bytes())
    return payload


def v1_record() -> dict[str, Any]:
    record: dict[str, Any] = copy.deepcopy(identity_page("polymarket_v1_market.json")["markets"][0])
    return record


def refusal_for(record: dict[str, Any]) -> DeadLetter:
    outcome = polymarket.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, DeadLetter)
    return outcome


def test_valid_v1_record_selects_clob_token_ids() -> None:
    body = (IDENTITY_FIXTURES / "polymarket_v1_market.json").read_bytes()
    decoded = polymarket.decode_page(body)
    assert isinstance(decoded, tuple) and len(decoded) == 1
    record: Mapping[str, Any] = decoded[0]
    assert record["version"] == "v1"

    outcome = polymarket.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, NormalizedMarket)
    assert outcome.market_id == f"polymarket:{record['id']}"
    assert outcome.venue == "polymarket"
    assert outcome.claim_hash.startswith("v2:")
    assert outcome.clause_hash.startswith("v1:")
    assert outcome.version.deadline_ms is None
    assert outcome.version.market_type == "binary"
    clob_ids = json.loads(record["clobTokenIds"])
    assert [outcome.token_id for outcome in outcome.version.outcomes] == clob_ids
    assert [outcome.token_id for outcome in outcome.version.outcomes] != record["positionIds"]
    assert [outcome.label for outcome in outcome.version.outcomes] == json.loads(record["outcomes"])


def test_valid_v2_record_selects_position_ids() -> None:
    record = identity_page("polymarket_v2_market.json")["markets"][0]
    assert record["version"] == "v2"
    expected_tokens = record["positionIds"]
    assert expected_tokens != json.loads(record["clobTokenIds"])

    outcome = polymarket.normalize_market(record, ts_recv_ms=TS_RECV_MS)
    assert isinstance(outcome, NormalizedMarket)
    assert outcome.version.deadline_ms is None
    assert outcome.version.market_type == "binary"
    assert [outcome.token_id for outcome in outcome.version.outcomes] == expected_tokens
    assert [outcome.label for outcome in outcome.version.outcomes] == json.loads(record["outcomes"])


def test_missing_closed_is_missing_required_field() -> None:
    record = v1_record()
    record.pop("closed")
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.MISSING_REQUIRED_FIELD
    assert dead.venue_market_id == record["id"]


def test_outcomes_as_a_json_list_is_wrong_field_type() -> None:
    record = v1_record()
    record["outcomes"] = json.loads(record["outcomes"])
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.WRONG_FIELD_TYPE
    assert dead.venue_market_id == record["id"]


def test_closed_not_bool_is_wrong_field_type() -> None:
    record = v1_record()
    record["closed"] = "false"
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.WRONG_FIELD_TYPE
    assert dead.venue_market_id == record["id"]


def test_tick_fields_absent_is_unknown_tick() -> None:
    record = v1_record()
    for field in ("orderPriceMinTickSize", "tickSize"):
        record.pop(field, None)
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.UNKNOWN_TICK
    assert dead.venue_market_id == record["id"]


@pytest.mark.parametrize(
    ("outcomes", "prices"),
    [
        ('["A", "B", "C"]', '["0.1", "0.2", "0.7"]'),
        ('["Yes"]', '["1.0"]'),
    ],
)
def test_non_binary_outcome_count_is_unsupported_market_type(outcomes: str, prices: str) -> None:
    record = v1_record()
    record["outcomes"] = outcomes
    record["outcomePrices"] = prices
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.UNSUPPORTED_MARKET_TYPE
    assert dead.venue_market_id == record["id"]


def test_version_not_v1_or_v2_is_invalid_claim() -> None:
    record = v1_record()
    record["version"] = "v3"
    dead = refusal_for(record)
    assert dead.reason is DeadLetterReason.INVALID_CLAIM
    assert dead.venue_market_id == record["id"]
    assert "v1" in dead.detail and "v2" in dead.detail
