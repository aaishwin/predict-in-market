"""Validation and page decoding shared by the venue normalizers."""

import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from pme.contracts import DeadLetterReason, ReasonCode, Refusal
from pme.normalize import kalshi, polymarket, validate
from pme.normalize.validate import DeadLetter, dead_letter_reason

FIXTURES = Path(__file__).parent / "fixtures"
TS_RECV_MS = 1_766_000_000_000
Decode = Callable[[bytes], tuple[Mapping[str, Any], ...] | DeadLetter]

DECODERS: list[Decode] = [
    validate.decode_markets_page,
    kalshi.decode_page,
    polymarket.decode_page,
]


@pytest.mark.parametrize("decode", DECODERS)
@pytest.mark.parametrize(
    ("body", "fragment"),
    [
        (b"not json", "decodable"),
        (b"\xff\xfe\x00", "decodable"),
        (b'[{"ticker": "x"}]', "not an object"),
        (b'{"events": []}', "markets is absent"),
        (b'{"markets": "nope"}', "not a list"),
        (b'{"markets": [{"ticker": "x"}, 5]}', "markets[1]"),
    ],
)
def test_decode_page_refuses_bad_pages_with_useful_detail(
    decode: Decode, body: bytes, fragment: str
) -> None:
    result = decode(body)
    assert isinstance(result, DeadLetter)
    assert result.reason is DeadLetterReason.PAGE_NOT_DECODABLE
    assert fragment in result.detail
    assert result.detail.strip()


@pytest.mark.parametrize("decode", DECODERS)
def test_decode_page_returns_an_empty_tuple_for_an_empty_markets_list(decode: Decode) -> None:
    assert decode(b'{"markets": []}') == ()


@pytest.mark.parametrize("decode", DECODERS)
def test_decode_page_returns_a_tuple_of_mappings_for_a_valid_page(decode: Decode) -> None:
    body = (FIXTURES / "identity_unresolved.json").read_bytes()
    decoded = decode(body)
    assert isinstance(decoded, tuple)
    assert len(decoded) == 1
    assert isinstance(decoded[0], Mapping)


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (ReasonCode.SCALAR_OR_COMBO, DeadLetterReason.UNSUPPORTED_MARKET_TYPE),
        (ReasonCode.TICK_UNKNOWN, DeadLetterReason.UNKNOWN_TICK),
        (ReasonCode.MARKET_CLOSED, DeadLetterReason.UNKNOWN_STATUS),
        (ReasonCode.TICK_OFF_GRID, DeadLetterReason.INVALID_CLAIM),
        (ReasonCode.NO_BOOK, DeadLetterReason.INVALID_CLAIM),
    ],
)
def test_dead_letter_reason_maps_parser_refusals(
    code: ReasonCode, expected: DeadLetterReason
) -> None:
    refusal = Refusal(reason=code, detail="refused for test")
    assert dead_letter_reason(refusal) is expected


def test_kalshi_poison_fixture_decodes_and_normalizes_to_a_dead_letter() -> None:
    body = (FIXTURES / "kalshi_poison.json").read_bytes()
    decoded = kalshi.decode_page(body)
    assert isinstance(decoded, tuple)
    assert decoded, "poison fixture holds no records"
    for record in decoded:
        outcome = kalshi.normalize_market(record, ts_recv_ms=TS_RECV_MS)
        assert isinstance(outcome, DeadLetter)
        assert outcome.reason is DeadLetterReason.WRONG_FIELD_TYPE
        assert outcome.detail.strip()


def test_polymarket_poison_fixture_decodes_and_normalizes_to_a_dead_letter() -> None:
    body = (FIXTURES / "polymarket_poison.json").read_bytes()
    decoded = polymarket.decode_page(body)
    assert isinstance(decoded, tuple)
    assert decoded, "poison fixture holds no records"
    for record in decoded:
        outcome = polymarket.normalize_market(record, ts_recv_ms=TS_RECV_MS)
        assert isinstance(outcome, DeadLetter)
        assert outcome.reason is DeadLetterReason.WRONG_FIELD_TYPE
        assert outcome.detail.strip()


def test_poison_fixture_records_are_json_objects() -> None:
    for name in ("kalshi_poison.json", "polymarket_poison.json"):
        page: Any = json.loads((FIXTURES / name).read_bytes())
        assert isinstance(page["markets"], list) and page["markets"]
        assert all(isinstance(record, dict) for record in page["markets"])
