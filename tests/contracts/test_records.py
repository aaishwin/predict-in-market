"""Trades, resolutions and fee specs (anchor lines 61-65, 92-93, 316).

The oracle is the anchor, not `src/pme/contracts/records.py`:

- "`69` is the UNSET sentinel in `proposed_price`" (line 92). A sentinel that
  survives validation as a literal price is a market priced at $0.000069;
- "a resolution records its payout per share (0, 0.5 or 1) and `symmetric_payout`
  is a stored fact, not something a later reader infers" (line 316);
- fees are versioned data with no float anywhere (line 64), because one float in
  a fee is a wrong L3 at every clip.

The string-encoded sentinel was a reproduced defect (a sentinel in text slipped
past the decode) and is now fixed, so the test that pinned it asserts the
behaviour directly rather than carrying an `xfail` marker.
"""

import json
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pytest
from pydantic import ValidationError

# `src/pme/py.typed` does not exist, so mypy cannot read the first-party package
# and every `from pme...` import needs this ignore. The fix is one empty marker
# file under `src/`, a src change owned by the backend agent, not a test change.
from pme.contracts.enums import QtyBasis  # type: ignore[import-untyped]
from pme.contracts.records import (  # type: ignore[import-untyped]
    UNSET_PROPOSED_PRICE,
    FeeSpec,
    Resolution,
    Trade,
)

FIXTURES = Path(__file__).parent / "fixtures"
MICRO_USDC_PER_SHARE = 1_000_000


def _load_fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def _resolution(**overrides: Any) -> Resolution:
    fields: dict[str, Any] = {
        "venue": "polymarket",
        "market_id": "0x0000000000000000000000000000000000000000000000000000000000000001",
        "observed_at_ms": 1_700_000_000_000,
        "status": "resolved",
        "payouts_micro_usdc": (1_000_000, 0),
    }
    fields.update(overrides)
    return Resolution(**fields)


def _trade(**overrides: Any) -> Trade:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "market_id": "KXTEST-24DEC-ALPHA",
        "outcome_index": 0,
        "price_micros": 450_000,
        "qty_micros": 1_000_000,
        "qty_basis": QtyBasis.CONTRACT,
        "taker_side": "buy",
        "ts_recv_ms": 1_700_000_000_000,
    }
    fields.update(overrides)
    return Trade(**fields)


def _fee_spec(**overrides: Any) -> FeeSpec:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "spec_hash": "sha256:0000",
        "fee_type": "taker",
        "fee_multiplier": 7,
        "rate": Decimal("0.01"),
        "effective_from_ms": 1_700_000_000_000,
        "market_class": "binary",
    }
    fields.update(overrides)
    return FeeSpec(**fields)


# --- the 69 sentinel ---------------------------------------------------------


def test_the_unset_sentinel_is_69() -> None:
    assert UNSET_PROPOSED_PRICE == 69


def test_the_sentinel_decodes_to_none() -> None:
    assert _resolution(proposed_price=UNSET_PROPOSED_PRICE).proposed_price is None


def test_a_real_zero_price_stays_zero() -> None:
    # 0 is a price a venue can legitimately propose; only 69 means "unset".
    assert _resolution(proposed_price=0).proposed_price == 0


def test_an_absent_price_stays_none() -> None:
    assert _resolution(proposed_price=None).proposed_price is None


def test_a_string_encoded_sentinel_also_decodes_to_none() -> None:
    """Anchor line 76: Polymarket puts numbers in JSON strings. A sentinel in text is still unset.

    Previously reproduced: `Resolution(proposed_price="69")` stored `69`, a
    literal price of 69 micros, because the decode compared the raw input to 69
    before pydantic coerced "69" to an int. The validator now decodes the string
    form first, so the sentinel is unset in both encodings.
    """
    assert _resolution(proposed_price=cast(Any, "69")).proposed_price is None


def test_a_float_encoded_sentinel_also_decodes_to_none() -> None:
    """The same sentinel written as `"69.0"` is still unset, not a 69 micro price.

    Was a reproduced defect: the string branch only converted text whose digits
    were all digits (`isdigit`), so `"69.0"` missed the decode and pydantic's
    lax int coerced it to 69. The decode now goes through `Decimal`, and a non
    integral value is passed through to pydantic to refuse rather than rounded.
    """
    assert _resolution(proposed_price=cast(Any, "69.0")).proposed_price is None


@pytest.mark.parametrize("encoded", [69, "69", "69.0", "6.9e1", "069", " 69 "])
def test_every_encoding_of_the_sentinel_decodes_to_none(encoded: object) -> None:
    """Anchor line 92 with anchor line 76: `69` means unset however it is written.

    A JSON number and five spellings of the same number in JSON text all have to
    reach `None`. "069" and " 69 " are the whitespace and leading-zero forms
    Polymarket's stringly-typed fields can produce; "6.9e1" is exponent form. If
    any one of them survives as an int, downstream reads $0.000069 instead of
    "no price", which is the original defect in a different spelling.
    """
    assert _resolution(proposed_price=cast(Any, encoded)).proposed_price is None


def test_a_boolean_proposed_price_is_refused() -> None:
    """`StrictInt` refuses `True` instead of storing it as a 1 micro price.

    A JSON `true` is not a price. Without strict int the field coerces it to 1 and
    the resolution claims a $0.000001 proposal nothing published.
    """
    with pytest.raises(ValidationError):
        _resolution(proposed_price=cast(Any, True))


# --- payouts are a pair, and symmetric_payout follows them -------------------


def test_an_asymmetric_payout_derives_symmetric_payout_false() -> None:
    resolution = _resolution(payouts_micro_usdc=(1_000_000, 0))

    assert resolution.payouts_micro_usdc == (1_000_000, 0)
    assert resolution.symmetric_payout is False


def test_a_fifty_fifty_split_derives_symmetric_payout_true() -> None:
    resolution = _resolution(payouts_micro_usdc=(500_000, 500_000))

    assert resolution.payouts_micro_usdc == (500_000, 500_000)
    assert resolution.symmetric_payout is True


def test_a_one_element_payout_array_is_refused() -> None:
    with pytest.raises(ValidationError):
        _resolution(payouts_micro_usdc=(1_000_000,))


def test_a_three_element_payout_array_is_refused() -> None:
    # A three-way payout is a combo, and this contract cannot price a combo.
    with pytest.raises(ValidationError):
        _resolution(payouts_micro_usdc=(500_000, 500_000, 0))


def test_a_payout_above_one_usdc_per_share_is_refused() -> None:
    with pytest.raises(ValidationError):
        _resolution(payouts_micro_usdc=(1_000_001, 0))


def test_a_stated_symmetric_payout_that_contradicts_the_payouts_is_refused() -> None:
    with pytest.raises(ValidationError):
        _resolution(payouts_micro_usdc=(1_000_000, 0), symmetric_payout=True)


def test_a_stated_asymmetric_payout_that_contradicts_a_split_is_refused() -> None:
    with pytest.raises(ValidationError):
        _resolution(payouts_micro_usdc=(500_000, 500_000), symmetric_payout=False)


# --- Trade -------------------------------------------------------------------


def test_a_trade_price_above_one_unit_is_refused() -> None:
    with pytest.raises(ValidationError):
        _trade(price_micros=1_500_000)


def test_a_trade_taker_side_must_be_buy_or_sell() -> None:
    with pytest.raises(ValidationError):
        _trade(taker_side=cast(Any, "hold"))


# --- FeeSpec: no float anywhere ---------------------------------------------


def test_a_decimal_rate_is_stored_and_the_exponent_defaults_to_one() -> None:
    spec = _fee_spec(rate=Decimal("0.01"))

    assert spec.rate == Decimal("0.01")
    assert spec.exponent == Decimal(1)
    assert isinstance(spec.exponent, Decimal)


def test_a_float_rate_is_refused_with_typeerror_not_validationerror() -> None:
    # Observed behaviour: the `rate` validator raises TypeError on purpose
    # ("a float here is imprecise before it is stored"), and pydantic converts
    # only ValueError/AssertionError into ValidationError, so the TypeError
    # propagates unchanged. Asserting ValidationError here would be wrong.
    with pytest.raises(TypeError):
        _fee_spec(rate=cast(Any, 0.01))


def test_a_non_unit_exponent_is_stored_and_not_judged() -> None:
    # Anchor line 64: the exponent is data. Phase 20 turns `exponent != 1` into
    # UNKNOWN_FEE_SCHEME; the record layer stores it and stays silent.
    spec = _fee_spec(exponent=Decimal("2"))

    assert spec.exponent == Decimal("2")


def test_a_float_exponent_is_refused_with_typeerror() -> None:
    with pytest.raises(TypeError):
        _fee_spec(exponent=cast(Any, 0.5))


# --- the doc-derived resolution fixture -------------------------------------


def test_the_69_sentinel_fixture_builds_a_resolution_with_no_price() -> None:
    payload = _load_fixture("gamma_resolution_69_sentinel.json")
    assert payload["provenance"]["kind"] == "doc-derived"
    assert payload["proposed_price"] == UNSET_PROPOSED_PRICE

    resolution = _resolution(
        market_id=payload["condition"],
        status=payload["status"],
        payouts_micro_usdc=tuple(payload["payouts"]),
        proposed_price=payload["proposed_price"],
    )

    assert resolution.proposed_price is None
    assert resolution.payouts_micro_usdc == (1_000_000, 0)
    assert resolution.symmetric_payout is payload["symmetric_payout_observed"]
    assert resolution.symmetric_payout is False
    assert resolution.status == "resolved"
