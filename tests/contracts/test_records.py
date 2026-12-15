import json
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pytest
from pydantic import ValidationError

from pme.contracts.enums import QtyBasis
from pme.contracts.records import (
    UNSET_PROPOSED_PRICE,
    FeeSpec,
    Resolution,
    Trade,
)

FIXTURES = Path(__file__).parent / "fixtures"
MICRO_USDC_PER_SHARE = 1_000_000


def load_fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def resolution(**overrides: Any) -> Resolution:
    fields: dict[str, Any] = {
        "venue": "polymarket",
        "market_id": "0x0000000000000000000000000000000000000000000000000000000000000001",
        "observed_at_ms": 1_700_000_000_000,
        "status": "resolved",
        "payouts_micro_usdc": (1_000_000, 0),
    }
    fields.update(overrides)
    return Resolution(**fields)


def trade(**overrides: Any) -> Trade:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "market_id": "KXTEST-24DEC-ALPHA",
        "outcome_index": 0,
        "price_micros": 450_000,
        "qty_micros": 1_000_000,
        "qty_basis": QtyBasis.CONTRACT,
        "taker_side": "buy",
        "ts_recv_ms": 1_700_000_000_000,
        "venue_trade_id": "trade-0001",
    }
    fields.update(overrides)
    return Trade(**fields)


def fee_spec(**overrides: Any) -> FeeSpec:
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


def test_the_unset_sentinel_is_69() -> None:
    assert UNSET_PROPOSED_PRICE == 69


def test_the_sentinel_decodes_to_none() -> None:
    assert resolution(proposed_price=UNSET_PROPOSED_PRICE).proposed_price is None


def test_a_real_zero_price_stays_zero() -> None:
    assert resolution(proposed_price=0).proposed_price == 0


def test_an_absent_price_stays_none() -> None:
    assert resolution(proposed_price=None).proposed_price is None


def test_a_string_encoded_sentinel_also_decodes_to_none() -> None:
    assert resolution(proposed_price=cast(Any, "69")).proposed_price is None


def test_a_float_encoded_sentinel_also_decodes_to_none() -> None:
    assert resolution(proposed_price=cast(Any, "69.0")).proposed_price is None


@pytest.mark.parametrize("encoded", [69, "69", "69.0", "6.9e1", "069", " 69 "])
def test_every_encoding_of_the_sentinel_decodes_to_none(encoded: object) -> None:
    assert resolution(proposed_price=cast(Any, encoded)).proposed_price is None


def test_a_boolean_proposed_price_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(proposed_price=cast(Any, True))


def test_an_asymmetric_payout_derives_symmetric_payout_false() -> None:
    built = resolution(payouts_micro_usdc=(1_000_000, 0))

    assert built.payouts_micro_usdc == (1_000_000, 0)
    assert built.symmetric_payout is False


def test_a_fifty_fifty_split_derives_symmetric_payout_true() -> None:
    built = resolution(payouts_micro_usdc=(500_000, 500_000))

    assert built.payouts_micro_usdc == (500_000, 500_000)
    assert built.symmetric_payout is True


def test_a_one_element_payout_array_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(payouts_micro_usdc=(1_000_000,))


def test_a_three_element_payout_array_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(payouts_micro_usdc=(500_000, 500_000, 0))


def test_a_payout_above_one_usdc_per_share_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(payouts_micro_usdc=(1_000_001, 0))


def test_a_stated_symmetric_payout_that_contradicts_the_payouts_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(payouts_micro_usdc=(1_000_000, 0), symmetric_payout=True)


def test_a_stated_asymmetric_payout_that_contradicts_a_split_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(payouts_micro_usdc=(500_000, 500_000), symmetric_payout=False)


def test_a_trade_price_above_one_unit_is_refused() -> None:
    with pytest.raises(ValidationError):
        trade(price_micros=1_500_000)


def test_a_trade_taker_side_must_be_buy_or_sell() -> None:
    with pytest.raises(ValidationError):
        trade(taker_side=cast(Any, "hold"))


def test_a_decimal_rate_is_stored_and_the_exponent_defaults_to_one() -> None:
    spec = fee_spec(rate=Decimal("0.01"))

    assert spec.rate == Decimal("0.01")
    assert spec.exponent == Decimal(1)
    assert isinstance(spec.exponent, Decimal)


def test_a_float_rate_is_refused_with_typeerror_not_validationerror() -> None:
    with pytest.raises(TypeError):
        fee_spec(rate=cast(Any, 0.01))


def test_a_non_unit_exponent_is_stored_and_not_judged() -> None:
    spec = fee_spec(exponent=Decimal("2"))

    assert spec.exponent == Decimal("2")


def test_a_float_exponent_is_refused_with_typeerror() -> None:
    with pytest.raises(TypeError):
        fee_spec(exponent=cast(Any, 0.5))


def test_the_69_sentinel_fixture_builds_a_resolution_with_no_price() -> None:
    payload = load_fixture("gamma_resolution_69_sentinel.json")
    assert payload["provenance"]["kind"] == "doc-derived"
    assert payload["proposed_price"] == UNSET_PROPOSED_PRICE

    built = resolution(
        market_id=payload["condition"],
        status=payload["status"],
        payouts_micro_usdc=tuple(payload["payouts"]),
        proposed_price=payload["proposed_price"],
    )

    assert built.proposed_price is None
    assert built.payouts_micro_usdc == (1_000_000, 0)
    assert built.symmetric_payout is payload["symmetric_payout_observed"]
    assert built.symmetric_payout is False
    assert built.status == "resolved"


def test_a_trade_with_no_venue_trade_id_is_refused() -> None:
    with pytest.raises(ValidationError):
        trade(venue_trade_id=None)


def test_a_trade_with_an_empty_venue_trade_id_is_refused() -> None:
    with pytest.raises(ValidationError):
        trade(venue_trade_id="")


def test_a_trade_with_a_venue_trade_id_still_builds() -> None:
    assert trade(venue_trade_id="trade-0001").venue_trade_id == "trade-0001"


@pytest.mark.parametrize("price", [-1, 1_000_001])
def test_a_proposed_price_outside_the_column_check_is_refused(price: int) -> None:
    with pytest.raises(ValidationError):
        resolution(proposed_price=price)


@pytest.mark.parametrize("price", [0, 500_000, 1_000_000])
def test_a_proposed_price_inside_the_column_check_is_accepted(price: int) -> None:
    assert resolution(proposed_price=price).proposed_price == price


def test_a_proposed_price_of_69_is_still_the_unset_sentinel() -> None:
    assert resolution(proposed_price=UNSET_PROPOSED_PRICE).proposed_price is None
    assert resolution(proposed_price="69").proposed_price is None


def test_a_boolean_proposed_price_is_still_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(proposed_price=cast(Any, True))


def test_a_negative_settlement_timestamp_is_refused() -> None:
    with pytest.raises(ValidationError):
        resolution(settlement_ts_ms=-1)


def test_a_zero_settlement_timestamp_is_accepted_and_absent_stays_none() -> None:
    assert resolution(settlement_ts_ms=0).settlement_ts_ms == 0
    assert resolution().settlement_ts_ms is None


@pytest.mark.parametrize("payouts", [(1_000_000,), (500_000, 500_000, 0), ()])
def test_a_wrong_length_payout_array_reports_under_the_payouts_field(
    payouts: tuple[int, ...],
) -> None:
    with pytest.raises(ValidationError) as caught:
        resolution(payouts_micro_usdc=payouts)

    errors = caught.value.errors()
    assert caught.value.error_count() == 1
    assert errors[0]["loc"] == ("payouts_micro_usdc",)
    assert errors[0]["msg"] == (
        f"Value error, a binary resolution carries 2 payouts, got {len(payouts)}"
    )


def test_a_negative_observed_at_and_a_short_payout_array_report_two_errors() -> None:
    with pytest.raises(ValidationError) as caught:
        resolution(observed_at_ms=-1, payouts_micro_usdc=(1_000_000,))

    errors = caught.value.errors()
    assert caught.value.error_count() == 2
    assert {error["loc"] for error in errors} == {
        ("observed_at_ms",),
        ("payouts_micro_usdc",),
    }


def test_the_symmetric_payout_contradiction_keeps_its_message() -> None:
    with pytest.raises(ValidationError) as caught:
        resolution(payouts_micro_usdc=(1_000_000, 0), symmetric_payout=True)

    errors = caught.value.errors()
    assert caught.value.error_count() == 1
    assert errors[0]["msg"] == (
        "Value error, symmetric_payout contradicts payouts_micro_usdc: "
        "stated True, payouts (1000000, 0)"
    )


def test_a_binary_pair_still_derives_symmetric_payout_in_both_directions() -> None:
    assert resolution(payouts_micro_usdc=(1_000_000, 0)).symmetric_payout is False
    assert resolution(payouts_micro_usdc=(500_000, 500_000)).symmetric_payout is True
