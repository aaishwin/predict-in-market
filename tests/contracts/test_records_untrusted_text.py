import random
import string
import time
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts.records import FeeSpec, Resolution

HOSTILE_TEXT_BUDGET_S = 0.25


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


def _fee(**overrides: Any) -> FeeSpec:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "spec_hash": "sha256:00",
        "fee_type": "taker",
        "fee_multiplier": 3_000_000,
        "rate": "0.07",
        "effective_from_ms": 1_700_000_000_000,
        "market_class": "CPI",
    }
    fields.update(overrides)
    return FeeSpec(**fields)


@pytest.mark.parametrize("raw", ["69", "69.0", " 69 ", "69.000", 69])
def test_every_spelling_of_the_sentinel_decodes_to_no_price(raw: object) -> None:
    assert _resolution(proposed_price=raw).proposed_price is None


def test_a_real_price_still_survives_the_sentinel_decode() -> None:
    assert _resolution(proposed_price=0).proposed_price == 0
    assert _resolution(proposed_price="0").proposed_price == 0
    assert _resolution(proposed_price=420_000).proposed_price == 420_000
    assert _resolution(proposed_price="1000000").proposed_price == 1_000_000


@pytest.mark.parametrize(
    "raw",
    [
        "",
        " ",
        "abc",
        "nan",
        "inf",
        "-inf",
        True,
        69.5,
        "69.5",
        "0.000001",
        "69.0000001",
        "1e400000",
        "1e999998",
        "1e999999999999999999",
        "1e-999998",
        "-1e-999998",
    ],
)
def test_a_non_price_is_refused_with_a_validation_error(raw: object) -> None:
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)


def test_no_text_can_escape_the_validator_as_a_non_pydantic_exception() -> None:
    rng = random.Random(20240117)
    alphabet = string.printable + "\u00b5\u2028"
    generated = ["".join(rng.choices(alphabet, k=rng.randint(0, 12))) for _ in range(150)]
    mantissas = ("1", "69", "0", "-1", "inf")
    generated += [f"{m}e{exp}" for m in mantissas for exp in (-(10**6), -1, 0, 999_998)]

    for raw in generated:
        try:
            _resolution(proposed_price=raw)
        except ValidationError:
            continue
        except Exception as leaked:
            raise AssertionError(
                f"{raw!r} raised {type(leaked).__name__} instead of ValidationError: {leaked}"
            ) from leaked


@pytest.mark.parametrize("raw", [-69, "-69", "-1", "1000001", 1_000_001])
def test_a_price_outside_the_micro_range_is_refused(raw: object) -> None:
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)


@pytest.mark.parametrize("raw", ["1e999998", "1e999999999999999999", "1e400000"])
def test_a_huge_exponent_is_refused_quickly(raw: str) -> None:
    started = time.perf_counter()
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)
    elapsed = time.perf_counter() - started

    assert elapsed < HOSTILE_TEXT_BUDGET_S, f"{raw!r} took {elapsed:.3f} s to refuse"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0.07", Decimal("0.07")),
        (Decimal("0.25"), Decimal("0.25")),
        (0, Decimal(0)),
        ("0", Decimal(0)),
        ("-0.02", Decimal("-0.02")),
        (Decimal("0.0001"), Decimal("0.0001")),
        ("1E-8", Decimal("1E-8")),
        ("0.01", Decimal("0.01")),
    ],
)
def test_a_legitimate_fee_rate_still_builds(raw: object, expected: Decimal) -> None:
    assert _fee(rate=raw).rate == expected


def test_the_exponent_defaults_to_one() -> None:
    assert _fee().exponent == Decimal(1)
    assert _fee(exponent="2").exponent == Decimal(2)
    assert _fee(exponent=0).exponent == Decimal(0)


@pytest.mark.parametrize("field", ["rate", "exponent"])
@pytest.mark.parametrize("raw", ["1e999998", "1E+16", "1e999999"])
def test_an_out_of_range_fee_value_is_refused(field: str, raw: str) -> None:
    with pytest.raises(ValidationError):
        _fee(**{field: raw})


@pytest.mark.parametrize("raw", ["Infinity", "-Infinity", "NaN", "sNaN", "inf", "nan"])
def test_a_non_finite_fee_value_is_refused(raw: str) -> None:
    with pytest.raises(ValidationError):
        _fee(rate=raw)


def test_a_zero_rate_written_with_a_large_exponent_is_not_refused() -> None:
    zero = Decimal("0E+20")
    assert zero == 0

    assert _fee(rate=zero).rate == 0


def test_every_accepted_rate_is_safe_on_the_money_path() -> None:
    for raw in ["0.07", "1E+15", "-1E+15", "1E-8", "0", "-0.02"]:
        rate = _fee(rate=raw).rate
        product = rate * Decimal(100) * Decimal(1_000_000)

        assert product.is_finite(), f"rate {raw!r} produced a non-finite product"


def test_a_huge_fee_rate_is_refused_quickly() -> None:
    started = time.perf_counter()
    with pytest.raises(ValidationError):
        _fee(rate="1e999998")
    elapsed = time.perf_counter() - started

    assert elapsed < HOSTILE_TEXT_BUDGET_S, f"took {elapsed:.3f} s to refuse a fee rate"
