"""Untrusted venue text at the Resolution/FeeSpec boundary (anchor lines 92, 552, 567).

Two properties, both stated by the anchor rather than by the implementation:

- line 92: `69` is the UNSET sentinel in `proposed_price`, so `"69"`, `"69.0"`, `" 69 "`
  and `69` are the same fact -- "no price yet" -- and none of them is a $0.000069 price;
- line 552: "the contract layer flags an observed state, it never raises inside a delta
  handler". A malformed `proposed_price` must therefore surface as a pydantic
  `ValidationError` at construction, not as a `decimal.InvalidOperation` escaping a
  validator, and not as a multi-second int conversion of attacker-chosen exponent text.
- line 567 names the other direction as a failure scenario: "validators too strict and
  rejecting real payloads". So a legitimate rate, exponent and price must still build.

The magnitude cases are the ones that cost real time before the parse moved to
`scalars._read_decimal`: `"1e999998"` built a 3.3 Mbit int in 22 s, and the same text in
`FeeSpec.rate` survived validation and then raised `decimal.Overflow` on the money path.
"""

import random
import string
import time
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts.records import FeeSpec, Resolution

# A hostile text is refused within this budget. The pre-fix cost was ~22 s, so the margin
# is three orders of magnitude and the assertion cannot flake on a loaded machine.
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


# --- the sentinel is one fact however the venue spells it (anchor line 92) ---------------


@pytest.mark.parametrize("raw", ["69", "69.0", " 69 ", "69.000", 69])
def test_every_spelling_of_the_sentinel_decodes_to_no_price(raw: object) -> None:
    """A sentinel that survives as a number is a market priced at $0.000069."""
    assert _resolution(proposed_price=raw).proposed_price is None


def test_a_real_price_still_survives_the_sentinel_decode() -> None:
    """The decode must not eat the prices it is not about."""
    assert _resolution(proposed_price=0).proposed_price == 0
    assert _resolution(proposed_price="0").proposed_price == 0
    assert _resolution(proposed_price=420_000).proposed_price == 420_000
    assert _resolution(proposed_price="1000000").proposed_price == 1_000_000


# --- everything that is not a price is a ValidationError, nothing else (line 552) --------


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
        # Survives the upper magnitude bound (negative exponent) and must still be refused
        # rather than silently becoming 0.
        "1e-999998",
        "-1e-999998",
    ],
)
def test_a_non_price_is_refused_with_a_validation_error(raw: object) -> None:
    """`decimal.InvalidOperation` escaping here would kill a delta handler (anchor 552)."""
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)


def test_no_text_can_escape_the_validator_as_a_non_pydantic_exception() -> None:
    """Bounded sweep (anchor line 552): the only failure mode is `ValidationError`.

    A `decimal.InvalidOperation` or `OverflowError` escaping this validator is a dead delta
    handler, and the text is venue-chosen, so it is not enough to test the seven strings a
    reviewer thought of.
    """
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
    """A price is micros in [0, 1_000_000]; a negative sentinel is not a price either."""
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)


# --- the exponent bomb is refused at parse cost, not at int cost -------------------------


@pytest.mark.parametrize("raw", ["1e999998", "1e999999999999999999", "1e400000"])
def test_a_huge_exponent_is_refused_quickly(raw: str) -> None:
    """Pre-fix `"1e999998"` was accepted and built a 3.3 Mbit int in 21,969 ms."""
    started = time.perf_counter()
    with pytest.raises(ValidationError):
        _resolution(proposed_price=raw)
    elapsed = time.perf_counter() - started

    assert elapsed < HOSTILE_TEXT_BUDGET_S, f"{raw!r} took {elapsed:.3f} s to refuse"


# --- FeeSpec: the bound holds on the value that reaches the money path -------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0.07", Decimal("0.07")),
        (Decimal("0.25"), Decimal("0.25")),
        (0, Decimal(0)),
        ("0", Decimal(0)),
        # A rebate is a negative rate and is legitimate venue data.
        ("-0.02", Decimal("-0.02")),
        # Small exponents are legitimate: the bound is an upper magnitude only.
        (Decimal("0.0001"), Decimal("0.0001")),
        ("1E-8", Decimal("1E-8")),
        ("0.01", Decimal("0.01")),
    ],
)
def test_a_legitimate_fee_rate_still_builds(raw: object, expected: Decimal) -> None:
    assert _fee(rate=raw).rate == expected


def test_the_exponent_defaults_to_one() -> None:
    """Anchor line 64: Kalshi's fee is `C * rate * p * (1-p)`, i.e. exponent 1."""
    assert _fee().exponent == Decimal(1)
    assert _fee(exponent="2").exponent == Decimal(2)
    assert _fee(exponent=0).exponent == Decimal(0)


@pytest.mark.parametrize("field", ["rate", "exponent"])
@pytest.mark.parametrize("raw", ["1e999998", "1E+16", "1e999999"])
def test_an_out_of_range_fee_value_is_refused(field: str, raw: str) -> None:
    """Accepted here, this value raised `decimal.Overflow` inside the L3 arithmetic."""
    with pytest.raises(ValidationError):
        _fee(**{field: raw})


@pytest.mark.parametrize("raw", ["Infinity", "-Infinity", "NaN", "sNaN", "inf", "nan"])
def test_a_non_finite_fee_value_is_refused(raw: str) -> None:
    with pytest.raises(ValidationError):
        _fee(rate=raw)


def test_a_zero_rate_written_with_a_large_exponent_is_not_refused() -> None:
    """QA finding, S4, now closed: `Decimal("0E+20") == 0`, yet `adjusted()` is 20.

    Anchor line 567 lists "validators too strict and rejecting real payloads" as a failure
    scenario. `scalars._read_decimal("0E+20")` refused it too, so the hole was in the shared
    bound rather than introduced here; both now guard `value != 0` before `adjusted()`.
    """
    zero = Decimal("0E+20")
    assert zero == 0

    assert _fee(rate=zero).rate == 0


def test_every_accepted_rate_is_safe_on_the_money_path() -> None:
    """The property the bound exists for: no accepted rate overflows when scaled by a clip."""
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
