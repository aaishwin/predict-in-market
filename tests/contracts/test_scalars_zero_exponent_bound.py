import pathlib
import time
import types
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts.enums import ReasonCode
from pme.contracts.quantity import Refusal
from pme.contracts.records import FeeSpec, Resolution
from pme.contracts.scalars import (
    _HALF_MICRO,
    _MAX_ADJUSTED_EXPONENT,
    _read_decimal,
    parse_count_micros,
    parse_fixed,
    parse_price_micros,
    parse_venue_float,
)

CLOCK_CEILING_S = 0.5

FEE_FIELDS = {
    "venue": "kalshi",
    "spec_hash": "sha256:00",
    "fee_type": "taker",
    "fee_multiplier": 3_000_000,
    "rate": "0.07",
    "effective_from_ms": 1_700_000_000_000,
    "market_class": "CPI",
}

ZERO_TEXTS = ["0E+20", "0E+0", "-0E+999998", "0", "0.0", "0.000", "-0", "0E-999998"]

ABSURD_ZERO_TEXTS = [
    "0E+999998",
    "0E+999999",
    "0E+1000000",
    "0E-999998",
    "-0E+999999",
    "0E+999999999999999999",
    "0E-999999999999999999",
    "-0E+2147483648",
]

TOO_LARGE_NONZERO = ["1E+16", "1e999998", "1E+100", "-1E+16"]


def _fee(**overrides: object) -> FeeSpec:
    return FeeSpec(**{**FEE_FIELDS, **overrides})  # type: ignore[arg-type]


def _old_read_decimal_refuses(text: str) -> bool:
    return Decimal(text.strip()).adjusted() > _MAX_ADJUSTED_EXPONENT


def _old_fee_bound_refuses(value: Decimal) -> bool:
    return value.adjusted() > _MAX_ADJUSTED_EXPONENT


def _old_read_decimal(text: str) -> object:
    stripped = text.strip() if isinstance(text, str) else ""
    if not stripped:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="blank numeric string")
    try:
        value = Decimal(stripped)
    except InvalidOperation:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"not a decimal: {stripped!r}")
    if not value.is_finite():
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail=f"non-finite: {stripped!r}")
    if value.adjusted() > _MAX_ADJUSTED_EXPONENT:
        return Refusal(reason=ReasonCode.TICK_OFF_GRID, detail="magnitude out of range")
    return value


def _old_fee_decimal_is_bounded(value: Decimal) -> Decimal:
    if not value.is_finite():
        raise ValueError("fee rate and exponent must be finite")
    if value.adjusted() > _MAX_ADJUSTED_EXPONENT:
        raise ValueError("fee value magnitude is out of range")
    return value


@pytest.mark.parametrize("text", ZERO_TEXTS)
def test_a_zero_written_with_any_exponent_is_read_as_zero(text: str) -> None:
    value = _read_decimal(text)

    assert not isinstance(value, Refusal), value
    assert value == 0
    assert not value


PARSERS: list[tuple[str, Callable[[str], object]]] = [
    ("parse_price_micros", parse_price_micros),
    ("parse_count_micros", parse_count_micros),
    ("parse_count_micros_signed", lambda t: parse_count_micros(t, signed=True)),
    ("parse_fixed/1e6", lambda t: parse_fixed(t, 1_000_000)),
    ("parse_fixed/100", lambda t: parse_fixed(t, 100)),
]


@pytest.mark.parametrize("text", ZERO_TEXTS)
@pytest.mark.parametrize(("name", "parse"), PARSERS, ids=[p[0] for p in PARSERS])
def test_a_padded_zero_parses_to_exactly_int_zero(
    name: str, parse: Callable[[str], object], text: str
) -> None:
    result = parse(text)

    assert not isinstance(result, Refusal), f"{name}({text!r}) refused: {result}"
    assert result == 0, f"{name}({text!r}) -> {result!r}"
    assert type(result) is int, f"{name}({text!r}) -> {type(result).__name__}, not int"


@pytest.mark.parametrize("text", ZERO_TEXTS)
def test_a_padded_zero_rate_builds_a_zero_fee(text: str) -> None:
    rate = _fee(rate=text).rate

    assert rate == 0
    assert rate.as_tuple().sign == 0 or rate == 0


@pytest.mark.parametrize("text", ["0E+20", "0", "0.0"])
def test_a_padded_zero_exponent_builds_a_zero_exponent(text: str) -> None:
    assert _fee(exponent=text).exponent == 0


@pytest.mark.parametrize("text", ["0", "0.0", "0E+20", "0E+999998", "-0E+20", "0E-999999"])
def test_a_padded_zero_proposed_price_is_a_zero_price_not_a_refusal(text: str) -> None:
    raw: Any = text
    resolution = Resolution(
        venue="polymarket",
        market_id="0x" + "0" * 64,
        observed_at_ms=1_700_000_000_000,
        status="resolved",
        payouts_micro_usdc=(1_000_000, 0),
        proposed_price=raw,
    )

    assert resolution.proposed_price == 0


def test_zero_as_a_python_int_is_still_a_zero_price() -> None:
    assert parse_venue_float(0) == 0


def test_read_decimal_takes_text_only_and_refuses_a_python_int() -> None:
    result = _read_decimal(0)  # type: ignore[arg-type]

    assert isinstance(result, Refusal)
    assert _fee(rate=0).rate == 0


@pytest.mark.parametrize("text", ABSURD_ZERO_TEXTS)
def test_no_absurd_zero_raises_or_stalls_in_any_parser(text: str) -> None:
    calls: list[tuple[str, Callable[[], object]]] = [
        ("_read_decimal", lambda: _read_decimal(text)),
        *[(name, (lambda p=parse: p(text))) for name, parse in PARSERS],
        ("parse_venue_float", lambda: parse_venue_float(text)),
        ("FeeSpec.rate", lambda: _fee(rate=text).rate),
        ("FeeSpec.exponent", lambda: _fee(exponent=text).exponent),
    ]

    for name, call in calls:
        started = time.perf_counter()
        try:
            result = call()
        except Exception as leaked:
            raise AssertionError(
                f"{name}({text!r}) raised {type(leaked).__name__}: {leaked}"
            ) from leaked
        elapsed = time.perf_counter() - started

        assert not isinstance(result, Refusal), f"{name}({text!r}) refused a zero: {result}"
        assert result == 0, f"{name}({text!r}) -> {result!r}"
        assert elapsed < CLOCK_CEILING_S, f"{name}({text!r}) took {elapsed:.3f} s"


def test_no_spelling_of_zero_can_raise_through_any_parser() -> None:
    mantissas = ("0", "-0", "+0", "00", "0.0", "-0.000", "0." + "0" * 40)
    exponents = (
        "",
        "E+0",
        "E+1",
        "E+20",
        "E+15",
        "E+16",
        "E+999998",
        "E+999999",
        "E+1000000",
        "E+999999999999999999",
        "E-1",
        "E-999998",
        "E-1000030",
        "E-999999999999999999",
        "E+0000020",
    )

    for text in (m + e for m in mantissas for e in exponents):
        for name, parse in PARSERS:
            started = time.perf_counter()
            try:
                result = parse(text)
            except Exception as leaked:
                raise AssertionError(
                    f"{name}({text!r}) raised {type(leaked).__name__}: {leaked}"
                ) from leaked
            assert time.perf_counter() - started < CLOCK_CEILING_S
            assert result == 0, f"{name}({text!r}) -> {result!r}"


@pytest.mark.parametrize("text", ABSURD_ZERO_TEXTS)
def test_an_absurd_zero_rate_survives_the_clip_multiplication(text: str) -> None:
    rate = _fee(rate=text).rate

    product = rate * Decimal(100) * Decimal(1_000_000)

    assert product.is_finite()
    assert product == 0


@pytest.mark.parametrize("text", ["0E+999999", "0E+1000000", "0E-999998"])
def test_an_absurd_zero_survives_repeated_scaling(text: str) -> None:
    rate = _fee(rate=text).rate

    for _ in range(5):
        rate = rate * Decimal(1_000_000)

    assert rate.is_finite()
    assert rate == 0


def test_the_bound_is_still_fifteen() -> None:
    assert _MAX_ADJUSTED_EXPONENT == 15


@pytest.mark.parametrize("text", TOO_LARGE_NONZERO)
def test_a_non_zero_magnitude_above_the_bound_is_still_refused(text: str) -> None:
    result = _read_decimal(text)

    assert isinstance(result, Refusal), result
    assert result.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize("text", TOO_LARGE_NONZERO)
def test_a_non_zero_magnitude_is_still_refused_by_every_parser(text: str) -> None:
    for name, parse in PARSERS:
        result = parse(text)
        assert isinstance(result, Refusal), f"{name}({text!r}) -> {result!r}"


@pytest.mark.parametrize("text", TOO_LARGE_NONZERO)
def test_a_non_zero_magnitude_is_still_refused_by_the_fee_spec(text: str) -> None:
    with pytest.raises(ValidationError):
        _fee(rate=text)
    with pytest.raises(ValidationError):
        _fee(exponent=text)


@pytest.mark.parametrize("value", ["1E+16", "1e999998", Decimal("1E+100")])
def test_a_non_zero_magnitude_is_still_refused_by_parse_venue_float(value: object) -> None:
    with pytest.raises(ValueError, match="out of range"):
        parse_venue_float(value)  # type: ignore[arg-type]


def test_the_bound_is_inclusive_on_the_accepting_side() -> None:
    assert not isinstance(_read_decimal("1E+15"), Refusal)
    assert isinstance(_read_decimal("1E+16"), Refusal)
    assert parse_venue_float(Decimal("1E+15")) == 10**21


@pytest.mark.parametrize("text", ["1E-16", "1e-999998", "1E-1000025"])
def test_a_positive_negative_exponent_is_refused_below_half_a_micro_not_for_magnitude(
    text: str,
) -> None:
    assert not isinstance(_read_decimal(text), Refusal)

    price = parse_price_micros(text)
    assert isinstance(price, Refusal)
    assert price.reason is ReasonCode.PRICE_BELOW_TICK

    for parse in (parse_count_micros, lambda t: parse_fixed(t, 100)):
        result = parse(text)
        assert isinstance(result, Refusal), result
        assert result.reason is ReasonCode.TICK_OFF_GRID


def test_a_negative_value_with_a_negative_exponent_is_outside_the_price_domain() -> None:
    assert not isinstance(_read_decimal("-1e-999998"), Refusal)

    price = parse_price_micros("-1e-999998")
    assert isinstance(price, Refusal)
    assert price.reason is ReasonCode.TICK_OFF_GRID


@pytest.mark.parametrize(
    ("value", "expected"),
    [(0.0, 0), (-0.0, 0), (0, 0), (Decimal("0"), 0), (Decimal("-0.0"), 0)],
)
def test_parse_venue_float_still_rounds_zero_to_zero(value: object, expected: int) -> None:
    assert parse_venue_float(value) == expected  # type: ignore[arg-type]


def test_parse_venue_float_now_takes_a_padded_zero_it_used_to_reject() -> None:
    assert _old_fee_bound_refuses(Decimal("0E+20")) is True
    assert parse_venue_float(Decimal("0E+20")) == 0
    assert parse_venue_float("0E+20") == 0


def test_the_pre_fix_bound_would_have_refused_the_zero_that_now_builds() -> None:
    assert _old_read_decimal_refuses("0E+20") is True
    assert _old_fee_bound_refuses(Decimal("0E+20")) is True

    assert isinstance(_old_read_decimal("0E+20"), Refusal)
    with pytest.raises(ValueError, match="out of range"):
        _old_fee_decimal_is_bounded(Decimal("0E+20"))

    assert not isinstance(_read_decimal("0E+20"), Refusal)
    assert _fee(rate=Decimal("0E+20")).rate == 0


CONTRACTS_SRC = pathlib.Path(__file__).resolve().parents[2] / "src" / "pme" / "contracts"
_ZERO_GUARD = "if value and value.adjusted() > _MAX_ADJUSTED_EXPONENT:"


def _module_without_the_zero_guard(name: str, filename: str) -> types.ModuleType:
    source = (CONTRACTS_SRC / filename).read_text()
    assert source.count(_ZERO_GUARD) == 1, f"{filename} no longer carries the zero guard"

    mutant = types.ModuleType(f"pme.contracts._mutant_{name}")
    mutant.__package__ = "pme.contracts"
    mutated = source.replace(_ZERO_GUARD, _ZERO_GUARD.replace("value and ", ""))
    exec(compile(mutated, f"mutant_{filename}", "exec"), mutant.__dict__)
    return mutant


def test_the_zero_guard_is_what_keeps_the_padded_zero_accepted() -> None:
    namespace = _module_without_the_zero_guard("scalars", "scalars.py").__dict__
    read_decimal = namespace["_read_decimal"]
    price = namespace["parse_price_micros"]

    for text in ["0E+20", "0E+999998", "-0E+999999"]:
        assert isinstance(read_decimal(text), Refusal), text
        assert isinstance(price(text), Refusal), text

    assert not isinstance(read_decimal("0.07"), Refusal)
    assert isinstance(read_decimal("1E+16"), Refusal)


def test_the_fee_site_mutant_refuses_the_rate_the_fixed_code_accepts() -> None:
    mutant_fee = _module_without_the_zero_guard("records", "records.py").__dict__["FeeSpec"]

    with pytest.raises(ValidationError):
        mutant_fee(**{**FEE_FIELDS, "rate": Decimal("0E+20")})
    assert mutant_fee(**{**FEE_FIELDS, "rate": "0.07"}).rate == Decimal("0.07")


def test_the_only_inputs_the_fix_changed_are_the_padded_zeros() -> None:
    sweep = [
        *ZERO_TEXTS,
        *ABSURD_ZERO_TEXTS,
        *TOO_LARGE_NONZERO,
        "0.07",
        "1E+15",
        "1E-16",
        "-1E-16",
        "1E-999999999999999999",
        "1000000",
        "-0.02",
        "nan",
        "inf",
        "",
        "abc",
    ]
    changed = [
        text
        for text in sweep
        if isinstance(_old_read_decimal(text), Refusal) != isinstance(_read_decimal(text), Refusal)
    ]

    assert changed, "the replay is not exercising the fix at all"
    for text in changed:
        assert Decimal(text.strip()) == 0, f"the fix changed the verdict for non-zero {text!r}"


def test_the_replayed_old_bound_still_refuses_what_the_new_one_refuses() -> None:
    for text in TOO_LARGE_NONZERO:
        assert _old_read_decimal_refuses(text) is True
        assert isinstance(_read_decimal(text), Refusal), text
        assert isinstance(_old_read_decimal(text), Refusal), text

    for text in ["0.07", "1E+15", "1E-16", "1000000"]:
        assert _old_read_decimal(text) == _read_decimal(text), text


@pytest.mark.parametrize("raw", ["NaN", "sNaN", "-Infinity", "Infinity"])
def test_pydantic_refuses_a_non_finite_fee_before_the_magnitude_validator(raw: str) -> None:
    with pytest.raises(ValidationError) as caught:
        _fee(rate=raw)

    assert caught.value.errors()[0]["type"] == "finite_number"
    assert "must be finite" not in str(caught.value)


def test_the_finite_branch_is_reachable_only_by_calling_the_validator_directly() -> None:
    with pytest.raises(ValueError, match="must be finite"):
        FeeSpec._fee_decimal_is_bounded(Decimal("NaN"))


@pytest.mark.parametrize("text", ["0E+20", "0E+999999", "0E-999999", "-0E+20", "0E+0"])
def test_a_padded_zero_is_a_price_of_zero_not_a_price_below_the_tick(text: str) -> None:
    assert parse_price_micros(text) == 0


@pytest.mark.parametrize("text", ["4E-7", "0.0000004", "40E-8", "0.00000040"])
def test_a_padded_positive_value_below_half_a_micro_still_refuses(text: str) -> None:
    result = parse_price_micros(text)

    assert isinstance(result, Refusal), result
    assert result.reason is ReasonCode.PRICE_BELOW_TICK


@pytest.mark.parametrize("text", ["5E-7", "0.0000005", "50E-8"])
def test_a_value_at_exactly_half_a_micro_is_refused_as_off_grid(text: str) -> None:
    result = parse_price_micros(text)

    assert isinstance(result, Refusal), result
    assert result.reason is ReasonCode.TICK_OFF_GRID
    assert Decimal(text) == _HALF_MICRO


@pytest.mark.parametrize("text", ["1E-1000030", "9E-1000030", "2E-999999999999999999"])
def test_a_positive_count_too_small_for_the_context_is_refused_not_zeroed(text: str) -> None:
    for result in (parse_count_micros(text), parse_fixed(text, 100)):
        assert isinstance(result, Refusal), result


def test_a_negative_zero_is_not_a_negative_price() -> None:
    assert parse_price_micros("-0E+999999") == 0
    assert parse_count_micros("-0E+999999") == 0
    assert not (Decimal("-0E+999999") < 0)
