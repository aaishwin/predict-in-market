from types import MappingProxyType

import pytest

from pme.contracts import ReasonCode, Refusal
from pme.contracts import parsing as parsing_module
from pme.contracts import quantity as quantity_module
from pme.contracts.parsing import (
    ParseRefused,
    checked,
    object_payload,
    optional_text,
    price_micros,
    required_text,
    shown,
)
from pme.contracts.quantity import refuse

EXPECTED_MICROS = 500_000


def test_shown_passes_short_reprs_through_and_bounds_long_ones() -> None:
    assert shown("abc") == "'abc'"
    assert shown(123) == "123"
    assert shown(None) == "None"
    assert shown("a" * 62) == repr("a" * 62)
    assert shown("a" * 63) == "<str of 65 chars>"
    assert shown("x" * 100) == "<str of 102 chars>"


@pytest.mark.parametrize(
    ("payload", "detail"),
    [
        (None, "market object is a NoneType, not a JSON object"),
        ([], "market object is a list, not a JSON object"),
        ("{}", "market object is a str, not a JSON object"),
        (7, "market object is a int, not a JSON object"),
        ("", "market object is a str, not a JSON object"),
        ({}, "market object is an empty dict"),
    ],
)
def test_object_payload_refuses_non_mappings_and_empty(payload: object, detail: str) -> None:
    refused = object_payload(payload, expected="market object")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def test_object_payload_returns_the_original_mapping_including_a_read_only_one() -> None:
    payload = MappingProxyType({"ticker": "ABC"})

    assert object_payload(payload, expected="market object") is payload


@pytest.mark.parametrize("value", [None, 5, 5.0, True, "", [], {}, 0])
def test_required_text_refuses_every_non_string_and_every_empty_value(value: object) -> None:
    refused = required_text({"field": value}, "field")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "field is absent, empty or not a string"


def test_required_text_refusal_names_the_where_prefix_only_when_given() -> None:
    without = required_text({}, "ticker")
    with_where = required_text({}, "ticker", where="leg")
    blank_where = required_text({}, "ticker", where="")

    assert isinstance(without, Refusal) and without.detail == (
        "ticker is absent, empty or not a string"
    )
    assert isinstance(with_where, Refusal) and with_where.detail == (
        "leg.ticker is absent, empty or not a string"
    )
    assert isinstance(blank_where, Refusal) and blank_where.detail == (
        "ticker is absent, empty or not a string"
    )


def test_required_text_returns_a_present_string_verbatim_including_whitespace() -> None:
    assert required_text({"ticker": "ABC"}, "ticker") == "ABC"
    assert required_text({"ticker": "  "}, "ticker") == "  "
    assert required_text({"ticker": "0"}, "ticker") == "0"


def test_optional_text_returns_only_strings_and_keeps_an_empty_one() -> None:
    assert optional_text({"a": "x"}, "a") == "x"
    assert optional_text({"a": ""}, "a") == ""
    assert optional_text({"a": "  "}, "a") == "  "
    assert optional_text({"a": 5}, "a") is None
    assert optional_text({"a": None}, "a") is None
    assert optional_text({}, "a") is None


@pytest.mark.parametrize(
    ("value", "detail"),
    [
        (5, "price is a int, not a price string"),
        (None, "price is a NoneType, not a price string"),
        (True, "price is a bool, not a price string"),
        (["1"], "price is a list, not a price string"),
        ({}, "price is a dict, not a price string"),
    ],
)
def test_price_micros_refuses_every_non_string_with_the_field_named(
    value: object, detail: str
) -> None:
    refused = price_micros(value, field="price")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def test_price_micros_delegates_strings_to_the_scalar_parser() -> None:
    assert price_micros("0.5", field="price") == EXPECTED_MICROS
    assert price_micros("0", field="price") == 0
    assert price_micros("1", field="price") == 1_000_000


@pytest.mark.parametrize(
    ("value", "detail"),
    [
        ("", "blank numeric string"),
        ("  ", "blank numeric string"),
        ("abc", "not a decimal: 'abc'"),
        ("1.5", "price '1.5' is outside [0, 1_000_000] micros"),
        ("-0.1", "price '-0.1' is outside [0, 1_000_000] micros"),
    ],
)
def test_price_micros_keeps_the_old_scalar_refusals(value: str, detail: str) -> None:
    refused = price_micros(value, field="price")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == detail


def test_price_micros_keeps_the_below_half_micro_reason_and_detail() -> None:
    refused = price_micros("0.0000004", field="price")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.PRICE_BELOW_TICK
    assert refused.detail == (
        "price '0.0000004' is positive but below half a micro; quantizing gives 0"
    )


def test_refuse_defaults_to_tick_off_grid_and_keeps_the_detail_verbatim() -> None:
    refused = refuse("the field is missing")

    assert isinstance(refused, Refusal)
    assert refused.reason is ReasonCode.TICK_OFF_GRID
    assert refused.detail == "the field is missing"


def test_refuse_keeps_an_explicit_reason_and_still_rejects_a_blank_detail() -> None:
    refused = refuse("no price_ranges", ReasonCode.TICK_UNKNOWN)
    assert refused.reason is ReasonCode.TICK_UNKNOWN
    assert refuse("no price_ranges", reason=ReasonCode.NO_BOOK).reason is ReasonCode.NO_BOOK
    with pytest.raises(ValueError, match="detail must be non-empty"):
        refuse("   ")


def test_checked_returns_every_non_refusal_value_unchanged_including_falsy_ones() -> None:
    payload = {"ticker": "ABC"}
    values: list[object] = [payload, None, 0, "", False, [], (), 0.0]
    for value in values:
        assert checked(value) is value


def test_checked_raises_parse_refused_carrying_the_same_refusal_object() -> None:
    refused = refuse("ticker is absent", ReasonCode.NO_BOOK)

    with pytest.raises(ParseRefused) as caught:
        checked(refused)

    assert caught.value.refusal is refused
    assert caught.value.refusal.reason is ReasonCode.NO_BOOK


def test_parse_refused_stringifies_to_the_refusal_detail_it_wraps() -> None:
    refused = refuse("outcomePrices is not decodable JSON text")
    raised = ParseRefused(refused)

    assert str(raised) == refused.detail
    assert raised.refusal == refused


def test_parsing_re_exports_the_three_helpers_as_the_quantity_objects() -> None:
    assert checked is quantity_module.checked
    assert ParseRefused is quantity_module.ParseRefused
    assert refuse is quantity_module.refuse
    assert parsing_module.checked is quantity_module.checked
    assert parsing_module.ParseRefused is quantity_module.ParseRefused
    # refuse is re-exported explicitly so `from pme.contracts.parsing import refuse` passes mypy.
    assert parsing_module.refuse is quantity_module.refuse
    assert vars(parsing_module)["refuse"] is quantity_module.refuse
