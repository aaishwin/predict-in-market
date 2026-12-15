import pytest

from pme.platform.suggestions import MIN_SCORE, nearest_match


def test_nearest_match_returns_none_for_an_empty_value_or_empty_choices() -> None:
    assert nearest_match("", ["active"]) is None
    assert nearest_match("active", []) is None
    assert nearest_match("", []) is None


def test_a_value_below_the_default_cutoff_has_no_match() -> None:
    assert MIN_SCORE == 60
    assert nearest_match("zzzzzz", ["active"]) is None
    assert nearest_match("12345", ["active", "closed"]) is None


def test_whitespace_only_values_have_no_match() -> None:
    assert nearest_match("   ", ["active"]) is None
    assert nearest_match("\t\n", ["active"]) is None


def test_a_near_miss_returns_the_closest_choice() -> None:
    assert nearest_match("actve", ["active", "closed"]) == "active"
    assert nearest_match("activ", ["active", "closed"]) == "active"


def test_non_ascii_input_matches_ascii_choices_without_raising() -> None:
    assert nearest_match("activé", ["active"]) == "active"
    assert nearest_match("áctive", ["active"]) == "active"


def test_matching_is_case_sensitive_and_untouched_by_whitespace_padding() -> None:
    assert nearest_match("ACTIVE", ["active"]) is None
    assert nearest_match(" active", ["active"]) == "active"


def test_the_score_cutoff_is_honoured_in_both_directions() -> None:
    assert nearest_match("actve", ["active"], score_cutoff=100) is None
    assert nearest_match("active", ["active"], score_cutoff=100) == "active"
    assert nearest_match("actve", ["active"], score_cutoff=80) == "active"


@pytest.mark.parametrize("value", [5, 5.0, True, ["active"], {"active": 1}])
def test_a_truthy_non_string_value_returns_none_without_calling_rapidfuzz(value: object) -> None:
    # Regression: nearest_match only guarded `not value`, so a truthy non-str reached
    # rapidfuzz.process.extractOne and escaped as TypeError instead of None.
    assert nearest_match(value, ["active"]) is None
