import json
import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from pme.contracts import (
    CLAIM_HASH_VERSION,
    ClaimFields,
    Comparator,
    GroupRole,
    MarketStatus,
    MarketVersion,
    Outcome,
    ReasonCode,
    Refusal,
    TickRange,
    claim_hash,
    parse_token_ids,
)

GAMMA_FIXTURE = (
    Path(__file__).parent.parent / "venues" / "polymarket" / "fixtures" / "gamma_markets_200.json"
)
V2_FIXTURE = Path(__file__).parent / "fixtures" / "gamma_market_v2_token_ids.json"
SUBJECT = "cpi_yoy"

PINNED_BASE_CLAIM_HASH = "v2:89c58e6ac91cb4c8332261b4754a49ce9c313b600cd7666223e5eb0601000d00"

HEX64 = re.compile(r"\A[0-9a-f]{64}\Z")


def base_version() -> MarketVersion:
    return MarketVersion(
        venue="kalshi",
        venue_market_id="KXCPIYOY-26DEC-T4.5",
        market_type="binary",
        group_role=GroupRole.WHOLE,
        comparator=Comparator.GE,
        threshold_micros=4_500_000,
        deadline_ms=1_800_000_000_000,
        time_basis="instant",
        tick_micros=10_000,
        settlement_authority="BLS",
        settlement_authority_proxied=False,
        rules_primary="Resolves YES if the printed value is at least 4.5.",
        rules_secondary=None,
        series_id="KXCPIYOY",
        market_status=MarketStatus.ACTIVE,
        outcomes=(Outcome(index=0, label="YES"), Outcome(index=1, label="NO")),
    )


def claim_of(version: MarketVersion) -> ClaimFields:
    return ClaimFields.from_market_version(version, subject=SUBJECT)


def gamma_market() -> dict[str, Any]:
    payload = json.loads(GAMMA_FIXTURE.read_text())
    assert isinstance(payload, list), f"GET /markets returns an array, got {type(payload)}"
    assert len(payload) == 1, f"this capture holds exactly one market, got {len(payload)}"
    market = payload[0]
    assert isinstance(market, dict)
    return market


def test_excluded_facts_do_not_change_the_claim_hash() -> None:
    original = claim_of(base_version())
    twin = base_version().model_copy(
        update={
            "market_status": MarketStatus.CLOSED,
            "rules_secondary": None,
            "series_id": "KXCPIYOY-OTHER-SERIES",
            "settlement_authority": "SOMEONE-ELSE",
            "settlement_authority_proxied": True,
        }
    )

    assert claim_hash(claim_of(twin)) == claim_hash(original)


def test_rules_primary_change_does_change_the_claim_hash() -> None:
    original = claim_of(base_version())
    edited = base_version().model_copy(
        update={"rules_primary": "Resolves YES if the printed value is at least 4.6."}
    )

    assert claim_hash(claim_of(edited)) != claim_hash(original)


def test_rules_secondary_is_part_of_the_claim() -> None:
    original = claim_of(base_version())
    edited = base_version().model_copy(
        update={"rules_secondary": "Void if the release is delayed past the deadline."}
    )

    assert claim_hash(claim_of(edited)) != claim_hash(original)


def test_rules_whitespace_is_collapsed() -> None:
    fields = ClaimFields(
        subject=SUBJECT,
        comparator=Comparator.GE,
        threshold_micros=4_500_000,
        deadline_ms=1_800_000_000_000,
        time_basis="instant",
        tick_micros=10_000,
        outcomes=("YES", "NO"),
        rules_normalized="  a   b ",
    )

    assert fields.rules_normalized == "a b"


def test_empty_rules_and_absent_rules_hash_the_same() -> None:
    common: dict[str, Any] = {
        "subject": SUBJECT,
        "comparator": Comparator.GE,
        "threshold_micros": 4_500_000,
        "deadline_ms": 1_800_000_000_000,
        "time_basis": "instant",
        "tick_micros": 10_000,
        "outcomes": ("YES", "NO"),
    }

    assert claim_hash(ClaimFields(**common, rules_normalized="")) == claim_hash(
        ClaimFields(**common)
    )


def test_whitespace_only_rules_hash_like_no_rules() -> None:
    common: dict[str, Any] = {
        "subject": SUBJECT,
        "comparator": Comparator.GE,
        "threshold_micros": 4_500_000,
        "deadline_ms": 1_800_000_000_000,
        "time_basis": "instant",
        "tick_micros": 10_000,
        "outcomes": ("YES", "NO"),
    }

    assert claim_hash(ClaimFields(**common, rules_normalized="   ")) == claim_hash(
        ClaimFields(**common)
    )


def test_claim_hash_is_versioned_and_hex() -> None:
    digest = claim_hash(claim_of(base_version()))

    assert digest.startswith(f"{CLAIM_HASH_VERSION}:")
    assert CLAIM_HASH_VERSION == "v2"
    assert HEX64.match(digest.removeprefix(f"{CLAIM_HASH_VERSION}:")), digest


def test_pinned_base_claim_digest() -> None:
    assert claim_hash(claim_of(base_version())) == PINNED_BASE_CLAIM_HASH


def test_a_version_with_no_outcome_set_cannot_be_projected_to_a_claim() -> None:
    version = base_version().model_copy(update={"outcomes": ()})

    with pytest.raises(ValidationError, match="outcomes"):
        claim_of(version)


def version_with(labels: tuple[tuple[int, str], ...]) -> MarketVersion:
    fields = base_version().model_dump()
    fields["outcomes"] = tuple(Outcome(index=index, label=label) for index, label in labels)
    return MarketVersion(**fields)


def test_swapping_the_outcome_labels_changes_the_claim_hash() -> None:
    canonical = version_with(((0, "YES"), (1, "NO")))
    swapped = version_with(((0, "NO"), (1, "YES")))

    assert claim_hash(claim_of(canonical)) != claim_hash(claim_of(swapped))


def test_relabelling_with_unchanged_indices_changes_the_claim_hash() -> None:
    before = version_with(((0, "Yes"), (1, "No")))
    after = version_with(((0, "Up"), (1, "Down")))

    assert claim_hash(claim_of(before)) != claim_hash(claim_of(after))


def test_the_same_version_hashes_the_same_twice() -> None:
    version = version_with(((0, "YES"), (1, "NO")))

    assert claim_hash(claim_of(version)) == claim_hash(claim_of(version))
    assert claim_hash(claim_of(base_version())) == claim_hash(claim_of(base_version()))


def test_the_outcome_arrival_order_does_not_change_the_claim_hash() -> None:
    ascending = version_with(((0, "YES"), (1, "NO")))
    descending = version_with(((1, "NO"), (0, "YES")))

    assert claim_hash(claim_of(descending)) == claim_hash(claim_of(ascending))


def test_a_duplicate_outcome_index_is_refused() -> None:
    with pytest.raises(ValidationError, match="outcome index appears more than once"):
        version_with(((0, "YES"), (0, "NO")))


def test_the_claim_hash_version_is_v2() -> None:
    assert CLAIM_HASH_VERSION == "v2"
    assert claim_hash(claim_of(base_version())).startswith("v2:")


def test_parse_token_ids_reads_the_real_v1_capture() -> None:
    market = gamma_market()
    outcomes = json.loads(market["outcomes"])
    assert outcomes[0] == "Yes", f"index 0 is YES by convention, outcomes are {outcomes}"

    pair = parse_token_ids(market, version="v1")

    assert pair is not None, "the real capture carries clobTokenIds"
    yes_id, no_id = pair
    assert yes_id == json.loads(market["clobTokenIds"])[0]
    assert yes_id != no_id
    assert re.fullmatch(r"[0-9]+", yes_id), yes_id
    assert re.fullmatch(r"[0-9]+", no_id), no_id


def test_parse_token_ids_v2_reads_the_position_ids_of_the_real_capture() -> None:
    market = gamma_market()
    assert "positionIds" in market, f"keys: {sorted(market)}"

    pair = parse_token_ids(market, version="v2")
    v1_pair = parse_token_ids(market, version="v1")

    assert pair is not None
    assert pair == tuple(market["positionIds"])
    assert all(re.fullmatch(r"[0-9]+", token_id) for token_id in pair)
    assert pair != v1_pair, "the two versions name different identifiers on this payload"


def test_parse_token_ids_is_none_when_that_version_key_is_absent() -> None:
    v1_only = {"clobTokenIds": json.dumps(["111", "222"])}
    v2_only = {"positionIds": ["111", "222"]}

    assert parse_token_ids(v1_only, version="v2") is None
    assert parse_token_ids(v2_only, version="v1") is None


def test_malformed_v1_payload_raises_value_error() -> None:
    with pytest.raises(ValueError, match="clobTokenIds"):
        parse_token_ids({"clobTokenIds": '["only-one"]'}, version="v1")


def test_v1_and_v2_forms_yield_the_same_pair() -> None:
    v1_pair = parse_token_ids(gamma_market(), version="v1")
    v2_payload = json.loads(V2_FIXTURE.read_text())

    assert v1_pair is not None
    assert parse_token_ids(v2_payload, version="v2") == v1_pair


def test_v2_fixture_was_derived_not_hand_written() -> None:
    v2_payload = json.loads(V2_FIXTURE.read_text())
    provenance = v2_payload["provenance"]

    assert provenance["kind"] == "doc-derived"
    assert provenance["anchor_line"] == 79
    assert sorted(v2_payload) == ["positionIds", "provenance"]


COARSE = TickRange(start_micros=0, end_micros=500_000, step_micros=10_000)
FINE = TickRange(start_micros=500_000, end_micros=1_000_000, step_micros=1_000)


def banded(*ranges: TickRange, **overrides: Any) -> MarketVersion:
    fields: dict[str, Any] = base_version().model_dump()
    fields["tick_ranges"] = ranges
    fields["tick_micros"] = min(band.step_micros for band in ranges) if ranges else 10_000
    fields.update(overrides)
    return MarketVersion(**fields)


def two_band_version() -> MarketVersion:
    return banded(COARSE, FINE)


def test_tick_at_disagrees_with_the_scalar_for_the_same_version() -> None:
    version = two_band_version()

    assert version.tick_micros == 1_000, "the scalar is the finest step, never the coarse one"
    assert version.tick_at(40_000) == 10_000
    assert version.tick_at(905_000) == 1_000
    assert version.tick_at(40_000) != version.tick_micros


def test_a_shared_boundary_belongs_to_the_upper_band() -> None:
    version = two_band_version()

    assert version.tick_at(500_000) == 1_000
    assert version.tick_at(499_999) == 10_000


def test_the_top_of_the_price_domain_is_inside_the_topmost_band() -> None:
    version = two_band_version()

    tick = version.tick_at(1_000_000)

    assert not isinstance(tick, Refusal), tick
    assert tick == 1_000


def test_no_bands_means_the_scalar_is_the_answer() -> None:
    version = banded()
    assert version.tick_ranges == ()

    for price in (0, 40_000, 500_000, 1_000_000):
        assert version.tick_at(price) == version.tick_micros == 10_000


def test_a_price_in_a_gap_is_refused_rather_than_guessed() -> None:
    version = banded(
        TickRange(start_micros=0, end_micros=300_000, step_micros=10_000),
        TickRange(start_micros=700_000, end_micros=1_000_000, step_micros=1_000),
    )

    tick = version.tick_at(500_000)

    assert isinstance(tick, Refusal), tick
    assert tick.reason is ReasonCode.TICK_UNKNOWN
    assert "500000" in tick.detail, tick.detail
    assert "[0, 300000)" in tick.detail and "[700000, 1000000)" in tick.detail, tick.detail


def test_a_scalar_the_bands_contradict_is_refused() -> None:
    with pytest.raises(ValidationError) as refusal:
        banded(COARSE, FINE, tick_micros=10_000)

    message = str(refusal.value)
    assert "10000" in message and "1000" in message, message
    assert "smallest band step" in message, message


def test_overlapping_bands_are_refused() -> None:
    with pytest.raises(ValidationError, match="tick_ranges overlap"):
        banded(
            TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
            TickRange(start_micros=400_000, end_micros=1_000_000, step_micros=1_000),
        )


def test_out_of_order_bands_are_refused_rather_than_sorted() -> None:
    with pytest.raises(ValidationError, match="tick_ranges must be ascending"):
        banded(FINE, COARSE)


def test_the_raw_venue_status_round_trips_and_stays_out_of_the_claim() -> None:
    version = banded(COARSE, FINE, venue_status_raw="disputed")
    rebuilt = MarketVersion(**version.model_dump())

    assert rebuilt.venue_status_raw == "disputed"
    assert claim_hash(claim_of(rebuilt)) == claim_hash(claim_of(banded(COARSE, FINE)))
    assert claim_hash(claim_of(rebuilt)) == claim_hash(claim_of(banded(tick_micros=1_000)))


def test_a_band_of_zero_width_is_refused() -> None:
    with pytest.raises(ValidationError, match="is empty"):
        TickRange(start_micros=500_000, end_micros=500_000, step_micros=10_000)


FLOOR_MICROS = 30_000_000_000
CAP_MICROS = 35_000_000_000


def bucket(
    floor_micros: int | None = FLOOR_MICROS,
    cap_micros: int | None = CAP_MICROS,
    **overrides: Any,
) -> MarketVersion:
    fields: dict[str, Any] = base_version().model_dump()
    fields.update(
        comparator=Comparator.BETWEEN,
        threshold_micros=floor_micros,
        cap_threshold_micros=cap_micros,
    )
    fields.update(overrides)
    return MarketVersion(**fields)


def test_a_bucket_carries_both_bounds_into_the_claim_fields() -> None:
    version = bucket()
    claim = claim_of(version)

    assert version.comparator is Comparator.BETWEEN
    assert version.threshold_micros == FLOOR_MICROS
    assert version.cap_threshold_micros == CAP_MICROS
    assert claim.comparator is Comparator.BETWEEN
    assert claim.threshold_micros == FLOOR_MICROS
    assert claim.cap_threshold_micros == CAP_MICROS


def test_a_point_claim_has_no_cap_in_its_claim_fields() -> None:
    assert claim_of(base_version()).cap_threshold_micros is None


@pytest.mark.parametrize(
    ("floor_micros", "cap_micros"),
    [(FLOOR_MICROS, None), (None, CAP_MICROS), (None, None)],
    ids=["no-cap", "no-floor", "neither"],
)
def test_between_requires_both_bounds(floor_micros: int | None, cap_micros: int | None) -> None:
    with pytest.raises(
        ValidationError, match="BETWEEN needs both threshold_micros and cap_threshold_micros"
    ):
        bucket(floor_micros, cap_micros)


@pytest.mark.parametrize(
    ("floor_micros", "cap_micros"),
    [(CAP_MICROS, FLOOR_MICROS), (FLOOR_MICROS, FLOOR_MICROS), (0, 0)],
    ids=["floor-above-cap", "floor-equals-cap", "both-zero"],
)
def test_between_requires_the_floor_strictly_below_the_cap(
    floor_micros: int, cap_micros: int
) -> None:
    with pytest.raises(ValidationError, match="below cap_threshold_micros"):
        bucket(floor_micros, cap_micros)


@pytest.mark.parametrize(
    "comparator",
    [Comparator.EQ, Comparator.GE, Comparator.GT, Comparator.LE, Comparator.LT],
    ids=[member.value for member in Comparator if member is not Comparator.BETWEEN],
)
def test_a_cap_is_refused_on_every_non_between_comparator(comparator: Comparator) -> None:
    fields: dict[str, Any] = base_version().model_dump()
    fields.update(comparator=comparator, cap_threshold_micros=CAP_MICROS)

    with pytest.raises(ValidationError, match="only valid for comparator BETWEEN"):
        MarketVersion(**fields)


def test_the_pinned_point_claim_hash_survives_an_explicit_none_cap() -> None:
    fields: dict[str, Any] = {
        "subject": SUBJECT,
        "comparator": Comparator.GE,
        "threshold_micros": 4_500_000,
        "cap_threshold_micros": None,
        "deadline_ms": 1_800_000_000_000,
        "time_basis": "instant",
        "tick_micros": 10_000,
        "outcomes": ("YES", "NO"),
        "rules_normalized": "Resolves YES if the printed value is at least 4.5.",
    }

    assert claim_hash(ClaimFields(**fields)) == PINNED_BASE_CLAIM_HASH


def test_the_cap_is_part_of_a_bucket_claim_hash() -> None:
    base = claim_hash(claim_of(bucket()))

    assert claim_hash(claim_of(bucket(cap_micros=CAP_MICROS + 1_000_000))) != base
    assert claim_of(bucket(cap_micros=CAP_MICROS + 1_000_000)).cap_threshold_micros == (
        CAP_MICROS + 1_000_000
    )


def test_the_floor_is_part_of_a_bucket_claim_hash() -> None:
    base = claim_hash(claim_of(bucket()))

    assert claim_hash(claim_of(bucket(floor_micros=FLOOR_MICROS + 1_000_000))) != base


def test_a_bucket_and_a_point_claim_with_the_same_floor_hash_differently() -> None:
    point = base_version().model_copy(update={"threshold_micros": FLOOR_MICROS})

    assert claim_hash(claim_of(bucket())) != claim_hash(claim_of(point))


def test_the_same_bucket_hashes_the_same_twice_through_its_dump() -> None:
    rebuilt = MarketVersion(**bucket().model_dump())

    assert claim_hash(claim_of(rebuilt)) == claim_hash(claim_of(bucket()))


def test_a_zero_step_is_refused() -> None:
    with pytest.raises(ValidationError, match="step_micros"):
        TickRange(start_micros=0, end_micros=500_000, step_micros=0)


INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1


def test_a_bucket_at_the_signed_64_bit_extremes_passes_contract_validation() -> None:
    version = bucket(floor_micros=INT64_MIN, cap_micros=INT64_MAX)

    assert (version.threshold_micros, version.cap_threshold_micros) == (INT64_MIN, INT64_MAX)


@pytest.mark.parametrize(
    ("floor_micros", "cap_micros", "rejected_fields"),
    [
        (10**20, 10**20 + 1_000_000, ["cap_threshold_micros", "threshold_micros"]),
        (INT64_MAX, 2**63, ["cap_threshold_micros"]),
        (INT64_MIN - 1, 0, ["threshold_micros"]),
    ],
    ids=["both-bounds-above-the-range", "cap-past-max", "floor-below-min"],
)
def test_a_bucket_bound_outside_the_signed_64_bit_range_is_refused(
    floor_micros: int, cap_micros: int, rejected_fields: list[str]
) -> None:
    with pytest.raises(ValidationError) as rejected:
        bucket(floor_micros, cap_micros)

    assert sorted(error["loc"][0] for error in rejected.value.errors()) == rejected_fields


def test_a_point_threshold_past_the_signed_64_bit_maximum_is_refused() -> None:
    fields: dict[str, Any] = base_version().model_dump()
    fields.update(threshold_micros=2**63)

    with pytest.raises(ValidationError) as rejected:
        MarketVersion(**fields)

    assert [error["loc"] for error in rejected.value.errors()] == [("threshold_micros",)]


def version_with_tick(tick_micros: int) -> MarketVersion:
    fields: dict[str, Any] = base_version().model_dump()
    fields.update(tick_micros=tick_micros)
    return MarketVersion(**fields)


def test_a_tick_at_the_signed_64_bit_maximum_passes_contract_validation() -> None:
    version = version_with_tick(INT64_MAX)

    assert version.tick_micros == INT64_MAX


@pytest.mark.parametrize(
    "tick_micros",
    [2**63, 0],
    ids=["past-max", "zero"],
)
def test_a_tick_outside_the_bigint_column_range_is_refused(tick_micros: int) -> None:
    with pytest.raises(ValidationError) as rejected:
        version_with_tick(tick_micros)

    assert [error["loc"] for error in rejected.value.errors()] == [("tick_micros",)]
