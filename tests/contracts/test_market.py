"""Claim identity: what a version hashes, and what it must not (anchor lines 778-790).

Two behaviours are under test and they pull in opposite directions:

- a routine close must NOT create a new version, or the amendment signal becomes
  noise (anchor line 782: `status`, `active`, `closed`, ... are excluded);
- an edited rule MUST create a new version, or a human-verified pair silently
  becomes a different claim (anchor line 789 and Phase 17's acceptance).

`tests/venues/polymarket/fixtures/gamma_markets_200.json` is the only real
venue capture here, and it is an array of length 1, so the market object is
`[0]`.
"""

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

# The digest of `ClaimFields.from_market_version(base_version(), subject=SUBJECT)`.
# Pinned on purpose: a change to the canonicalisation (key set, separators,
# empty-string handling, tuple-vs-list) must FAIL this test rather than quietly
# produce a different digest under the same `v2:` prefix, which would make every
# stored version row wrong without anything going red.
# Recomputed for v2, which hashes the outcome labels rather than their indices.
PINNED_BASE_CLAIM_HASH = "v2:89c58e6ac91cb4c8332261b4754a49ce9c313b600cd7666223e5eb0601000d00"

HEX64 = re.compile(r"\A[0-9a-f]{64}\Z")


def base_version() -> MarketVersion:
    """One complete `MarketVersion`. Every required field is populated."""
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
    """The single market object in the real v1 capture."""
    payload = json.loads(GAMMA_FIXTURE.read_text())
    assert isinstance(payload, list), f"GET /markets returns an array, got {type(payload)}"
    assert len(payload) == 1, f"this capture holds exactly one market, got {len(payload)}"
    market = payload[0]
    assert isinstance(market, dict)
    return market


# --------------------------------------------------------------------------- #
# Exclusion: the facts that move for reasons that are not a change of claim
# --------------------------------------------------------------------------- #


def test_excluded_facts_do_not_change_the_claim_hash() -> None:
    """A close, a series id and an adjudicator change are not claim amendments.

    Anchor line 782 names `status` and friends as excluded. `series_id` and
    `settlement_authority` are not named there, but `ClaimFields` holds no field
    for them, so they cannot reach the hash either.
    """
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
    """The exclusion above is structural, not an inert hash that ignores everything."""
    original = claim_of(base_version())
    edited = base_version().model_copy(
        update={"rules_primary": "Resolves YES if the printed value is at least 4.6."}
    )

    assert claim_hash(claim_of(edited)) != claim_hash(original)


def test_rules_secondary_is_part_of_the_claim() -> None:
    """CONTRADICTS the brief, which listed `rules_secondary` as an excluded fact.

    `ClaimFields.from_market_version` folds `rules_primary` and `rules_secondary`
    into `rules_normalized`, and the exclusion list at anchor line 782 does not
    name `rules_secondary`: it is rules text, which Phase 17 explicitly versions
    on. So a secondary-rules edit is an amendment, and the hash must move.
    """
    original = claim_of(base_version())
    edited = base_version().model_copy(
        update={"rules_secondary": "Void if the release is delayed past the deadline."}
    )

    assert claim_hash(claim_of(edited)) != claim_hash(original)


# --------------------------------------------------------------------------- #
# Normalisation: whitespace churn must not create a version
# --------------------------------------------------------------------------- #


def test_rules_whitespace_is_collapsed() -> None:
    """Anchor line 789: identical rules re-serialised with different spacing."""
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
    """An empty string is "no rules text", so it must canonicalise like an absence."""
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
    """Collapse-then-canonicalise: a string of spaces is an empty string."""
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


# --------------------------------------------------------------------------- #
# The digest itself
# --------------------------------------------------------------------------- #


def test_claim_hash_is_versioned_and_hex() -> None:
    digest = claim_hash(claim_of(base_version()))

    assert digest.startswith(f"{CLAIM_HASH_VERSION}:")
    # v2 hashes the outcome labels, so a relabelled market cannot keep its digest.
    assert CLAIM_HASH_VERSION == "v2"
    assert HEX64.match(digest.removeprefix(f"{CLAIM_HASH_VERSION}:")), digest


def test_pinned_base_claim_digest() -> None:
    """A fixed claim, a fixed digest. See PINNED_BASE_CLAIM_HASH for why.

    The literal was computed in a separate process, so this also proves the
    digest does not depend on this process's state.
    """
    assert claim_hash(claim_of(base_version())) == PINNED_BASE_CLAIM_HASH


def test_a_version_with_no_outcome_set_cannot_be_projected_to_a_claim() -> None:
    """Fail-late edge: `outcomes` defaults to `()`, so this builds and then raises.

    Construction accepts a version with no outcome set and the failure lands at
    projection time instead, which is one frame later than an adapter would look.
    """
    version = base_version().model_copy(update={"outcomes": ()})

    with pytest.raises(ValidationError, match="outcomes"):
        claim_of(version)


# --------------------------------------------------------------------------- #
# The claim covers the outcome LABELS, not their positions (anchor line 782)
# --------------------------------------------------------------------------- #
# v1 hashed `outcome_indices`, so a venue that relabelled a market (YES/NO to
# Up/Down, or a swap) hashed identically and no amendment was recorded. The claim
# is what a human verified, so the label has to be inside it.


def _version_with(labels: tuple[tuple[int, str], ...]) -> MarketVersion:
    """A full re-construction, not `model_copy`: an update dict skips validation."""
    fields = base_version().model_dump()
    fields["outcomes"] = tuple(Outcome(index=index, label=label) for index, label in labels)
    return MarketVersion(**fields)


def test_swapping_the_outcome_labels_changes_the_claim_hash() -> None:
    """Same indices, different labels, different claim: the v1 collision this closes."""
    canonical = _version_with(((0, "YES"), (1, "NO")))
    swapped = _version_with(((0, "NO"), (1, "YES")))

    assert claim_hash(claim_of(canonical)) != claim_hash(claim_of(swapped))


def test_relabelling_with_unchanged_indices_changes_the_claim_hash() -> None:
    """A venue rename is an amendment even when the outcome count and indices match."""
    before = _version_with(((0, "Yes"), (1, "No")))
    after = _version_with(((0, "Up"), (1, "Down")))

    assert claim_hash(claim_of(before)) != claim_hash(claim_of(after))


def test_the_same_version_hashes_the_same_twice() -> None:
    """Deterministic: the digest is a function of the claim alone, not of call order."""
    version = _version_with(((0, "YES"), (1, "NO")))

    assert claim_hash(claim_of(version)) == claim_hash(claim_of(version))
    assert claim_hash(claim_of(base_version())) == claim_hash(claim_of(base_version()))


def test_the_outcome_arrival_order_does_not_change_the_claim_hash() -> None:
    """Sorted by index: a venue that reorders the array published the same claim."""
    ascending = _version_with(((0, "YES"), (1, "NO")))
    descending = _version_with(((1, "NO"), (0, "YES")))

    assert claim_hash(claim_of(descending)) == claim_hash(claim_of(ascending))


def test_a_duplicate_outcome_index_is_refused() -> None:
    """Two outcomes at one index would hash as a set and silently hide a third label."""
    with pytest.raises(ValidationError, match="outcome index appears more than once"):
        _version_with(((0, "YES"), (0, "NO")))


def test_the_claim_hash_version_is_v2() -> None:
    """The prefix is the version of what is hashed, so it moves with the label change."""
    assert CLAIM_HASH_VERSION == "v2"
    assert claim_hash(claim_of(base_version())).startswith("v2:")


# --------------------------------------------------------------------------- #
# Token ids: v1 `clobTokenIds` (a JSON string) versus v2 `positionIds` (an array)
# --------------------------------------------------------------------------- #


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
    """CONTRADICTS the brief, which expected the real capture to have no `positionIds`.

    The capture is a *v1-era* payload that carries BOTH shapes, which is exactly
    the hazard anchor line 79 records: "both can be populated, presence proves
    nothing". So v2 parsing must return the positionIds pair rather than None,
    and that pair is a different identity from the v1 clobTokenIds pair.
    """
    market = gamma_market()
    assert "positionIds" in market, f"keys: {sorted(market)}"

    pair = parse_token_ids(market, version="v2")
    v1_pair = parse_token_ids(market, version="v1")

    assert pair is not None
    assert pair == tuple(market["positionIds"])
    assert all(re.fullmatch(r"[0-9]+", token_id) for token_id in pair)
    assert pair != v1_pair, "the two versions name different identifiers on this payload"


def test_parse_token_ids_is_none_when_that_version_key_is_absent() -> None:
    """Presence proves nothing, so absence is a state rather than an error."""
    v1_only = {"clobTokenIds": json.dumps(["111", "222"])}
    v2_only = {"positionIds": ["111", "222"]}

    assert parse_token_ids(v1_only, version="v2") is None
    assert parse_token_ids(v2_only, version="v1") is None


def test_malformed_v1_payload_raises_value_error() -> None:
    """One id is not two ids: a parser bug or a venue change, never a silent None."""
    with pytest.raises(ValueError, match="clobTokenIds"):
        parse_token_ids({"clobTokenIds": '["only-one"]'}, version="v1")


def test_v1_and_v2_forms_yield_the_same_pair() -> None:
    """The doc-derived v2 fixture must resolve to the real capture's ids."""
    v1_pair = parse_token_ids(gamma_market(), version="v1")
    v2_payload = json.loads(V2_FIXTURE.read_text())

    assert v1_pair is not None
    assert parse_token_ids(v2_payload, version="v2") == v1_pair


def test_v2_fixture_was_derived_not_hand_written() -> None:
    """The fixture names its provenance and carries no invented ids."""
    v2_payload = json.loads(V2_FIXTURE.read_text())
    provenance = v2_payload["provenance"]

    assert provenance["kind"] == "doc-derived"
    assert provenance["anchor_line"] == 79
    assert sorted(v2_payload) == ["positionIds", "provenance"]


# --------------------------------------------------------------------------- #
# The piecewise tick: bands keyed on price, not on market (P6-D3)
# --------------------------------------------------------------------------- #
# One scalar resolved from the best bid validates a 0.905 ask against the tick
# chosen for a 0.04 bid. These constants are the shipped Kalshi shape: 1 cent
# below 0.50, a tenth of a cent above it.

COARSE = TickRange(start_micros=0, end_micros=500_000, step_micros=10_000)
FINE = TickRange(start_micros=500_000, end_micros=1_000_000, step_micros=1_000)


def _banded(*ranges: TickRange, **overrides: Any) -> MarketVersion:
    """A full re-construction, so the tick validator actually runs."""
    fields: dict[str, Any] = base_version().model_dump()
    fields["tick_ranges"] = ranges
    # The conservative scalar: the finest step any band carries.
    fields["tick_micros"] = min(band.step_micros for band in ranges) if ranges else 10_000
    fields.update(overrides)
    return MarketVersion(**fields)


def two_band_version() -> MarketVersion:
    return _banded(COARSE, FINE)


def test_tick_at_disagrees_with_the_scalar_for_the_same_version() -> None:
    """The case the bands exist for: the scalar is right for one price and wrong for another."""
    version = two_band_version()

    assert version.tick_micros == 1_000, "the scalar is the finest step, never the coarse one"
    assert version.tick_at(40_000) == 10_000
    assert version.tick_at(905_000) == 1_000
    # A scalar-only answer would have validated a 0.04 price on a 0.0001 grid.
    assert version.tick_at(40_000) != version.tick_micros


def test_a_shared_boundary_belongs_to_the_upper_band() -> None:
    """Bands are half-open `[start, end)`, so 0.50 is priced on the fine grid."""
    version = two_band_version()

    assert version.tick_at(500_000) == 1_000
    assert version.tick_at(499_999) == 10_000


def test_the_top_of_the_price_domain_is_inside_the_topmost_band() -> None:
    """1.000000 is a legal price and an exclusive upper bound would refuse it."""
    version = two_band_version()

    tick = version.tick_at(1_000_000)

    assert not isinstance(tick, Refusal), tick
    assert tick == 1_000


def test_no_bands_means_the_scalar_is_the_answer() -> None:
    """Polymarket, and every market before Kalshi, keeps one scalar tick (P6-D3)."""
    version = _banded()
    assert version.tick_ranges == ()

    for price in (0, 40_000, 500_000, 1_000_000):
        assert version.tick_at(price) == version.tick_micros == 10_000


def test_a_price_in_a_gap_is_refused_rather_than_guessed() -> None:
    """No band holds it, so the answer is a `Refusal` and never the scalar."""
    version = _banded(
        TickRange(start_micros=0, end_micros=300_000, step_micros=10_000),
        TickRange(start_micros=700_000, end_micros=1_000_000, step_micros=1_000),
    )

    tick = version.tick_at(500_000)

    assert isinstance(tick, Refusal), tick
    assert tick.reason is ReasonCode.TICK_UNKNOWN
    assert "500000" in tick.detail, tick.detail
    assert "[0, 300000)" in tick.detail and "[700000, 1000000)" in tick.detail, tick.detail


def test_a_scalar_the_bands_contradict_is_refused() -> None:
    """A scalar above `min(step)` would price a fine band on a coarse grid."""
    with pytest.raises(ValidationError) as refusal:
        _banded(COARSE, FINE, tick_micros=10_000)

    message = str(refusal.value)
    assert "10000" in message and "1000" in message, message
    assert "smallest band step" in message, message


def test_overlapping_bands_are_refused() -> None:
    """Two steps over one price is ambiguous, and silently picking one is a wrong number."""
    with pytest.raises(ValidationError, match="tick_ranges overlap"):
        _banded(
            TickRange(start_micros=0, end_micros=500_000, step_micros=10_000),
            TickRange(start_micros=400_000, end_micros=1_000_000, step_micros=1_000),
        )


def test_out_of_order_bands_are_refused_rather_than_sorted() -> None:
    """Sorting would make `tick_at`'s inclusive-top rule depend on input order."""
    with pytest.raises(ValidationError, match="tick_ranges must be ascending"):
        _banded(FINE, COARSE)


def test_the_raw_venue_status_round_trips_and_stays_out_of_the_claim() -> None:
    """P6-D5 keeps the string, P6-D4 keeps it out of the hash."""
    version = _banded(COARSE, FINE, venue_status_raw="disputed")
    rebuilt = MarketVersion(**version.model_dump())

    assert rebuilt.venue_status_raw == "disputed"
    # Same claim, only the status string differs.
    assert claim_hash(claim_of(rebuilt)) == claim_hash(claim_of(_banded(COARSE, FINE)))
    # The bands are excluded for the same reason: a reshuffle that leaves
    # `min(step)` alone is invisible, which is the debt P6-D4 accepts.
    assert claim_hash(claim_of(rebuilt)) == claim_hash(claim_of(_banded(tick_micros=1_000)))


def test_a_band_of_zero_width_is_refused() -> None:
    """`[500000, 500000)` names no price, so a parser produced it, not the venue."""
    with pytest.raises(ValidationError, match="is empty"):
        TickRange(start_micros=500_000, end_micros=500_000, step_micros=10_000)


def test_a_zero_step_is_refused() -> None:
    with pytest.raises(ValidationError, match="step_micros"):
        TickRange(start_micros=0, end_micros=500_000, step_micros=0)
