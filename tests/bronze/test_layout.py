"""The bronze key layout (plan Task 5): hostile names, the round trip, and UTC arithmetic.

Three things are load-bearing here and each has its own section:

* a venue or channel name is a **path segment**, so the test is that a hostile one is
  refused outright — never sanitised into something that would write one venue's bytes
  under another venue's prefix;
* `parse_key(object_key(...))` is the **oracle** for the layout: a writer whose reader
  cannot recover its inputs cannot be replayed;
* `dt_hour` is **UTC by construction**, so it must agree with `datetime` in UTC for every
  input and must not move when the process timezone does.

Nothing here imports `pme.store` or needs a database: the module under test is pure.
"""

import datetime
import os
import re
import time
import uuid

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pme.bronze.layout import ParsedKey, dt_hour, object_key, parse_key, part_id

PREFIX = "bronze"
SHA = "9f2c" * 16
DT = datetime.date(2026, 3, 2)
EPOCH = 7
_EPOCH_MOMENT = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)

# Every shape the plan names, plus the neighbours a sanitizer would happily accept:
# a backslash, a newline, a space, a leading separator and an uppercase spelling.
HOSTILE_NAMES = [
    "..",
    "../x",
    "/",
    "a/b",
    "%2f",
    "%2F..%2f",
    "",
    "a" * 300,
    "\x00",
    "a\x00b",
    "KALSHI",
    "Orderbook_Delta",
    "-lead",
    "_lead",
    "a b",
    "a\\b",
    "a\nb",
    "a.b",
    ".",
    "a" * 65,
]


def _key(**overrides: object) -> str:
    """A valid key, with the named arguments replaced."""
    kwargs: dict[str, object] = {
        "prefix": PREFIX,
        "venue": "kalshi",
        "channel": "orderbook_delta",
        "dt": DT,
        "hour": 5,
        "epoch": EPOCH,
        "sha256_hex": SHA,
    }
    kwargs.update(overrides)
    return object_key(**kwargs)  # type: ignore[arg-type]


def _ms(moment: datetime.datetime) -> int:
    """Whole epoch milliseconds of an aware UTC moment."""
    return (moment - _EPOCH_MOMENT) // datetime.timedelta(milliseconds=1)


# --- the layout string itself ----------------------------------------------------------


def test_the_key_is_the_documented_layout() -> None:
    assert _key() == (
        f"bronze/venue=kalshi/channel=orderbook_delta/dt=2026-03-02/hour=05/epoch=7/"
        f"part-{part_id(SHA)}.parquet"
    )


def test_an_empty_prefix_starts_the_key_at_the_venue_segment() -> None:
    assert _key(prefix="").startswith("venue=kalshi/")


def test_a_multi_segment_prefix_is_kept_whole() -> None:
    assert _key(prefix="raw/bronze").startswith("raw/bronze/venue=kalshi/")


@pytest.mark.parametrize("prefix", ["/bronze", "bronze/", "bronze//x", "bro..nze", ".."])
def test_a_malformed_prefix_is_refused(prefix: str) -> None:
    with pytest.raises(ValueError):
        _key(prefix=prefix)


# --- hostile names: the path-traversal boundary ----------------------------------------


@pytest.mark.parametrize("name", HOSTILE_NAMES)
def test_a_hostile_name_is_refused_as_venue_and_as_channel(name: str) -> None:
    """Never sanitised: `../x` must not become `x`, or the key escapes the prefix."""
    with pytest.raises(ValueError):
        _key(venue=name)
    with pytest.raises(ValueError):
        _key(channel=name)


@given(st.text(max_size=80))
def test_no_accepted_name_can_escape_the_prefix(name: str) -> None:
    """Over arbitrary text: either a refusal, or a name that is one whole segment."""
    try:
        key = _key(venue=name)
    except ValueError:
        return
    assert key.startswith(f"{PREFIX}/venue=")
    assert "/" not in name
    assert ".." not in name
    assert parse_key(key, prefix=PREFIX).venue == name


@given(st.text(max_size=80))
def test_no_accepted_channel_can_escape_the_prefix(name: str) -> None:
    try:
        key = _key(channel=name)
    except ValueError:
        return
    assert key.startswith(f"{PREFIX}/venue=kalshi/channel=")
    assert "/" not in name
    assert parse_key(key, prefix=PREFIX).channel == name


def test_the_error_names_the_value_and_the_rule() -> None:
    with pytest.raises(ValueError) as caught:
        _key(venue="../etc")
    message = str(caught.value)
    assert "'../etc'" in message
    assert "[a-z0-9][a-z0-9_-]{0,63}" in message


def test_a_long_hostile_name_is_truncated_in_the_error() -> None:
    """A 1 MB name must not become a 1 MB log line."""
    with pytest.raises(ValueError) as caught:
        _key(venue="A" * 100_000)
    assert len(str(caught.value)) < 500


# --- the round trip --------------------------------------------------------------------

_NAMES = st.builds(
    lambda first, rest: first + rest,
    st.sampled_from("abcdefghijklmnopqrstuvwxyz0123456789"),
    st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789_-", max_size=11),
)
_HEX = st.text(alphabet="0123456789abcdef", min_size=64, max_size=64)


@given(
    venue=_NAMES,
    channel=_NAMES,
    hour=st.integers(min_value=0, max_value=23),
    epoch=st.integers(min_value=0, max_value=2**40),
    sha256_hex=_HEX,
    days=st.integers(min_value=-20_000, max_value=20_000),
    prefix=st.sampled_from(["", PREFIX, "raw/bronze"]),
)
def test_the_key_round_trips(
    venue: str,
    channel: str,
    hour: int,
    epoch: int,
    sha256_hex: str,
    days: int,
    prefix: str,
) -> None:
    dt = datetime.date(1970, 1, 1) + datetime.timedelta(days=days)
    key = object_key(
        prefix=prefix,
        venue=venue,
        channel=channel,
        dt=dt,
        hour=hour,
        epoch=epoch,
        sha256_hex=sha256_hex,
    )
    assert parse_key(key, prefix=prefix) == ParsedKey(
        venue=venue,
        channel=channel,
        dt=dt,
        hour=hour,
        epoch=epoch,
        part=part_id(sha256_hex),
    )


@pytest.mark.parametrize(
    "mangle",
    [
        lambda key: key.replace("/hour=05", ""),  # missing segment
        lambda key: key.replace("/hour=05", "/hour=05/extra=1"),  # extra segment
        lambda key: key.replace("venue=", "venu="),  # wrong literal tag
        lambda key: key.replace("hour=05", "hour=24"),  # hour out of range
        lambda key: key.replace("hour=05", "hour=5"),  # hour not two digits
        # Escaped, not literal: an Arabic-Indic zero and five are `\d` but not `[0-9]`.
        lambda key: key.replace("hour=05", "hour=\u0660\u0665"),
        lambda key: key.replace("epoch=7", "epoch=07"),  # non-canonical epoch
        lambda key: key.replace("epoch=7", "epoch=-1"),  # negative epoch
        lambda key: key.replace("dt=2026-03-02", "dt=2026-02-30"),  # impossible day
        lambda key: key.replace("dt=2026-03-02", "dt=20260302"),  # basic ISO form
        lambda key: key.replace("part-", "chunk-"),  # wrong part prefix
        lambda key: key.replace(".parquet", ""),  # wrong part suffix
        lambda key: key.replace("venue=kalshi", "venue=Kalshi"),  # uppercase name
        lambda key: key.replace("venue=kalshi", "venue=.."),  # traversal
        lambda key: key.replace("bronze/", "silver/"),  # wrong prefix
        lambda key: key.replace("bronze/", "bronze/../"),  # prefix escape
        lambda key: key + "/",  # trailing empty segment
    ],
)
def test_a_key_off_the_layout_is_refused(mangle: object) -> None:
    key = _key()
    with pytest.raises(ValueError):
        parse_key(mangle(key), prefix=PREFIX)  # type: ignore[operator]


def test_a_key_under_a_different_prefix_is_refused() -> None:
    with pytest.raises(ValueError):
        parse_key(_key(), prefix="raw")


# --- part_id ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad",
    ["", "a" * 63, "a" * 65, "A" * 64, "zz" * 32, "9f2c" * 15 + "9f2", "9f2c" * 16 + "\n"],
)
def test_a_non_sha256_digest_is_refused(bad: str) -> None:
    with pytest.raises(ValueError):
        part_id(bad)


@given(st.text(max_size=70))
def test_part_id_accepts_exactly_64_lowercase_hex(text: str) -> None:
    if re.fullmatch(r"[0-9a-f]{64}", text):
        assert part_id(text) == str(uuid.uuid5(uuid.NAMESPACE_OID, text))
    else:
        with pytest.raises(ValueError):
            part_id(text)


def test_part_id_is_stable_and_distinct() -> None:
    assert part_id(SHA) == part_id(SHA)
    assert part_id(SHA) != part_id("0" * 64)


# --- dt_hour ---------------------------------------------------------------------------


def test_the_last_millisecond_of_the_first_day_is_hour_23() -> None:
    assert dt_hour(86_399_999) == (datetime.date(1970, 1, 1), 23)


def test_the_epoch_itself_is_hour_0() -> None:
    assert dt_hour(0) == (datetime.date(1970, 1, 1), 0)


def test_the_hour_rolls_over_on_the_hour_boundary() -> None:
    assert dt_hour(3_599_999) == (datetime.date(1970, 1, 1), 0)
    assert dt_hour(3_600_000) == (datetime.date(1970, 1, 1), 1)


def test_the_day_rolls_over_across_a_leap_day() -> None:
    last_ms_of_the_28th = _ms(
        datetime.datetime(2024, 2, 28, 23, 59, 59, 999_000, tzinfo=datetime.UTC)
    )
    assert dt_hour(last_ms_of_the_28th) == (datetime.date(2024, 2, 28), 23)
    assert dt_hour(last_ms_of_the_28th + 1) == (datetime.date(2024, 2, 29), 0)
    assert dt_hour(last_ms_of_the_28th + 86_400_001) == (datetime.date(2024, 3, 1), 0)


def test_a_value_before_the_epoch_floors_to_the_preceding_hour() -> None:
    """The documented rule: floor, never wrap to a negative or a future hour."""
    assert dt_hour(-1) == (datetime.date(1969, 12, 31), 23)
    assert dt_hour(-86_400_000) == (datetime.date(1969, 12, 31), 0)
    assert dt_hour(-86_400_001) == (datetime.date(1969, 12, 30), 23)


def test_a_value_beyond_the_calendar_is_refused() -> None:
    """A microseconds/milliseconds confusion lands in year 55,000: no partition exists."""
    with pytest.raises(ValueError):
        dt_hour(1_700_000_000_000_000)
    with pytest.raises(ValueError):
        dt_hour(-100_000_000_000_000)


@pytest.mark.parametrize(
    "ts",
    [0, 1, -1, 1_700_000_000_000, 1_709_164_800_000, 1_582_934_400_000, -2_208_988_800_000],
)
def test_dt_hour_agrees_with_datetime_in_utc(ts: int) -> None:
    moment = datetime.datetime.fromtimestamp(ts / 1000, datetime.UTC)
    assert dt_hour(ts) == (moment.date(), moment.hour)


def test_dt_hour_does_not_read_the_process_timezone() -> None:
    if not hasattr(time, "tzset"):
        pytest.skip("this platform has no tzset")
    sample = [0, 1, 86_399_999, 1_700_000_000_000, -1]
    before = [dt_hour(ts) for ts in sample]
    original = os.environ.get("TZ")
    try:
        os.environ["TZ"] = "Pacific/Kiritimati"
        time.tzset()
        assert [dt_hour(ts) for ts in sample] == before
        os.environ["TZ"] = "America/Adak"
        time.tzset()
        assert [dt_hour(ts) for ts in sample] == before
    finally:
        if original is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = original
        time.tzset()
