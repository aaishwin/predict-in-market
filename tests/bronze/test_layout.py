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


def key(**overrides: object) -> str:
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


def ms(moment: datetime.datetime) -> int:
    return (moment - _EPOCH_MOMENT) // datetime.timedelta(milliseconds=1)


def test_the_key_is_the_documented_layout() -> None:
    assert key() == (
        f"bronze/venue=kalshi/channel=orderbook_delta/dt=2026-03-02/hour=05/epoch=7/"
        f"part-{part_id(SHA)}.parquet"
    )


def test_an_empty_prefix_starts_the_key_at_the_venue_segment() -> None:
    assert key(prefix="").startswith("venue=kalshi/")


def test_a_multi_segment_prefix_is_kept_whole() -> None:
    assert key(prefix="raw/bronze").startswith("raw/bronze/venue=kalshi/")


@pytest.mark.parametrize("prefix", ["/bronze", "bronze/", "bronze//x", "bro..nze", ".."])
def test_a_malformed_prefix_is_refused(prefix: str) -> None:
    with pytest.raises(ValueError):
        key(prefix=prefix)


@pytest.mark.parametrize("name", HOSTILE_NAMES)
def test_a_hostile_name_is_refused_as_venue_and_as_channel(name: str) -> None:
    with pytest.raises(ValueError):
        key(venue=name)
    with pytest.raises(ValueError):
        key(channel=name)


@given(st.text(max_size=80))
def test_no_accepted_name_can_escape_the_prefix(name: str) -> None:
    try:
        built = key(venue=name)
    except ValueError:
        return
    assert built.startswith(f"{PREFIX}/venue=")
    assert "/" not in name
    assert ".." not in name
    assert parse_key(built, prefix=PREFIX).venue == name


@given(st.text(max_size=80))
def test_no_accepted_channel_can_escape_the_prefix(name: str) -> None:
    try:
        built = key(channel=name)
    except ValueError:
        return
    assert built.startswith(f"{PREFIX}/venue=kalshi/channel=")
    assert "/" not in name
    assert parse_key(built, prefix=PREFIX).channel == name


def test_the_error_names_the_value_and_the_rule() -> None:
    with pytest.raises(ValueError) as caught:
        key(venue="../etc")
    message = str(caught.value)
    assert "'../etc'" in message
    assert "[a-z0-9][a-z0-9_-]{0,63}" in message


def test_a_long_hostile_name_is_truncated_in_the_error() -> None:
    with pytest.raises(ValueError) as caught:
        key(venue="A" * 100_000)
    assert len(str(caught.value)) < 500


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
        lambda key: key.replace("/hour=05", ""),
        lambda key: key.replace("/hour=05", "/hour=05/extra=1"),
        lambda key: key.replace("venue=", "venu="),
        lambda key: key.replace("hour=05", "hour=24"),
        lambda key: key.replace("hour=05", "hour=5"),
        lambda key: key.replace("hour=05", "hour=\u0660\u0665"),
        lambda key: key.replace("epoch=7", "epoch=07"),
        lambda key: key.replace("epoch=7", "epoch=-1"),
        lambda key: key.replace("dt=2026-03-02", "dt=2026-02-30"),
        lambda key: key.replace("dt=2026-03-02", "dt=20260302"),
        lambda key: key.replace("part-", "chunk-"),
        lambda key: key.replace(".parquet", ""),
        lambda key: key.replace("venue=kalshi", "venue=Kalshi"),
        lambda key: key.replace("venue=kalshi", "venue=.."),
        lambda key: key.replace("bronze/", "silver/"),
        lambda key: key.replace("bronze/", "bronze/../"),
        lambda key: key + "/",
    ],
)
def test_a_key_off_the_layout_is_refused(mangle: object) -> None:
    built = key()
    with pytest.raises(ValueError):
        parse_key(mangle(built), prefix=PREFIX)  # type: ignore[operator]


def test_a_key_under_a_different_prefix_is_refused() -> None:
    with pytest.raises(ValueError):
        parse_key(key(), prefix="raw")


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


def test_the_last_millisecond_of_the_first_day_is_hour_23() -> None:
    assert dt_hour(86_399_999) == (datetime.date(1970, 1, 1), 23)


def test_the_epoch_itself_is_hour_0() -> None:
    assert dt_hour(0) == (datetime.date(1970, 1, 1), 0)


def test_the_hour_rolls_over_on_the_hour_boundary() -> None:
    assert dt_hour(3_599_999) == (datetime.date(1970, 1, 1), 0)
    assert dt_hour(3_600_000) == (datetime.date(1970, 1, 1), 1)


def test_the_day_rolls_over_across_a_leap_day() -> None:
    last_ms_of_the_28th = ms(
        datetime.datetime(2024, 2, 28, 23, 59, 59, 999_000, tzinfo=datetime.UTC)
    )
    assert dt_hour(last_ms_of_the_28th) == (datetime.date(2024, 2, 28), 23)
    assert dt_hour(last_ms_of_the_28th + 1) == (datetime.date(2024, 2, 29), 0)
    assert dt_hour(last_ms_of_the_28th + 86_400_001) == (datetime.date(2024, 3, 1), 0)


def test_a_value_before_the_epoch_floors_to_the_preceding_hour() -> None:
    assert dt_hour(-1) == (datetime.date(1969, 12, 31), 23)
    assert dt_hour(-86_400_000) == (datetime.date(1969, 12, 31), 0)
    assert dt_hour(-86_400_001) == (datetime.date(1969, 12, 30), 23)


def test_a_value_beyond_the_calendar_is_refused() -> None:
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
