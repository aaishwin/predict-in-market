import json
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from pme.bronze.segment import (
    BRONZE_SCHEMA,
    RawFrame,
    Segment,
    frames_to_frame,
    is_plausible_ts_recv_ms,
    partition_of,
    segment_row,
    segment_ts_bounds,
    sidecar_from_json,
    sidecar_json,
    split_by_partition,
)

EXPECTED_SCHEMA = [
    ("market_id", pl.String()),
    ("ts_recv_ms", pl.Int64()),
    ("ts_exchange_ms", pl.Int64()),
    ("conn_epoch", pl.Int64()),
    ("seq", pl.Int64()),
    ("clock_value", pl.String()),
    ("payload", pl.Binary()),
]

SHA256 = "ab" * 32


def frame(
    market_id: str = "m1",
    ts_recv_ms: int = 1_700_000_000_000,
    ts_exchange_ms: int | None = None,
    payload: bytes = b'{"a":1}',
    *,
    conn_epoch: int = 3,
    seq: int | None = 7,
    clock_value: str = "1700000000123-0",
) -> RawFrame:
    return RawFrame(
        market_id=market_id,
        ts_recv_ms=ts_recv_ms,
        ts_exchange_ms=ts_exchange_ms,
        conn_epoch=conn_epoch,
        seq=seq,
        clock_value=clock_value,
        payload=payload,
    )


def segment(**overrides: Any) -> Segment:
    fields: dict[str, Any] = {
        "venue": "kalshi",
        "channel": "book",
        "dt": date(2026, 12, 1),
        "hour": 9,
        "epoch": 4,
        "sha256": SHA256,
        "object_key": (
            "bronze/venue=kalshi/channel=book/dt=2026-12-01/hour=09/epoch=4/part-x.parquet"
        ),
        "byte_size": 4096,
        "row_count": 12,
        "first_ts_ms": 1_700_000_000_000,
        "last_ts_ms": 1_700_000_005_000,
    }
    fields.update(overrides)
    return Segment(**fields)


def test_bronze_schema_order_and_dtypes_are_pinned() -> None:
    assert list(pl.Schema(BRONZE_SCHEMA).items()) == EXPECTED_SCHEMA


def test_frames_to_frame_builds_the_declared_schema() -> None:
    frame_ = frames_to_frame([frame()])
    assert [(name, dtype) for name, dtype in frame_.schema.items()] == EXPECTED_SCHEMA


def test_parquet_round_trip_preserves_order_dtypes_and_payload_bytes(tmp_path: Path) -> None:
    big = b"\x00\x01" * 600_000
    payloads = [b"", b"\x00\x00\x00", b'{"a":1}', big]
    frames = [
        frame(market_id=f"m{index}", ts_recv_ms=index, payload=payload)
        for index, payload in enumerate(payloads)
    ]
    written = frames_to_frame(frames)
    path = tmp_path / "part.parquet"
    written.write_parquet(path)

    read = pl.read_parquet(path)
    assert [(name, dtype) for name, dtype in read.schema.items()] == EXPECTED_SCHEMA
    assert read["payload"].to_list() == payloads
    assert len(read["payload"].to_list()[3]) == len(big) > 1 << 20


def test_sort_is_by_market_id_then_ts_recv_ms() -> None:
    frames = [
        frame(market_id="b", ts_recv_ms=30),
        frame(market_id="a", ts_recv_ms=20),
        frame(market_id="a", ts_recv_ms=10),
    ]
    ordered = frames_to_frame(frames)
    assert ordered["market_id"].to_list() == ["a", "a", "b"]
    assert ordered["ts_recv_ms"].to_list() == [10, 20, 30]


def test_sort_is_stable_for_equal_keys() -> None:
    frames = [
        frame(ts_recv_ms=5, payload=b"first", seq=1),
        frame(ts_recv_ms=5, payload=b"second", seq=2),
    ]
    assert frames_to_frame(frames)["payload"].to_list() == [b"first", b"second"]


def test_sort_ignores_ts_exchange_ms_including_none() -> None:
    with_none = frames_to_frame(
        [
            frame(market_id="a", ts_recv_ms=1, ts_exchange_ms=None),
            frame(market_id="b", ts_recv_ms=2, ts_exchange_ms=9_999),
            frame(market_id="c", ts_recv_ms=3, ts_exchange_ms=1),
        ]
    )
    with_values = frames_to_frame(
        [
            frame(market_id="a", ts_recv_ms=1, ts_exchange_ms=1),
            frame(market_id="b", ts_recv_ms=2, ts_exchange_ms=2),
            frame(market_id="c", ts_recv_ms=3, ts_exchange_ms=3),
        ]
    )
    assert with_none["market_id"].to_list() == with_values["market_id"].to_list() == ["a", "b", "c"]
    assert with_none["ts_recv_ms"].to_list() == [1, 2, 3]


def test_empty_input_is_an_empty_frame_with_the_schema() -> None:
    empty = frames_to_frame([])
    assert empty.height == 0
    assert [(name, dtype) for name, dtype in empty.schema.items()] == EXPECTED_SCHEMA
    assert segment_ts_bounds([]) == (None, None)


def test_bounds_come_from_ts_recv_ms_not_ts_exchange_ms() -> None:
    frames = [
        frame(ts_recv_ms=10, ts_exchange_ms=3000),
        frame(ts_recv_ms=30, ts_exchange_ms=1000),
        frame(ts_recv_ms=20, ts_exchange_ms=None),
    ]
    assert segment_ts_bounds(frames) == (10, 30)


def test_bounds_of_one_frame_are_its_ts_recv_ms() -> None:
    assert segment_ts_bounds([frame(ts_recv_ms=42, ts_exchange_ms=None)]) == (42, 42)


def test_plausible_ts_recv_ms_is_24h_either_side() -> None:
    now_s = 1_700_000_000.0
    now_ms = 1_700_000_000_000
    day_ms = 86_400_000
    assert is_plausible_ts_recv_ms(now_ms, now_s)
    assert is_plausible_ts_recv_ms(now_ms + day_ms, now_s)
    assert is_plausible_ts_recv_ms(now_ms - day_ms, now_s)
    assert not is_plausible_ts_recv_ms(now_ms + day_ms + 1, now_s)
    assert not is_plausible_ts_recv_ms(now_ms - day_ms - 1, now_s)
    assert not is_plausible_ts_recv_ms(int(now_s * 1_000_000), now_s)


@pytest.mark.parametrize("payload", [b"", b"\x00", "text", bytearray(b"x"), memoryview(b"x")])
def test_payload_must_be_bytes(payload: object) -> None:
    if isinstance(payload, bytes):
        assert frame(payload=payload).payload == payload
        return
    with pytest.raises(TypeError, match="payload must be bytes"):
        RawFrame(
            market_id="m1",
            ts_recv_ms=1,
            ts_exchange_ms=None,
            conn_epoch=1,
            seq=None,
            clock_value="",
            payload=payload,  # type: ignore[arg-type]
        )


def test_raw_frame_rejects_bool_and_bad_fields() -> None:
    with pytest.raises(TypeError, match="ts_recv_ms must be int"):
        RawFrame(
            market_id="m1",
            ts_recv_ms=True,
            ts_exchange_ms=None,
            conn_epoch=1,
            seq=None,
            clock_value="",
            payload=b"",
        )
    with pytest.raises(ValueError, match="ts_recv_ms must be non-negative"):
        frame(ts_recv_ms=-1)
    with pytest.raises(ValueError, match="market_id must be a non-empty str"):
        frame(market_id="")
    with pytest.raises(TypeError, match="clock_value must be str"):
        RawFrame(
            market_id="m1",
            ts_recv_ms=1,
            ts_exchange_ms=None,
            conn_epoch=1,
            seq=None,
            clock_value=None,  # type: ignore[arg-type]
            payload=b"",
        )


def test_segment_row_is_exactly_the_raw_segment_columns() -> None:
    row = segment_row(segment())
    assert list(row) == [
        "dt",
        "venue",
        "channel",
        "sha256",
        "object_key",
        "byte_size",
        "row_count",
        "first_ts_ms",
        "last_ts_ms",
    ]
    assert row["dt"] == date(2026, 12, 1)
    assert isinstance(row["dt"], date)
    assert row["first_ts_ms"] == 1_700_000_000_000
    assert row["last_ts_ms"] == 1_700_000_005_000


def test_segment_row_allows_null_bounds() -> None:
    row = segment_row(segment(first_ts_ms=None, last_ts_ms=None, row_count=0))
    assert row["first_ts_ms"] is None
    assert row["last_ts_ms"] is None


def test_sidecar_json_is_canonical_and_round_trips() -> None:
    text = sidecar_json(segment())
    assert text == sidecar_json(segment())
    assert " " not in text
    assert text == (
        '{"byte_size":4096,"channel":"book","dt":"2026-12-01","epoch":4,'
        '"first_ts_ms":1700000000000,"hour":9,'
        '"last_ts_ms":1700000005000,"object_key":'
        '"bronze/venue=kalshi/channel=book/dt=2026-12-01/hour=09/epoch=4/part-x.parquet",'
        f'"row_count":12,"sha256":"{SHA256}","venue":"kalshi"}}'
    )
    assert sidecar_from_json(text) == segment()


def test_sidecar_round_trips_null_bounds() -> None:
    empty = segment(first_ts_ms=None, last_ts_ms=None, row_count=0)
    assert sidecar_from_json(sidecar_json(empty)) == empty


def mutated(**changes: object) -> str:
    payload = json.loads(sidecar_json(segment()))
    for key, value in changes.items():
        if value is _REMOVE:
            del payload[key]
        else:
            payload[key] = value
    return json.dumps(payload)


class _Remove:
    pass


_REMOVE = _Remove()


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("not json", "not JSON"),
        ("[]", "must be a JSON object"),
        (mutated(venue=_REMOVE), "missing=\\['venue'\\]"),
        (mutated(extra=1), "unknown=\\['extra'\\]"),
        (mutated(venue=""), "venue must be a non-empty string"),
        (mutated(dt="2026-02-30"), "dt is not an ISO date"),
        (mutated(dt="not-a-date"), "dt is not an ISO date"),
        (mutated(dt=20261201), "dt must be a non-empty string"),
        (mutated(hour=24), "hour must be <= 23"),
        (mutated(hour=-1), "hour must be >= 0"),
        (mutated(hour="9"), "hour must be an integer"),
        (mutated(hour=True), "hour must be an integer"),
        (mutated(epoch=-1), "epoch must be >= 0"),
        (mutated(byte_size=-1), "byte_size must be >= 0"),
        (mutated(row_count="12"), "row_count must be an integer"),
        (mutated(first_ts_ms="1"), "first_ts_ms must be an integer"),
        (mutated(sha256=SHA256.upper()), "sha256 must be 64 lowercase hex"),
        (mutated(sha256="ab" * 31), "sha256 must be 64 lowercase hex"),
        (mutated(sha256="zz" * 32), "sha256 must be 64 lowercase hex"),
        (mutated(sha256=None), "sha256 must be a non-empty string"),
        (mutated(object_key=""), "object_key must be a non-empty string"),
    ],
)
def test_sidecar_from_json_rejects_malformed(text: str, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        sidecar_from_json(text)


DAY_START_MS = 1_700_000_000_000 - (22 * 3_600_000 + 13 * 60_000 + 20_000)


def test_partition_of_a_frame_is_its_day_hour_and_connection_epoch() -> None:
    assert partition_of(frame()) == (date(2023, 11, 14), 22, 3)


def test_partition_of_splits_on_the_hour_and_the_day_boundary() -> None:
    assert partition_of(frame(ts_recv_ms=DAY_START_MS)) == (date(2023, 11, 14), 0, 3)
    assert partition_of(frame(ts_recv_ms=DAY_START_MS + 22 * 3_600_000 + 3_599_999)) == (
        date(2023, 11, 14),
        22,
        3,
    )
    assert partition_of(frame(ts_recv_ms=DAY_START_MS + 23 * 3_600_000)) == (
        date(2023, 11, 14),
        23,
        3,
    )
    assert partition_of(frame(ts_recv_ms=DAY_START_MS + 86_400_000)) == (
        date(2023, 11, 15),
        0,
        3,
    )


def test_partition_of_includes_the_connection_epoch() -> None:
    assert partition_of(frame(conn_epoch=1)) != partition_of(frame(conn_epoch=2))


def test_split_by_partition_of_an_empty_sequence_is_empty() -> None:
    assert split_by_partition([]) == []


def test_split_by_partition_keeps_a_single_frame_in_one_run() -> None:
    item = frame()

    assert split_by_partition([item]) == [[item]]


def test_split_by_partition_merges_consecutive_frames_of_one_partition() -> None:
    first = frame(market_id="a")
    second = frame(market_id="b", ts_recv_ms=1_700_000_000_001)

    assert split_by_partition([first, second]) == [[first, second]]


def test_split_by_partition_keeps_non_consecutive_frames_of_one_partition_separate() -> None:
    first = frame(market_id="a")
    other = frame(market_id="o", conn_epoch=4)
    last = frame(market_id="c", ts_recv_ms=1_700_000_000_002)
    assert partition_of(first) == partition_of(last)

    runs = split_by_partition([first, other, last])

    assert runs == [[first], [other], [last]]


def test_split_by_partition_splits_on_a_day_boundary_and_an_epoch_change() -> None:
    base = frame(market_id="a", conn_epoch=1)
    midnight = frame(market_id="b", ts_recv_ms=DAY_START_MS + 86_400_000, conn_epoch=1)
    after_epoch = frame(market_id="c", ts_recv_ms=DAY_START_MS + 86_400_001, conn_epoch=2)

    runs = split_by_partition([base, midnight, after_epoch])

    assert [[item.market_id for item in run] for run in runs] == [["a"], ["b"], ["c"]]
    assert all(len(run) == 1 for run in runs)
