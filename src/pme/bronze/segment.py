import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields
from datetime import date
from typing import Any, Final

import more_itertools
import polars as pl

from pme.bronze.layout import dt_hour

_MS_PER_DAY: Final = 86_400_000
_HEX_DIGITS: Final = frozenset("0123456789abcdef")
_FRAME_OVERHEAD_BYTES: Final = 128

BRONZE_SCHEMA: Final[dict[str, type[pl.DataType]]] = {
    "market_id": pl.Utf8,
    "ts_recv_ms": pl.Int64,
    "ts_exchange_ms": pl.Int64,
    "conn_epoch": pl.Int64,
    "seq": pl.Int64,
    "clock_value": pl.Utf8,
    "payload": pl.Binary,
}


def check_int(value: object, field: str, minimum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be int, got {type(value).__name__}")
    if minimum is not None and value < minimum:
        raise ValueError(f"{field} must be non-negative, got {value}")
    return value


@dataclass(frozen=True)
class RawFrame:
    market_id: str
    ts_recv_ms: int  # When this process received it. The sort key and the `dt` key.
    ts_exchange_ms: int | None  # The venue's clock. `None` when the venue sends no timestamp.
    conn_epoch: int  # Connection generation, monotone per process.
    seq: int | None  # The venue sequence number, when it has one.
    clock_value: str  # The venue's own clock/sequence string, verbatim.
    payload: bytes

    def __post_init__(self) -> None:
        if not isinstance(self.market_id, str) or not self.market_id:
            raise ValueError("market_id must be a non-empty str")
        check_int(self.ts_recv_ms, "ts_recv_ms", 0)
        if self.ts_exchange_ms is not None:
            check_int(self.ts_exchange_ms, "ts_exchange_ms")
        check_int(self.conn_epoch, "conn_epoch", 0)
        if self.seq is not None:
            check_int(self.seq, "seq")
        if not isinstance(self.clock_value, str):
            raise TypeError(f"clock_value must be str, got {type(self.clock_value).__name__}")
        if not isinstance(self.payload, bytes):
            raise TypeError(
                f"payload must be bytes, got {type(self.payload).__name__}; "
                "copy the buffer before constructing the frame"
            )


@dataclass(frozen=True)
class Segment:
    venue: str
    channel: str
    dt: date
    hour: int
    epoch: int
    sha256: str
    object_key: str
    byte_size: int
    row_count: int
    first_ts_ms: int | None
    last_ts_ms: int | None


def frame_bytes(frame: RawFrame) -> int:
    return (
        len(frame.payload) + len(frame.market_id) + len(frame.clock_value) + _FRAME_OVERHEAD_BYTES
    )


def partition_of(frame: RawFrame) -> tuple[date, int, int]:
    dt, hour = dt_hour(frame.ts_recv_ms)
    return (dt, hour, frame.conn_epoch)


def split_by_partition(frames: Sequence[RawFrame]) -> list[list[RawFrame]]:
    runs = more_itertools.split_when(
        frames, lambda left, right: partition_of(left) != partition_of(right)
    )
    return [list(run) for run in runs]


@dataclass
class Run:
    partition: tuple[date, int, int]
    frames: list[RawFrame] = field(default_factory=list)
    nbytes: int = 0


def frames_to_frame(frames: Sequence[RawFrame]) -> pl.DataFrame:
    frame = pl.DataFrame(
        {name: [getattr(item, name) for item in frames] for name in BRONZE_SCHEMA},
        schema=BRONZE_SCHEMA,
    )
    return frame.sort(["market_id", "ts_recv_ms"], nulls_last=True, maintain_order=True)


def segment_ts_bounds(frames: Sequence[RawFrame]) -> tuple[int | None, int | None]:
    if not frames:
        return (None, None)
    ts_recv_ms = [item.ts_recv_ms for item in frames]
    return (min(ts_recv_ms), max(ts_recv_ms))


def is_plausible_ts_recv_ms(ts_recv_ms: int, now_s: float) -> bool:
    return abs(ts_recv_ms - now_s * 1000.0) <= _MS_PER_DAY


_SIDECAR_KEYS: Final = frozenset(member.name for member in fields(Segment))


def sidecar_json(segment: Segment) -> str:
    return json.dumps(
        {**asdict(segment), "dt": segment.dt.isoformat()},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def str_field(payload: Mapping[str, Any], key: str) -> str:
    value = payload[key]
    if not isinstance(value, str) or not value:
        raise ValueError(f"sidecar {key} must be a non-empty string, got {value!r}")
    return value


def int_field(
    payload: Mapping[str, Any], key: str, *, minimum: int | None = None, maximum: int | None = None
) -> int:
    value = payload[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"sidecar {key} must be an integer, got {value!r}")
    if minimum is not None and value < minimum:
        raise ValueError(f"sidecar {key} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ValueError(f"sidecar {key} must be <= {maximum}, got {value}")
    return value


def optional_int_field(payload: Mapping[str, Any], key: str) -> int | None:
    return None if payload[key] is None else int_field(payload, key)


def sidecar_from_json(text: str) -> Segment:
    try:
        decoded: Any = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"sidecar is not JSON: {exc}") from exc
    if not isinstance(decoded, dict):
        raise ValueError(f"sidecar must be a JSON object, got {type(decoded).__name__}")
    keys = set(decoded)
    if keys != _SIDECAR_KEYS:
        missing = sorted(_SIDECAR_KEYS - keys)
        unknown = sorted(keys - _SIDECAR_KEYS)
        raise ValueError(f"sidecar keys differ: missing={missing} unknown={unknown}")

    raw_dt = str_field(decoded, "dt")
    try:
        dt = date.fromisoformat(raw_dt)
    except ValueError as exc:
        raise ValueError(f"sidecar dt is not an ISO date: {raw_dt!r}") from exc
    sha256 = str_field(decoded, "sha256")
    if len(sha256) != 64 or not set(sha256) <= _HEX_DIGITS:
        raise ValueError(f"sidecar sha256 must be 64 lowercase hex characters, got {sha256!r}")
    return Segment(
        venue=str_field(decoded, "venue"),
        channel=str_field(decoded, "channel"),
        dt=dt,
        hour=int_field(decoded, "hour", minimum=0, maximum=23),
        epoch=int_field(decoded, "epoch", minimum=0),
        sha256=sha256,
        object_key=str_field(decoded, "object_key"),
        byte_size=int_field(decoded, "byte_size", minimum=0),
        row_count=int_field(decoded, "row_count", minimum=0),
        first_ts_ms=optional_int_field(decoded, "first_ts_ms"),
        last_ts_ms=optional_int_field(decoded, "last_ts_ms"),
    )


def segment_row(segment: Segment) -> dict[str, object]:
    data = asdict(segment)
    skipped = {"dt", "hour", "epoch"}
    order = ["dt", *(item.name for item in fields(Segment) if item.name not in skipped)]
    return {key: data[key] for key in order}
