import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Final

import polars as pl

_MS_PER_DAY: Final = 86_400_000
_HEX_DIGITS: Final = frozenset("0123456789abcdef")

BRONZE_SCHEMA: Final[dict[str, type[pl.DataType]]] = {
    "market_id": pl.Utf8,
    "ts_recv_ms": pl.Int64,
    "ts_exchange_ms": pl.Int64,
    "conn_epoch": pl.Int64,
    "seq": pl.Int64,
    "clock_value": pl.Utf8,
    "payload": pl.Binary,
}


def _check_int(value: object, field: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be int, got {type(value).__name__}")


@dataclass(frozen=True)
class RawFrame:
    market_id: str
    ts_recv_ms: int
    """When this process received it. The sort key and the `dt` key."""
    ts_exchange_ms: int | None
    """The venue's clock. `None` when the venue sends no timestamp."""
    conn_epoch: int
    """Connection generation, monotone per process."""
    seq: int | None
    """The venue sequence number, when it has one."""
    clock_value: str
    """The venue's own clock/sequence string, verbatim."""
    payload: bytes

    def __post_init__(self) -> None:
        if not isinstance(self.market_id, str) or not self.market_id:
            raise ValueError("market_id must be a non-empty str")
        _check_int(self.ts_recv_ms, "ts_recv_ms")
        if self.ts_recv_ms < 0:
            raise ValueError(f"ts_recv_ms must be non-negative, got {self.ts_recv_ms}")
        if self.ts_exchange_ms is not None:
            _check_int(self.ts_exchange_ms, "ts_exchange_ms")
        _check_int(self.conn_epoch, "conn_epoch")
        if self.conn_epoch < 0:
            raise ValueError(f"conn_epoch must be non-negative, got {self.conn_epoch}")
        if self.seq is not None:
            _check_int(self.seq, "seq")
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


def frames_to_frame(frames: Sequence[RawFrame]) -> pl.DataFrame:
    frame = pl.DataFrame(
        {
            "market_id": [item.market_id for item in frames],
            "ts_recv_ms": [item.ts_recv_ms for item in frames],
            "ts_exchange_ms": [item.ts_exchange_ms for item in frames],
            "conn_epoch": [item.conn_epoch for item in frames],
            "seq": [item.seq for item in frames],
            "clock_value": [item.clock_value for item in frames],
            "payload": [item.payload for item in frames],
        },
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


_SIDECAR_KEYS: Final = frozenset(
    {
        "venue",
        "channel",
        "dt",
        "hour",
        "epoch",
        "sha256",
        "object_key",
        "byte_size",
        "row_count",
        "first_ts_ms",
        "last_ts_ms",
    }
)


def sidecar_json(segment: Segment) -> str:
    return json.dumps(
        {
            "venue": segment.venue,
            "channel": segment.channel,
            "dt": segment.dt.isoformat(),
            "hour": segment.hour,
            "epoch": segment.epoch,
            "sha256": segment.sha256,
            "object_key": segment.object_key,
            "byte_size": segment.byte_size,
            "row_count": segment.row_count,
            "first_ts_ms": segment.first_ts_ms,
            "last_ts_ms": segment.last_ts_ms,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _str_field(payload: Mapping[str, Any], key: str) -> str:
    value = payload[key]
    if not isinstance(value, str) or not value:
        raise ValueError(f"sidecar {key} must be a non-empty string, got {value!r}")
    return value


def _int_field(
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


def _optional_int_field(payload: Mapping[str, Any], key: str) -> int | None:
    if payload[key] is None:
        return None
    return _int_field(payload, key)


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

    raw_dt = _str_field(decoded, "dt")
    try:
        dt = date.fromisoformat(raw_dt)
    except ValueError as exc:
        raise ValueError(f"sidecar dt is not an ISO date: {raw_dt!r}") from exc
    sha256 = _str_field(decoded, "sha256")
    if len(sha256) != 64 or not set(sha256) <= _HEX_DIGITS:
        raise ValueError(f"sidecar sha256 must be 64 lowercase hex characters, got {sha256!r}")

    return Segment(
        venue=_str_field(decoded, "venue"),
        channel=_str_field(decoded, "channel"),
        dt=dt,
        hour=_int_field(decoded, "hour", minimum=0, maximum=23),
        epoch=_int_field(decoded, "epoch", minimum=0),
        sha256=sha256,
        object_key=_str_field(decoded, "object_key"),
        byte_size=_int_field(decoded, "byte_size", minimum=0),
        row_count=_int_field(decoded, "row_count", minimum=0),
        first_ts_ms=_optional_int_field(decoded, "first_ts_ms"),
        last_ts_ms=_optional_int_field(decoded, "last_ts_ms"),
    )


def segment_row(segment: Segment) -> dict[str, object]:
    return {
        "dt": segment.dt,
        "venue": segment.venue,
        "channel": segment.channel,
        "sha256": segment.sha256,
        "object_key": segment.object_key,
        "byte_size": segment.byte_size,
        "row_count": segment.row_count,
        "first_ts_ms": segment.first_ts_ms,
        "last_ts_ms": segment.last_ts_ms,
    }
