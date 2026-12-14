"""Bronze segment: the captured frame, its Parquet schema, and the sidecar.

Pure throughout: no clock, no object store, no database, no filesystem. The I/O
lives in `pme.bronze.writer`, which calls these functions and persists the result.

`conn_epoch` and `clock_value` are columns from day one (decision 16). Capture
cannot be backfilled (D-04), so a column absent on day one is absent from all
history; adding it later would leave a permanently unjoinable gap.

`RawFrame` carries no headers field: request headers are stripped before
persistence, and a header map is per-connection state rather than per-frame
capture.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Final

import polars as pl

_MS_PER_DAY: Final = 86_400_000
_HEX_DIGITS: Final = frozenset("0123456789abcdef")

# Ordered exactly as plan task 7 fixes it, and as `raw_segment`'s siblings expect:
# `market_id Utf8, ts_recv_ms Int64, ts_exchange_ms Int64, conn_epoch Int64,
# seq Int64, clock_value Utf8, payload Binary`. Polars spells a dtype as the class
# itself (`type[pl.DataType]`), which is also what `SchemaDict` accepts.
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
    """`bool` is an `int` subclass, and `True` as a timestamp is a bug, not a frame."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be int, got {type(value).__name__}")


@dataclass(frozen=True)
class RawFrame:
    """One captured message, exactly as it arrived. Bronze is the only irreplaceable artifact.

    `payload` is the raw bytes, unparsed: a parser change must be replayable from
    bronze, so nothing decoded is stored here.
    """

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
        # Cheap isinstance checks only: this runs once per frame on the receive path
        # (~15k markets), so no regex, no parsing and no allocation here.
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
        # Exactly `bytes`. A `bytearray` or `memoryview` would make a frozen frame
        # mutable, so the receive loop must copy (`bytes(buffer)`) and a `str` must
        # never be encoded silently here: the captured bytes are the artifact.
        if not isinstance(self.payload, bytes):
            raise TypeError(
                f"payload must be bytes, got {type(self.payload).__name__}; "
                "copy the buffer before constructing the frame"
            )


@dataclass(frozen=True)
class Segment:
    """One flushed Parquet object, as recorded in `raw_segment`."""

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
    """The rows of one segment, sorted `(market_id, ts_recv_ms)`, nulls last (plan task 5).

    Built against `BRONZE_SCHEMA` explicitly: inferring dtypes from Python objects
    produces `Int32` and `Null` columns, and row-group pruning then reads every
    row group of every file. `maintain_order=True` makes the sort stable, so equal
    keys keep arrival order and a replay of the same batch is byte-identical.

    No frames yields a zero-row frame carrying the exact schema rather than an
    error: a rotation boundary can fire with nothing buffered, and the writer's
    flush path should have one shape. The writer decides whether to write it.
    """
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
    """`(first_ts_ms, last_ts_ms)` as min/max of `ts_recv_ms`, never `ts_exchange_ms`.

    The venue clock can be skewed or absent, so it cannot bound the log; the
    process arrival time is the only monotone key. `(None, None)` for no frames,
    which is what `raw_segment` stores for an empty segment.
    """
    if not frames:
        return (None, None)
    ts_recv_ms = [item.ts_recv_ms for item in frames]
    return (min(ts_recv_ms), max(ts_recv_ms))


def is_plausible_ts_recv_ms(ts_recv_ms: int, now_s: float) -> bool:
    """Whether a receive timestamp is within 24 h of the caller's clock (decision 17).

    The clock is an argument, so this stays pure. The writer turns `False` into
    `outcome="error"` and never writes the frame: a microsecond/millisecond
    confusion would otherwise write to year 55,000, where no `raw_segment`
    partition exists.
    """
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
    """Canonical JSON for the sidecar: sorted keys, no whitespace, ISO date.

    Equal `Segment` values produce byte-identical text, so the spill can compare
    or re-hash a sidecar without parsing it.
    """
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
    """The inverse of `sidecar_json`, raising `ValueError` on anything that is not ours.

    The spill drain reads this back, so a truncated or hand-edited file must fail
    here instead of becoming a `raw_segment` row that points at nothing. Unknown
    keys are rejected too: the sidecar is written and read by the same release,
    so a key we did not write is a corrupted file, not a newer schema.
    """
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
    """The `raw_segment` insert row: exactly the table's columns, `dt` as a `date`.

    `hour` and `epoch` are not columns; they ride in `object_key`. `created_at`
    is omitted because the table's server default owns it.
    """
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
