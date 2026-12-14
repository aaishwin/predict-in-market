"""The bronze object-key layout: one pure pair of functions, no I/O and no settings.

Source: the anchor's OBJECT STORE block (line 399) and Phase 5 decision D-P5-06.

    bronze/venue=<venue>/channel=<channel>/dt=<YYYY-MM-DD>/hour=<HH>/epoch=<int>/part-<uuid>.parquet

Four facts this module owns, so no caller restates them:

* **The path is content-derived** (D-P5-06). The Parquet bytes carry `ts_recv_ms`,
  `conn_epoch`, `dt` and `hour`, so identical bytes imply an identical path, and a second
  flush of the same batch lands on the same key instead of a new one. `part_id` is
  `uuid5(NAMESPACE_OID, sha256_hex)` rather than a per-process counter, because a counter
  needs coordination between writers and a content id does not.
* **`dt` and `hour` are UTC, computed by integer arithmetic.** `datetime.fromtimestamp`
  without an explicit zone reads the process timezone, so the same `ts_recv_ms` would land
  in a different partition on a host with `TZ` set, and a file's frames would disagree with
  its own `dt=` prefix. Nothing here reads a clock or an environment value.
* **A venue or channel name is a path segment, so it is an allowlist, never a sanitizer.**
  The name arrives in an external payload. `..`, `/`, a backslash, `%2f`, NUL and an over-long name
  all raise; none is rewritten into something acceptable, because a sanitizer that turns
  `../x` into `x` writes one venue's bytes under another venue's prefix.
* **`parse_key` has no production caller, and that is deliberate.** It is the inverse of
  `object_key` and exists as the oracle for the round-trip property: a layout whose reader
  cannot recover what the writer put in is a layout nobody can replay. Keeping it here
  rather than in a test file means the round trip is checked against the same rules the
  writer applies.

The prefix is an argument, not a setting: `pme.bronze` may import `pme.platform`, but a
pure module that reads `Settings` cannot be tested without an environment, and the caller
already holds the configured prefix.
"""

import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime

# `^[a-z0-9][a-z0-9_-]{0,63}$` from the plan, compiled once. No `re.IGNORECASE`: an
# uppercase name is a different venue name, not the same one spelled loudly.
_SEGMENT = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
# `[0-9]`, never `\d`: Python's `\d` matches every Unicode decimal digit and `int()`
# accepts them, so `hour=\u0660\u0665` would parse as hour 5 and a strict reader would accept a
# key the writer can never emit.
_DT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_HOUR = re.compile(r"[0-9]{2}")
# No leading zeros: `epoch=007` would parse to the same instant as `epoch=7` and produce a
# second key for one epoch, which is the duplication the content-derived path exists to stop.
_EPOCH = re.compile(r"0|[1-9][0-9]*")
_PART = re.compile(r"part-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.parquet")

_MS_PER_HOUR = 3_600_000
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()

# Segments after the prefix: venue, channel, dt, hour, epoch, part.
_SEGMENTS = 6

# A caller string is unbounded, so an error message quotes at most this much of it. A
# 1 MB venue name must not become a 1 MB log line.
_SHOWN_CHARS = 80


@dataclass(frozen=True, slots=True)
class ParsedKey:
    """A key decomposed back into the values `object_key` was given.

    `part` is the uuid stem, not the `part-<uuid>.parquet` filename, so it compares
    directly with `part_id(sha256_hex)`.
    """

    venue: str
    channel: str
    dt: date
    hour: int
    epoch: int
    part: str


def _shown(value: str) -> str:
    """`repr` of a caller string, capped (see `_SHOWN_CHARS`)."""
    return repr(value if len(value) <= _SHOWN_CHARS else value[:_SHOWN_CHARS] + "...")


def _segment_name(value: str) -> str:
    """The name, or `ValueError` naming the value and the rule it broke.

    This is the path-traversal boundary: a venue name comes from an external payload, and
    the only safe answer to `..` is a refusal. Nothing is escaped, stripped or lowercased.
    """
    if _SEGMENT.fullmatch(value) is None:
        raise ValueError(
            f"{_shown(value)} is not a usable path segment: it must match "
            f"^[a-z0-9][a-z0-9_-]{{0,63}}$ (lowercase, at most 64 characters, and no "
            f"'/', '\\', '.', '%', NUL or space)"
        )
    return value


def _prefix(prefix: str) -> str:
    """The prefix, or `ValueError`. Empty is allowed: a bucket root is a valid prefix."""
    if prefix and (
        prefix.startswith("/") or prefix.endswith("/") or "//" in prefix or ".." in prefix
    ):
        raise ValueError(
            f"prefix {_shown(prefix)} must have no leading or trailing '/', no empty "
            f"segment and no '..'"
        )
    return prefix


def _tagged(segment: str, tag: str) -> str:
    """The value of a `tag=value` segment, or `ValueError` when the tag is not `tag`."""
    name, sep, value = segment.partition("=")
    if sep != "=" or name != tag:
        raise ValueError(f"expected a {tag}= segment, got {_shown(segment)}")
    return value


def part_id(sha256_hex: str) -> str:
    """`uuid5(NAMESPACE_OID, sha256_hex)` as a canonical UUID string. The `part-` stem.

    The digest is validated first: a `part-` stem derived from a truncated or uppercase
    hex string is a different object for the same bytes, which is a duplicate, not a key.
    """
    if _SHA256_HEX.fullmatch(sha256_hex) is None:
        raise ValueError(
            f"sha256_hex must be 64 lowercase hex characters, got {_shown(sha256_hex)}"
        )
    return str(uuid.uuid5(uuid.NAMESPACE_OID, sha256_hex))


def dt_hour(ts_recv_ms: int) -> tuple[date, int]:
    """The UTC `(date, hour)` holding `ts_recv_ms`, by integer arithmetic.

    No `datetime.fromtimestamp`: that reads the process timezone, so the same value would
    land in a different partition on a host with `TZ` set. A value before the epoch floors
    to the preceding hour — `-1` ms is `1969-12-31T23:59:59.999Z`, hour 23 — which is the
    same instant the writer's clock check reports, and never a wrapped or negative hour.

    `ValueError` for a value outside years 1..9999: that is the only way a microseconds /
    milliseconds confusion reaches here, and there is no partition for year 55,000.
    """
    hours, _ = divmod(ts_recv_ms, _MS_PER_HOUR)
    days, hour = divmod(hours, 24)
    return date.fromordinal(_EPOCH_ORDINAL + days), hour


def object_key(
    *,
    prefix: str,
    venue: str,
    channel: str,
    dt: date,
    hour: int,
    epoch: int,
    sha256_hex: str,
) -> str:
    """The write-once key for one flushed file. Every argument is validated here.

    `dt` must be a `date` and not a `datetime`: a `datetime` is a subclass of `date`, and
    its `isoformat()` carries a time, which would silently produce `dt=2026-03-02T00:00:00`
    and a prefix no reader of the layout can parse.
    """
    if isinstance(dt, datetime):
        raise ValueError(f"dt must be a date, not a datetime: {dt!r}")
    if not 0 <= hour <= 23:
        raise ValueError(f"hour must be in 0..23, got {hour}")
    if epoch < 0:
        raise ValueError(f"epoch must be >= 0, got {epoch}")
    segments = [
        f"venue={_segment_name(venue)}",
        f"channel={_segment_name(channel)}",
        f"dt={dt.isoformat()}",
        f"hour={hour:02d}",
        f"epoch={epoch}",
        f"part-{part_id(sha256_hex)}.parquet",
    ]
    root = _prefix(prefix)
    return "/".join([root, *segments] if root else segments)


def parse_key(key: str, *, prefix: str) -> ParsedKey:
    """`object_key` inverted. No production caller: it is the round-trip oracle.

    Raises `ValueError` on any deviation from the layout — a missing segment, a wrong
    literal tag, an hour outside 00..23, a segment the writer would never emit, or a key
    outside `prefix`. Strict on purpose: a reader that tolerates a near-miss key hides the
    writer bug that produced it.
    """
    root = _prefix(prefix)
    segments = key.split("/")
    if root:
        root_segments = root.split("/")
        if segments[: len(root_segments)] != root_segments:
            raise ValueError(f"key {_shown(key)} is not under prefix {_shown(root)}")
        segments = segments[len(root_segments) :]
    if len(segments) != _SEGMENTS:
        raise ValueError(
            f"key {_shown(key)} has {len(segments)} segments after the prefix, expected "
            f"{_SEGMENTS} (venue, channel, dt, hour, epoch, part)"
        )

    venue = _segment_name(_tagged(segments[0], "venue"))
    channel = _segment_name(_tagged(segments[1], "channel"))

    dt_value = _tagged(segments[2], "dt")
    if _DT.fullmatch(dt_value) is None:
        raise ValueError(f"dt must be YYYY-MM-DD, got {_shown(dt_value)}")
    # Raises for a well-shaped but impossible day, e.g. 2026-02-30.
    dt = date.fromisoformat(dt_value)

    hour_value = _tagged(segments[3], "hour")
    if _HOUR.fullmatch(hour_value) is None or int(hour_value) > 23:
        raise ValueError(f"hour must be two digits in 00..23, got {_shown(hour_value)}")

    epoch_value = _tagged(segments[4], "epoch")
    if _EPOCH.fullmatch(epoch_value) is None:
        raise ValueError(
            f"epoch must be a non-negative integer without leading zeros, got {_shown(epoch_value)}"
        )

    part = _PART.fullmatch(segments[5])
    if part is None:
        raise ValueError(f"expected part-<uuid>.parquet, got {_shown(segments[5])}")

    return ParsedKey(
        venue=venue,
        channel=channel,
        dt=dt,
        hour=int(hour_value),
        epoch=int(epoch_value),
        part=part[1],
    )
