import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime

_SEGMENT = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_DT = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_HOUR = re.compile(r"[0-9]{2}")
_EPOCH = re.compile(r"0|[1-9][0-9]*")
_PART = re.compile(r"part-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.parquet")

_MS_PER_HOUR = 3_600_000
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_SHOWN_CHARS = 80


@dataclass(frozen=True, slots=True)
class ParsedKey:
    venue: str
    channel: str
    dt: date
    hour: int
    epoch: int
    part: str


def shown(value: str) -> str:
    return repr(value if len(value) <= _SHOWN_CHARS else value[:_SHOWN_CHARS] + "...")


def segment_name(value: str) -> str:
    if _SEGMENT.fullmatch(value) is None:
        raise ValueError(
            f"{shown(value)} is not a usable path segment: it must match "
            f"^[a-z0-9][a-z0-9_-]{{0,63}}$ (lowercase, at most 64 characters, and no "
            f"'/', '\\', '.', '%', NUL or space)"
        )
    return value


def checked_prefix(prefix: str) -> str:
    if prefix and (
        prefix.startswith("/") or prefix.endswith("/") or "//" in prefix or ".." in prefix
    ):
        raise ValueError(
            f"prefix {shown(prefix)} must have no leading or trailing '/', no empty "
            f"segment and no '..'"
        )
    return prefix


def tagged(segment: str, tag: str) -> str:
    name, sep, value = segment.partition("=")
    if sep != "=" or name != tag:
        raise ValueError(f"expected a {tag}= segment, got {shown(segment)}")
    return value


def validate_names(*, prefix: str, venue: str, channel: str) -> None:
    segment_name(venue)
    segment_name(channel)
    checked_prefix(prefix)


def part_id(sha256_hex: str) -> str:
    if _SHA256_HEX.fullmatch(sha256_hex) is None:
        raise ValueError(f"sha256_hex must be 64 lowercase hex characters, got {shown(sha256_hex)}")
    return str(uuid.uuid5(uuid.NAMESPACE_OID, sha256_hex))


def dt_hour(ts_recv_ms: int) -> tuple[date, int]:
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
    if isinstance(dt, datetime):
        raise ValueError(f"dt must be a date, not a datetime: {dt!r}")
    if not 0 <= hour <= 23:
        raise ValueError(f"hour must be in 0..23, got {hour}")
    if epoch < 0:
        raise ValueError(f"epoch must be >= 0, got {epoch}")
    segments = [
        f"venue={segment_name(venue)}",
        f"channel={segment_name(channel)}",
        f"dt={dt.isoformat()}",
        f"hour={hour:02d}",
        f"epoch={epoch}",
        f"part-{part_id(sha256_hex)}.parquet",
    ]
    root = checked_prefix(prefix)
    return "/".join([root, *segments] if root else segments)


def parse_key(key: str, *, prefix: str) -> ParsedKey:
    root = checked_prefix(prefix)
    root_segments = root.split("/") if root else []
    segments = key.split("/")
    if segments[: len(root_segments)] != root_segments:
        raise ValueError(f"key {shown(key)} is not under prefix {shown(root)}")
    segments = segments[len(root_segments) :]
    if len(segments) != 6:
        raise ValueError(
            f"key {shown(key)} has {len(segments)} segments after the prefix, expected "
            f"6 (venue, channel, dt, hour, epoch, part)"
        )
    venue = segment_name(tagged(segments[0], "venue"))
    channel = segment_name(tagged(segments[1], "channel"))
    dt_value = tagged(segments[2], "dt")
    if _DT.fullmatch(dt_value) is None:
        raise ValueError(f"dt must be YYYY-MM-DD, got {shown(dt_value)}")
    dt = date.fromisoformat(dt_value)
    hour_value = tagged(segments[3], "hour")
    if _HOUR.fullmatch(hour_value) is None or int(hour_value) > 23:
        raise ValueError(f"hour must be two digits in 00..23, got {shown(hour_value)}")
    epoch_value = tagged(segments[4], "epoch")
    if _EPOCH.fullmatch(epoch_value) is None:
        raise ValueError(
            f"epoch must be a non-negative integer without leading zeros, got {shown(epoch_value)}"
        )
    part = _PART.fullmatch(segments[5])
    if part is None:
        raise ValueError(f"expected part-<uuid>.parquet, got {shown(segments[5])}")
    return ParsedKey(venue, channel, dt, int(hour_value), int(epoch_value), part[1])
