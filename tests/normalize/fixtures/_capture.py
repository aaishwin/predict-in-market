"""Capture the top-500 open-market fixtures (Phase 10 task 8).

Runs the public, unauthenticated GETs against Kalshi and Polymarket once, ranks the open
markets client-side by 24 h volume, and writes `kalshi_markets_top500.json` and
`polymarket_markets_top500.json` into this directory. Not a test and not collected by
pytest: it is kept so a reader can re-derive every byte. Standard library only.

    uv run python tests/normalize/fixtures/_capture.py

Kalshi: walks `GET /trade-api/v2/markets?status=open&limit=1000&mve_filter=exclude`
following `cursor` until it is empty (142 pages, ~105 s on 2026-12-16), ranks every walked
open market by `volume_24h_fp` descending then `ticker` ascending, and keeps the top 500
records verbatim in a `{"markets": [...]}` envelope.

`mve_filter=exclude` is required for a bounded walk: without it the `status=open` listing is
dominated by multivariate (parlay) markets, all with zero 24 h volume (200,000 records
walked in 318 s on 2026-12-16 were 99.8% MVE and still not exhausted, with 12 non-zero
volumes and a maximum of 39.91). The filter is a documented `/markets` query parameter and
the same one used by `tests/identity/fixtures/_capture.py`.

Polymarket: walks `GET /markets/keyset?limit=100&closed=false&active=true` with
`after_cursor` (gzip transport encoding decoded) and `order=volume24hr&ascending=false`.
The keyset route is documented with `order` and `ascending` query parameters (the OpenAPI
does not enumerate the `order` values); the live route honoured `volume24hr` and returned a
globally non-increasing sequence across page boundaries on 2026-12-16. The walk stops after
15 pages (1,500 records) because the full open population exceeds 80,000 markets (800
unsorted pages still returned a cursor, 220 s) and is not walked; the capture verifies the
fetched sequence is non-increasing, ranks it client-side by `volume24hr` descending then
`id` ascending, and keeps the top 500 records verbatim in a `{"markets": [...]}` envelope.

Every venue prints its captured_at UTC timestamp, the population walked, the pages fetched,
and the exact bytes and sha256 to append to `_provenance.yaml`. No record is edited.
"""

import gzip
import hashlib
import json
import pathlib
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

FIXTURES = pathlib.Path(__file__).parent
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"

TOP = 500
KALSHI_LIMIT = 1000  # documented maximum for /markets?limit=
KALSHI_MAX_PAGES = 200  # page cap: if hit, the provenance records the walked population
GAMMA_PAGE_SIZE = 100  # /markets/keyset returns at most 100 records per page
GAMMA_PAGES = 15  # sorted prefix walked: 1,500 records, the top-500 cut plus margin


def get(url: str, *, compressed: bool = False) -> tuple[int, bytes]:
    headers = {"User-Agent": "pme-qa-capture/1.0"}
    if compressed:
        headers["Accept-Encoding"] = "gzip"
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=90) as response:
        raw = response.read()
        encoding = response.headers.get("Content-Encoding")
        body = gzip.decompress(raw) if encoding == "gzip" else raw
        return response.status, body


def now_utc() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def volume(value: Any, unparseable: list[str]) -> Decimal:
    """Parse a venue 24 h volume (fixed-point string or number); missing or bad is 0."""
    if value is None or value == "":
        return Decimal(0)
    try:
        return Decimal(str(value))
    except InvalidOperation:
        unparseable.append(str(value))
        return Decimal(0)


def dedupe(
    records: list[dict[str, Any]], key: Callable[[dict[str, Any]], str]
) -> tuple[list[dict[str, Any]], int]:
    """Keep the first record per key; return the survivors and how many repeats were dropped."""
    seen: set[str] = set()
    kept: list[dict[str, Any]] = []
    for record in records:
        ident = key(record)
        if ident in seen:
            continue
        seen.add(ident)
        kept.append(record)
    return kept, len(records) - len(kept)


def write(name: str, records: list[dict[str, Any]]) -> None:
    body = json.dumps({"markets": records}, separators=(",", ":")).encode("utf-8")
    (FIXTURES / name).write_bytes(body)
    digest = hashlib.sha256(body).hexdigest()
    print(f"  {name}: {len(body)} bytes, {len(records)} records, sha256:{digest}")


def report(
    venue: str,
    *,
    source: str,
    captured_at: str,
    name: str,
    population_walked: int,
    pages_fetched: int,
    duplicates: int,
    kept: int,
    truncated: bool,
    tie_count: int,
) -> None:
    body = (FIXTURES / name).read_bytes()
    print(
        f"  {venue}: population_walked={population_walked} pages_fetched={pages_fetched} "
        f"duplicates_dropped={duplicates} kept={kept} walk_truncated={truncated} "
        f"records_at_cut_volume={tie_count}"
    )
    print(f"  provenance for {name}:")
    print(f"    source: {source}")
    print("    http_status: 200")
    print(f"    captured_at: {captured_at}")
    print(f"    bytes: {len(body)}")
    print(f"    sha256: {hashlib.sha256(body).hexdigest()}")
    print(f"    population_walked: {population_walked}")
    print(f"    pages_fetched: {pages_fetched}")
    print(f"    records: {kept}")


# ------------------------------------------------------------------ Kalshi


def kalshi_volume(record: Mapping[str, Any], unparseable: list[str]) -> Decimal:
    return volume(record.get("volume_24h_fp"), unparseable)


def kalshi_capture() -> None:
    print("Kalshi: open markets by 24 h volume (mve_filter=exclude)")
    captured_at = now_utc()
    unparseable: list[str] = []
    walked: list[dict[str, Any]] = []
    cursor = ""
    pages_fetched = 0
    while pages_fetched < KALSHI_MAX_PAGES:
        query = f"/markets?status=open&limit={KALSHI_LIMIT}&mve_filter=exclude"
        if cursor:
            query += "&cursor=" + urllib.parse.quote(cursor, safe="")
        status, body = get(f"{KALSHI}{query}")
        if status != 200:
            raise SystemExit(f"Kalshi markets page {pages_fetched + 1}: HTTP {status}")
        decoded = json.loads(body)
        markets = decoded.get("markets", [])
        if not isinstance(markets, list):
            raise SystemExit("Kalshi markets page: markets is not a list")
        pages_fetched += 1
        walked.extend(markets)
        cursor = decoded.get("cursor") or ""
        if pages_fetched % 25 == 0 or not cursor or not markets:
            print(
                f"  page {pages_fetched}: walked={len(walked)} cursor={'yes' if cursor else 'no'}",
                flush=True,
            )
        if not cursor or not markets:
            break
    truncated = bool(cursor)

    records, duplicates = dedupe(walked, lambda record: str(record["ticker"]))
    ranked = sorted(
        records,
        key=lambda record: (-kalshi_volume(record, unparseable), str(record["ticker"])),
    )
    top = ranked[:TOP]
    cut_volume = kalshi_volume(top[-1], unparseable) if top else Decimal(0)
    tie_count = sum(1 for record in ranked if kalshi_volume(record, unparseable) == cut_volume)
    if unparseable:
        print(f"  unparseable volume_24h_fp values treated as 0: {unparseable[:5]}")

    name = "kalshi_markets_top500.json"
    write(name, top)
    print(
        f"  top volume {kalshi_volume(top[0], unparseable)}; "
        f"cut volume {cut_volume} shared by {tie_count} walked markets"
    )
    report(
        "kalshi",
        source=f"{KALSHI}/markets?status=open&limit={KALSHI_LIMIT}&mve_filter=exclude",
        captured_at=captured_at,
        name=name,
        population_walked=len(walked),
        pages_fetched=pages_fetched,
        duplicates=duplicates,
        kept=len(top),
        truncated=truncated,
        tie_count=tie_count,
    )


# ------------------------------------------------------------------ Polymarket


def gamma_volume(record: Mapping[str, Any], unparseable: list[str]) -> Decimal:
    return volume(record.get("volume24hr"), unparseable)


def polymarket_capture() -> None:
    print("Polymarket: open markets by 24 h volume (order=volume24hr, ascending=false)")
    captured_at = now_utc()
    unparseable: list[str] = []
    walked: list[dict[str, Any]] = []
    cursor = ""
    pages_fetched = 0
    while pages_fetched < GAMMA_PAGES:
        query = (
            f"/markets/keyset?limit={GAMMA_PAGE_SIZE}&closed=false&active=true"
            "&order=volume24hr&ascending=false"
        )
        if cursor:
            query += "&after_cursor=" + urllib.parse.quote(cursor, safe="")
        status, body = get(f"{GAMMA}{query}", compressed=True)
        if status != 200:
            raise SystemExit(f"Polymarket keyset page {pages_fetched + 1}: HTTP {status}")
        decoded = json.loads(body)
        markets = decoded.get("markets", [])
        if not isinstance(markets, list):
            raise SystemExit("Polymarket keyset page: markets is not a list")
        pages_fetched += 1
        walked.extend(markets)
        cursor = decoded.get("next_cursor") or ""
        if not cursor or not markets:
            break
    truncated = pages_fetched >= GAMMA_PAGES and bool(cursor)

    if truncated:
        ordered = [gamma_volume(record, unparseable) for record in walked]
        violations = [
            (index, str(ordered[index - 1]), str(ordered[index]))
            for index in range(1, len(ordered))
            if ordered[index] > ordered[index - 1]
        ]
        if violations:
            raise SystemExit(
                f"keyset order=volume24hr is not non-increasing at {violations[:3]}; "
                "the capture cannot claim a top-500 cut"
            )

    records, duplicates = dedupe(walked, lambda record: str(record["id"]))
    ranked = sorted(
        records,
        key=lambda record: (-gamma_volume(record, unparseable), str(record["id"])),
    )
    top = ranked[:TOP]
    cut_volume = gamma_volume(top[-1], unparseable) if top else Decimal(0)
    tie_count = sum(1 for record in ranked if gamma_volume(record, unparseable) == cut_volume)
    if unparseable:
        print(f"  unparseable volume24hr values treated as 0: {unparseable[:5]}")

    name = "polymarket_markets_top500.json"
    write(name, top)
    print(
        f"  top volume {gamma_volume(top[0], unparseable)}; "
        f"cut volume {cut_volume} shared by {tie_count} walked markets"
    )
    report(
        "polymarket",
        source=(
            f"{GAMMA}/markets/keyset?limit={GAMMA_PAGE_SIZE}&closed=false&active=true"
            "&order=volume24hr&ascending=false"
        ),
        captured_at=captured_at,
        name=name,
        population_walked=len(walked),
        pages_fetched=pages_fetched,
        duplicates=duplicates,
        kept=len(top),
        truncated=truncated,
        tie_count=tie_count,
    )


def main() -> None:
    print(f"captured_at_utc = {now_utc()}")
    kalshi_capture()
    polymarket_capture()
    print(f"finished_at_utc = {now_utc()}")


if __name__ == "__main__":
    main()
