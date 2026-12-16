"""Capture tool for the identity fixtures in this directory (Phase 9 task 7).

Runs the public, unauthenticated GETs listed in `_provenance.yaml` once and writes the
response bodies into this directory. Not a test and not collected by pytest: it is kept so
a reader can re-derive every byte. Standard library only.

    python3 tests/identity/fixtures/_capture.py

Recorded files get the venue's bytes verbatim (gzip transport encoding decoded, nothing
else). The four `doc-derived` files are built at the end from recorded files, each with a
printed note naming its source and the exact edit.
"""

import gzip
import hashlib
import itertools
import json
import pathlib
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from typing import Any, NamedTuple

FIXTURES = pathlib.Path(__file__).parent
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
GAMMA = "https://gamma-api.polymarket.com"

KALSHI_SAMPLE_MARKETS = 200
MECNET_EVENT = "KXESOCCERGAME-26DEC152145ANDRFRAN"
POLL_EVENT = "KXNBBGAME-26DEC171730SJCUNIC"
V1_MARKET_ID = "559651"
V1_EVENT_ID = "30828"
NEGRISK_EVENT_ID = "33228"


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


def write(name: str, body: bytes) -> None:
    (FIXTURES / name).write_bytes(body)
    digest = hashlib.sha256(body).hexdigest()[:16]
    print(f"  {name}: {len(body)} bytes sha256:{digest}")


def envelope(key: str, items: list[object]) -> bytes:
    return json.dumps({key: items}, separators=(",", ":")).encode("utf-8")


def kalshi_path(suffix: str) -> str:
    return f"{KALSHI}{suffix}"


def quote(value: str) -> str:
    return urllib.parse.quote(value, safe="")


# ------------------------------------------------------------------ Kalshi 200-market sample


def kalshi_market_page(event_ticker: str) -> tuple[int, bytes]:
    query = f"/markets?limit=200&status=open&mve_filter=exclude&event_ticker={quote(event_ticker)}"
    return get(kalshi_path(query))


class Candidate(NamedTuple):
    status: int
    event: dict[str, Any]
    nested: int


def kalshi_candidates() -> dict[str, Candidate]:
    """Events referenced by one open, combo-excluded markets page, with their live sizes."""
    _, page = get(kalshi_path("/markets?limit=200&status=open&mve_filter=exclude"))
    tickers = sorted({m["event_ticker"] for m in json.loads(page)["markets"]})
    print(f"  discovery page references {len(tickers)} events")
    candidates: dict[str, Candidate] = {}
    for event_ticker in tickers:
        status, body = get(kalshi_path(f"/events/{quote(event_ticker)}"))
        decoded = json.loads(body)
        candidates[event_ticker] = Candidate(
            status=status,
            event=decoded["event"],
            nested=len(decoded.get("markets", [])),
        )
    return candidates


def kalshi_sample() -> None:
    print("Kalshi 200-market sample")
    candidates = kalshi_candidates()
    pages: dict[str, tuple[bytes, list[dict[str, Any]]]] = {}

    def usable(event_ticker: str) -> bool:
        if event_ticker in pages:
            return True
        status, body = kalshi_market_page(event_ticker)
        decoded = json.loads(body)
        markets = decoded["markets"]
        ok = (
            status == 200
            and not decoded.get("cursor")
            and len(markets) == candidates[event_ticker].nested
            and all(
                m.get("market_type") == "binary"
                and m.get("status") == "active"
                and not m.get("mve_collection_ticker")
                for m in markets
            )
        )
        if ok:
            pages[event_ticker] = (body, markets)
        return ok

    pool = sorted(
        (t for t, c in candidates.items() if 2 <= c.nested <= KALSHI_SAMPLE_MARKETS),
        key=lambda t: -candidates[t].nested,
    )
    chosen: list[str] | None = None
    for size in range(2, 16):
        for combo in itertools.combinations(pool, size):
            if sum(candidates[t].nested for t in combo) != KALSHI_SAMPLE_MARKETS:
                continue
            if all(usable(t) for t in combo):
                chosen = list(combo)
                break
        if chosen is not None:
            break
    if chosen is None:
        raise SystemExit("no exact 200-market set of complete events; re-run to re-sample")

    markets: list[object] = []
    events: list[object] = []
    for event_ticker in chosen:
        page, page_markets = pages[event_ticker]
        markets.extend(page_markets)
        events.append(candidates[event_ticker].event)
        print(f"  event {event_ticker}: {len(page_markets)} markets, {len(page)} page bytes")
    assert len(markets) == KALSHI_SAMPLE_MARKETS
    write("kalshi_markets_200.json", envelope("markets", markets))
    write("kalshi_events_200.json", envelope("events", events))

    series_ticker = str(candidates[chosen[0]].event["series_ticker"])
    status, body = get(kalshi_path(f"/series/{quote(series_ticker)}"))
    print(f"  series {series_ticker}: status {status}, {len(body)} bytes")
    write("kalshi_series_200.json", envelope("series", [json.loads(body)["series"]]))


# ------------------------------------------------------------------ Kalshi shape fixtures


def kalshi_shape() -> None:
    print("Kalshi shape fixtures")
    status, body = get(kalshi_path(f"/events/{quote(MECNET_EVENT)}"))
    decoded = json.loads(body)
    event = decoded["event"]
    assert status == 200 and event["collateral_return_type"] == "MECNET"
    assert event["mutually_exclusive"] is True
    status, page = kalshi_market_page(MECNET_EVENT)
    markets = json.loads(page)["markets"]
    assert len(markets) == len(decoded["markets"])
    write("kalshi_mecnet_event.json", envelope("events", [event]))
    write("kalshi_mecnet_markets.json", page)
    series_ticker = str(event["series_ticker"])
    _, series_body = get(kalshi_path(f"/series/{quote(series_ticker)}"))
    write("kalshi_mecnet_series.json", envelope("series", [json.loads(series_body)["series"]]))
    print(f"  MECNET {MECNET_EVENT}: {len(markets)} markets, series {series_ticker}")

    status, body = get(kalshi_path(f"/events/{quote(POLL_EVENT)}"))
    decoded = json.loads(body)
    event = decoded["event"]
    status, page = kalshi_market_page(POLL_EVENT)
    markets = json.loads(page)["markets"]
    assert len(markets) == len(decoded["markets"]) == 2
    write("kalshi_poll_event.json", envelope("events", [event]))
    write("kalshi_poll1_markets.json", page)
    write("kalshi_poll2_markets.json", envelope("markets", [markets[0]]))
    print(f"  poll {POLL_EVENT}: poll1 {len(markets)} members, poll2 1 member")

    status, body = get(kalshi_path("/markets?limit=2&status=open"))
    combos = json.loads(body)["markets"]
    assert combos and all(m.get("mve_collection_ticker") for m in combos)
    assert all(m.get("market_type") == "binary" for m in combos)
    write("kalshi_combo_markets.json", body)
    combo_events = []
    for ticker in sorted({m["event_ticker"] for m in combos}):
        status, event_body = get(kalshi_path(f"/events/{quote(ticker)}"))
        combo_events.append(json.loads(event_body)["event"])
    write("kalshi_combo_events.json", envelope("events", combo_events))
    print(f"  combos: {[m['ticker'] for m in combos]}")

    scalar = dict(markets[0])
    scalar["market_type"] = "scalar"
    write("kalshi_scalar_market.json", envelope("markets", [scalar]))
    print(f"  scalar (doc-derived): {markets[0]['ticker']} market_type binary -> scalar")


# ------------------------------------------------------------------ Polymarket captures


def gamma(path: str) -> tuple[int, bytes]:
    return get(f"{GAMMA}{path}", compressed=True)


def polymarket_sample() -> None:
    print("Polymarket 200-market sample")
    status, page1 = gamma("/markets/keyset?limit=100")
    cursor = json.loads(page1).get("next_cursor")
    assert status == 200 and cursor
    status, page2 = gamma(
        "/markets/keyset?limit=100&after_cursor=" + urllib.parse.quote(cursor, safe="")
    )
    assert status == 200
    write("polymarket_markets_keyset_1.json", page1)
    write("polymarket_markets_keyset_2.json", page2)
    markets = json.loads(page1)["markets"] + json.loads(page2)["markets"]
    assert len(markets) == 200 and len({m["id"] for m in markets}) == 200
    assert {m["version"] for m in markets} == {"v1"}
    event_ids = sorted({str(e["id"]) for m in markets for e in (m.get("events") or [])})
    print(f"  200 markets reference {len(event_ids)} events: {', '.join(event_ids)}")
    query = "/events/keyset?limit=100" + "".join(f"&id={quote(e)}" for e in event_ids)
    status, events_page = gamma(query)
    decoded = json.loads(events_page)
    assert status == 200 and len(decoded["events"]) == len(event_ids)
    owners: dict[str, list[str]] = {}
    for event in decoded["events"]:
        for member in event.get("markets") or []:
            owners.setdefault(str(member["id"]), []).append(str(event["id"]))
    missing = [m["id"] for m in markets if m["id"] not in owners]
    shared = {k: v for k, v in owners.items() if len(v) > 1}
    print(f"  sampled not listed: {len(missing)}; listed by two events: {len(shared)}")
    write("polymarket_events_keyset_200.json", events_page)


def polymarket_shape() -> None:
    print("Polymarket shape fixtures")
    status, body = gamma(f"/markets/keyset?limit=100&id={V1_MARKET_ID}")
    market = json.loads(body)["markets"][0]
    assert status == 200 and market["version"] == "v1" and market["positionIds"]
    write("polymarket_v1_market.json", body)
    status, event_body = gamma(f"/events/keyset?limit=100&id={V1_EVENT_ID}")
    event = json.loads(event_body)["events"][0]
    assert str(market["id"]) in {str(m["id"]) for m in event.get("markets") or []}
    write("polymarket_v1_event.json", event_body)
    print(f"  v1 market {market['id']} in event {event['id']}")

    v2 = dict(market)
    v2["version"] = "v2"
    write("polymarket_v2_market.json", envelope("markets", [v2]))
    v2_null = dict(v2)
    v2_null["clobTokenIds"] = None
    write("polymarket_v2_null_clob_market.json", envelope("markets", [v2_null]))
    print(f"  v2 (doc-derived): {market['id']} version v1 -> v2, positionIds kept verbatim")

    status, body = gamma(f"/events/keyset?limit=100&id={NEGRISK_EVENT_ID}")
    event = json.loads(body)["events"][0]
    assert status == 200 and event["enableNegRisk"] is True
    members = event.get("markets") or []
    write("polymarket_negrisk_event.json", body)
    # `/markets/keyset?id=` returned 2 of the 15 members in a 2026-12-16 probe, so the
    # markets frame is the event's own nested market objects, re-enveloped verbatim.
    write("polymarket_negrisk_markets.json", envelope("markets", members))
    print(
        f"  negRisk event {NEGRISK_EVENT_ID}: {len(members)} nested members; "
        f"versions {sorted({m.get('version') for m in members})}; "
        f"negRisk {sorted({m.get('negRisk') for m in members})}"
    )


def main() -> None:
    print(f"captured_at_utc = {datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}")
    kalshi_sample()
    kalshi_shape()
    polymarket_sample()
    polymarket_shape()
    print(f"finished_at_utc = {datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}")


if __name__ == "__main__":
    main()
