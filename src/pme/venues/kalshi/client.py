"""The Kalshi REST client: one GET per call, signed per attempt, charged per attempt.

Four properties this module exists to hold, none of them guessable from a path name:

* ``KalshiResponse.raw`` is the exact bytes the venue sent (P6-D11). Phase 8 cannot import
  ``venues``, so it builds a ``RawFrame`` from these bytes; re-serialising the decoded
  payload records a byte string the venue never wrote, and a bronze row that disagrees
  with the venue's own bytes cannot be re-verified against it.
* there is no cursor loop here. ``/markets``, ``/markets/trades`` and
  ``/historical/markets`` answer 200 with page 1 for a cursor they do not honour, so a loop
  that trusts ``next_cursor`` re-reads page 1 forever and looks like a healthy sync. The
  loop belongs to ``pagination.advance``, which sees the pages; this client issues exactly
  one request per attempt, which is also what makes an ``event_ticker``-only request one
  unpaged fetch.
* the budget is charged per attempt, not per call (P6-D8). A retry is a second request the
  venue counts, and the order-book batch charges per member ticker, so a single charge
  would under-throttle the path that runs during capture and a 429 storm there opens a gap
  no backfill can close.
* the signer is called per attempt with a fresh timestamp. The venue's window is 30 s, so
  headers captured on a request object go stale across retries and present as
  ``INVALID_API_KEY_SIGNATURE``.

``classify_status`` and ``decode_error`` are module-level and pure so a table test drives
every status through them with no transport, and so the shell below holds almost no
branching of its own.

The connection pool is **not** owned here: ``platform.http.shared_client`` owns one client
per process (P6-D9), so this class has no ``close``. A per-caller close would tear down the
pool another venue package is using; ``platform.http.close_shared_client`` is the
process-shutdown hook.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from pme.platform.clock import Clock
from pme.platform.http import MAX_RESPONSE_BYTES, read_capped, shared_client
from pme.platform.retry import RetryPolicy
from pme.venues.kalshi.auth import TIMESTAMP_EXPIRED_CODE, Signer, raise_for_clock_skew
from pme.venues.kalshi.limits import Budget, Endpoint
from pme.venues.kalshi.pagination import ExhaustedReason

# One query value as a caller supplies it: a scalar, `None` to leave the parameter off
# entirely, or a repeatable parameter (`tickers`) whose order is the request order.
QueryValue = str | int | None | tuple[str, ...] | list[str]

# Frozen, so one shared default is safe to hold; ruff refuses a call in a default and a
# per-instance rebuild would only restate the same three numbers.
DEFAULT_POLICY = RetryPolicy()


@dataclass(frozen=True)
class KalshiResponse:
    """One venue answer, with the bytes that produced it.

    `raw` is carried beside `payload` on purpose (P6-D11): a decoded dict re-serialised is
    a different byte string, and Phase 8 builds its `RawFrame` from `raw`.
    """

    raw: bytes
    payload: dict[str, Any]
    status: int
    headers: Mapping[str, str]


@dataclass(frozen=True)
class Retry:
    """Try the same request again after a delay; `reason` says why."""

    status: int
    reason: str


@dataclass(frozen=True)
class Fail:
    """Stop: this response is the answer, whether it is a 200 or a 400.

    `ok` is True for a 2xx because `classify_status` is total — every status maps to a
    decision, and a 2xx is a decision to hand the payload back, not a fourxx refusal.
    """

    status: int
    reason: str
    ok: bool


def classify_status(status: int, error_code: str | None) -> Retry | Fail:
    """What one status means here: try again, or stop and hand the answer back.

    Total by construction, so a status the venue adds cannot fall through an unhandled
    branch. `error_code` is read for the one case it changes: a 401 whose code is
    `header_timestamp_expired` is still never retried, but its reason must name the clock,
    because "sync the clock" and "fix the key" are different operator actions that the
    status alone cannot tell apart.
    """
    if 200 <= status < 300:
        return Fail(status=status, reason=f"{status}: the venue answered", ok=True)
    if status == 429:
        return Retry(
            status=status,
            reason="429: rate limited by the venue; wait, then try the same request again",
        )
    if status in (500, 503):
        # The body may be anything, including an HTML maintenance page: the status alone
        # says the venue failed, and the same request may well succeed.
        return Retry(status=status, reason=f"{status}: venue-side failure; retry may succeed")
    if status == 401 and error_code == TIMESTAMP_EXPIRED_CODE:
        return Fail(
            status=status,
            ok=False,
            reason=(
                f"401 {error_code}: the venue rejected our timestamp, so the local clock is "
                "behind; sync it instead of retrying"
            ),
        )
    if 400 <= status < 500:
        # A 400 is a bad request: the same bytes cannot start working. 401/403/404/409 are
        # a credential or a permanent answer. Retrying any of them multiplies load and
        # changes nothing.
        return Fail(
            status=status,
            ok=False,
            reason=f"{status}: the request or the credential is refused; a retry cannot help",
        )
    return Fail(
        status=status,
        ok=False,
        reason=(
            f"{status}: not a status this client handles; redirects are refused rather than "
            "followed, and a 1xx is not a final answer"
        ),
    )


def decode_error(raw: bytes, status: int) -> tuple[str | None, str | None]:
    """`(code, message)` from either documented error shape, or `(None, None)`.

    Kalshi answers both `{"error": {"code", "message", "details"}}` and a top-level
    `{"code", "message", "details"}`. Reading only one of them silently loses every error
    code of the other, and the 401 clock guard is exactly the branch that needs one. A
    body that is not a JSON object is `(None, None)`: a venue whose contract is JSON is
    allowed a bad day without the decoder raising on it.

    `status` is read to stop at a 2xx: a success carries no error envelope, so the success
    path never pays for a parse it does not use and a stray `code` field in a 200 body
    cannot be mistaken for a refusal.
    """
    if 200 <= status < 300:
        return (None, None)
    try:
        body = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return (None, None)
    if not isinstance(body, dict):
        return (None, None)
    envelope = body.get("error")
    source = envelope if isinstance(envelope, dict) else body
    code = source.get("code")
    message = source.get("message")
    return (
        code if isinstance(code, str) else None,
        message if isinstance(message, str) else None,
    )


def single_fetch_reason(query: Mapping[str, Any]) -> ExhaustedReason | None:
    """Why this request is one unpaged fetch, or None when the venue pages it.

    An `event_ticker`-only or `tickers`-only request is never paged, and the venue silently
    returns page 1 for any cursor. Phase 8 combines this with `Page.exhausted_reason`, so
    the caller states `SINGLE_FETCH` up front instead of the guard inferring exhaustedness
    from a replay.
    """
    if "event_ticker" in query or "tickers" in query:
        return ExhaustedReason.SINGLE_FETCH
    return None


# Characters that end the path segment, start a query or fragment, or are decoded back into
# one by the venue. `%` is refused rather than encoded because `%2e%2e` encodes to itself and
# the venue's own decode would recreate the `..` this guard exists to stop.
_PATH_FORBIDDEN = frozenset("/?#%\\")


def _path_value(endpoint: Endpoint, name: str, value: str) -> str:
    """One placeholder value, refused when it could change the route it is filled into.

    `..` is the case a path shape cannot show: httpx normalises `/markets/../orderbook` to
    `/orderbook`, so an accepted value silently reaches a different endpoint than the
    caller named.
    """
    refused = value in ("", ".", "..") or any(
        char in _PATH_FORBIDDEN or char.isspace() or not char.isprintable() for char in value
    )
    if refused:
        raise ValueError(f"{endpoint.name}: path parameter {name}={value!r} would change the path")
    return value


def format_path(endpoint: Endpoint, **path_params: str) -> str:
    """`endpoint.name` with its placeholders filled, or `ValueError` naming what is wrong.

    Every value is checked by `_path_value` before it is substituted, so a value that would
    change the path, split off a query string or traverse a segment is refused rather than
    sent.
    """
    for name, value in path_params.items():
        _path_value(endpoint, name, value)
    try:
        return endpoint.name.format(**path_params)
    except KeyError as exc:
        raise ValueError(f"{endpoint.name}: missing path parameter {exc.args[0]!r}") from exc


def _as_int(endpoint: Endpoint, name: str, value: object) -> int:
    """The value as an int, refusing anything that would silently change on the way."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{endpoint.name}: {name} must be an integer, got {value!r}")
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{endpoint.name}: {name} must be an integer, got {value!r}") from exc


def _wire_query(
    endpoint: Endpoint, query: Mapping[str, QueryValue] | None
) -> tuple[tuple[str, str], ...]:
    """The query as repeated name/value pairs, clamped by the endpoint table.

    A pair list rather than a dict because `tickers` is sent as repeated parameters in
    request order — a comma-joined string or a JSON body is not what the venue reads — and
    a dict would collapse the repeats. Every clamp runs here, before the budget is charged
    and before a socket is touched, so a value the table refuses costs nothing.
    """
    pairs: list[tuple[str, str]] = []
    for name, value in (query or {}).items():
        if value is None:
            continue
        if name == "limit":
            pairs.append((name, str(endpoint.clamp_limit(_as_int(endpoint, name, value)))))
        elif name == "depth":
            pairs.append((name, str(endpoint.clamp_depth(_as_int(endpoint, name, value)))))
        elif isinstance(value, (tuple, list)):
            pairs.extend((name, item) for item in value)
        else:
            pairs.append((name, str(value)))
    return tuple(pairs)


class KalshiClient:
    """Issues one signed or public GET per attempt, through the process-wide `AsyncClient`.

    `client` goes through `shared_client`, so an injected `MockTransport` client replays
    fixtures offline and a real one pools connections for the whole process (P6-D9).
    `base_url` is `settings.kalshi_api_url` at the call site: it carries the
    `/trade-api/v2` prefix the signature covers, so no path is assembled by hand here.

    `clock` belongs to the declared dependencies of this client (plan task 9) but nothing
    in this module reads time: the `Signer` and the `Budget` each hold their own clock, and
    the retry wait is `asyncio.sleep`.
    """

    def __init__(
        self,
        base_url: str,
        budget: Budget,
        clock: Clock,
        *,
        signer: Signer | None = None,
        client: httpx.AsyncClient | None = None,
        policy: RetryPolicy = DEFAULT_POLICY,
        max_bytes: int = MAX_RESPONSE_BYTES,
    ) -> None:
        self._budget = budget
        self._signer = signer
        self._policy = policy
        self._max_bytes = max_bytes
        self._client = shared_client(base_url=base_url, client=client, max_bytes=max_bytes)

    async def get(
        self,
        endpoint: Endpoint,
        *,
        path_params: Mapping[str, str] | None = None,
        query: Mapping[str, QueryValue] | None = None,
        items: int = 1,
        authenticated: bool = False,
    ) -> KalshiResponse:
        """One GET: always a response, with the exact bytes that produced it.

        A response is always a response, never a refusal: an empty `payload` beside a
        non-2xx `status` means the body was not the documented shape, and the body itself
        is still in `raw`, so a 429 that answered with an HTML page is still a 429 to the
        caller that branches on the status (P6-D11, D-04).

        `items` is what the endpoint charges for: 1 for a page, `len(tickers)` for the
        batch, because the budget is charged per member item (P6-D8). `authenticated`
        defaults to `False`, so a public market-data GET carries no `KALSHI-ACCESS-*`
        header; a route that needs signing opts in, which makes the direction of a mistake
        a 401 the operator sees instead of a credential sent where it was never needed.
        """
        path = format_path(endpoint, **dict(path_params or {}))
        params = _wire_query(endpoint, query)
        tickers = (query or {}).get("tickers")
        if isinstance(tickers, (tuple, list)) and items != len(tickers):
            raise ValueError(
                f"{endpoint.name}: a batch of {len(tickers)} tickers is charged as "
                f"{len(tickers)} items, not {items}"
            )
        signer = self._signer_for(endpoint, authenticated)

        delays = self._policy.schedule()
        attempt = 0
        while True:
            # Per attempt, never once per call: a retry is a request the venue counts.
            await self._budget.acquire(endpoint, items)
            status, raw, headers = await self._exchange(path, params, signer)
            error_code, _message = decode_error(raw, status)
            verdict = classify_status(status, error_code)
            if isinstance(verdict, Fail):
                if status == 401:
                    # A clock fault raises here; a credential 401 falls through as an answer.
                    raise_for_clock_skew(status, error_code)
                return self._settle(status, raw, headers)
            if attempt >= len(delays):
                # The schedule is spent, so the status is the answer: the caller decides.
                return self._settle(status, raw, headers)
            await asyncio.sleep(delays[attempt])
            attempt += 1

    def _signer_for(self, endpoint: Endpoint, authenticated: bool) -> Signer | None:
        """Which signer (if any) this request carries, failing closed on a missing one."""
        if not authenticated:
            return None
        if self._signer is None:
            raise ValueError(f"{endpoint.name}: an authenticated call needs a Signer")
        return self._signer

    async def _exchange(
        self, path: str, params: tuple[tuple[str, str], ...], signer: Signer | None
    ) -> tuple[int, bytes, dict[str, str]]:
        """One request, one bounded read: the status, the exact body bytes, the headers.

        The request is built first so the signature covers `request.url.path`, which holds
        the `/trade-api/v2` prefix; a path assembled here would be missing it and every
        call would present as `INVALID_API_KEY_SIGNATURE`. Sending with `stream=True` and
        reading through `read_capped` is what makes the size cap stop the read instead of
        checking a body that is already in memory.
        """
        request = self._client.build_request("GET", path, params=params)
        if signer is not None:
            request.headers.update(signer.headers("GET", request.url.path))
        response = await self._client.send(request, stream=True)
        try:
            raw = await read_capped(response, max_bytes=self._max_bytes)
            return response.status_code, raw, dict(response.headers)
        finally:
            await response.aclose()

    def _settle(self, status: int, raw: bytes, headers: dict[str, str]) -> KalshiResponse:
        """The answer for one finished exchange, whatever the body turned out to be.

        A body that is not a JSON object becomes `payload={}` instead of a refusal: a venue
        whose contract is JSON can still answer a 429 or a 302 with an HTML page, and the
        status, the headers and the bytes are what the caller needs to decide. Refusing
        here would report a rate limit as a maintenance page and lose the `Location` of a
        redirect the caller has to act on.
        """
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            decoded = None
        payload = decoded if isinstance(decoded, dict) else {}
        return KalshiResponse(raw=raw, payload=payload, status=status, headers=headers)
