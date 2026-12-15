import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from pme.platform.clock import Clock
from pme.platform.http import MAX_RESPONSE_BYTES, Fail, Retry, send_capped, shared_client
from pme.platform.metrics import http_429_total
from pme.platform.pagination import ExhaustedReason
from pme.platform.retry import RetryPolicy
from pme.venues.kalshi.auth import TIMESTAMP_EXPIRED_CODE, Signer, raise_for_clock_skew
from pme.venues.kalshi.limits import Budget, Endpoint

QueryValue = str | int | None | tuple[str, ...] | list[str]

DEFAULT_POLICY = RetryPolicy()


@dataclass(frozen=True)
class KalshiResponse:
    raw: bytes
    payload: dict[str, Any]
    status: int
    headers: Mapping[str, str]


def classify_status(status: int, error_code: str | None) -> Retry | Fail:
    def refused(reason: str) -> Fail:
        return Fail(status, reason, False)

    if 200 <= status < 300:
        return Fail(status, f"{status}: the venue answered", True)
    if status == 429:
        return Retry(
            status, "429: rate limited by the venue; wait, then try the same request again"
        )
    if status in (500, 503):
        return Retry(status, f"{status}: venue-side failure; retry may succeed")
    if status == 401 and error_code == TIMESTAMP_EXPIRED_CODE:
        return refused(
            f"401 {error_code}: the venue rejected our timestamp, so the local clock is "
            "behind; sync it instead of retrying"
        )
    if 400 <= status < 500:
        return refused(f"{status}: the request or the credential is refused; a retry cannot help")
    return refused(
        f"{status}: not a status this client handles; redirects are refused rather than "
        "followed, and a 1xx is not a final answer"
    )


def decode_error(raw: bytes, status: int) -> tuple[str | None, str | None]:
    if 200 <= status < 300:
        return (None, None)
    try:
        body = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None
    if not isinstance(body, dict):
        return (None, None)
    envelope = body.get("error")
    source = envelope if isinstance(envelope, dict) else body
    code, message = (source.get(name) for name in ("code", "message"))
    return (code if isinstance(code, str) else None, message if isinstance(message, str) else None)


def single_fetch_reason(query: Mapping[str, Any]) -> ExhaustedReason | None:
    return ExhaustedReason.SINGLE_FETCH if "event_ticker" in query or "tickers" in query else None


_PATH_FORBIDDEN = frozenset("/?#%\\")


def path_value(endpoint: Endpoint, name: str, value: str) -> str:
    if value in ("", ".", "..") or any(
        char in _PATH_FORBIDDEN or char.isspace() or not char.isprintable() for char in value
    ):
        raise ValueError(f"{endpoint.name}: path parameter {name}={value!r} would change the path")
    return value


def format_path(endpoint: Endpoint, **path_params: str) -> str:
    for name, value in path_params.items():
        path_value(endpoint, name, value)
    try:
        return endpoint.name.format(**path_params)
    except KeyError as exc:
        raise ValueError(f"{endpoint.name}: missing path parameter {exc.args[0]!r}") from exc


def as_int(endpoint: Endpoint, name: str, value: object) -> int:
    reason = f"{endpoint.name}: {name} must be an integer, got {value!r}"
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(reason)
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(reason) from exc


def wire_query(
    endpoint: Endpoint, query: Mapping[str, QueryValue] | None
) -> tuple[tuple[str, str], ...]:
    pairs: list[tuple[str, str]] = []
    for name, value in (query or {}).items():
        if value is None:
            continue
        if name in ("limit", "depth"):
            clamp = endpoint.clamp_limit if name == "limit" else endpoint.clamp_depth
            pairs.append((name, str(clamp(as_int(endpoint, name, value)))))
        elif isinstance(value, (tuple, list)):
            pairs.extend((name, item) for item in value)
        else:
            pairs.append((name, str(value)))
    return tuple(pairs)


class KalshiClient:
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
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self._budget = budget
        self._signer = signer
        self._policy = policy
        self._max_bytes = max_bytes
        self._client = shared_client(base_url=base_url, client=client)

    async def get(
        self,
        endpoint: Endpoint,
        *,
        path_params: Mapping[str, str] | None = None,
        query: Mapping[str, QueryValue] | None = None,
        items: int = 1,
        authenticated: bool = False,
    ) -> KalshiResponse:
        path = format_path(endpoint, **dict(path_params or {}))
        params = wire_query(endpoint, query)
        tickers = (query or {}).get("tickers")
        if isinstance(tickers, (tuple, list)) and items != len(tickers):
            raise ValueError(
                f"{endpoint.name}: a batch of {len(tickers)} tickers is charged as "
                f"{len(tickers)} items, not {items}"
            )
        signer = self.signer_for(endpoint, authenticated)

        delays = self._policy.schedule()
        attempt = 0
        while True:
            await self._budget.acquire(endpoint, items)
            status, raw, headers = await self.exchange(path, params, signer)
            if status == 429:
                http_429_total.labels(venue="kalshi").inc()
            error_code, _message = decode_error(raw, status)
            verdict = classify_status(status, error_code)
            if isinstance(verdict, Fail) or attempt >= len(delays):
                if isinstance(verdict, Fail) and status == 401:
                    raise_for_clock_skew(status, error_code)
                return self.settle(status, raw, headers)
            await asyncio.sleep(delays[attempt])
            attempt += 1

    def signer_for(self, endpoint: Endpoint, authenticated: bool) -> Signer | None:
        if authenticated and self._signer is None:
            raise ValueError(f"{endpoint.name}: an authenticated call needs a Signer")
        return self._signer if authenticated else None

    async def exchange(
        self, path: str, params: tuple[tuple[str, str], ...], signer: Signer | None
    ) -> tuple[int, bytes, dict[str, str]]:
        request = self._client.build_request("GET", path, params=params)
        if signer is not None:
            request.headers.update(signer.headers("GET", request.url.path))
        return await send_capped(self._client, request, self._max_bytes)

    def settle(self, status: int, raw: bytes, headers: dict[str, str]) -> KalshiResponse:
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            decoded = None
        return KalshiResponse(raw, decoded if isinstance(decoded, dict) else {}, status, headers)
