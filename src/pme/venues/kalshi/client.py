from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from pme.platform.clock import Clock
from pme.platform.http import MAX_RESPONSE_BYTES, read_capped, shared_client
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


@dataclass(frozen=True)
class Retry:
    status: int
    reason: str


@dataclass(frozen=True)
class Fail:
    status: int
    reason: str
    ok: bool


def classify_status(status: int, error_code: str | None) -> Retry | Fail:
    if 200 <= status < 300:
        return Fail(status=status, reason=f"{status}: the venue answered", ok=True)
    if status == 429:
        return Retry(
            status=status,
            reason="429: rate limited by the venue; wait, then try the same request again",
        )
    if status in (500, 503):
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
    if "event_ticker" in query or "tickers" in query:
        return ExhaustedReason.SINGLE_FETCH
    return None


_PATH_FORBIDDEN = frozenset("/?#%\\")


def _path_value(endpoint: Endpoint, name: str, value: str) -> str:
    refused = value in ("", ".", "..") or any(
        char in _PATH_FORBIDDEN or char.isspace() or not char.isprintable() for char in value
    )
    if refused:
        raise ValueError(f"{endpoint.name}: path parameter {name}={value!r} would change the path")
    return value


def format_path(endpoint: Endpoint, **path_params: str) -> str:
    for name, value in path_params.items():
        _path_value(endpoint, name, value)
    try:
        return endpoint.name.format(**path_params)
    except KeyError as exc:
        raise ValueError(f"{endpoint.name}: missing path parameter {exc.args[0]!r}") from exc


def _as_int(endpoint: Endpoint, name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{endpoint.name}: {name} must be an integer, got {value!r}")
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{endpoint.name}: {name} must be an integer, got {value!r}") from exc


def _wire_query(
    endpoint: Endpoint, query: Mapping[str, QueryValue] | None
) -> tuple[tuple[str, str], ...]:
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
            await self._budget.acquire(endpoint, items)
            status, raw, headers = await self._exchange(path, params, signer)
            error_code, _message = decode_error(raw, status)
            verdict = classify_status(status, error_code)
            if isinstance(verdict, Fail):
                if status == 401:
                    raise_for_clock_skew(status, error_code)
                return self._settle(status, raw, headers)
            if attempt >= len(delays):
                return self._settle(status, raw, headers)
            await asyncio.sleep(delays[attempt])
            attempt += 1

    def _signer_for(self, endpoint: Endpoint, authenticated: bool) -> Signer | None:
        if not authenticated:
            return None
        if self._signer is None:
            raise ValueError(f"{endpoint.name}: an authenticated call needs a Signer")
        return self._signer

    async def _exchange(
        self, path: str, params: tuple[tuple[str, str], ...], signer: Signer | None
    ) -> tuple[int, bytes, dict[str, str]]:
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
        try:
            decoded = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            decoded = None
        payload = decoded if isinstance(decoded, dict) else {}
        return KalshiResponse(raw=raw, payload=payload, status=status, headers=headers)
