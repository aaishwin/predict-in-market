from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from pme.contracts import ReasonCode, Refusal
from pme.platform.clock import Clock
from pme.platform.http import MAX_RESPONSE_BYTES, read_capped, shared_client
from pme.platform.metrics import http_429_total, http_request_duration_ms
from pme.platform.retry import RetryPolicy, parse_retry_after
from pme.venues.polymarket.limits import Budget, Endpoint

VENUE_LABEL = "polymarket"

QueryValue = str | int | None | tuple[str, ...] | list[str]

Query = Mapping[str, QueryValue] | Sequence[tuple[str, QueryValue]]

Body = Mapping[str, Any] | list[Any] | bytes

Sleep = Callable[[float], Awaitable[None]]

DEFAULT_POLICY = RetryPolicy()

REFUSAL_REASONS: dict[int, str] = {
    400: "bad request; a batch id list is POST-body only",
    405: "method not allowed; a batch id list is POST-body only",
    410: "gone; the route was retired and its data moved to another surface",
    422: "unprocessable; an argument is outside the documented range",
}


@dataclass(frozen=True)
class VenueResponse:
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


@dataclass(frozen=True)
class Envelope:
    error: str | None
    code: str | None
    parameter: str | None
    retryable: bool | None
    trace_id: str | None


def classify_status(status: int, envelope: Envelope | None) -> Retry | Fail:
    if 200 <= status < 300:
        return Fail(status=status, reason=f"{status}: the venue answered", ok=True)
    if status == 425:
        return Retry(
            status=status,
            reason="425: the venue is restarting; wait for its Retry-After, else back off",
        )
    if status == 429:
        return Retry(
            status=status,
            reason="429: throttled by the venue; honour Retry-After, else full jitter",
        )
    if 500 <= status < 600:
        return Retry(status=status, reason=f"{status}: venue-side failure; retry may succeed")
    if status in REFUSAL_REASONS:
        return Fail(
            status=status,
            ok=False,
            reason=f"{status}: {REFUSAL_REASONS[status]}{_note(envelope)}",
        )
    if 400 <= status < 500:
        return Fail(
            status=status,
            ok=False,
            reason=f"{status}: the request is refused; a retry cannot help{_note(envelope)}",
        )
    return Fail(
        status=status,
        ok=False,
        reason=(
            f"{status}: not a status this client handles; redirects are refused rather than "
            "followed, and a 1xx is not a final answer"
        ),
    )


def _note(envelope: Envelope | None) -> str:
    if envelope is None:
        return ""
    facts = [
        f"{name}={value}"
        for name, value in (
            ("code", envelope.code),
            ("parameter", envelope.parameter),
            ("trace_id", envelope.trace_id),
        )
        if value is not None
    ]
    if envelope.retryable is False:
        facts.append("the venue declares it non-retryable")
    return f" ({', '.join(facts)})" if facts else ""


def _json_object(raw: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _envelope(payload: Mapping[str, Any]) -> Envelope | None:
    error = payload.get("error")
    code = payload.get("code")
    parameter = payload.get("parameter")
    retryable = payload.get("retryable")
    trace_id = payload.get("trace_id")
    envelope = Envelope(
        error=error if isinstance(error, str) else None,
        code=code if isinstance(code, str) else None,
        parameter=parameter if isinstance(parameter, str) else None,
        retryable=retryable if isinstance(retryable, bool) else None,
        trace_id=trace_id if isinstance(trace_id, str) else None,
    )
    if all(
        value is None
        for value in (
            envelope.error,
            envelope.code,
            envelope.parameter,
            envelope.retryable,
            envelope.trace_id,
        )
    ):
        return None
    return envelope


def decode_envelope(raw: bytes) -> Envelope | None:
    return _envelope(_json_object(raw))


def decode_body(raw: bytes) -> object | Refusal:
    try:
        decoded: object = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return Refusal(
            reason=ReasonCode.TICK_OFF_GRID,
            detail=f"body is not JSON text ({len(raw)} bytes)",
        )
    return decoded


def recv_ms(clock: Clock) -> int:
    return int(clock.now_s() * 1000)


_PATH_FORBIDDEN = frozenset("?#%\\")


def check_path(path: str) -> str:
    if not path.startswith("/"):
        raise ValueError(
            f"a venue path is relative to the base URL and starts with '/', got {path!r}"
        )
    segments = path.split("/")
    if any(segment in (".", "..") for segment in segments):
        raise ValueError(f"path {path!r} would change the route it names")
    if "//" in path:
        raise ValueError(f"path {path!r} carries an empty segment, which would change the route")
    for char in path:
        if char in _PATH_FORBIDDEN or char.isspace() or not char.isprintable():
            raise ValueError(f"path {path!r} carries {char!r}, which would change the request")
    return path


def _as_limit(endpoint: Endpoint, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{endpoint.name}: limit must be an integer, got {value!r}")
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{endpoint.name}: limit must be an integer, got {value!r}") from exc


def _wire_query(endpoint: Endpoint, query: Query) -> tuple[tuple[str, str], ...]:
    source: Iterable[tuple[str, QueryValue]] = (
        query.items() if isinstance(query, Mapping) else query
    )
    pairs: list[tuple[str, str]] = []
    for name, value in source:
        if value is None:
            continue
        if name == "limit":
            pairs.append((name, str(endpoint.clamp_limit(_as_limit(endpoint, value)))))
        elif isinstance(value, (tuple, list)):
            pairs.extend((name, str(item)) for item in value)
        else:
            pairs.append((name, str(value)))
    return tuple(pairs)


def _delay(headers: Mapping[str, str], fallback: float) -> float:
    retry_after = parse_retry_after(headers.get("retry-after"))
    return fallback if retry_after is None else retry_after


def route_label(endpoint: Endpoint) -> str:
    return f"{VENUE_LABEL}:{endpoint.surface}:{endpoint.name}"


class PolymarketClient:
    def __init__(
        self,
        base_url: str,
        budget: Budget,
        clock: Clock,
        *,
        client: httpx.AsyncClient | None = None,
        policy: RetryPolicy = DEFAULT_POLICY,
        max_bytes: int = MAX_RESPONSE_BYTES,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        self._budget = budget
        self._policy = policy
        self._max_bytes = max_bytes
        self._sleep = sleep
        self._client = shared_client(base_url=base_url, client=client, max_bytes=max_bytes)

    async def request(
        self,
        endpoint: Endpoint,
        *,
        path: str,
        query: Query = (),
        body: Body | None = None,
        items: int = 1,
    ) -> VenueResponse:
        endpoint.check_items(items)
        check_path(path)
        if body is not None and endpoint.method != "POST":
            raise ValueError(
                f"{endpoint.name}: is a {endpoint.method} route; a body would be sent as a POST"
            )
        method = "POST" if body is not None else "GET"
        params = _wire_query(endpoint, query)
        delays = self._policy.schedule()
        attempt = 0
        while True:
            await self._budget.acquire(endpoint, items)
            status, raw, headers = await self._timed_exchange(endpoint, method, path, params, body)
            payload = _json_object(raw)
            if status == 429:
                http_429_total.labels(venue=VENUE_LABEL).inc()
            answer = VenueResponse(raw=raw, payload=payload, status=status, headers=headers)
            verdict = classify_status(status, _envelope(payload))
            if isinstance(verdict, Fail) or attempt >= len(delays):
                return answer
            await self._sleep(_delay(headers, delays[attempt]))
            attempt += 1

    async def _timed_exchange(
        self,
        endpoint: Endpoint,
        method: str,
        path: str,
        params: tuple[tuple[str, str], ...],
        body: Body | None,
    ) -> tuple[int, bytes, dict[str, str]]:
        label = http_request_duration_ms.labels(route=route_label(endpoint), method=method)
        started = time.perf_counter()
        try:
            return await self._exchange(method, path, params, body)
        finally:
            label.observe((time.perf_counter() - started) * 1000)

    async def _exchange(
        self, method: str, path: str, params: tuple[tuple[str, str], ...], body: Body | None
    ) -> tuple[int, bytes, dict[str, str]]:
        send: dict[str, Any] = {"params": params}
        if isinstance(body, bytes):
            send["content"] = body
        elif body is not None:
            send["json"] = body
        request = self._client.build_request(method, path, **send)
        response = await self._client.send(request, stream=True)
        try:
            raw = await read_capped(response, max_bytes=self._max_bytes)
            return response.status_code, raw, dict(response.headers)
        finally:
            await response.aclose()
