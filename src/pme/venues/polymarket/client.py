import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import astuple, dataclass
from typing import Any

import httpx

from pme.contracts import Refusal
from pme.contracts.quantity import refuse
from pme.platform.clock import Clock
from pme.platform.http import MAX_RESPONSE_BYTES, Fail, Retry, send_capped, shared_client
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
class Envelope:
    error: str | None
    code: str | None
    parameter: str | None
    retryable: bool | None
    trace_id: str | None


def classify_status(status: int, envelope: Envelope | None) -> Retry | Fail:
    if 200 <= status < 300:
        return Fail(status, f"{status}: the venue answered", True)
    if status == 425:
        return Retry(
            status, "425: the venue is restarting; wait for its Retry-After, else back off"
        )
    if status == 429:
        return Retry(status, "429: throttled by the venue; honour Retry-After, else full jitter")
    if 500 <= status < 600:
        return Retry(status, f"{status}: venue-side failure; retry may succeed")
    if status in REFUSAL_REASONS:
        return Fail(status, f"{status}: {REFUSAL_REASONS[status]}{note(envelope)}", False)
    if 400 <= status < 500:
        return Fail(
            status,
            f"{status}: the request is refused; a retry cannot help{note(envelope)}",
            False,
        )
    return Fail(
        status,
        f"{status}: not a status this client handles; redirects are refused rather than "
        "followed, and a 1xx is not a final answer",
        False,
    )


def note(envelope: Envelope | None) -> str:
    if envelope is None:
        return ""
    facts = [
        f"{name}={value}"
        for name, value in vars(envelope).items()
        if name in ("code", "parameter", "trace_id") and value is not None
    ]
    if envelope.retryable is False:
        facts.append("the venue declares it non-retryable")
    return f" ({', '.join(facts)})" if facts else ""


def json_object(raw: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def envelope(payload: Mapping[str, Any]) -> Envelope | None:
    error, code, parameter, retryable, trace_id = (
        payload.get(name) for name in ("error", "code", "parameter", "retryable", "trace_id")
    )
    parsed = Envelope(
        error if isinstance(error, str) else None,
        code if isinstance(code, str) else None,
        parameter if isinstance(parameter, str) else None,
        retryable if isinstance(retryable, bool) else None,
        trace_id if isinstance(trace_id, str) else None,
    )
    return None if all(value is None for value in astuple(parsed)) else parsed


def decode_envelope(raw: bytes) -> Envelope | None:
    return envelope(json_object(raw))


def decode_body(raw: bytes) -> object | Refusal:
    try:
        decoded: object = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return refuse(f"body is not JSON text ({len(raw)} bytes)")
    return decoded


def recv_ms(clock: Clock) -> int:
    return int(clock.now_s() * 1000)


_PATH_FORBIDDEN = frozenset("?#%\\")


def check_path(path: str) -> str:
    if not path.startswith("/"):
        raise ValueError(
            f"a venue path is relative to the base URL and starts with '/', got {path!r}"
        )
    if any(segment in (".", "..") for segment in path.split("/")):
        raise ValueError(f"path {path!r} would change the route it names")
    if "//" in path:
        raise ValueError(f"path {path!r} carries an empty segment, which would change the route")
    for char in path:
        if char in _PATH_FORBIDDEN or char.isspace() or not char.isprintable():
            raise ValueError(f"path {path!r} carries {char!r}, which would change the request")
    return path


def as_limit(endpoint: Endpoint, value: object) -> int:
    reason = f"{endpoint.name}: limit must be an integer, got {value!r}"
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(reason)
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(reason) from exc


def wire_query(endpoint: Endpoint, query: Query) -> tuple[tuple[str, str], ...]:
    source: Iterable[tuple[str, QueryValue]] = (
        query.items() if isinstance(query, Mapping) else query
    )
    return tuple(
        (name, str(item))
        for name, value in source
        if value is not None
        for item in (
            (endpoint.clamp_limit(as_limit(endpoint, value)),)
            if name == "limit"
            else (value if isinstance(value, (tuple, list)) else (value,))
        )
    )


def delay(headers: Mapping[str, str], fallback: float) -> float:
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
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self._budget = budget
        self._policy = policy
        self._max_bytes = max_bytes
        self._sleep = sleep
        self._client = shared_client(base_url=base_url, client=client)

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
        params = wire_query(endpoint, query)
        delays = self._policy.schedule()
        attempt = 0
        while True:
            await self._budget.acquire(endpoint, items)
            status, raw, headers = await self.timed_exchange(endpoint, method, path, params, body)
            payload = json_object(raw)
            if status == 429:
                http_429_total.labels(venue=VENUE_LABEL).inc()
            verdict = classify_status(status, envelope(payload))
            if isinstance(verdict, Fail) or attempt >= len(delays):
                return VenueResponse(raw, payload, status, headers)
            await self._sleep(delay(headers, delays[attempt]))
            attempt += 1

    async def timed_exchange(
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
            return await self.exchange(method, path, params, body)
        finally:
            label.observe((time.perf_counter() - started) * 1000)

    async def exchange(
        self, method: str, path: str, params: tuple[tuple[str, str], ...], body: Body | None
    ) -> tuple[int, bytes, dict[str, str]]:
        send: dict[str, Any] = {"params": params}
        if body is not None:
            send["content" if isinstance(body, bytes) else "json"] = body
        request = self._client.build_request(method, path, **send)
        return await send_capped(self._client, request, self._max_bytes)
