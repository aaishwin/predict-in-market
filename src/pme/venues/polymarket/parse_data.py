from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from pydantic import ValidationError

from pme.contracts import (
    UNSET_PROPOSED_PRICE,
    ReasonCode,
    Refusal,
    Resolution,
    parse_price_micros,
    parse_venue_float,
)
from pme.contracts.parsing import (
    as_int,
    as_list,
    as_mapping,
    checked,
    object_payload,
    refusing,
    required_text,
)
from pme.contracts.quantity import refuse
from pme.venues.polymarket.parse_fields import _BINARY_COUNT, _MICROS, _VENUE

_MAX_PRICE_CHARS = 64


@dataclass(frozen=True)
class TokenMapping:
    token_id: str
    condition_id: str
    outcome_index: int
    version: Literal["v1", "v2"]


@dataclass(frozen=True)
class PricePoint:
    ts_ms: int
    price_micros: int
    resolution_seconds: int


def epoch_ms_from_seconds(value: object, *, field: str) -> int | Refusal:
    if isinstance(value, bool) or not isinstance(value, int):
        return refuse(f"{field} is a {type(value).__name__}, not epoch seconds")
    if value < 0:
        return refuse(f"{field} is negative")
    return value * 1_000


@refusing
def price_point(entry: object, *, index: int) -> PricePoint | Refusal:
    where = f"history[{index}]"
    entry = checked(as_mapping(entry, where, "an object"))
    ts_ms = checked(epoch_ms_from_seconds(entry.get("t"), field=f"{where}.t"))
    raw_price = entry.get("p")
    if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float, str, Decimal)):
        return refuse(f"{where}.p is a {type(raw_price).__name__}, not a venue number")
    try:
        price = parse_venue_float(raw_price)
    except (TypeError, ValueError) as exc:
        return refuse(f"{where}.p is not a usable price: {exc}")
    if not 0 <= price <= _MICROS:
        return refuse(f"{where}.p is outside [0, {_MICROS}] micros: {price}")
    interval = checked(as_int(entry.get("resolution_seconds"), f"{where}.resolution_seconds"))
    return PricePoint(ts_ms=ts_ms, price_micros=price, resolution_seconds=interval)


@refusing
def parse_price_history(
    payload: Mapping[str, Any], *, ts_recv_ms: int
) -> tuple[PricePoint, ...] | Refusal:
    fields = checked(object_payload(payload, expected="price history body"))
    history = checked(as_list(fields.get("history"), "history", "an array of points"))
    points = [checked(price_point(entry, index=index)) for index, entry in enumerate(history)]
    if points and points[-1].resolution_seconds == 0:
        points = points[:-1]
    return tuple(points)


@refusing
def token_mapping(entry: object, *, index: int) -> TokenMapping | Refusal:
    where = f"tokens[{index}]"
    entry = checked(as_mapping(entry, where, "an object"))
    token_id = checked(required_text(entry, "token_id", where=where))
    condition_id = checked(required_text(entry, "condition_id", where=where))
    outcome_index = checked(as_int(entry.get("outcome_index"), f"{where}.outcome_index"))
    version = entry.get("version")
    if version not in ("v1", "v2"):
        return refuse(f"{where}.version is a {type(version).__name__}, not 'v1' or 'v2'")
    return TokenMapping(token_id, condition_id, outcome_index, version)


@refusing
def parse_tokens(payload: object, *, ts_recv_ms: int) -> tuple[TokenMapping, ...] | Refusal:
    payload = checked(as_list(payload, "token page", "a JSON array"))
    if not payload:
        return refuse("token page is an empty array: no token was answered")
    return tuple(checked(token_mapping(entry, index=index)) for index, entry in enumerate(payload))


def proposed_price_micros(value: object) -> int | Refusal | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
        return refuse(f"proposed_price is a {type(value).__name__}, not a venue price")
    text = value if isinstance(value, str) else str(value)
    if len(text) > _MAX_PRICE_CHARS:
        return refuse(f"proposed_price is {len(text)} characters, which no price is")
    stripped = text.strip()
    try:
        decoded = Decimal(stripped)
    except InvalidOperation:
        return refuse("proposed_price is not a decimal")
    if decoded == UNSET_PROPOSED_PRICE:
        return None
    return parse_price_micros(stripped)


@refusing
def parse_resolution(payload: Mapping[str, Any], *, ts_recv_ms: int) -> Resolution | Refusal:
    fields = checked(object_payload(payload, expected="resolution object"))
    market_id = checked(required_text(fields, "condition_id"))
    status = checked(required_text(fields, "status"))
    payouts = fields.get("payouts")
    if not isinstance(payouts, list) or len(payouts) != _BINARY_COUNT:
        return refuse(
            f"{market_id}: payouts is not the {_BINARY_COUNT}-sided pair a binary "
            "resolution carries",
            reason=ReasonCode.SCALAR_OR_COMBO,
        )
    for index, payout in enumerate(payouts):
        checked(as_int(payout, f"payouts[{index}]", "integer micro-USDC", None))
    proposed_price = checked(proposed_price_micros(fields.get("proposed_price")))
    settlement_value_micros: int | None = None
    final_price = fields.get("final_price")
    if final_price is not None:
        try:
            converted = parse_venue_float(final_price)
        except (TypeError, ValueError) as exc:
            return refuse(f"{market_id}: final_price is not a usable price: {exc}")
        if not 0 <= converted <= _MICROS:
            return refuse(f"{market_id}: final_price is outside [0, {_MICROS}] micros: {converted}")
        settlement_value_micros = converted
    try:
        return Resolution(
            venue=_VENUE,
            market_id=market_id,
            observed_at_ms=ts_recv_ms,
            status=status,
            payouts_micro_usdc=(payouts[0], payouts[1]),
            settlement_value_micros=settlement_value_micros,
            proposed_price=proposed_price,
        )
    except ValidationError as exc:
        return refuse(
            f"{market_id} did not form a valid Resolution: {exc.error_count()} field(s) rejected"
        )


def page_items(payload: Mapping[str, Any]) -> tuple[Mapping[str, Any], ...] | Refusal:
    fields = object_payload(payload, expected="keyset page")
    if isinstance(fields, Refusal):
        return fields
    items = fields.get("markets")
    if not isinstance(items, list):
        return refuse(f"keyset page markets is a {type(items).__name__}, not an array")
    for index, item in enumerate(items):
        if not isinstance(item, Mapping):
            return refuse(f"markets[{index}] is a {type(item).__name__}, not an object")
    return tuple(items)


def next_cursor(payload: Mapping[str, Any]) -> str | Refusal | None:
    fields = object_payload(payload, expected="keyset page")
    if isinstance(fields, Refusal):
        return fields
    value = fields.get("next_cursor")
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        return refuse(f"next_cursor is a {type(value).__name__}, not a string")
    return value
