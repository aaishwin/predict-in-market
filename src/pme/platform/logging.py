"""One JSON log shape for every process, with secret redaction (anchor line 430,
line 541).

The redaction processor is the only thing standing between a signature header and the
sink: `SecretStr` protects `repr` and `model_dump`, not `json.dumps`, and a header
arriving as a plain string is not a `SecretStr` at all.

Scope, stated so nobody relies on more: redaction works on field names (a fixed
secret-key set, matched after lowercasing and `_` to `-`) and on values that expose
`get_secret_value()`, recursively through every `Mapping`, `set`, `frozenset`, `list` and
`tuple`. A container it cannot rebuild is rebuilt as a list or a tuple, never dropped: a
redaction processor that loses the log line has failed the thing it exists for. It does not
scan free text, so a caller that interpolates header material into a message
(`log.info(f"retry with {headers}")`) still leaks it. Pass header material as a dict or
a field, never as a formatted string.
"""

import logging
import sys
from collections.abc import Mapping, MutableMapping
from typing import Any

import structlog

CONTEXT_FIELDS = ("venue", "market_id", "conn_epoch", "seq", "run_id", "trace_id")

REDACTED = "***"

_SECRET_KEYS = frozenset(
    {
        "kalshi-access-signature",
        "kalshi-access-key",
        "kalshi-access-timestamp",
        "authorization",
        "api-static-token",
        "api-key",
        "password",
        "secret",
        "token",
        "private-key",
        "private-key-path",
        "secret-key",
    }
)


def _normalise(key: object) -> str:
    return str(key).lower().replace("_", "-")


def _hashable(value: Any) -> Any:
    """A hashable stand-in for a masked member that has to stay inside a `set`.

    A masked mapping is a plain `dict` and a masked sequence can be a `list`; neither can sit
    in a set, so rebuilding the set raised `TypeError: unhashable type` and dropped the whole
    log line. Unhashable containers become tuples of the same masked content, which keeps the
    redaction and gives up only the container type.
    """
    if isinstance(value, Mapping):
        return tuple((key, _hashable(item)) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return tuple(_hashable(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_hashable(item) for item in value)
    try:
        hash(value)
    except (TypeError, ValueError):
        # An unhashable leaf: a `bytearray`, a `deque`, a live view. `hash()` is the only
        # reliable test -- `memoryview` over a writeable buffer raises `ValueError`, not
        # `TypeError`, so an `isinstance` list kept missing shapes (`deque`, `dict_keys`, a
        # writable `memoryview`). `repr` is a hashable stand-in that keeps the line; the
        # redaction above it already happened.
        return repr(value)
    return value


def _mask(value: Any) -> Any:
    if hasattr(value, "get_secret_value"):
        return REDACTED
    # `Mapping`, not `MutableMapping`: a read-only view (a proxy, a frozen dict) carries the
    # same header material, and narrowing to mutable ones walked straight past it.
    if isinstance(value, Mapping):
        return {key: _mask_for_key(key, item) for key, item in value.items()}
    # A set is not a sequence, so it was never traversed: header material passed as a
    # `frozenset` reached the renderer verbatim. `type(value)(...)` keeps set vs frozenset.
    if isinstance(value, (set, frozenset)):
        masked = [_mask(item) for item in value]
        try:
            return type(value)(masked)
        except TypeError:
            # A member that masked to a dict, list or set is unhashable, so `_hashable` gives
            # it a tuple form. Without this the `except` re-raised the same `TypeError` one
            # level down and the line was lost anyway.
            return type(value)(_hashable(item) for item in masked)
    if isinstance(value, (list, tuple)):
        masked = [_mask(item) for item in value]
        if hasattr(value, "_fields"):
            # A namedtuple is built from positional fields, not an iterable, so
            # `type(value)(_mask(...) for ...)` raised `TypeError` and killed the whole log
            # call rather than redacting it. `_fields` is the namedtuple marker.
            try:
                return type(value)(*masked)
            except TypeError:
                # `_fields` is only a hint: a list subclass can carry it, and a namedtuple
                # whose `__new__` wants an argument that is not a field cannot be rebuilt.
                return masked
        try:
            return type(value)(masked)
        except TypeError:
            # A tuple subclass whose `__new__` takes N positional args and exposes no
            # `_fields` cannot be rebuilt from one iterable. A list keeps the redacted
            # values instead of dropping the log line, which is the worse failure.
            return masked
    return value


def _mask_for_key(key: object, value: Any) -> Any:
    if _normalise(key) in _SECRET_KEYS:
        return REDACTED
    return _mask(value)


def redact_event_dict(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    for key in list(event_dict):
        event_dict[key] = _mask_for_key(key, event_dict[key])
    return event_dict


_RESERVED_RECORD_KEYS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {
    "asctime",
    "message",
}


def lift_stdlib_extras(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    """Keep `logging.getLogger(...).info(msg, extra={...})` fields.

    `ProcessorFormatter` rebuilds a foreign record from a fixed key set, so an
    `extra=` field would otherwise vanish and a stdlib caller would silently lose
    the structured data it passed.
    """
    record = event_dict.get("_record")
    if isinstance(record, logging.LogRecord):
        for key, value in record.__dict__.items():
            if key not in _RESERVED_RECORD_KEYS and key not in event_dict:
                event_dict[key] = value
    return event_dict


def _shared_processors() -> list[Any]:
    return [
        structlog.contextvars.merge_contextvars,
        lift_stdlib_extras,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        redact_event_dict,
        # Without this the traceback is rendered as a repr of the tuple.
        # Locals are dropped: a frame local is exactly where a signing key or a raw
        # payload would sit, and a traceback is not a secret channel.
        structlog.processors.ExceptionRenderer(
            structlog.tracebacks.ExceptionDictTransformer(show_locals=False)
        ),
    ]


def configure_logging(level: str = "INFO") -> None:
    """Route structlog and stdlib records (uvicorn included) through one JSON chain."""
    shared = _shared_processors()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processor=structlog.processors.JSONRenderer(),
            foreign_pre_chain=shared,
        )
    )

    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())

    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True

    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )


def bind_context(**fields: Any) -> None:
    """Bind the six context fields the anchor requires on every line."""
    structlog.contextvars.bind_contextvars(**fields)


def clear_context() -> None:
    structlog.contextvars.clear_contextvars()
