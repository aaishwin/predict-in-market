import logging
import sys
from collections.abc import Mapping, MutableMapping
from typing import Any

import structlog

CONTEXT_FIELDS = ("venue", "market_id", "conn_epoch", "seq", "run_id", "trace_id")

REDACTED = "***"

_MAX_DEPTH = 32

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


def _hashable(value: Any, depth: int = _MAX_DEPTH) -> Any:
    if isinstance(value, Mapping):
        if depth <= 0:
            return REDACTED
        return tuple((key, _hashable(item, depth - 1)) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        if depth <= 0:
            return REDACTED
        return tuple(_hashable(item, depth - 1) for item in value)
    if isinstance(value, (set, frozenset)):
        if depth <= 0:
            return REDACTED
        return frozenset(_hashable(item, depth - 1) for item in value)
    try:
        hash(value)
    except (TypeError, ValueError):
        return repr(value)
    return value


def _mask(value: Any, depth: int = _MAX_DEPTH) -> Any:
    if hasattr(value, "get_secret_value"):
        return REDACTED
    if isinstance(value, Mapping):
        if depth <= 0:
            return REDACTED
        return {key: _mask_for_key(key, item, depth - 1) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        if depth <= 0:
            return REDACTED
        masked = [_mask(item, depth - 1) for item in value]
        try:
            return type(value)(masked)
        except TypeError:
            return type(value)(_hashable(item) for item in masked)
    if isinstance(value, (list, tuple)):
        if depth <= 0:
            return REDACTED
        masked = [_mask(item, depth - 1) for item in value]
        if hasattr(value, "_fields"):
            try:
                return type(value)(*masked)
            except TypeError:
                return masked
        try:
            return type(value)(masked)
        except TypeError:
            return masked
    return value


def _mask_for_key(key: object, value: Any, depth: int = _MAX_DEPTH) -> Any:
    if _normalise(key) in _SECRET_KEYS:
        return REDACTED
    return _mask(value, depth)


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
        structlog.processors.ExceptionRenderer(
            structlog.tracebacks.ExceptionDictTransformer(show_locals=False)
        ),
    ]


def configure_logging(level: str = "INFO") -> None:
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
    structlog.contextvars.bind_contextvars(**fields)


def clear_context() -> None:
    structlog.contextvars.clear_contextvars()
