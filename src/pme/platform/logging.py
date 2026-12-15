import logging
import sys
from collections.abc import Mapping, MutableMapping
from typing import Any

import structlog
from boltons.iterutils import remap
from toolz import itemmap

CONTEXT_FIELDS = ("venue", "market_id", "conn_epoch", "seq", "run_id", "trace_id")
REDACTED = "***"
_MAX_DEPTH = 32
_SECRET_KEY_NAMES = (
    "kalshi-access-signature kalshi-access-key kalshi-access-timestamp "
    "authorization api-static-token api-key password secret token "
    "private-key private-key-path secret-key"
)
_SECRET_KEYS = frozenset(_SECRET_KEY_NAMES.split())


_MASKABLE = (Mapping, set, frozenset, list, tuple)


def normalise(key: object) -> str:
    return str(key).lower().replace("_", "-")


def hashable(value: Any, depth: int = _MAX_DEPTH) -> Any:
    if isinstance(value, _MASKABLE):
        if depth <= 0:
            return REDACTED
        if isinstance(value, Mapping):
            return tuple((key, hashable(item, depth - 1)) for key, item in value.items())
        items = (hashable(item, depth - 1) for item in value)
        return frozenset(items) if isinstance(value, (set, frozenset)) else tuple(items)
    try:
        hash(value)
    except (TypeError, ValueError):
        return repr(value)
    return value


def _is_secret(key: Any, item: Any) -> bool:
    return hasattr(item, "get_secret_value") or normalise(key) in _SECRET_KEYS


def _rebuild(_path: Any, _key: Any, old: Any, _new: Any, items: list[tuple[Any, Any]]) -> Any:
    masked = [item for _, item in items]
    if isinstance(old, Mapping):
        return dict(items)
    if isinstance(old, (set, frozenset)):
        try:
            return type(old)(masked)
        except TypeError:
            return type(old)(hashable(item) for item in masked)
    try:
        return type(old)(*masked) if hasattr(old, "_fields") else type(old)(masked)
    except TypeError:
        return masked


def mask(value: Any, depth: int = _MAX_DEPTH) -> Any:
    def enter(path: tuple[Any, ...], key: Any, item: Any) -> tuple[Any, Any]:
        if not isinstance(item, _MASKABLE) or _is_secret(key, item) or len(path) >= depth:
            return None, False
        return None, item.items() if isinstance(item, Mapping) else enumerate(item)

    def visit(path: tuple[Any, ...], key: Any, item: Any) -> tuple[Any, Any]:
        redact = _is_secret(key, item) or (len(path) >= depth and isinstance(item, _MASKABLE))
        return key, REDACTED if redact else item

    # one wrapper level keeps the root at path length 0, so the depth cap is len(path)
    return remap([value], visit=visit, enter=enter, exit=_rebuild)[0]


def mask_for_key(key: object, value: Any, depth: int = _MAX_DEPTH) -> Any:
    if normalise(key) in _SECRET_KEYS:
        return REDACTED
    return mask(value, depth)


def redact_event_dict(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    redacted: dict[str, Any] = itemmap(lambda item: (item[0], mask_for_key(*item)), event_dict)
    event_dict.update(redacted)
    return event_dict


_RESERVED_RECORD_KEYS = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys() | {"asctime", "message"}
)


def lift_stdlib_extras(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    if isinstance(record := event_dict.get("_record"), logging.LogRecord):
        for key, value in record.__dict__.items():
            if key not in _RESERVED_RECORD_KEYS and key not in event_dict:
                event_dict[key] = value
    return event_dict


def shared_processors() -> list[Any]:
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
    shared = shared_processors()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            processor=structlog.processors.JSONRenderer(), foreign_pre_chain=shared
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


bind_context = structlog.contextvars.bind_contextvars
clear_context = structlog.contextvars.clear_contextvars
