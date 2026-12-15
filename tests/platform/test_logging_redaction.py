import json
import logging
from collections import OrderedDict
from collections.abc import Iterator, MutableMapping
from typing import Any

import pytest
import structlog
from pydantic import SecretStr

from pme.platform.logging import (
    CONTEXT_FIELDS,
    bind_context,
    clear_context,
    configure_logging,
    redact_event_dict,
)


@pytest.fixture(autouse=True)
def clean_context() -> Iterator[None]:
    clear_context()
    yield
    clear_context()


class TrackingMapping(MutableMapping[str, Any]):
    def __init__(self, data: dict[str, Any]) -> None:
        self.inner = dict(data)
        self.writes = 0

    def __getitem__(self, key: str) -> Any:
        return self.inner[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.writes += 1
        self.inner[key] = value

    def __delitem__(self, key: str) -> None:
        del self.inner[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self.inner)

    def __len__(self) -> int:
        return len(self.inner)


def logged_line(capsys: pytest.CaptureFixture[str]) -> dict[str, Any]:
    out = capsys.readouterr().out
    lines = [line for line in out.splitlines() if line.strip()]
    assert len(lines) == 1, f"expected one JSON line, got {lines!r}"
    payload: dict[str, Any] = json.loads(lines[0])
    return payload


def test_signature_header_and_secretstr_are_masked(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().bind(
        headers={"KALSHI-ACCESS-SIGNATURE": "raw-signature-value"},
        signature=SecretStr("raw-secret-value"),
    ).info("signed request")

    out = capsys.readouterr().out
    assert "raw-signature-value" not in out
    assert "raw-secret-value" not in out

    payload = json.loads(out.strip())
    assert payload["headers"]["KALSHI-ACCESS-SIGNATURE"] == "***"
    assert payload["signature"] == "***"


def test_nested_authorization_is_masked_and_neighbour_kept(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    structlog.get_logger().info(
        "x", headers={"authorization": "Bearer raw-token", "x-real": "keep-me"}
    )

    out = capsys.readouterr().out
    assert "raw-token" not in out

    headers = json.loads(out.strip())["headers"]
    assert headers["authorization"] == "***"
    assert headers["x-real"] == "keep-me"


def test_stdlib_uvicorn_record_renders_as_json(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()

    logging.getLogger("uvicorn.error").info("uvicorn line")

    payload = logged_line(capsys)
    assert payload["event"] == "uvicorn line"
    assert payload["logger"] == "uvicorn.error"


def test_six_context_fields_reach_every_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    values: dict[str, Any] = dict.fromkeys(CONTEXT_FIELDS)
    values.update(
        venue="kalshi",
        market_id="KXBTCD-25DEC31-T100000",
        conn_epoch=3,
        seq=1042,
        run_id="run-2024",
        trace_id="4bf92f3577b34da6",
    )

    bind_context(**values)
    structlog.get_logger().info("ctx")

    payload = logged_line(capsys)
    assert len(CONTEXT_FIELDS) == 6
    for field in CONTEXT_FIELDS:
        assert field in payload, f"{field} missing from {sorted(payload)}"
        assert payload[field] == values[field]


def test_stdlib_extras_survive_the_foreign_chain(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    logging.getLogger("pme.conn").info("frame dropped", extra={"reason_code": "decode"})

    payload = logged_line(capsys)
    assert payload["reason_code"] == "decode"


def fail_with_a_secret_local(secret: str) -> None:
    raise ValueError("boom")


def test_a_traceback_is_structured_and_keeps_no_locals(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    try:
        fail_with_a_secret_local("SIGNING-KEY-MATERIAL")
    except ValueError:
        logging.getLogger("pme.conn").exception("handler failed")

    out = capsys.readouterr().out
    exception = json.loads(out.strip())["exception"]

    assert exception[0]["exc_type"] == "ValueError"
    assert exception[0]["frames"], "no frames: the traceback was dropped again"
    assert "locals" not in exception[0]["frames"][0]
    assert "SIGNING-KEY-MATERIAL" not in out


def test_redact_event_dict_masks_in_place_and_returns_the_same_mapping() -> None:
    event: OrderedDict[str, Any] = OrderedDict(
        [
            ("event", "signed request"),
            ("authorization", "Bearer raw-token"),
            ("nested", {"api_key": "raw-key", "kept": 1}),
        ]
    )

    returned = redact_event_dict(None, "info", event)

    assert returned is event
    assert isinstance(returned, OrderedDict)
    assert list(event) == ["event", "authorization", "nested"]
    assert event["authorization"] == "***"
    assert event["nested"] == {"api_key": "***", "kept": 1}
    assert "raw-token" not in repr(event)
    assert "raw-key" not in repr(event)


def test_redact_event_dict_preserves_a_custom_mutable_mapping_type() -> None:
    event = TrackingMapping({"event": "x", "api_key": "raw", "safe": "kept"})

    returned = redact_event_dict(None, "info", event)

    assert returned is event
    assert type(returned) is TrackingMapping
    assert dict(event) == {"event": "x", "api_key": "***", "safe": "kept"}
    assert event.writes > 0, "the caller's mapping was never updated"


def test_redact_event_dict_leaves_every_non_secret_key_untouched() -> None:
    event: dict[str, Any] = {"event": "x", "venue": "kalshi", "count": 3}

    returned = redact_event_dict(None, "info", event)

    assert returned is event
    assert event == {"event": "x", "venue": "kalshi", "count": 3}
