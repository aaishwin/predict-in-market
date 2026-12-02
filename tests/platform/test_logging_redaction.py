"""One JSON log shape with redaction (anchor lines 430, 541).

Each test calls `configure_logging()` itself so the handler binds the stream capsys is
already capturing, then parses the captured line as JSON. A redaction test that only
checks a rendered string would pass on a log that dropped the record entirely.
"""



import json
import logging
from collections.abc import Iterator
from typing import Any

import pytest
import structlog
from pydantic import SecretStr

from pme.platform.logging import (  # type: ignore[import-untyped]
    CONTEXT_FIELDS,
    bind_context,
    clear_context,
    configure_logging,
)


@pytest.fixture(autouse=True)
def _clean_context() -> Iterator[None]:
    clear_context()
    yield
    clear_context()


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
    """Anchor line 541: uvicorn's own records go through the same chain."""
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
    """`ProcessorFormatter` rebuilds a foreign record; an `extra` field must not vanish."""
    configure_logging()

    logging.getLogger("pme.conn").info("frame dropped", extra={"reason_code": "decode"})

    payload = logged_line(capsys)
    assert payload["reason_code"] == "decode"


def _fail_with_a_secret_local(secret: str) -> None:
    raise ValueError("boom")


def test_a_traceback_is_structured_and_keeps_no_locals(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A repr of the exc tuple is not a traceback, and a frame local is a leak."""
    configure_logging()

    try:
        _fail_with_a_secret_local("SIGNING-KEY-MATERIAL")
    except ValueError:
        logging.getLogger("pme.conn").exception("handler failed")

    out = capsys.readouterr().out
    exception = json.loads(out.strip())["exception"]

    assert exception[0]["exc_type"] == "ValueError"
    assert exception[0]["frames"], "no frames: the traceback was dropped again"
    assert "locals" not in exception[0]["frames"][0]
    assert "SIGNING-KEY-MATERIAL" not in out
