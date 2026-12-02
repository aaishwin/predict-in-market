"""The static token on the read routes, and the probes that must stay open.

Anchor line 438: one shared token is the only barrier on the operator read routes
and the verification writes, and `/healthz`, `/readyz` and `/metrics` stay open
because a probe that needs a secret cannot report that the process is up.

The throwaway app below attaches one route to `read_router` rather than adding one
to the real `app`, so the surface under test is the router's dependency and not a
route a later phase will define. `read_router.routes` is truncated back to its
original length in teardown: a leaked route would be visible to every later test
that inspects the router.
"""

from collections.abc import Iterator

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from pme.api.app import app
from pme.api.auth import read_router, require_static_token
from pme.platform.settings import settings

TOKEN = settings.api_static_token.get_secret_value()
READ_PATH = "/read-only-probe"


@pytest.fixture
def read_client() -> Iterator[TestClient]:
    """A fresh app whose only route is one added to `read_router` for this test."""

    def _handler() -> dict[str, str]:
        return {"ok": "read"}

    original_length = len(read_router.routes)
    read_router.add_api_route(READ_PATH, _handler, methods=["GET"])
    isolated = FastAPI()
    isolated.include_router(read_router)
    try:
        yield TestClient(isolated)
    finally:
        del read_router.routes[original_length:]


@pytest.mark.parametrize(
    ("label", "headers"),
    [
        ("no-authorization-header", {}),
        ("wrong-token", {"Authorization": "Bearer wrong-token"}),
        ("basic-scheme", {"Authorization": f"Basic {TOKEN}"}),
        ("bearer-with-no-credential", {"Authorization": "Bearer"}),
        ("raw-token-without-a-scheme", {"Authorization": TOKEN}),
    ],
)
def test_an_unacceptable_credential_is_401(
    read_client: TestClient, label: str, headers: dict[str, str]
) -> None:
    """Every header shape except `Bearer <token>` is refused, and none of them 500s."""
    response = read_client.get(READ_PATH, headers=headers)

    assert response.status_code == 401, f"{label}: {response.status_code} {response.text}"
    assert TOKEN not in response.text, f"{label}: the body echoes the expected token"
    assert TOKEN not in response.headers.get("www-authenticate", ""), label


def test_a_401_challenges_with_the_bearer_scheme(read_client: TestClient) -> None:
    response = read_client.get(READ_PATH, headers={"Authorization": "Bearer wrong-token"})

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


def test_a_non_ascii_credential_is_401_not_500() -> None:
    """`compare_digest` on a `str` raises `TypeError` for non-ASCII, so it is done in bytes.

    The header is client-chosen text. Called directly rather than through the
    client because `httpx` may refuse to put a non-ASCII value on the wire; the
    contract under test is that this dependency answers 401 instead of letting a
    `UnicodeEncodeError`/`TypeError` escape as a 500.
    """
    with pytest.raises(HTTPException) as refused:
        require_static_token(authorization=f"Bearer {TOKEN}-ünïcödé")

    assert refused.value.status_code == 401
    assert refused.value.detail == "missing or invalid bearer token"


def test_an_empty_bearer_credential_is_401() -> None:
    """`Bearer ` with nothing after it is an absence, not an empty password."""
    with pytest.raises(HTTPException) as refused:
        require_static_token(authorization="Bearer ")

    assert refused.value.status_code == 401


def test_the_right_token_is_admitted(read_client: TestClient) -> None:
    response = read_client.get(READ_PATH, headers={"Authorization": f"Bearer {TOKEN}"})

    assert response.status_code == 200, response.text
    assert response.json() == {"ok": "read"}


def test_the_router_itself_carries_the_dependency() -> None:
    """The barrier is a router dependency, so a route added to it cannot opt out."""
    dependants = [dep.dependency for dep in read_router.dependencies]

    assert require_static_token in dependants, dependants


@pytest.mark.parametrize("path", ["/healthz", "/metrics", "/readyz", "/no-such-route"])
def test_the_probes_and_an_unknown_path_are_never_401(path: str) -> None:
    """/readyz answers 503 without containers; the point is that it never answers 401."""
    response = TestClient(app).get(path)

    assert response.status_code != 401, f"{path} is behind the token: {response.text}"
