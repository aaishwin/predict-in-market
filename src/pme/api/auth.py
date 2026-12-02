"""The one static token, and the router prefix that makes it unavoidable.

Anchor line 438: the token is the only barrier on the read routes and the
verification writes. The probes and `/metrics` stay open, because a probe that
needs a secret cannot report that the process is up.
"""

import secrets

from fastapi import APIRouter, Depends, Header, HTTPException, status

from pme.platform.settings import settings


def _presented_token(authorization: str | None) -> str | None:
    """The credential of `Bearer <token>`, or None for any other header shape."""
    scheme, _, credential = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not credential:
        return None
    return credential


def require_static_token(authorization: str | None = Header(default=None)) -> None:
    """Accept only `Bearer <api_static_token>`; anything else is 401."""
    presented = _presented_token(authorization)
    expected = settings.api_static_token.get_secret_value()
    # Compared as bytes: `compare_digest` raises TypeError on a non-ASCII str, and a
    # header is text the client chose. Neither value reaches the response or a log.
    if presented is None or not secrets.compare_digest(presented.encode(), expected.encode()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing or invalid bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )


# Every operator read route is added to this router, so no route can be added to it
# without the token: the phase that adds them inherits the barrier.
read_router = APIRouter(dependencies=[Depends(require_static_token)])
