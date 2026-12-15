import secrets

from fastapi import APIRouter, Depends, Header, HTTPException, status

from pme.platform.settings import settings


def presented_token(authorization: str | None) -> str | None:
    scheme, _, credential = (authorization or "").partition(" ")
    return credential if scheme.lower() == "bearer" and credential else None


def require_static_token(authorization: str | None = Header(default=None)) -> None:
    presented = presented_token(authorization)
    expected = settings.api_static_token.get_secret_value()
    if presented is None or not secrets.compare_digest(presented.encode(), expected.encode()):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "missing or invalid bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )


read_router = APIRouter(dependencies=[Depends(require_static_token)])
