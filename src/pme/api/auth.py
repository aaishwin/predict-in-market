import secrets

from fastapi import APIRouter, Depends, Header, HTTPException, status

from pme.platform.settings import settings


def _presented_token(authorization: str | None) -> str | None:
    scheme, _, credential = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not credential:
        return None
    return credential


def require_static_token(authorization: str | None = Header(default=None)) -> None:
    presented = _presented_token(authorization)
    expected = settings.api_static_token.get_secret_value()
    if presented is None or not secrets.compare_digest(presented.encode(), expected.encode()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing or invalid bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )


read_router = APIRouter(dependencies=[Depends(require_static_token)])
