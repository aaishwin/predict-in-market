from __future__ import annotations

import base64
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlsplit

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes

from pme.platform.clock import Clock

ACCESS_KEY_HEADER = "KALSHI-ACCESS-KEY"
ACCESS_TIMESTAMP_HEADER = "KALSHI-ACCESS-TIMESTAMP"
ACCESS_SIGNATURE_HEADER = "KALSHI-ACCESS-SIGNATURE"

TIMESTAMP_EXPIRED_CODE = "header_timestamp_expired"

PSS_PADDING = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)


def presign_string(timestamp_ms: int, method: str, path: str) -> str:
    target = urlsplit(path).path
    if not target.startswith("/"):
        raise ValueError(f"cannot presign {path!r}: the path must be absolute and non-empty")
    return f"{timestamp_ms}{method.upper()}{target}"


def _signature_for(key_id: str, private_key: PrivateKeyTypes) -> Callable[[bytes], bytes]:
    if isinstance(private_key, rsa.RSAPrivateKey):
        return lambda message: private_key.sign(message, PSS_PADDING, hashes.SHA256())
    if isinstance(private_key, ed25519.Ed25519PrivateKey):
        return private_key.sign
    raise ValueError(
        f"{key_id}: Kalshi signs with RSA-PSS-SHA256 or Ed25519, not {type(private_key).__name__}"
    )


class Signer:
    def __init__(self, key_id: str, private_key: PrivateKeyTypes, clock: Clock) -> None:
        self.key_id = key_id
        self._clock = clock
        self._sign_message = _signature_for(key_id, private_key)

    @classmethod
    def from_path(cls, key_id: str, path: Path | str, clock: Clock) -> Signer:
        pem = Path(path).read_bytes()
        return cls(key_id, serialization.load_pem_private_key(pem, password=None), clock)

    def timestamp_ms(self) -> int:
        return int(self._clock.now_s() * 1000)

    def sign(self, timestamp_ms: int, method: str, path: str) -> str:
        message = presign_string(timestamp_ms, method, path).encode("utf-8")
        return base64.b64encode(self._sign_message(message)).decode("ascii")

    def headers(self, method: str, path: str) -> dict[str, str]:
        timestamp_ms = self.timestamp_ms()
        return {
            ACCESS_KEY_HEADER: self.key_id,
            ACCESS_TIMESTAMP_HEADER: str(timestamp_ms),
            ACCESS_SIGNATURE_HEADER: self.sign(timestamp_ms, method, path),
        }


class ClockSkew(Exception):
    pass


def raise_for_clock_skew(status: int, error_code: str | None) -> None:
    if status == 401 and error_code == TIMESTAMP_EXPIRED_CODE:
        raise ClockSkew(
            f"the venue rejected the request timestamp ({status} {error_code}); "
            "the local clock is likely behind and needs syncing"
        )
