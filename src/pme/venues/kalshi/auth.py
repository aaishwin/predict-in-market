"""The Kalshi request signature, and the one response that says the clock is wrong.

The venue signs ``f"{timestamp_ms}{METHOD}{path}"``, where the path carries the
``/trade-api/v2`` prefix and no query string. Re-assembling that prefix by hand is the
classic miss and presents as ``INVALID_API_KEY_SIGNATURE``, which reads like a bad key, so
``presign_string`` takes the path from the request URL and strips only the query and
fragment.

``raise_for_clock_skew`` reads a venue response rather than comparing clocks: a timestamp
built from ``clock.now_s()`` and compared against ``clock.now_s()`` is identically zero and
can never fire, so the only available signal is a 401 whose error code is
``header_timestamp_expired`` (P6-D2).
"""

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

# Salt length equal to the digest length is the venue's requirement; MAX_LENGTH would also
# verify, but it produces a different, longer salt than Kalshi asks for.
PSS_PADDING = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)


def presign_string(timestamp_ms: int, method: str, path: str) -> str:
    """The exact string the venue signs: timestamp, uppercase method, path without query.

    `path` may be a full URL or a bare path; `urlsplit` is used rather than splitting on
    `?` because a query value may itself carry an encoded `?` (`?q=a%3Fb`), and a naive
    split mangles it into the signed string.
    """
    target = urlsplit(path).path
    if not target.startswith("/"):
        raise ValueError(f"cannot presign {path!r}: the path must be absolute and non-empty")
    return f"{timestamp_ms}{method.upper()}{target}"


def _signature_for(key_id: str, private_key: PrivateKeyTypes) -> Callable[[bytes], bytes]:
    """Pick the venue's scheme by inspecting the parsed key, never the PEM banner.

    A PKCS#8 file's banner says only `PRIVATE KEY` and names no algorithm, so a banner
    check classifies RSA as Ed25519 and every signature is wrong.
    """
    if isinstance(private_key, rsa.RSAPrivateKey):
        return lambda message: private_key.sign(message, PSS_PADDING, hashes.SHA256())
    if isinstance(private_key, ed25519.Ed25519PrivateKey):
        return private_key.sign
    raise ValueError(
        f"{key_id}: Kalshi signs with RSA-PSS-SHA256 or Ed25519, not {type(private_key).__name__}"
    )


class Signer:
    """Signs one attempt at a time, so a retry cannot reuse a stale timestamp.

    The clock is held, not a timestamp: `headers` reads it per call because the venue's
    window is 30 s and a captured timestamp on a request object expires across retries.
    """

    def __init__(self, key_id: str, private_key: PrivateKeyTypes, clock: Clock) -> None:
        self.key_id = key_id
        self._clock = clock
        self._sign_message = _signature_for(key_id, private_key)

    @classmethod
    def from_path(cls, key_id: str, path: Path | str, clock: Clock) -> Signer:
        """Load the operator's PEM. A missing file raises `FileNotFoundError` on purpose:
        a misconfigured path is an operator mistake to see, not a venue refusal to decode."""
        pem = Path(path).read_bytes()
        return cls(key_id, serialization.load_pem_private_key(pem, password=None), clock)

    def timestamp_ms(self) -> int:
        """The timestamp this attempt signs, in milliseconds since the Unix epoch."""
        return int(self._clock.now_s() * 1000)

    def sign(self, timestamp_ms: int, method: str, path: str) -> str:
        """Base64 of the signature over `presign_string(timestamp_ms, method, path)`."""
        message = presign_string(timestamp_ms, method, path).encode("utf-8")
        return base64.b64encode(self._sign_message(message)).decode("ascii")

    def headers(self, method: str, path: str) -> dict[str, str]:
        """The three venue headers for one attempt, with a timestamp read now."""
        timestamp_ms = self.timestamp_ms()
        return {
            ACCESS_KEY_HEADER: self.key_id,
            ACCESS_TIMESTAMP_HEADER: str(timestamp_ms),
            ACCESS_SIGNATURE_HEADER: self.sign(timestamp_ms, method, path),
        }


class ClockSkew(Exception):
    """The venue rejected our timestamp, so the local clock is behind."""


def raise_for_clock_skew(status: int, error_code: str | None) -> None:
    """Raise `ClockSkew` only for a 401 whose code says the timestamp expired.

    Another 401 code is a credential problem, and reporting it as a clock fault sends an
    operator to NTP while the real fix is the key.
    """
    if status == 401 and error_code == TIMESTAMP_EXPIRED_CODE:
        raise ClockSkew(
            f"the venue rejected the request timestamp ({status} {error_code}); "
            "the local clock is likely behind and needs syncing"
        )
