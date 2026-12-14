"""The Kalshi signer, the pre-sign string and the clock-skew guard (P6-D2).

No private key is ever committed: every key here is generated into `tmp_path` at run time,
and the PEMs are written only so `Signer.from_path` can be exercised against real files.

Two cases exist because the classic miss is invisible in any single one of them. The
signature must cover the `/trade-api/v2` prefix, and the same request must presign
identically whether it arrives as a `base_url`-relative path or an absolute URL; a suite
that only builds one shape passes while every live call is rejected with
`INVALID_API_KEY_SIGNATURE`.
"""

import base64
import re
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa

from pme.platform.clock import FakeClock
from pme.venues.kalshi.auth import (
    ACCESS_KEY_HEADER,
    ACCESS_SIGNATURE_HEADER,
    ACCESS_TIMESTAMP_HEADER,
    ClockSkew,
    Signer,
    presign_string,
    raise_for_clock_skew,
)

BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
MARKETS_PATH = "/trade-api/v2/markets"
MARKETS_URL = f"https://api.elections.kalshi.com{MARKETS_PATH}?limit=1"
TS_MS = 1_700_000_000_000
PSS = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)


def write_pem(
    directory: Path,
    name: str,
    key: object,
    fmt: serialization.PrivateFormat = serialization.PrivateFormat.PKCS8,
) -> Path:
    """Write an unencrypted PEM to `tmp_path`; nothing here ever touches the repository."""
    pem = key.private_bytes(  # type: ignore[attr-defined]
        encoding=serialization.Encoding.PEM,
        format=fmt,
        encryption_algorithm=serialization.NoEncryption(),
    )
    path = directory / name
    path.write_bytes(pem)
    return path


def rsa_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def test_an_rsa_signature_verifies_over_the_exact_presign_string() -> None:
    """Verifying with `DIGEST_LENGTH` also proves the salt is not `MAX_LENGTH`."""
    key = rsa_key()
    signer = Signer("key-id", key, FakeClock())
    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    signature = base64.b64decode(signer.sign(TS_MS, "GET", MARKETS_PATH))
    key.public_key().verify(signature, message, PSS, hashes.SHA256())


def test_an_ed25519_signature_verifies_over_the_exact_presign_string() -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    signer = Signer("key-id", key, FakeClock())
    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    signature = base64.b64decode(signer.sign(TS_MS, "GET", MARKETS_PATH))
    key.public_key().verify(signature, message)


def test_a_relative_and_an_absolute_httpx_request_presign_to_the_same_string() -> None:
    """The prefix trap: `base_url`-relative and absolute must both keep `/trade-api/v2`."""
    with httpx.Client(base_url=BASE_URL) as client:
        relative = client.build_request("GET", "/markets?limit=1")
        absolute = client.build_request("GET", MARKETS_URL)

    assert relative.url.path == MARKETS_PATH
    assert presign_string(TS_MS, relative.method, relative.url.path) == (
        "1700000000000GET/trade-api/v2/markets"
    )
    assert presign_string(TS_MS, absolute.method, str(absolute.url)) == (
        "1700000000000GET/trade-api/v2/markets"
    )


@pytest.mark.parametrize(
    "query",
    ["?limit=1", "?q=a%3Fb", "?cursor=abc%26def&limit=2", "?limit=1#frag"],
)
def test_the_query_and_fragment_are_dropped_including_an_encoded_question_mark(
    query: str,
) -> None:
    assert presign_string(TS_MS, "get", f"{MARKETS_URL.split('?')[0]}{query}") == (
        "1700000000000GET/trade-api/v2/markets"
    )


@pytest.mark.parametrize("path", ["", "markets", "markets?limit=1"])
def test_a_path_that_is_not_absolute_is_refused_by_name(path: str) -> None:
    with pytest.raises(ValueError, match=re.escape(repr(path))):
        presign_string(TS_MS, "GET", path)


def test_the_method_is_uppercased_into_the_presign_string() -> None:
    assert presign_string(TS_MS, "get", MARKETS_PATH) == "1700000000000GET/trade-api/v2/markets"


def test_from_path_loads_a_pkcs8_and_a_traditional_rsa_pem_identically(
    tmp_path: Path,
) -> None:
    """A PKCS#8 banner names no algorithm, so the key type comes from the parsed object."""
    key = rsa_key()
    pkcs8 = write_pem(tmp_path, "pkcs8.pem", key, serialization.PrivateFormat.PKCS8)
    traditional = write_pem(
        tmp_path, "traditional.pem", key, serialization.PrivateFormat.TraditionalOpenSSL
    )
    assert b"BEGIN PRIVATE KEY" in pkcs8.read_bytes()
    assert b"BEGIN RSA PRIVATE KEY" in traditional.read_bytes()

    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    for path in (pkcs8, traditional):
        signer = Signer.from_path("key-id", path, FakeClock())
        signature = base64.b64decode(signer.sign(TS_MS, "GET", MARKETS_PATH))
        key.public_key().verify(signature, message, PSS, hashes.SHA256())


def test_from_path_loads_an_ed25519_pem(tmp_path: Path) -> None:
    key = ed25519.Ed25519PrivateKey.generate()
    signer = Signer.from_path("key-id", write_pem(tmp_path, "ed.pem", key), FakeClock())
    message = presign_string(TS_MS, "GET", MARKETS_PATH).encode()
    signature = base64.b64decode(signer.sign(TS_MS, "GET", MARKETS_PATH))
    key.public_key().verify(signature, message)


def test_an_unsupported_key_type_names_the_type_it_found(tmp_path: Path) -> None:
    key = ec.generate_private_key(ec.SECP256R1())
    path = write_pem(tmp_path, "ec.pem", key)
    with pytest.raises(ValueError, match="not ECPrivateKey"):
        Signer.from_path("key-id", path, FakeClock())


def test_a_missing_pem_is_an_ordinary_file_not_found(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        Signer.from_path("key-id", tmp_path / "absent.pem", FakeClock())


def test_headers_carry_the_three_venue_headers_and_a_decimal_timestamp() -> None:
    clock = FakeClock(now=1_700_000_000.0)
    key = rsa_key()
    signer = Signer("key-id", key, clock)
    headers = signer.headers("GET", MARKETS_PATH)

    assert set(headers) == {ACCESS_KEY_HEADER, ACCESS_TIMESTAMP_HEADER, ACCESS_SIGNATURE_HEADER}
    assert headers[ACCESS_KEY_HEADER] == "key-id"
    assert headers[ACCESS_TIMESTAMP_HEADER] == "1700000000000"
    assert headers[ACCESS_TIMESTAMP_HEADER].isdigit()
    # The signature belongs to the timestamp in the same header set, not to a cached one.
    message = presign_string(int(headers[ACCESS_TIMESTAMP_HEADER]), "GET", MARKETS_PATH).encode()
    key.public_key().verify(
        base64.b64decode(headers[ACCESS_SIGNATURE_HEADER]), message, PSS, hashes.SHA256()
    )


def test_a_frozen_clock_repeats_the_timestamp_and_an_advancing_one_does_not() -> None:
    """Ed25519 is deterministic, so a repeated signature proves the timestamp did not move."""
    clock = FakeClock(now=1_700_000_000.0)
    signer = Signer("key-id", ed25519.Ed25519PrivateKey.generate(), clock)

    frozen = [signer.headers("GET", MARKETS_PATH) for _ in range(2)]
    assert frozen[0] == frozen[1]

    clock.advance(0.25)
    moved = signer.headers("GET", MARKETS_PATH)
    assert moved[ACCESS_TIMESTAMP_HEADER] == "1700000000250"
    assert moved[ACCESS_SIGNATURE_HEADER] != frozen[0][ACCESS_SIGNATURE_HEADER]


def test_a_401_timestamp_expiry_is_a_clock_fault() -> None:
    with pytest.raises(ClockSkew, match="behind"):
        raise_for_clock_skew(401, "header_timestamp_expired")


@pytest.mark.parametrize(
    ("status", "error_code"),
    [
        (401, "authentication_error"),
        (401, None),
        (400, "header_timestamp_expired"),
        (200, None),
    ],
)
def test_every_other_response_is_not_a_clock_fault(status: int, error_code: str | None) -> None:
    """A credential 401 must not be reported as a clock fault; anything else returns."""
    raise_for_clock_skew(status, error_code)
