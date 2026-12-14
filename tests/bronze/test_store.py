import hashlib
import uuid
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import obstore
import pytest
from obstore.exceptions import UnknownConfigurationKeyError
from obstore.store import MemoryStore, S3Store
from pydantic import SecretStr

from pme.bronze.writer import ObjectStoreError, ObstoreStore, rehash_object
from pme.platform.settings import Settings


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "s3_endpoint_url": "http://localhost:8333",
        "s3_bucket": "pme-bronze",
        "s3_access_key_id": "pme",
        "s3_secret_access_key": SecretStr("pme-dev-secret"),
        "s3_region": "us-east-1",
    }
    values.update(overrides)
    return Settings().model_copy(update=values)  # type: ignore[call-arg]


def test_s3store_accepts_the_checksum_argument_and_the_http_client_option() -> None:
    store = ObstoreStore(_settings())
    assert isinstance(store._store, S3Store)


def test_s3store_rejects_an_unknown_configuration_key() -> None:
    bogus = cast("dict[str, Any]", {"not_a_setting": True})
    with pytest.raises(UnknownConfigurationKeyError):
        S3Store("pme-bronze", **bogus)


def test_missing_key_is_none_and_bytes_round_trip(tmp_path: Path) -> None:
    store = ObstoreStore(_settings())
    payload = b"bronze-bytes"
    body = tmp_path / "part.parquet"
    body.write_bytes(payload)
    key = f"bronze/venue=kalshi/channel=book/dt=2026-03-02/hour=00/epoch=1/part-{uuid.uuid4()}"

    with patch.object(store, "_store", MemoryStore()):
        assert store.head(f"{key}.missing") is None
        store.put(key, body)
        assert store.head(key) == len(payload)
        assert store.get(key) == payload
        assert rehash_object(store, key) == hashlib.sha256(payload).hexdigest()


@pytest.mark.integration
def test_head_reports_the_uploaded_size(tmp_path: Path) -> None:
    store = ObstoreStore(_settings())
    body = tmp_path / "part.parquet"
    body.write_bytes(b"x" * 1234)
    key = f"bronze/test/{uuid.uuid4().hex}.parquet"

    store.put(key, body)
    assert store.head(key) == 1234


@pytest.mark.integration
def test_get_returns_the_uploaded_bytes(tmp_path: Path) -> None:
    store = ObstoreStore(_settings())
    body = tmp_path / "part.parquet"
    payload = b"\x00\x01raw payload\xff"
    body.write_bytes(payload)
    key = f"bronze/test/{uuid.uuid4().hex}.parquet"

    store.put(key, body)
    assert store.get(key) == payload


@pytest.mark.integration
def test_missing_key_returns_none() -> None:
    store = ObstoreStore(_settings())
    assert store.head(f"bronze/test/{uuid.uuid4().hex}.parquet") is None


@pytest.mark.integration
def test_a_bad_credential_raises_permission_denied(tmp_path: Path) -> None:
    store = ObstoreStore(_settings(s3_secret_access_key=SecretStr("wrong-secret")))
    body = tmp_path / "part.parquet"
    body.write_bytes(b"x")

    with pytest.raises(ObjectStoreError) as raised:
        store.put(f"bronze/test/{uuid.uuid4().hex}.parquet", body)
    assert isinstance(raised.value.__cause__, obstore.exceptions.PermissionDeniedError)
