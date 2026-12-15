import hashlib
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import obstore
import psycopg
from obstore.store import S3Store

from pme.bronze.segment import Segment
from pme.store.raw_segment import insert_segment

if TYPE_CHECKING:
    from pme.platform.settings import Settings


class ObjectStoreError(RuntimeError):
    pass


class ObjectStore(Protocol):
    def put(self, key: str, path: Path) -> None: ...
    def head(self, key: str) -> int | None: ...
    def get(self, key: str) -> bytes: ...


class SegmentInserter(Protocol):
    def __call__(self, segment: Segment) -> bool: ...


class ObstoreStore:
    def __init__(self, settings: "Settings") -> None:
        self._store = S3Store(
            settings.s3_bucket,
            endpoint=settings.s3_endpoint_url,
            region=settings.s3_region,
            access_key_id=settings.s3_access_key_id,
            secret_access_key=settings.s3_secret_access_key.get_secret_value(),
            virtual_hosted_style_request=False,
            checksum_algorithm="sha256",
            client_options=(
                {"allow_http": True} if settings.s3_endpoint_url.startswith("http://") else {}
            ),
        )

    def put(self, key: str, path: Path) -> None:
        try:
            obstore.put(self._store, key, path, mode="overwrite")
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"put {key}: {exc}") from exc

    def head(self, key: str) -> int | None:
        try:
            return int(obstore.head(self._store, key)["size"])
        except (FileNotFoundError, obstore.exceptions.NotFoundError):
            return None
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"head {key}: {exc}") from exc

    def get(self, key: str) -> bytes:
        try:
            return bytes(obstore.get(self._store, key).bytes())
        except (FileNotFoundError, obstore.exceptions.NotFoundError) as exc:
            raise ObjectStoreError(f"get {key}: missing") from exc
        except obstore.exceptions.BaseError as exc:
            raise ObjectStoreError(f"get {key}: {exc}") from exc


def rehash_object(store: ObjectStore, key: str) -> str:
    return hashlib.sha256(store.get(key)).hexdigest()


class PsycopgSegmentInserter:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._conn: psycopg.Connection[Any] | None = None

    def __call__(self, segment: Segment) -> bool:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self._dsn, autocommit=True)
        return insert_segment(
            self._conn,
            venue=segment.venue,
            channel=segment.channel,
            sha256=segment.sha256,
            object_key=segment.object_key,
            byte_size=segment.byte_size,
            row_count=segment.row_count,
            dt=segment.dt,
            first_ts_ms=segment.first_ts_ms,
            last_ts_ms=segment.last_ts_ms,
        )
