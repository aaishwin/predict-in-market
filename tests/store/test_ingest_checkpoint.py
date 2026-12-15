import uuid
from collections.abc import Iterator
from typing import Any, TypedDict

import psycopg
import pytest

from pme.store.ingest_checkpoint import complete, load, save

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

ENDPOINT = "/markets"
CANONICAL_QUERY = "limit=100&status=active"


class Key(TypedDict):
    venue: str
    endpoint: str
    canonical_query: str


@pytest.fixture
def key(scratch_db: Any) -> Iterator[Key]:
    venue = f"test_phase8_ingest_{uuid.uuid4().hex[:12]}"
    try:
        yield {"venue": venue, "endpoint": ENDPOINT, "canonical_query": CANONICAL_QUERY}
    finally:
        with scratch_db.connection() as conn:
            conn.execute("DELETE FROM ingest_checkpoint WHERE venue = %s", (venue,))


def count_rows(conn: psycopg.Connection[Any], venue: str) -> int:
    row = conn.execute(
        "SELECT count(*) FROM ingest_checkpoint WHERE venue = %s", (venue,)
    ).fetchone()
    assert row is not None
    return int(row[0])


def test_load_returns_none_before_save(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        assert load(conn, **key) is None


def test_save_upserts_cursor_fingerprint_pages_and_updated_at_ms(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        save(
            conn,
            cursor="page-2",
            last_fingerprint="fp-1",
            pages=1,
            updated_at_ms=1_000,
            **key,
        )
        stored = load(conn, **key)
        assert stored is not None
        assert stored["cursor"] == "page-2"
        assert stored["last_fingerprint"] == "fp-1"
        assert stored["pages"] == 1
        assert stored["updated_at_ms"] == 1_000
        assert stored["completed_at_ms"] is None

        save(
            conn,
            cursor=None,
            last_fingerprint=None,
            pages=3,
            updated_at_ms=2_000,
            **key,
        )
        updated = load(conn, **key)
        assert updated is not None
        assert updated["cursor"] is None
        assert updated["last_fingerprint"] is None
        assert updated["pages"] == 3
        assert updated["updated_at_ms"] == 2_000
        assert updated["completed_at_ms"] is None
        assert count_rows(conn, key["venue"]) == 1


def test_complete_sets_completed_at_ms_and_clears_cursor(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        save(
            conn,
            cursor="page-2",
            last_fingerprint="fp-1",
            pages=2,
            updated_at_ms=1_000,
            **key,
        )
        complete(conn, updated_at_ms=1_500, **key)

        stored = load(conn, **key)
        assert stored is not None
        assert stored["completed_at_ms"] == 1_500
        assert stored["cursor"] is None
        assert stored["updated_at_ms"] == 1_500
        assert stored["pages"] == 2
        assert stored["last_fingerprint"] == "fp-1"


def test_complete_can_set_the_final_page_count(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        save(
            conn,
            cursor="page-2",
            last_fingerprint="fp-1",
            pages=1,
            updated_at_ms=1_000,
            **key,
        )
        complete(conn, updated_at_ms=1_500, pages=2, **key)

        stored = load(conn, **key)
        assert stored is not None
        assert stored["pages"] == 2
        assert stored["completed_at_ms"] == 1_500
        assert stored["cursor"] is None


def test_complete_on_an_absent_row_inserts_with_pages_zero(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        complete(conn, updated_at_ms=1_200, **key)

        stored = load(conn, **key)
        assert stored is not None
        assert stored["pages"] == 0
        assert stored["cursor"] is None
        assert stored["last_fingerprint"] is None
        assert stored["updated_at_ms"] == 1_200
        assert stored["completed_at_ms"] == 1_200


def test_save_after_complete_clears_completed_at_ms_again(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        complete(conn, updated_at_ms=1_000, **key)
        save(
            conn,
            cursor="page-2",
            last_fingerprint="fp-2",
            pages=1,
            updated_at_ms=2_000,
            **key,
        )

        stored = load(conn, **key)
        assert stored is not None
        assert stored["completed_at_ms"] is None
        assert stored["cursor"] == "page-2"
        assert stored["last_fingerprint"] == "fp-2"
        assert stored["pages"] == 1
        assert stored["updated_at_ms"] == 2_000


def test_writes_stay_inside_the_callers_transaction(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection(autocommit=False) as tx:
        save(conn=tx, cursor="page-2", last_fingerprint="fp-1", pages=1, updated_at_ms=1_000, **key)
        tx.rollback()

    with scratch_db.connection() as conn:
        assert load(conn, **key) is None


def test_invalid_inputs_are_refused_before_writing(scratch_db: Any, key: Key) -> None:
    with scratch_db.connection() as conn:
        with pytest.raises(ValueError):
            save(
                conn,
                cursor="page-2",
                last_fingerprint="fp-1",
                pages=-1,
                updated_at_ms=1_000,
                **key,
            )
        with pytest.raises(ValueError):
            complete(conn, updated_at_ms=-1, **key)
        with pytest.raises(ValueError):
            load(conn, venue="", endpoint=ENDPOINT, canonical_query=CANONICAL_QUERY)
        assert count_rows(conn, key["venue"]) == 0
