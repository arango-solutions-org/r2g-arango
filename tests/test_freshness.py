"""Tests for the _cdf_ingest freshness records (src/r2g/freshness.py, r2g-arango#144)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from r2g.freshness import (
    FRESHNESS_COLLECTION,
    clear_stamps,
    ensure_system_collection,
    iso_utc,
    strip_fingerprints,
    write_load_stamps,
)

T0 = datetime(2026, 12, 2, 9, 30, tzinfo=timezone.utc)
SHA = "ab" * 32


class FakeCollection:
    """The python-arango calls the module makes, with python-arango's signatures."""

    def __init__(self, docs: dict):
        self.docs = docs

    def insert_many(self, documents, overwrite=False, raise_on_document_error=False):
        assert overwrite and raise_on_document_error
        for d in documents:
            self.docs[d["_key"]] = dict(d)  # replaced whole, as overwrite does

    def get(self, document):
        return self.docs.get(document)

    def delete(self, document, ignore_missing=False):
        assert ignore_missing
        return self.docs.pop(document, None) is not None


class FakeDB:
    def __init__(self, collections: dict | None = None):
        self.collections: dict[str, dict] = collections or {}
        self.created: list[tuple[str, bool]] = []

    def has_collection(self, name):
        return name in self.collections

    def create_collection(self, name, system=False):
        self.created.append((name, system))
        self.collections[name] = {}

    def collection(self, name):
        return FakeCollection(self.collections[name])


def test_records_carry_the_time_and_the_hash_only_where_covered():
    db = FakeDB()
    stamps = write_load_stamps(
        db, ["users", "orders", "placed"], ingested_at=T0, written_by="r2g stream",
        mapping_sha256=SHA, hashed={"users", "orders"},
    )
    assert stamps == {c: "2026-12-02T09:30:00+00:00" for c in ("orders", "placed", "users")}
    docs = db.collections[FRESHNESS_COLLECTION]
    assert docs["users"]["mapping_sha256"] == SHA
    assert docs["orders"]["mapping_sha256"] == SHA
    assert "mapping_sha256" not in docs["placed"]
    assert docs["placed"]["written_by"] == "r2g stream"
    assert (FRESHNESS_COLLECTION, True) in db.created


def test_a_record_is_replaced_whole_so_an_old_hash_does_not_survive():
    db = FakeDB({FRESHNESS_COLLECTION: {"users": {"_key": "users", "mapping_sha256": "old"}}})
    write_load_stamps(db, ["users"], ingested_at=T0, written_by="r2g stream")
    assert "mapping_sha256" not in db.collections[FRESHNESS_COLLECTION]["users"]


def test_hashed_without_a_hash_writes_none():
    db = FakeDB()
    write_load_stamps(db, ["users"], ingested_at=T0, written_by="x", hashed={"users"})
    assert "mapping_sha256" not in db.collections[FRESHNESS_COLLECTION]["users"]


def test_times_are_written_in_utc_with_an_offset():
    db = FakeDB()
    pacific = T0.astimezone(timezone(timedelta(hours=-8)))
    write_load_stamps(db, ["users"], ingested_at=pacific, written_by="x")
    stamp = db.collections[FRESHNESS_COLLECTION]["users"]["ingested_at"]
    assert datetime.fromisoformat(stamp) == T0 and stamp.endswith("+00:00")


def test_a_time_without_a_zone_is_refused():
    with pytest.raises(ValueError, match="time zone"):
        write_load_stamps(FakeDB(), ["users"], ingested_at=T0.replace(tzinfo=None), written_by="x")
    with pytest.raises(ValueError):
        iso_utc(datetime(2026, 1, 1))


def test_nothing_to_stamp_creates_nothing():
    db = FakeDB()
    assert write_load_stamps(db, ["", ""], ingested_at=T0, written_by="x") == {}
    assert db.created == []


def test_clear_removes_only_the_records_that_exist():
    db = FakeDB({FRESHNESS_COLLECTION: {"users": {"_key": "users"}, "keep": {"_key": "keep"}}})
    assert clear_stamps(db, ["users", "orders"]) == ["users"]
    assert set(db.collections[FRESHNESS_COLLECTION]) == {"keep"}


def test_clear_without_the_collection_does_nothing():
    db = FakeDB()
    assert clear_stamps(db, ["users"]) == []
    assert db.created == []


def test_ensure_tolerates_a_concurrent_create():
    db = FakeDB()

    def racing_create(name, system=False):
        db.collections[name] = {}
        raise RuntimeError("duplicate name")

    db.create_collection = racing_create
    ensure_system_collection(db, FRESHNESS_COLLECTION)
    assert FRESHNESS_COLLECTION in db.collections


def test_ensure_reraises_a_real_failure():
    db = FakeDB()

    def failing_create(name, system=False):
        raise RuntimeError("forbidden")

    db.create_collection = failing_create
    with pytest.raises(RuntimeError, match="forbidden"):
        ensure_system_collection(db, FRESHNESS_COLLECTION)


def test_strip_removes_only_the_fingerprint():
    db = FakeDB({FRESHNESS_COLLECTION: {
        "users": {"_key": "users", "_id": "_cdf_ingest/users", "_rev": "1",
                  "ingested_at": "2026-12-01T00:00:00+00:00", "mapping_sha256": SHA},
        "orders": {"_key": "orders", "ingested_at": "2026-12-01T00:00:00+00:00"},
        "other": {"_key": "other", "mapping_sha256": SHA},
    }})
    assert strip_fingerprints(db, ["users", "orders", "absent"]) == ["users"]
    docs = db.collections[FRESHNESS_COLLECTION]
    assert docs["users"] == {"_key": "users", "ingested_at": "2026-12-01T00:00:00+00:00"}
    assert docs["other"]["mapping_sha256"] == SHA  # not asked for


def test_strip_without_the_collection_does_nothing():
    db = FakeDB()
    assert strip_fingerprints(db, ["users"]) == []
    assert db.created == []
