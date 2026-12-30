"""Tests for Delta Lake change capture (PRD P6.19, r2g-arango#145).

Real Delta tables written with delta-rs in a temporary directory; ArangoDB is an
in-memory stand-in whose writer is autospecced from :class:`ArangoWriter`, so the copy
can be compared with the table after each cycle.
"""

from __future__ import annotations

import os
import shutil
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import create_autospec, patch

import pytest
from arango.exceptions import DocumentInsertError

pytestmark = pytest.mark.usefixtures("named_database")

pa = pytest.importorskip("pyarrow")
deltalake = pytest.importorskip("deltalake")

from r2g.cdc.conflict import ConflictPolicy  # noqa: E402
from r2g.cdc.delta_lake import (  # noqa: E402
    CHANGE_DELETE,
    CHANGE_INSERT,
    CHANGE_POSTIMAGE,
    CHANGE_PREIMAGE,
    DeltaChange,
    DeltaReadError,
    DeltaRsReader,
)
from r2g.cdc.delta_listener import (  # noqa: E402
    BASIS_READER_CLOCK,
    CURSOR_FIELD,
    KIND_DELTA_TABLE,
    TABLE_ID_FIELD,
    WRITTEN_BY,
    DeltaCaptureError,
    DeltaLakeListener,
    DeltaTarget,
    TableReadFailed,
    changes_to_events,
    resolve_root,
    table_location,
)
from r2g.cdc.handler import CDCHandler  # noqa: E402
from r2g.cdc.models import ChangeOperation  # noqa: E402
from r2g.cdc.polled_capture import (  # noqa: E402
    STREAM_STATE_COLLECTION,
    BatchNotAppliedError,
    state_key,
)
from r2g.connectors.arango_writer import ArangoWriter  # noqa: E402
from r2g.freshness import FRESHNESS_COLLECTION  # noqa: E402
from r2g.types import (  # noqa: E402
    CollectionMapping,
    Column,
    EdgeDefinition,
    ForeignKey,
    MappingConfig,
    Schema,
    Table,
)

FEED_ON = {"delta.enableChangeDataFeed": "true"}
T0 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)


# ── source tables ───────────────────────────────────────────────────────────


def _customers(ids, names):
    return pa.table({"id": pa.array(ids, pa.int64()), "name": pa.array(names, pa.string())})


def _orders(ids, customer_ids, statuses):
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "customer_id": pa.array(customer_ids, pa.int64()),
        "status": pa.array(statuses, pa.string()),
    })


@pytest.fixture
def root(tmp_path):
    """customers 1, 2 and orders 10 (of 1), 20 (of 2), each at version 0, feed on."""
    base = tmp_path / "lake"
    deltalake.write_deltalake(str(base / "customers"), _customers([1, 2], ["Ann", "Bo"]),
                              configuration=FEED_ON)
    deltalake.write_deltalake(str(base / "orders"), _orders([10, 20], [1, 2], ["open", "open"]),
                              configuration=FEED_ON)
    return str(base)


def _table(root, name):
    return deltalake.DeltaTable(os.path.join(root, name))


def _append(root, name, data):
    deltalake.write_deltalake(os.path.join(root, name), data, mode="append")


@pytest.fixture
def schema() -> Schema:
    return Schema(tables={
        "customers": Table(
            name="customers",
            columns=[Column(name="id", data_type="BIGINT", is_primary_key=True),
                     Column(name="name", data_type="TEXT")],
            primary_key=["id"],
        ),
        "orders": Table(
            name="orders",
            columns=[Column(name="id", data_type="BIGINT", is_primary_key=True),
                     Column(name="customer_id", data_type="BIGINT"),
                     Column(name="status", data_type="TEXT")],
            primary_key=["id"],
            foreign_keys=[ForeignKey(column="customer_id", foreign_table="customers",
                                     foreign_column="id")],
        ),
    })


@pytest.fixture
def mapping() -> MappingConfig:
    return MappingConfig(
        collections={
            "customers": CollectionMapping(source_table="customers", target_collection="Customer"),
            "orders": CollectionMapping(source_table="orders", target_collection="Order"),
        },
        edges=[EdgeDefinition(
            edge_collection="placedBy", from_collection="orders", to_collection="customers",
            from_field="customer_id", to_field="id",
        )],
    )


# ── in-memory ArangoDB ──────────────────────────────────────────────────────


def _duplicate_error(collection: str, key: str) -> DocumentInsertError:
    """What python-arango raises for an insert over an existing key (HTTP 409, 1210)."""
    err = DocumentInsertError.__new__(DocumentInsertError)
    err.error_code = 1210
    err.http_code = 409
    err.args = (f"[HTTP 409][ERR 1210] unique constraint violated - in index primary of "
                f"type primary over '_key'; conflicting key: {key} ({collection})",)
    return err


class MemoryDB:
    """The slice of python-arango's ``StandardDatabase`` the recorder and sweep use."""

    def __init__(self) -> None:
        self.docs: dict[str, dict[str, dict]] = {}
        db = self

        class _Aql:
            def execute(self, query, bind_vars, stream=False):
                docs = db.docs.get(bind_vars["@c"], {})
                if "f" in bind_vars:
                    return iter([k for k, d in docs.items() if d.get(bind_vars["f"]) == bind_vars["v"]])
                return iter(list(docs))

        self.aql = _Aql()

    def has_collection(self, name):
        return name in self.docs

    def create_collection(self, name, system=False):
        self.docs.setdefault(name, {})

    def collection(self, name):
        db = self

        class _C:
            def insert_many(self, docs, overwrite, raise_on_document_error):
                assert overwrite and raise_on_document_error
                for d in docs:
                    db.docs.setdefault(name, {})[d["_key"]] = dict(d)

            def get(self, key):
                return db.docs.get(name, {}).get(key)

        return _C()


def _writer(db: MemoryDB):
    w = create_autospec(ArangoWriter, instance=True)
    w.db = db

    def ensure_collection(name, edge=False):
        db.docs.setdefault(name, {})

    def insert_document(collection_name, document):
        coll = db.docs.setdefault(collection_name, {})
        if document["_key"] in coll:
            raise _duplicate_error(collection_name, document["_key"])
        coll[document["_key"]] = dict(document)
        return {"_key": document["_key"]}

    def replace_document(collection_name, document):
        db.docs.setdefault(collection_name, {})[document["_key"]] = dict(document)
        return {"_key": document["_key"]}

    def delete_document(collection_name, key):
        db.docs.get(collection_name, {}).pop(key, None)
        return True

    w.ensure_collection.side_effect = ensure_collection
    w.insert_document.side_effect = insert_document
    w.replace_document.side_effect = replace_document
    w.delete_document.side_effect = delete_document
    return w


class Clock:
    """A clock that advances a minute per reading and logs each reading."""

    def __init__(self, log: list[str] | None = None) -> None:
        self.now = T0
        self.log = log if log is not None else []

    def __call__(self) -> datetime:
        self.log.append("clock")
        self.now += timedelta(minutes=1)
        return self.now


def _listener(root, schema, mapping, db=None, *, reader=None, clock=None,
              policy=ConflictPolicy.SOURCE_WINS, temporal=False, **kw):
    db = db or MemoryDB()
    handler = CDCHandler(_writer(db), schema, mapping, conflict_policy=policy, temporal=temporal)
    return DeltaLakeListener(root, handler, schema, mapping, reader=reader,
                             clock=clock or Clock(), poll_interval=0.0, **kw)


def _copy(db: MemoryDB, collection: str) -> dict[str, dict[str, Any]]:
    return {k: {f: v for f, v in d.items() if not f.startswith("_")}
            for k, d in db.docs.get(collection, {}).items()}


def _edges(db: MemoryDB) -> set[tuple[str, str]]:
    return {(d["_from"], d["_to"]) for d in db.docs.get("placedBy", {}).values()}


def _state(db: MemoryDB, root: str, table: str) -> dict[str, Any]:
    return db.docs[STREAM_STATE_COLLECTION][state_key(table_location(root, table))]


# ── pure pieces ─────────────────────────────────────────────────────────────


class TestTableLocation:
    def test_a_table_is_read_under_the_root(self):
        assert table_location("s3://lake/crm/", "orders") == "s3://lake/crm/orders"
        assert table_location("/data/lake", "orders") == "/data/lake/orders"

    @pytest.mark.parametrize("name", ["", ".", "..", "a/b", "a\\b", "a\0b"])
    def test_a_name_that_is_not_one_path_segment_is_refused(self, name):
        with pytest.raises(DeltaCaptureError, match="not one path segment"):
            table_location("/data/lake", name)

    def test_an_empty_root_is_refused(self):
        with pytest.raises(DeltaCaptureError, match="no root"):
            table_location("  ", "orders")

    def test_the_state_is_kept_under_the_location(self):
        t = DeltaTarget("orders", "s3://lake/orders")
        assert (t.stream_name, t.kind) == ("s3://lake/orders", KIND_DELTA_TABLE)


class TestResolveRoot:
    """Every spelling of one directory names the same state (review 1 of #192, item 2)."""

    def test_spellings_of_one_local_directory_resolve_alike(self, tmp_path, monkeypatch):
        lake = tmp_path / "lake"
        lake.mkdir()
        monkeypatch.chdir(tmp_path)
        spellings = [str(lake), f"{lake}/", str(tmp_path) + "//lake", f"{lake}/.",
                     f"{tmp_path}/x/../lake", "lake", "./lake/", f"file://{lake}",
                     f"file://localhost{lake}/", f"  {lake}  "]
        assert {resolve_root(r) for r in spellings} == {str(lake)}

    def test_a_link_to_the_directory_resolves_to_the_directory(self, tmp_path):
        # On macOS /var is a link to /private/var: a relative root and an absolute one
        # spelled through the link must still name one directory.
        lake = tmp_path / "lake"
        lake.mkdir()
        (tmp_path / "link").symlink_to(lake)
        assert resolve_root(str(tmp_path / "link")) == resolve_root(str(lake))

    def test_a_file_url_is_unquoted(self, tmp_path):
        assert resolve_root(f"file://{tmp_path}/lake%20%C3%BC") == f"{tmp_path}/lake ü"

    def test_home_is_expanded(self, monkeypatch, tmp_path):
        monkeypatch.setenv("HOME", str(tmp_path))
        assert resolve_root("~/lake") == f"{tmp_path}/lake"

    @pytest.mark.parametrize(("root", "resolved"), [
        ("s3://bucket/lake/", "s3://bucket/lake"),
        ("abfss://c@acct.dfs.core.windows.net/lake", "abfss://c@acct.dfs.core.windows.net/lake"),
        ("s3://bucket//lake", "s3://bucket//lake"),  # an object-store URL is kept as written
    ])
    def test_an_object_store_url_is_kept_as_written_less_a_trailing_slash(self, root, resolved):
        assert resolve_root(root) == resolved

    def test_a_file_url_naming_a_host_is_refused(self):
        with pytest.raises(DeltaCaptureError, match="names a host"):
            resolve_root("file://server/share/lake")

    @pytest.mark.parametrize("root", ["", "   "])
    def test_an_empty_root_is_refused(self, root):
        with pytest.raises(DeltaCaptureError, match="no root"):
            resolve_root(root)

    def test_a_listener_keeps_one_cursor_whatever_the_spelling(
        self, tmp_path, monkeypatch, root, schema, mapping,
    ):
        db = MemoryDB()
        _listener(root, schema, mapping, db).poll_once()
        assert len(db.docs[STREAM_STATE_COLLECTION]) == 2
        _append(root, "orders", _orders([30], [1], ["open"]))  # v1
        monkeypatch.chdir(tmp_path)
        lst = _listener("./lake/.", schema, mapping, db)
        assert lst.root == root
        result = lst.poll_once()
        assert len(db.docs[STREAM_STATE_COLLECTION]) == 2  # the same two documents
        assert not any(w.resynced for w in result.watermarks.values())  # no second first sync
        assert _state(db, root, "orders")[CURSOR_FIELD] == 1


class TestChangesToEvents:
    def _change(self, kind, **row):
        return DeltaChange(row=row, change_type=kind, commit_version=3, commit_timestamp=T0)

    def test_removals_come_before_writes_whatever_the_input_order(self):
        events = changes_to_events([
            self._change(CHANGE_INSERT, id=3),
            self._change(CHANGE_POSTIMAGE, id=11),
            self._change(CHANGE_DELETE, id=2),
            self._change(CHANGE_PREIMAGE, id=1),
        ], "orders")
        assert [(e.operation, (e.old_row or e.new_row)["id"]) for e in events] == [
            (ChangeOperation.DELETE, 2), (ChangeOperation.DELETE, 1),
            (ChangeOperation.INSERT, 3), (ChangeOperation.INSERT, 11),
        ]
        assert all(e.table_name == "orders" for e in events)

    def test_a_removal_carries_the_old_row_and_a_write_the_new_one(self):
        delete, insert = changes_to_events(
            [self._change(CHANGE_DELETE, id=1), self._change(CHANGE_INSERT, id=2)], "orders",
        )
        assert (delete.old_row, delete.new_row) == ({"id": 1}, None)
        assert (insert.old_row, insert.new_row) == (None, {"id": 2})

    def test_an_unknown_change_type_is_refused(self):
        with pytest.raises(DeltaCaptureError, match="'truncate'"):
            changes_to_events([self._change("truncate", id=1)], "orders")

    def test_an_insert_only_table_carries_its_inserts_alone(self):
        """P6.21: an update is a preimage and a postimage; neither is carried."""
        changes = [self._change(CHANGE_INSERT, id=3), self._change(CHANGE_POSTIMAGE, id=11),
                   self._change(CHANGE_DELETE, id=2), self._change(CHANGE_PREIMAGE, id=1)]
        events = changes_to_events(changes, "orders", insert_only=True)
        assert [(e.operation, e.new_row) for e in events] == [(ChangeOperation.INSERT, {"id": 3})]
        assert len(changes_to_events(changes, "orders")) == 4


# ── first sync ──────────────────────────────────────────────────────────────


class TestFirstSync:
    def test_takes_a_snapshot_at_the_latest_version_and_keeps_it_as_the_cursor(
        self, root, schema, mapping,
    ):
        db = MemoryDB()
        _append(root, "orders", _orders([30], [1], ["new"]))  # orders now at version 1
        result = _listener(root, schema, mapping, db).poll_once()

        assert _copy(db, "Customer") == {"1": {"id": 1, "name": "Ann"}, "2": {"id": 2, "name": "Bo"}}
        assert set(_copy(db, "Order")) == {"10", "20", "30"}
        assert _edges(db) == {("Order/10", "Customer/1"), ("Order/20", "Customer/2"),
                              ("Order/30", "Customer/1")}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 1
        assert _state(db, root, "customers")[CURSOR_FIELD] == 0
        assert "resync_pending" not in _state(db, root, "orders")
        orders = result.watermarks[table_location(root, "orders")]
        assert (orders.resynced, orders.rows_read, orders.swept) == (True, 3, 0)

    def test_removes_what_an_earlier_load_left_and_the_table_no_longer_holds(
        self, root, schema, mapping,
    ):
        db = MemoryDB()
        db.docs["Order"] = {"99": {"_key": "99", "id": 99, "customer_id": 1, "status": "gone"}}
        db.docs["placedBy"] = {"99_1": {"_key": "99_1", "_from": "Order/99", "_to": "Customer/1"}}
        result = _listener(root, schema, mapping, db).poll_once()

        assert set(_copy(db, "Order")) == {"10", "20"}
        assert ("Order/99", "Customer/1") not in _edges(db)
        assert result.watermarks[table_location(root, "orders")].swept == 2

    def test_a_collection_another_table_also_writes_is_kept_and_reported(
        self, root, schema, mapping,
    ):
        shared = mapping.model_copy(update={"collections": {
            **mapping.collections,
            "orders": CollectionMapping(source_table="orders", target_collection="Customer"),
        }})
        db = MemoryDB()
        db.docs["Customer"] = {"99": {"_key": "99", "id": 99, "name": "left by an earlier load"}}
        with patch("r2g.cdc.polled_capture.logger") as log:
            result = _listener(root, schema, shared, db).poll_once()

        assert "99" in _copy(db, "Customer")
        wm = result.watermarks[table_location(root, "customers")]
        assert wm.swept == 0
        assert len(wm.not_swept) == 1 and "also written by orders" in wm.not_swept[0]
        events = [c.args[0] for c in log.warning.call_args_list]
        assert events.count("delta_cdc_resync_not_swept") == 2  # once per table
        assert "cdc_resync_not_swept" not in events

    def test_stamps_each_collection_with_the_clock_read_before_the_table_is_listed(
        self, root, schema, mapping,
    ):
        calls: list[str] = []
        real = DeltaRsReader()

        class Spy:
            def describe(self, location):
                calls.append(f"describe {os.path.basename(location)}")
                return real.describe(location)

            def read_snapshot(self, *a, **k):
                return real.read_snapshot(*a, **k)

            def read_changes(self, *a, **k):
                return real.read_changes(*a, **k)

            def close(self):
                real.close()

        db = MemoryDB()
        clock = Clock(calls)
        lst = _listener(root, schema, mapping, db, reader=Spy(), clock=clock)
        lst.discover()
        calls.clear()
        lst.poll_once()

        assert calls == ["clock", "describe customers", "clock", "describe orders"]
        stamps = db.docs[FRESHNESS_COLLECTION]
        # Customer is fed by customers only (T0 + 1 min); Order by orders (+2);
        # placedBy by orders, whose edges it holds.
        assert stamps["Customer"]["ingested_at"] == "2026-12-04T12:01:00+00:00"
        assert stamps["Order"]["ingested_at"] == "2026-12-04T12:02:00+00:00"
        assert stamps["Order"]["written_by"] == WRITTEN_BY
        state = _state(db, root, "orders")
        assert (state["basis"], state["object_kind"]) == (BASIS_READER_CLOCK, KIND_DELTA_TABLE)


# ── later cycles ────────────────────────────────────────────────────────────


@pytest.fixture
def synced(root, schema, mapping):
    """A listener whose first cycle has run, and its database."""
    db = MemoryDB()
    lst = _listener(root, schema, mapping, db)
    lst.poll_once()
    return lst, db


class TestLaterCycles:
    def test_updates_deletes_and_inserts_reach_the_copy(self, root, synced):
        lst, db = synced
        orders = _table(root, "orders")
        orders.update(updates={"status": "'shipped'"}, predicate="id = 10")   # v1
        orders.delete("id = 20")                                              # v2
        _append(root, "orders", _orders([30], [2], ["open"]))                 # v3

        result = lst.poll_once()

        assert _copy(db, "Order") == {
            "10": {"id": 10, "customer_id": 1, "status": "shipped"},
            "30": {"id": 30, "customer_id": 2, "status": "open"},
        }
        assert _edges(db) == {("Order/10", "Customer/1"), ("Order/30", "Customer/2")}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 3
        wm = result.watermarks[table_location(root, "orders")]
        assert (wm.resynced, wm.rows_read) == (False, 4)  # pre + post, delete, insert

    def test_an_update_that_changes_the_key_removes_the_old_document(self, root, synced):
        lst, db = synced
        _table(root, "orders").update(updates={"id": "id + 1000"}, predicate="id = 10")
        lst.poll_once()
        assert set(_copy(db, "Order")) == {"1010", "20"}
        assert ("Order/10", "Customer/1") not in _edges(db)
        assert ("Order/1010", "Customer/1") in _edges(db)

    def test_an_edge_moves_when_its_foreign_key_changes(self, root, synced):
        lst, db = synced
        _table(root, "orders").update(updates={"customer_id": "2"}, predicate="id = 10")
        lst.poll_once()
        assert _edges(db) == {("Order/10", "Customer/2"), ("Order/20", "Customer/2")}

    def test_a_cycle_with_no_new_version_writes_nothing_and_moves_the_stamp(
        self, root, schema, mapping, synced,
    ):
        lst, db = synced
        before = dict(db.docs["Order"])
        lst.handler.writer.reset_mock()
        lst.poll_once()
        lst.handler.writer.insert_document.assert_not_called()
        lst.handler.writer.delete_document.assert_not_called()
        assert db.docs["Order"] == before
        assert db.docs[FRESHNESS_COLLECTION]["Order"]["ingested_at"] == "2026-12-04T12:04:00+00:00"

    def test_a_version_with_no_row_changes_moves_the_cursor(self, root, synced):
        lst, db = synced
        _append(root, "orders", _orders([30], [1], ["open"]))  # v1
        _table(root, "orders").optimize.compact()               # v2: no row changes
        lst.poll_once()
        assert _state(db, root, "orders")[CURSOR_FIELD] == 2
        assert set(_copy(db, "Order")) == {"10", "20", "30"}

    def test_a_failed_write_keeps_the_cursor_at_the_last_applied_version(self, root, synced):
        lst, db = synced
        orders = _table(root, "orders")
        _append(root, "orders", _orders([30], [1], ["a"]))   # v1
        _append(root, "orders", _orders([40], [1], ["b"]))   # v2
        orders.delete("id = 10")                              # v3

        real_insert = lst.handler.writer.insert_document.side_effect

        def failing(collection_name, document):
            if document.get("id") == 40:
                raise RuntimeError("arango down")
            return real_insert(collection_name, document)

        lst.handler.writer.insert_document.side_effect = failing
        with pytest.raises(BatchNotAppliedError, match="version 2 failed to apply; the cursor stays at version 1"):
            lst.poll_once()
        assert _state(db, root, "orders")[CURSOR_FIELD] == 1
        assert "10" in _copy(db, "Order")  # version 3 not reached

        lst.handler.writer.insert_document.side_effect = real_insert
        lst.poll_once()
        assert set(_copy(db, "Order")) == {"20", "30", "40"}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 3

    def test_a_table_that_fails_keeps_its_stamp_and_does_not_stop_the_others(
        self, root, synced,
    ):
        lst, db = synced
        stamp_before = db.docs[FRESHNESS_COLLECTION]["Order"]["ingested_at"]
        _append(root, "customers", _customers([3], ["Cy"]))
        real = lst.reader

        class Broken:
            def describe(self, location):
                if location.endswith("/orders"):
                    raise DeltaReadError("object store timed out")
                return real.describe(location)

            def read_snapshot(self, *a, **k):
                return real.read_snapshot(*a, **k)

            def read_changes(self, *a, **k):
                return real.read_changes(*a, **k)

            def close(self):
                real.close()

        lst.reader = Broken()
        with pytest.raises(TableReadFailed, match="orders: cannot read the Delta table"):
            lst.poll_once()
        assert "3" in _copy(db, "Customer")
        assert db.docs[FRESHNESS_COLLECTION]["Order"]["ingested_at"] == stamp_before
        assert db.docs[FRESHNESS_COLLECTION]["Customer"]["ingested_at"] > stamp_before

    def test_a_row_that_cannot_be_keyed_holds_back_only_its_table(self, root, synced):
        lst, db = synced
        stamp_before = db.docs[FRESHNESS_COLLECTION]["Customer"]["ingested_at"]
        # A Delta table enforces no key: a row can carry a null in the declared one.
        _append(root, "customers", _customers([None], ["Nobody"]))   # read first
        _append(root, "orders", _orders([30], [1], ["open"]))

        with patch("r2g.cdc.delta_listener.logger") as log:
            with pytest.raises(ValueError, match="missing key value for column 'id'"):
                lst.poll_once()

        assert "30" in _copy(db, "Order")
        assert _state(db, root, "orders")[CURSOR_FIELD] == 1
        assert db.docs[FRESHNESS_COLLECTION]["Order"]["ingested_at"] > stamp_before
        assert db.docs[FRESHNESS_COLLECTION]["Customer"]["ingested_at"] == stamp_before
        assert _state(db, root, "customers")[CURSOR_FIELD] == 0
        failed = [c.kwargs for c in log.error.call_args_list
                  if c.args == ("delta_cdc_table_cycle_failed",)]
        assert [(f["table"], f["error_type"]) for f in failed] == [("customers", "ValueError")]

    def test_an_unexpected_error_is_raised_ahead_of_a_failure_the_next_cycle_retries(
        self, root, synced,
    ):
        lst, db = synced
        _append(root, "customers", _customers([None], ["Nobody"]))  # unexpected: ValueError
        real = lst.reader

        def orders_unreadable(location):
            if location.endswith("/orders"):
                raise DeltaReadError("object store timed out")  # retried: TableReadFailed
            return real.describe(location)

        lst.reader = _Reader(real, describe=orders_unreadable)
        with pytest.raises(ValueError, match="missing key value"):
            lst.poll_once()

    def test_a_refusal_is_raised_ahead_of_an_unexpected_error(self, root, synced):
        lst, db = synced
        _append(root, "customers", _customers([None], ["Nobody"]))  # unexpected: ValueError
        _table(root, "orders").alter.set_table_properties({"delta.enableChangeDataFeed": "false"})
        with pytest.raises(DeltaCaptureError, match="orders: .* delta.enableChangeDataFeed"):
            lst.poll_once()

    def test_a_failed_read_leaves_the_cursor_before_the_version_it_may_have_stopped_in(
        self, root, synced,
    ):
        lst, db = synced
        _append(root, "orders", _orders([30], [1], ["a"]))  # v1
        _append(root, "orders", _orders([40], [1], ["b"]))  # v2
        real = lst.reader

        def fails_at_version_2(location, start, end, **k):
            for batch in real.read_changes(location, start, end, **k):
                if batch[0].commit_version == 2:
                    raise DeltaReadError("object store timed out")
                yield batch

        lst.reader = _Reader(real, read_changes=fails_at_version_2)
        with pytest.raises(TableReadFailed, match="after version 0 failed"):
            lst.poll_once()
        assert "30" in _copy(db, "Order")                    # version 1 applied ...
        assert _state(db, root, "orders")[CURSOR_FIELD] == 0  # ... but not known complete

        lst.reader = real
        lst.poll_once()  # version 1 again, harmlessly, then version 2
        assert set(_copy(db, "Order")) == {"10", "20", "30", "40"}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 2

    def test_the_cursor_is_kept_when_the_stamps_cannot_be_written(self, root, synced):
        lst, db = synced
        _append(root, "orders", _orders([30], [1], ["a"]))

        def arango_down(*a, **k):
            raise OSError("arango down")

        lst.recorder.record = arango_down  # type: ignore[method-assign]
        with pytest.raises(OSError):
            lst.poll_once()
        assert _state(db, root, "orders")[CURSOR_FIELD] == 1  # version 1 is not read again

    def test_fingerprints_are_settled_before_any_table_is_read(self, root, synced):
        lst, db = synced
        calls: list[str] = []
        settle, describe = lst.recorder.settle_mapping_hashes, lst.reader.describe

        def settled():
            calls.append("settle")
            return settle()

        def described(location):
            calls.append("describe")
            return describe(location)

        lst.recorder.settle_mapping_hashes = settled  # type: ignore[method-assign]
        lst.reader = _Reader(lst.reader, describe=described)
        lst.poll_once()
        # record() settles again after the cycle; what matters is the first one.
        assert calls[:3] == ["settle", "describe", "describe"]


# ── lost history ────────────────────────────────────────────────────────────


class RunawayLoop(BaseException):
    """Raised by a test cycle the loop should never reach; a ``BaseException`` so the
    loop cannot log it away and go on (a loop that ignores ``stop()`` fails, not hangs)."""


def _recreate(root, name, data):
    """Drop the table's directory and write a new table there, at version 0."""
    path = os.path.join(root, name)
    shutil.rmtree(path)
    deltalake.write_deltalake(path, data, configuration=FEED_ON)


class _Reader:
    """The real reader with some of its methods replaced (``describe``,
    ``read_snapshot``, ``read_changes``), as a test needs."""

    def __init__(self, real, **replaced):
        self._real = real
        self._replaced = replaced

    def describe(self, location):
        return self._replaced.get("describe", self._real.describe)(location)

    def read_snapshot(self, *a, **k):
        return self._replaced.get("read_snapshot", self._real.read_snapshot)(*a, **k)

    def read_changes(self, *a, **k):
        return self._replaced.get("read_changes", self._real.read_changes)(*a, **k)

    def close(self):
        self._real.close()


def _overwrite_and_vacuum(path, data):
    """Overwrite the table with *data*, then VACUUM. An overwrite's changes are read
    from the files it replaced, and VACUUM deletes those, so the feed can no longer
    serve the overwrite (as ``tests/test_cdc_delta_lake.py`` shows for the reader)."""
    deltalake.write_deltalake(path, data, mode="overwrite")
    deltalake.DeltaTable(path).vacuum(retention_hours=0, enforce_retention_duration=False,
                                      dry_run=False)


class TestGrantOnlyWhatAResyncReplaces:
    """A resync vouches only for a collection it replaces whole (review 1 of #193)."""

    @staticmethod
    def _ref(tmp_path, schema, mapping):
        from r2g.mapping_provenance import read_r2rml
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(mapping_to_r2rml(mapping, schema), encoding="utf-8")
        return read_r2rml(path)

    def test_an_edge_collection_two_tables_write_is_not_granted_over_what_it_kept(
        self, tmp_path,
    ):
        # orders and returns both write the edge collection `by`. Neither resync can
        # tell a stale edge from the other table's, so a stale one survives, and `by`
        # must not be vouched for. The collections each table writes alone are.
        lake = str(tmp_path / "lake")
        deltalake.write_deltalake(os.path.join(lake, "customers"),
                                  _customers([1, 2], ["Ann", "Bo"]), configuration=FEED_ON)
        deltalake.write_deltalake(os.path.join(lake, "orders"), _orders([10], [1], ["open"]),
                                  configuration=FEED_ON)
        deltalake.write_deltalake(os.path.join(lake, "returns"), _orders([50], [2], ["open"]),
                                  configuration=FEED_ON)

        def ordlike(name):
            return Table(name=name, columns=[
                Column(name="id", data_type="BIGINT", is_primary_key=True),
                Column(name="customer_id", data_type="BIGINT"),
                Column(name="status", data_type="TEXT"),
            ], primary_key=["id"], foreign_keys=[
                ForeignKey(column="customer_id", foreign_table="customers", foreign_column="id"),
            ])

        schema = Schema(tables={
            "customers": Table(name="customers", primary_key=["id"], columns=[
                Column(name="id", data_type="BIGINT", is_primary_key=True),
                Column(name="name", data_type="TEXT"),
            ]),
            "orders": ordlike("orders"), "returns": ordlike("returns"),
        })
        mapping = MappingConfig(
            collections={
                "customers": CollectionMapping(source_table="customers", target_collection="Customer"),
                "orders": CollectionMapping(source_table="orders", target_collection="Order"),
                "returns": CollectionMapping(source_table="returns", target_collection="Return"),
            },
            edges=[EdgeDefinition(edge_collection="by", from_collection=t,
                                  to_collection="customers", from_field="customer_id",
                                  to_field="id") for t in ("orders", "returns")],
        )
        ref = self._ref(tmp_path, schema, mapping)
        db = MemoryDB()
        db.docs["by"] = {"stale": {"_key": "stale", "_from": "Order/999", "_to": "Customer/1"}}
        lst = _listener(lake, schema, mapping, db, r2rml=ref)
        lst.poll_once()
        assert "stale" in db.docs["by"]  # what a resync cannot sweep
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert "mapping_sha256" not in stamps["by"]
        assert lst.recorder.granted == {"Customer", "Order", "Return"}
        assert "by" in lst.recorder.not_granted

    def test_the_lpg_layouts_shared_collections_are_not_granted(self, tmp_path, root, schema, mapping):
        # The nodes collection holds a node from a table no longer mapped, and one with
        # no source field: a resync deletes only its own table's, so both survive.
        lpg = mapping.model_copy(update={"graph_layout": "lpg"})
        ref = self._ref(tmp_path, schema, lpg)
        db = MemoryDB()
        sf = lpg.lpg.source_field
        db.docs[lpg.lpg.node_collection] = {
            "x1": {"_key": "x1", sf: "legacy_table", "labels": ["Legacy"]},
            "x2": {"_key": "x2", "labels": ["NoSource"]},
        }
        lst = _listener(root, schema, lpg, db, r2rml=ref)
        lst.poll_once()
        assert {"x1", "x2"} <= set(db.docs[lpg.lpg.node_collection])
        assert lst.recorder.granted == frozenset()
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())


class TestInsertOnly:
    """A table whose rows never change once written (P6.21)."""

    @pytest.fixture
    def insert_only(self, root, schema, mapping):
        mapping.collections["orders"].insert_only = True
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db)
        lst.poll_once()
        return lst, db

    def test_updates_and_deletes_are_not_carried_and_inserts_are(self, root, insert_only):
        lst, db = insert_only
        orders = _table(root, "orders")
        orders.update(updates={"status": "'shipped'"}, predicate="id = 10")   # v1
        orders.delete("id = 20")                                              # v2
        _append(root, "orders", _orders([30], [2], ["open"]))                 # v3

        result = lst.poll_once()

        assert _copy(db, "Order") == {
            "10": {"id": 10, "customer_id": 1, "status": "open"},
            "20": {"id": 20, "customer_id": 2, "status": "open"},
            "30": {"id": 30, "customer_id": 2, "status": "open"},
        }
        assert ("Order/20", "Customer/2") in _edges(db)
        assert lst.handler.stats.insert_only_skipped == 2  # one update, one delete
        assert _state(db, root, "orders")[CURSOR_FIELD] == 3
        assert result.watermarks[table_location(root, "orders")].rows_read == 4

    def test_another_table_is_unaffected(self, root, insert_only):
        lst, db = insert_only
        _table(root, "customers").update(updates={"name": "'Ann B'"}, predicate="id = 1")
        lst.poll_once()
        assert _copy(db, "Customer")["1"]["name"] == "Ann B"
        assert lst.handler.stats.insert_only_skipped == 0

    def test_a_resync_sweeps_nothing_and_grants_nothing_it_writes(
        self, tmp_path, root, schema, mapping,
    ):
        mapping.collections["orders"].insert_only = True
        ref = TestGrantOnlyWhatAResyncReplaces._ref(tmp_path, schema, mapping)
        db = MemoryDB()
        db.docs["Order"] = {"99": {"_key": "99", "id": 99, "customer_id": 1, "status": "x"}}
        lst = _listener(root, schema, mapping, db, r2rml=ref)
        result = lst.poll_once()
        assert "99" in db.docs["Order"]  # a row gone at the source keeps its document
        wm = result.watermarks[table_location(root, "orders")]
        assert (wm.resynced, wm.swept) == (True, 0)
        assert wm.not_swept == [
            "Order: orders is insert-only, so rows deleted at the source keep their documents",
            "placedBy: orders is insert-only, so rows deleted at the source keep their documents",
        ]
        assert lst.recorder.granted == {"Customer"}


class TestLostHistory:
    def test_a_resync_through_a_checked_r2rml_grants_a_collection_only_that_table_writes(
        self, tmp_path, root, schema, mapping,
    ):
        # Another writer replaced Order's record without the fingerprint; the copy then
        # loses the orders history and is resynced from a snapshot. Order is granted it
        # again; placedBy and Customer, whose records still carry it, keep it.
        from r2g.mapping_provenance import read_r2rml
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(mapping_to_r2rml(mapping, schema), encoding="utf-8")
        ref = read_r2rml(path)
        db = MemoryDB()
        _listener(root, schema, mapping, db, r2rml=ref).poll_once()
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert all(stamps[c]["mapping_sha256"] == ref.sha256 for c in ("Customer", "Order", "placedBy"))
        stamps["Order"] = {"_key": "Order", "ingested_at": "2026-12-01T00:00:00+00:00"}

        lst = _listener(root, schema, mapping, db, r2rml=ref)  # a new run
        lst.poll_once()
        assert "mapping_sha256" not in stamps["Order"]  # changes alone do not grant
        assert lst.recorder.granted == frozenset()
        _overwrite_and_vacuum(os.path.join(root, "orders"), _orders([40], [2], ["new"]))
        result = lst.poll_once()
        assert result.watermarks[table_location(root, "orders")].resynced
        assert lst.recorder.granted == {"Order"}
        assert all(stamps[c]["mapping_sha256"] == ref.sha256 for c in ("Customer", "Order", "placedBy"))

    def test_vacuumed_history_resyncs_the_table(self, root, synced):
        lst, db = synced
        _table(root, "orders").delete("id = 20")                       # v1
        _overwrite_and_vacuum(os.path.join(root, "orders"),             # v2, history gone
                              _orders([10, 30], [1, 1], ["open", "x"]))

        result = lst.poll_once()

        wm = result.watermarks[table_location(root, "orders")]
        assert wm.resynced
        assert set(_copy(db, "Order")) == {"10", "30"}
        assert _edges(db) == {("Order/10", "Customer/1"), ("Order/30", "Customer/1")}
        assert _state(db, root, "orders")[CURSOR_FIELD] == _table(root, "orders").version()

    def test_with_recovery_off_the_run_stops_naming_the_table(self, root, schema, mapping):
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db, recover=False)
        lst.poll_once()
        _overwrite_and_vacuum(os.path.join(root, "orders"), _orders([10], [1], ["open"]))
        with pytest.raises(DeltaCaptureError, match="orders: the change feed at .* recovery is off"):
            lst.poll_once()
        assert "20" in _copy(db, "Order")  # nothing applied

    def test_a_cursor_ahead_of_a_recreated_table_resyncs_it(self, root, synced):
        lst, db = synced
        _append(root, "orders", _orders([30], [1], ["x"]))
        _append(root, "orders", _orders([40], [1], ["y"]))
        lst.poll_once()  # cursor 2
        # Recreated: the table's directory is dropped and written again at version 0.
        path = os.path.join(root, "orders")
        shutil.rmtree(path)
        deltalake.write_deltalake(path, _orders([50], [2], ["new"]), configuration=FEED_ON)

        result = lst.poll_once()

        assert result.watermarks[table_location(root, "orders")].resynced
        assert set(_copy(db, "Order")) == {"50"}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 0

    def test_a_cursor_ahead_of_the_table_resyncs_it_when_no_table_id_was_kept(
        self, root, synced,
    ):
        lst, db = synced
        state = _state(db, root, "orders")
        state[CURSOR_FIELD] = 5
        state.pop(TABLE_ID_FIELD)  # from a reader that cannot tell a table's id
        with patch("r2g.cdc.delta_listener.logger") as log:
            result = lst.poll_once()
        assert result.watermarks[table_location(root, "orders")].resynced
        reasons = [c.kwargs["reason"] for c in log.warning.call_args_list
                   if c.args == ("delta_cdc_resyncing",)]
        assert reasons == ["the cursor (version 5) is ahead of the table's latest version (0); "
                           "the table was recreated"]
        assert _state(db, root, "orders")[CURSOR_FIELD] == 0

    def test_a_table_recreated_at_the_cursors_version_is_resynced(self, root, synced):
        lst, db = synced  # cursor 0
        _recreate(root, "orders", _orders([50], [2], ["new"]))  # version 0 again

        result = lst.poll_once()

        assert result.watermarks[table_location(root, "orders")].resynced
        assert set(_copy(db, "Order")) == {"50"}
        assert _edges(db) == {("Order/50", "Customer/2")}

    def test_a_table_recreated_past_the_cursor_is_resynced_not_read_on(self, root, synced):
        lst, db = synced  # cursor 0
        _recreate(root, "orders", _orders([50], [2], ["new"]))     # v0
        _append(root, "orders", _orders([60], [1], ["a"]))          # v1
        _append(root, "orders", _orders([70], [1], ["b"]))          # v2

        result = lst.poll_once()

        assert result.watermarks[table_location(root, "orders")].resynced
        assert set(_copy(db, "Order")) == {"50", "60", "70"}  # not 10 and 20 kept
        state = _state(db, root, "orders")
        assert state[CURSOR_FIELD] == 2
        assert state[TABLE_ID_FIELD] == _table(root, "orders").metadata().id

    def test_a_recreated_table_with_recovery_off_stops_the_run_naming_it(
        self, root, schema, mapping,
    ):
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db, recover=False)
        lst.poll_once()
        _recreate(root, "orders", _orders([50], [2], ["new"]))
        with pytest.raises(DeltaCaptureError, match="orders: .*the table was recreated: its Delta table id"):
            lst.poll_once()
        assert set(_copy(db, "Order")) == {"10", "20"}  # nothing applied

    def test_a_table_gone_after_discovery_is_looked_for_again_next_cycle(self, root, synced):
        lst, db = synced
        path = os.path.join(root, "orders")
        shutil.rmtree(path)  # between a drop and its rewrite
        with pytest.raises(TableReadFailed, match="orders: the Delta table at .* is gone"):
            lst.poll_once()
        assert set(_copy(db, "Order")) == {"10", "20"}

        deltalake.write_deltalake(path, _orders([50], [2], ["new"]), configuration=FEED_ON)
        result = lst.poll_once()
        assert result.watermarks[table_location(root, "orders")].resynced
        assert set(_copy(db, "Order")) == {"50"}

    def test_a_snapshot_that_cannot_be_read_stays_pending_and_is_retried(
        self, root, schema, mapping,
    ):
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db)
        real = lst.reader

        def unreadable(*a, **k):
            raise DeltaReadError("object store timed out")

        lst.reader = _Reader(real, read_snapshot=unreadable)
        with pytest.raises(TableReadFailed, match="reading the snapshot at version 0 failed"):
            lst.poll_once()
        assert _state(db, root, "orders")["resync_pending"] is True

        lst.reader = real
        lst.poll_once()
        assert set(_copy(db, "Order")) == {"10", "20"}
        assert "resync_pending" not in _state(db, root, "orders")

    def test_a_failed_resync_stays_pending_and_resumes_next_cycle(self, root, schema, mapping):
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db)
        real_insert = lst.handler.writer.insert_document.side_effect
        lst.handler.writer.insert_document.side_effect = RuntimeError("arango down")
        with pytest.raises(BatchNotAppliedError, match="stays pending"):
            lst.poll_once()
        assert _state(db, root, "orders")["resync_pending"] is True
        assert CURSOR_FIELD not in _state(db, root, "orders")
        assert "Order" not in db.docs.get(FRESHNESS_COLLECTION, {})

        lst.handler.writer.insert_document.side_effect = real_insert
        with patch("r2g.cdc.delta_listener.logger") as log:
            result = lst.poll_once()
        reasons = {c.kwargs["table"]: c.kwargs["reason"] for c in log.warning.call_args_list
                   if c.args == ("delta_cdc_resyncing",)}
        assert reasons["orders"] == "resuming an unfinished resync"
        assert result.watermarks[table_location(root, "orders")].resynced
        assert set(_copy(db, "Order")) == {"10", "20"}
        assert "resync_pending" not in _state(db, root, "orders")

    @pytest.mark.parametrize("policy", [ConflictPolicy.LOG_AND_SKIP, ConflictPolicy.FAIL])
    def test_a_first_sync_under_another_policy_is_refused_naming_the_table(
        self, root, schema, mapping, policy,
    ):
        db = MemoryDB()
        with pytest.raises(DeltaCaptureError, match="customers: its copy must be rebuilt"):
            _listener(root, schema, mapping, db, policy=policy).poll_once()
        assert "Customer" not in db.docs


# ── refusals ────────────────────────────────────────────────────────────────


class TestRefusals:
    def test_a_table_without_the_change_feed_is_refused_by_name(self, tmp_path, schema, mapping):
        base = tmp_path / "lake"
        deltalake.write_deltalake(str(base / "customers"), _customers([1], ["Ann"]))
        deltalake.write_deltalake(str(base / "orders"), _orders([10], [1], ["open"]),
                                  configuration=FEED_ON)
        with pytest.raises(DeltaCaptureError, match="customers: .* delta.enableChangeDataFeed"):
            _listener(str(base), schema, mapping).discover()

    def test_a_missing_table_is_refused_by_name(self, tmp_path, schema, mapping):
        base = tmp_path / "lake"
        deltalake.write_deltalake(str(base / "customers"), _customers([1], ["Ann"]),
                                  configuration=FEED_ON)
        with pytest.raises(DeltaCaptureError, match="orders: no Delta table at .*/orders"):
            _listener(str(base), schema, mapping).discover()

    def test_a_table_without_a_key_is_refused_by_name(self, root, schema, mapping):
        schema.tables["orders"].primary_key = []
        for c in schema.tables["orders"].columns:
            c.is_primary_key = False
        with pytest.raises(DeltaCaptureError, match="orders has no primary key .* no key_fields"):
            _listener(root, schema, mapping).discover()

    def test_a_table_keyed_by_its_selected_identity_is_synced_and_kept(
        self, root, schema, mapping,
    ):
        schema.tables["customers"].primary_key = []
        for c in schema.tables["customers"].columns:
            c.is_primary_key = False
        schema.tables["customers"].unique_constraints = [["id"]]
        mapping.collections["customers"].key_fields = ["id"]
        db = MemoryDB()
        db.docs["Customer"] = {"9": {"_key": "9", "id": 9, "name": "left by an earlier load"}}
        lst = _listener(root, schema, mapping, db)

        lst.poll_once()  # the first sync is a resync, and sweeps
        assert set(_copy(db, "Customer")) == {"1", "2"}

        _table(root, "customers").delete("id = 2")
        _append(root, "customers", _customers([3], ["Cy"]))
        lst.poll_once()
        assert set(_copy(db, "Customer")) == {"1", "3"}

    def test_temporal_mode_is_refused(self, root, schema, mapping):
        with pytest.raises(DeltaCaptureError, match="without --temporal"):
            _listener(root, schema, mapping, temporal=True)

    def test_a_feed_turned_off_later_stops_the_run(self, root, synced):
        lst, db = synced
        _table(root, "orders").alter.set_table_properties({"delta.enableChangeDataFeed": "false"})
        cycles = 0
        poll_once = lst.poll_once

        def counted():
            nonlocal cycles
            cycles += 1
            if cycles > 3:
                lst.stop()  # without the refusal the loop would not end on its own
            return poll_once()

        lst.poll_once = counted  # type: ignore[method-assign]
        with pytest.raises(DeltaCaptureError, match="orders: .* delta.enableChangeDataFeed"):
            lst.run()
        assert cycles == 1

    def test_a_refusal_is_raised_ahead_of_a_failure_the_next_cycle_retries(self, root, synced):
        lst, db = synced
        _table(root, "orders").alter.set_table_properties({"delta.enableChangeDataFeed": "false"})
        real = lst.reader

        class FlakyCustomers:
            def describe(self, location):
                if location.endswith("/customers"):  # read first: tables run in name order
                    raise DeltaReadError("object store timed out")
                return real.describe(location)

            def read_snapshot(self, *a, **k):
                return real.read_snapshot(*a, **k)

            def read_changes(self, *a, **k):
                return real.read_changes(*a, **k)

            def close(self):
                real.close()

        lst.reader = FlakyCustomers()
        # The run must stop for the refusal; a retry would never clear it.
        with pytest.raises(DeltaCaptureError, match="orders: .* delta.enableChangeDataFeed") as caught:
            lst.poll_once()
        assert not isinstance(caught.value, BatchNotAppliedError)

    def test_a_cursor_that_is_not_a_version_is_refused(self, root, synced):
        lst, db = synced
        _state(db, root, "orders")[CURSOR_FIELD] = "7"
        with pytest.raises(DeltaCaptureError, match="cursor_version='7'"):
            lst.poll_once()


# ── the loop ────────────────────────────────────────────────────────────────


class TestRun:
    def test_once_runs_one_cycle_and_closes_the_reader(self, root, schema, mapping):
        db = MemoryDB()
        lst = _listener(root, schema, mapping, db)
        closed = []
        lst.reader.close = lambda: closed.append(True)  # type: ignore[method-assign]
        lst.run(once=True)
        assert set(_copy(db, "Order")) == {"10", "20"} and closed == [True]

    def test_a_table_read_failure_is_retried_next_cycle(self, root, synced):
        lst, db = synced
        cycles = 0
        poll_once = lst.poll_once

        def flaky():
            nonlocal cycles
            cycles += 1
            if cycles > 2:
                raise RunawayLoop("the loop ran on after stop()")
            if cycles == 1:
                raise TableReadFailed("object store timed out")
            lst.stop()
            return poll_once()

        lst.poll_once = flaky  # type: ignore[method-assign]
        lst.run()
        assert cycles == 2

    def test_a_poll_interval_set_after_construction_paces_the_loop(self, root, synced):
        lst, db = synced
        lst.poll_interval = 2.5
        slept: list[float] = []
        cycles = 0

        def poll_once():
            nonlocal cycles
            cycles += 1
            if cycles > 2:
                raise RunawayLoop("the loop ran on after stop()")
            if cycles == 2:
                lst.stop()  # the sleeps recorded are the first cycle's

        lst.poll_once = poll_once  # type: ignore[method-assign]
        with patch("r2g.cdc.polled_capture.time.sleep", side_effect=slept.append):
            lst.run()
        assert lst.poll_interval == 2.5
        assert slept[0] == 1.0 and 2.0 < sum(slept) <= 2.5  # none at the default 0.0


# ── cdc-start --source <delta> ──────────────────────────────────────────────


class TestCdcStart:
    """``r2g cdc-start --source <delta source>`` on real Delta tables (P6.19).

    The writer is the in-memory stand-in; everything between the command line and it
    (catalog, mapping files, handler, listener, reader) is the real code.
    """

    @pytest.fixture
    def cli(self, tmp_path, monkeypatch, root, schema, mapping):
        import structlog
        from typer.testing import CliRunner

        from r2g.catalog import CatalogManager
        from r2g.config import ConfigManager
        from r2g.main import app

        monkeypatch.chdir(tmp_path)  # the command loads a .env from the working directory
        # The command would point structlog at CliRunner's stream and cache each logger
        # on first use, so a later test logging through it would write to a closed file.
        monkeypatch.setattr("r2g.main.setup_logging", lambda **_: None)
        structlog.reset_defaults()
        catalog = CatalogManager(str(tmp_path / "catalog"))
        catalog.add_source("lake", "delta", root)
        monkeypatch.setattr("r2g.main._get_catalog", lambda: catalog)
        schema_file, mapping_file = tmp_path / "schema.json", tmp_path / "mapping.yaml"
        schema.save_to_file(str(schema_file))
        ConfigManager.save_config(mapping, str(mapping_file))
        db = MemoryDB()

        def ran_on(_seconds):
            raise RunawayLoop("cdc-start --once slept for another cycle")

        def run(*extra: str):
            with patch("r2g.connectors.arango_writer.ArangoWriter", return_value=_writer(db)), \
                 patch("r2g.cdc.polled_capture.time.sleep", side_effect=ran_on):
                result = CliRunner().invoke(app, [
                    "cdc-start", "--source", "lake", str(schema_file), str(mapping_file),
                    "--once", *extra,
                ])
            return result, " ".join(result.output.split())

        yield run, db
        structlog.reset_defaults()

    def test_a_cycle_syncs_the_tables_and_the_next_applies_their_changes(self, root, cli):
        run, db = cli
        result, out = run()
        assert result.exit_code == 0, out
        assert "delta table orders -> " + table_location(root, "orders") in out
        assert "Delta Lake CDC cycle starting (2 table(s) under " in out
        assert set(_copy(db, "Order")) == {"10", "20"}
        assert _edges(db) == {("Order/10", "Customer/1"), ("Order/20", "Customer/2")}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 0
        assert db.docs[FRESHNESS_COLLECTION]["Order"]["written_by"] == WRITTEN_BY

        _append(root, "orders", _orders([30], [1], ["open"]))  # v1
        _table(root, "orders").delete("id = 10")               # v2
        result, out = run()
        assert result.exit_code == 0, out
        assert set(_copy(db, "Order")) == {"20", "30"}
        assert _state(db, root, "orders")[CURSOR_FIELD] == 2

    def test_r2rml_keeps_the_fingerprint_a_checked_load_left(
        self, tmp_path, root, schema, mapping, cli,
    ):
        from r2g.mapping_provenance import read_r2rml
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(mapping_to_r2rml(mapping, schema), encoding="utf-8")
        sha = read_r2rml(path).sha256
        run, db = cli
        db.docs[FRESHNESS_COLLECTION] = {
            n: {"_key": n, "ingested_at": "2026-12-01T00:00:00+00:00",
                "written_by": "r2g stream", "mapping_sha256": sha}
            for n in ("Customer", "Order", "placedBy")
        }
        result, out = run("--r2rml", str(path))
        assert result.exit_code == 0, out
        assert "covers this run; the fingerprint is kept on 3 collection(s)" in out
        stamps = db.docs[FRESHNESS_COLLECTION]
        for n in ("Customer", "Order", "placedBy"):
            assert stamps[n]["mapping_sha256"] == sha
            assert stamps[n]["written_by"] == WRITTEN_BY

    def test_without_r2rml_an_old_fingerprint_is_removed(self, root, cli):
        run, db = cli
        db.docs[FRESHNESS_COLLECTION] = {
            "Order": {"_key": "Order", "ingested_at": "2026-12-01T00:00:00+00:00",
                      "mapping_sha256": "ab" * 32},
        }
        result, out = run()
        assert result.exit_code == 0, out
        assert "Removed the mapping fingerprint from the _cdf_ingest record of Order" in out
        assert "mapping_sha256" not in db.docs[FRESHNESS_COLLECTION]["Order"]

    def test_a_table_without_the_change_feed_stops_the_run_naming_it(self, root, cli):
        shutil.rmtree(os.path.join(root, "orders"))
        deltalake.write_deltalake(os.path.join(root, "orders"), _orders([10], [1], ["open"]))
        run, db = cli
        db.docs[FRESHNESS_COLLECTION] = {
            "Order": {"_key": "Order", "ingested_at": "2026-12-01T00:00:00+00:00",
                      "mapping_sha256": "ab" * 32},
        }
        result, out = run()
        assert result.exit_code == 1
        assert "CDC stopped: orders:" in out and "delta.enableChangeDataFeed" in out
        assert "Traceback" not in out and "CDC start failed" not in out
        assert "Order" not in db.docs  # refused at discovery, before any table is read
        # A refused run writes nothing, so it removes no fingerprint either.
        assert "Removed the mapping fingerprint" not in out
        assert db.docs[FRESHNESS_COLLECTION]["Order"]["mapping_sha256"] == "ab" * 32

    @staticmethod
    def _checked_r2rml(tmp_path, schema, mapping):
        from r2g.mapping_provenance import read_r2rml
        from r2g.r2rml import mapping_to_r2rml

        path = tmp_path / "mapping.ttl"
        path.write_text(mapping_to_r2rml(mapping, schema), encoding="utf-8")
        return str(path), read_r2rml(path).sha256

    def test_a_first_sync_through_the_checked_r2rml_grants_the_fingerprint(
        self, tmp_path, root, schema, mapping, cli,
    ):
        path, sha = self._checked_r2rml(tmp_path, schema, mapping)
        run, db = cli
        result, out = run("--r2rml", path)
        assert result.exit_code == 0, out
        assert "No fingerprint on Customer, Order, placedBy yet:" in out
        assert "Load them with" not in out
        assert ("Granted the mapping fingerprint to Customer, Order, placedBy: the table "
                "writing each was resynced from a snapshot through the checked R2RML") in out
        stamps = db.docs[FRESHNESS_COLLECTION]
        assert all(stamps[c]["mapping_sha256"] == sha for c in ("Customer", "Order", "placedBy"))

        # The next run reads changes, not a snapshot: it keeps the fingerprint.
        _append(root, "orders", _orders([30], [1], ["open"]))
        result, out = run("--r2rml", path)
        assert result.exit_code == 0, out
        assert "the fingerprint is kept on 3 collection(s)" in out and "Granted" not in out
        assert stamps["Order"]["mapping_sha256"] == sha and "30" in _copy(db, "Order")

        # A run without --r2rml removes it, as before.
        result, out = run()
        assert result.exit_code == 0, out
        assert all("mapping_sha256" not in stamps[c] for c in ("Customer", "Order", "placedBy"))

    def test_a_copy_synced_without_the_r2rml_is_not_granted_by_a_later_run(
        self, tmp_path, root, schema, mapping, cli,
    ):
        # Its first sync was not checked, and a later run reads only changes.
        path, _ = self._checked_r2rml(tmp_path, schema, mapping)
        run, db = cli
        assert run()[0].exit_code == 0
        result, out = run("--r2rml", path)
        assert result.exit_code == 0, out
        assert "No fingerprint on Customer, Order, placedBy yet:" in out
        assert "its state document in _r2g_cdc_streams is removed" in out
        assert "Granted" not in out
        assert all("mapping_sha256" not in d for d in db.docs[FRESHNESS_COLLECTION].values())

    def test_a_table_that_cannot_be_read_ends_the_cycle_incomplete_and_the_rest_applied(
        self, root, cli,
    ):
        run, db = cli
        assert run()[0].exit_code == 0
        stamp = db.docs[FRESHNESS_COLLECTION]["Customer"]["ingested_at"]
        _append(root, "customers", _customers([3], ["Cy"]))
        _append(root, "orders", _orders([30], [1], ["open"]))
        for name in os.listdir(os.path.join(root, "orders")):
            if name.endswith(".parquet"):
                with open(os.path.join(root, "orders", name), "wb") as f:
                    f.write(b"not parquet")
        result, out = run()
        assert result.exit_code == 1  # a scheduler sees the cycle did not finish
        assert "CDC cycle incomplete: orders:" in out and "read again next cycle" in out
        assert "Traceback" not in out
        assert set(_copy(db, "Customer")) == {"1", "2", "3"}
        assert db.docs[FRESHNESS_COLLECTION]["Customer"]["ingested_at"] > stamp
        assert _state(db, root, "orders")[CURSOR_FIELD] == 0


# ── a table filter (P6.23) ──────────────────────────────────────────────────


def test_a_table_left_out_is_not_opened_written_or_recorded(root, schema, mapping):
    shutil.rmtree(os.path.join(root, "orders"))  # opening it would fail
    db = MemoryDB()
    lst = _listener(root, schema, mapping, db, include_tables=["customers"])
    lst.discover()
    lst.poll_once()
    assert set(_copy(db, "Customer")) == {"1", "2"}
    assert set(db.docs) == {"Customer", STREAM_STATE_COLLECTION, FRESHNESS_COLLECTION}
    assert set(db.docs[FRESHNESS_COLLECTION]) == {"Customer"}
    assert set(db.docs[STREAM_STATE_COLLECTION]) == {
        state_key(table_location(resolve_root(root), "customers"))}


def test_excluding_a_table_is_the_same_as_including_the_rest(root, schema, mapping):
    assert _listener(root, schema, mapping, exclude_tables=["orders"]).objects == ["customers"]


def test_a_first_sync_grants_the_fingerprint_to_the_chosen_tables_only(
    root, schema, mapping, tmp_path,
):
    from r2g.mapping_provenance import MappingProvenanceError, read_r2rml
    from r2g.r2rml import mapping_to_r2rml

    # The file maps customers only, so a run that also read orders is refused.
    only = MappingConfig(collections={"customers": mapping.collections["customers"]})
    path = tmp_path / "m.ttl"
    path.write_text(mapping_to_r2rml(only, schema), encoding="utf-8")
    ref = read_r2rml(path)
    db = MemoryDB()
    with pytest.raises(MappingProvenanceError, match="orders"):
        _listener(root, schema, mapping, r2rml=ref)
    lst = _listener(root, schema, mapping, db, r2rml=ref, include_tables=["customers"])
    lst.poll_once()
    assert {k: d["mapping_sha256"] for k, d in db.docs[FRESHNESS_COLLECTION].items()} == {
        "Customer": ref.sha256}
