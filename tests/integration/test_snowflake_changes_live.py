"""Snowflake objects read with ``CHANGES`` against a real account (PRD P6.16, issue #65).

Objects named with ``--changes`` are read by :class:`SnowflakeStreamListener` with a
``CHANGES`` query from a high-water mark kept in ArangoDB, into a real ArangoDB. What a
fake cursor cannot show:

* the query's form (bound ``::TIMESTAMP_TZ`` marks, ``AT`` … ``END``) is accepted on a
  table, a view and a dynamic table, and no stream is created;
* updates and deletes reach ArangoDB, net across a cycle, and an insert-only table
  read with ``APPEND_ONLY`` carries its inserts alone;
* consecutive cycles neither repeat nor skip a change;
* a table whose change tracking is off is refused, naming what its owner must run;
* a table recreated under its mark (000707) is resynced from a snapshot read at the
  new mark, rows gone from it are swept, and changes then flow from that mark;
* a role that may not create a stream (``INFORMATION_SCHEMA``: 003001) is told
  about ``--changes``.

Configuration as ``test_snowflake_streams_live``; one schema per run,
``R2G_CH_<pid>_<hex>``, always dropped.
"""

from __future__ import annotations

import os
import uuid
from typing import Any, Iterator

import pytest

from r2g.cdc.handler import CDCHandler
from r2g.cdc.polled_capture import STREAM_STATE_COLLECTION
from r2g.cdc.snowflake_streams import (
    CHANGES_FIELD,
    SnowflakeStreamError,
    SnowflakeStreamListener,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.connectors.snowflake import SnowflakeConnector
from r2g.types import CollectionMapping, MappingConfig, Schema

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER
from .test_snowflake_streams_live import DATABASE, _url
from .test_snowflake_streams_live import pytestmark as pytestmark  # noqa: PLC0414

#: Source object -> target collection. LOG is insert-only.
OBJECTS = {"ITEM": "Item", "ITEM_VIEW": "ItemView", "ITEM_DT": "ItemDt", "LOG": "Log"}


@pytest.fixture(scope="module")
def sf() -> Iterator[tuple[Any, str]]:
    snowflake = pytest.importorskip("snowflake.connector")
    from r2g.connectors.snowflake import _parse_snowflake_url

    schema = f"R2G_CH_{os.getpid()}_{uuid.uuid4().hex[:4].upper()}"
    params = _parse_snowflake_url(_url(schema))
    params.pop("_url_schema", None)
    try:
        conn = snowflake.connect(**params)
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Snowflake unreachable: {exc}")
    cur = conn.cursor()
    try:
        cur.execute(f"CREATE SCHEMA {DATABASE}.{schema}")
    except BaseException as exc:
        conn.close()
        if "Insufficient privileges" in str(exc):
            pytest.skip(f"role may not CREATE SCHEMA on {DATABASE}")
        raise
    try:
        cur.execute(f"USE SCHEMA {DATABASE}.{schema}")
        cur.execute("CREATE TABLE ITEM (ID NUMBER(38,0), NOTE VARCHAR) CHANGE_TRACKING = TRUE")
        cur.execute("CREATE VIEW ITEM_VIEW CHANGE_TRACKING = TRUE AS SELECT ID, NOTE FROM ITEM")
        cur.execute(
            f"CREATE DYNAMIC TABLE ITEM_DT TARGET_LAG = DOWNSTREAM "
            f"WAREHOUSE = {os.environ['SNOWFLAKE_WAREHOUSE']} REFRESH_MODE = INCREMENTAL "
            "AS SELECT ID, NOTE FROM ITEM"
        )
        cur.execute("CREATE TABLE LOG (ID NUMBER(38,0), NOTE VARCHAR) CHANGE_TRACKING = TRUE")
        cur.execute("CREATE TABLE UNTRACKED (ID NUMBER(38,0), NOTE VARCHAR)")
        yield cur, schema
    finally:
        try:
            cur.execute(f"DROP SCHEMA IF EXISTS {DATABASE}.{schema} CASCADE")
        finally:
            conn.close()


@pytest.fixture(scope="module")
def arango_db() -> Iterator[tuple[str, Any]]:
    from arango import ArangoClient

    name = f"r2g_ch_sf_{uuid.uuid4().hex[:8]}"
    client = ArangoClient(hosts=ARANGO_ENDPOINT)
    sys_db = client.db("_system", username=ARANGO_USER, password=ARANGO_PASSWORD)
    sys_db.create_database(name)
    try:
        yield name, client.db(name, username=ARANGO_USER, password=ARANGO_PASSWORD)
    finally:
        sys_db.delete_database(name, ignore_missing=True)
        client.close()


@pytest.fixture(scope="module")
def schema(sf) -> Schema:
    _cur, schema_name = sf
    found = SnowflakeConnector(_url(schema_name) + "&include_views=true").get_schema()
    for table in found.tables.values():
        table.primary_key = ["ID"]  # as a reviewed overlay would (P6.8)
    return found


def _mapping(objects: dict[str, str]) -> MappingConfig:
    return MappingConfig(collections={
        obj: CollectionMapping(source_table=obj, target_collection=coll,
                               insert_only=(obj == "LOG"))
        for obj, coll in objects.items()
    })


def _listener(sf, arango_db, schema, objects, **kw) -> tuple[SnowflakeStreamListener, ArangoWriter]:
    _cur, schema_name = sf
    db_name, _db = arango_db
    writer = ArangoWriter(
        endpoint=ARANGO_ENDPOINT, database=db_name, username=ARANGO_USER, password=ARANGO_PASSWORD,
    )
    writer.connect()
    mapping = _mapping(objects)
    handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
    url = _url(schema_name) + "&include_views=true"
    return SnowflakeStreamListener(url, handler, schema, mapping, **kw), writer


@pytest.fixture(scope="module")
def listener(sf, arango_db, schema) -> Iterator[SnowflakeStreamListener]:
    lst, writer = _listener(sf, arango_db, schema, OBJECTS, changes_objects=list(OBJECTS))
    try:
        yield lst
    finally:
        lst.close()
        writer.close()


def _notes(db: Any, coll: str) -> dict[str, str]:
    return {d["_key"]: d["NOTE"] for d in db.collection(coll).all()} if db.has_collection(coll) else {}


def _marks(db: Any) -> dict[str, str]:
    return {d["source_object"]: d.get(CHANGES_FIELD) for d in db.collection(STREAM_STATE_COLLECTION).all()}


def _refresh(cur: Any) -> None:
    cur.execute("ALTER DYNAMIC TABLE ITEM_DT REFRESH")


class TestSnowflakeChangesLive:
    """Ordered: each step builds on the previous one's state."""

    def test_1_setup_creates_no_stream(self, listener, sf):
        cur, schema_name = sf
        assert all(t.changes for t in listener.discover())
        assert set(listener.setup().values()) == {"change tracking on"}
        cur.execute(f"SHOW STREAMS IN SCHEMA {DATABASE}.{schema_name}")
        assert cur.fetchall() == []

    def test_2_a_first_cycle_records_the_marks_and_reads_nothing(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        cur.execute("INSERT INTO ITEM VALUES (1, 'before')")  # before the first mark
        cur.execute("INSERT INTO LOG VALUES (1, 'before')")
        _refresh(cur)
        result = listener.poll_once()
        assert all(wm.events == 0 for wm in result.watermarks.values())
        assert set(_marks(db)) == set(OBJECTS) and all(_marks(db).values())
        assert all(_notes(db, coll) == {} for coll in OBJECTS.values())

    def test_3_changes_reach_arango(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        cur.execute("INSERT INTO ITEM VALUES (2, 'two'), (3, 'three')")
        cur.execute("UPDATE ITEM SET NOTE = 'one' WHERE ID = 1")
        cur.execute("INSERT INTO LOG VALUES (2, 'two')")
        cur.execute("UPDATE LOG SET NOTE = 'edited' WHERE ID = 1")
        cur.execute("DELETE FROM LOG WHERE ID = 2")
        _refresh(cur)
        marks = _marks(db)

        result = listener.poll_once()

        for coll in ("Item", "ItemView", "ItemDt"):
            assert _notes(db, coll) == {"1": "one", "2": "two", "3": "three"}, coll
        # APPEND_ONLY: the insert and not the update; deleted later, it stays.
        assert _notes(db, "Log") == {"2": "two"}
        assert all(_marks(db)[o] > marks[o] for o in OBJECTS)
        assert result.watermarks["CHANGES(" + f"{DATABASE}.{listener.source_schema}.ITEM)"].events == 3

    def test_4_the_next_cycle_neither_repeats_nor_skips(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        cur.execute("DELETE FROM ITEM WHERE ID = 3")
        _refresh(cur)
        result = listener.poll_once()
        for coll in ("Item", "ItemView", "ItemDt"):
            assert _notes(db, coll) == {"1": "one", "2": "two"}, coll
        events = {wm_name: wm.events for wm_name, wm in result.watermarks.items()}
        assert sorted(events.values()) == [0, 1, 1, 1]  # one delete each; LOG unchanged

    def test_5_change_tracking_off_is_refused(self, sf, arango_db, schema):
        lst, writer = _listener(sf, arango_db, schema, {"UNTRACKED": "Untracked"},
                                changes_objects=["UNTRACKED"])
        try:
            with pytest.raises(SnowflakeStreamError, match=(
                    r"Change tracking is not on for \S+\.UNTRACKED, so a CHANGES query cannot "
                    r"read it\. Its owner can turn it on: ALTER TABLE \S+\.UNTRACKED SET "
                    "CHANGE_TRACKING = TRUE")):
                lst.setup()
        finally:
            lst.close()
            writer.close()

    def test_6_a_recreated_table_is_resynced_from_a_snapshot(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        # Recreating ITEM takes its history (000707): row 2 is gone, 4 is new.
        cur.execute("CREATE OR REPLACE TABLE ITEM (ID NUMBER(38,0), NOTE VARCHAR) "
                    "CHANGE_TRACKING = TRUE")
        cur.execute("INSERT INTO ITEM VALUES (1, 'one'), (4, 'four')")

        result = listener.poll_once()

        wm = result.watermarks[f"CHANGES({DATABASE}.{listener.source_schema}.ITEM)"]
        assert (wm.resynced, wm.swept, wm.rows_read) == (True, 1, 2)
        assert _notes(db, "Item") == {"1": "one", "4": "four"}
        cur.execute("INSERT INTO ITEM VALUES (5, 'five')")
        listener.poll_once()
        assert _notes(db, "Item") == {"1": "one", "4": "four", "5": "five"}

    def test_7_a_role_that_may_not_create_a_stream_is_told_about_changes(
        self, sf, arango_db, schema,
    ):
        lst, writer = _listener(sf, arango_db, schema, {"LOG": "Log"},
                                stream_schema="INFORMATION_SCHEMA")
        try:
            with pytest.raises(SnowflakeStreamError, match=(
                    "This role may not create stream R2G_LOG on LOG: .* name the object "
                    "with --changes LOG to read it with a CHANGES query")):
                lst.setup()
        finally:
            lst.close()
            writer.close()
