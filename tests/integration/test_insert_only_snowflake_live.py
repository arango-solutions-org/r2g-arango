"""Insert-only Snowflake objects against a real account (PRD P6.21, issue #65).

A table, a view and a dynamic table, each mapped insert-only, read by
:class:`SnowflakeStreamListener` into a real ArangoDB. What a fake cursor cannot show:

* the table and the view get ``APPEND_ONLY`` streams and the dynamic table a standard
  one, as ``SHOW STREAMS`` reports them (Snowflake refuses ``APPEND_ONLY`` on a dynamic
  table, 091942), so the mode r2g compares against is the mode Snowflake reports;
* inserts reach ArangoDB, and updates and deletes do not, whichever stream reads them;
* an existing stream of the other mode is refused rather than read;
* a stream recreated after its table was recreated is ``APPEND_ONLY`` again, and the
  resync keeps the documents of rows gone at the source.

Configuration as ``test_snowflake_streams_live``; one schema per run,
``R2G_IO_<pid>_<hex>``, always dropped.
"""

from __future__ import annotations

import os
import uuid
from typing import Any, Iterator

import pytest

from r2g.cdc.handler import CDCHandler
from r2g.cdc.snowflake_streams import (
    KIND_DYNAMIC_TABLE,
    KIND_TABLE,
    KIND_VIEW,
    SnowflakeStreamError,
    SnowflakeStreamListener,
)
from r2g.connectors.arango_writer import ArangoWriter
from r2g.connectors.snowflake import SnowflakeConnector
from r2g.types import CollectionMapping, MappingConfig, Schema

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER
from .test_snowflake_streams_live import DATABASE, _url
from .test_snowflake_streams_live import pytestmark as pytestmark  # noqa: PLC0414

#: Source object -> target collection, every one insert-only.
OBJECTS = {"LOG_SRC": "Log", "AUDIT": "Audit", "SNAP": "Snap"}


@pytest.fixture(scope="module")
def sf() -> Iterator[tuple[Any, str]]:
    """A throwaway schema with a table, a view and a dynamic table; yields ``(cursor, schema)``."""
    snowflake = pytest.importorskip("snowflake.connector")
    from r2g.connectors.snowflake import _parse_snowflake_url

    schema = f"R2G_IO_{os.getpid()}_{uuid.uuid4().hex[:4].upper()}"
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
        cur.execute("CREATE TABLE LOG_SRC (ID NUMBER(38,0), NOTE VARCHAR)")
        cur.execute("CREATE TABLE AUDIT_SRC (ID NUMBER(38,0), NOTE VARCHAR)")
        cur.execute("ALTER TABLE AUDIT_SRC SET CHANGE_TRACKING = TRUE")
        cur.execute("CREATE VIEW AUDIT AS SELECT ID, NOTE FROM AUDIT_SRC")
        cur.execute("CREATE TABLE SNAP_SRC (ID NUMBER(38,0), NOTE VARCHAR)")
        cur.execute(
            f"CREATE DYNAMIC TABLE SNAP TARGET_LAG = DOWNSTREAM "
            f"WAREHOUSE = {os.environ['SNOWFLAKE_WAREHOUSE']} REFRESH_MODE = INCREMENTAL "
            "AS SELECT ID, NOTE FROM SNAP_SRC"
        )
        yield cur, schema
    finally:
        try:
            cur.execute(f"DROP SCHEMA IF EXISTS {DATABASE}.{schema} CASCADE")
        finally:
            conn.close()


@pytest.fixture(scope="module")
def arango_db() -> Iterator[tuple[str, Any]]:
    from arango import ArangoClient

    name = f"r2g_io_sf_{uuid.uuid4().hex[:8]}"
    client = ArangoClient(hosts=ARANGO_ENDPOINT)
    sys_db = client.db("_system", username=ARANGO_USER, password=ARANGO_PASSWORD)
    sys_db.create_database(name)
    try:
        yield name, client.db(name, username=ARANGO_USER, password=ARANGO_PASSWORD)
    finally:
        sys_db.delete_database(name, ignore_missing=True)
        client.close()


def _mapping(insert_only: bool = True) -> MappingConfig:
    return MappingConfig(collections={
        obj: CollectionMapping(source_table=obj, target_collection=coll, insert_only=insert_only)
        for obj, coll in OBJECTS.items()
    })


@pytest.fixture(scope="module")
def schema(sf) -> Schema:
    _cur, schema_name = sf
    found = SnowflakeConnector(_url(schema_name) + "&include_views=true").get_schema()
    # None of them declares a key; a reviewed overlay supplies one in practice (P6.8).
    for obj in OBJECTS:
        found.tables[obj].primary_key = ["ID"]
    return found


def _listener(sf, arango_db, schema, mapping) -> tuple[SnowflakeStreamListener, ArangoWriter]:
    _cur, schema_name = sf
    db_name, _db = arango_db
    writer = ArangoWriter(
        endpoint=ARANGO_ENDPOINT, database=db_name, username=ARANGO_USER, password=ARANGO_PASSWORD,
    )
    writer.connect()
    handler = CDCHandler(writer, schema, mapping, skip_noop_updates=True)
    url = _url(schema_name) + "&include_views=true"
    return SnowflakeStreamListener(url, handler, schema, mapping), writer


@pytest.fixture(scope="module")
def listener(sf, arango_db, schema) -> Iterator[SnowflakeStreamListener]:
    lst, writer = _listener(sf, arango_db, schema, _mapping())
    try:
        yield lst
    finally:
        lst.close()
        writer.close()


def _modes(cur: Any, schema_name: str) -> dict[str, str]:
    cur.execute(f"SHOW STREAMS IN SCHEMA {DATABASE}.{schema_name}")
    cols = [d[0] for d in cur.description]
    return {r["name"]: r["mode"] for r in (dict(zip(cols, row)) for row in cur.fetchall())}


def _notes(db: Any, coll: str) -> dict[str, str]:
    return {d["_key"]: d["NOTE"] for d in db.collection(coll).all()} if db.has_collection(coll) else {}


def _refresh(cur: Any) -> None:
    cur.execute("ALTER DYNAMIC TABLE SNAP REFRESH")


class TestInsertOnlySnowflakeLive:
    """Ordered: each step builds on the previous one's state."""

    def test_1_streams_are_append_only_except_on_the_dynamic_table(self, listener, sf):
        cur, schema_name = sf
        targets = {t.source_object: (t.kind, t.mode) for t in listener.discover()}
        assert targets == {"LOG_SRC": (KIND_TABLE, "APPEND_ONLY"),
                           "AUDIT": (KIND_VIEW, "APPEND_ONLY"),
                           "SNAP": (KIND_DYNAMIC_TABLE, "DEFAULT")}
        assert set(listener.setup().values()) == {"created"}
        assert _modes(cur, schema_name) == {
            "R2G_LOG_SRC": "APPEND_ONLY", "R2G_AUDIT": "APPEND_ONLY", "R2G_SNAP": "DEFAULT"}
        # The modes Snowflake reports are the modes r2g expects: nothing is refused.
        assert set(listener.setup().values()) == {"exists"}

    def test_2_inserts_reach_arango(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        for src in ("LOG_SRC", "AUDIT_SRC", "SNAP_SRC"):
            cur.execute(f"INSERT INTO {src} VALUES (1, 'one'), (2, 'two')")
        _refresh(cur)
        listener.poll_once()
        for coll in OBJECTS.values():
            assert _notes(db, coll) == {"1": "one", "2": "two"}, coll

    def test_3_updates_and_deletes_do_not_reach_arango(self, listener, sf, arango_db):
        cur, _ = sf
        _, db = arango_db
        for src in ("LOG_SRC", "AUDIT_SRC", "SNAP_SRC"):
            cur.execute(f"UPDATE {src} SET NOTE = 'edited' WHERE ID = 1")
            cur.execute(f"DELETE FROM {src} WHERE ID = 2")
            cur.execute(f"INSERT INTO {src} VALUES (3, 'three')")
        _refresh(cur)
        skipped = listener.handler.stats.insert_only_skipped

        result = listener.poll_once()

        for coll in OBJECTS.values():
            assert _notes(db, coll) == {"1": "one", "2": "two", "3": "three"}, coll
        # The APPEND_ONLY streams report the insert alone; the dynamic table's standard
        # stream reports the update and the delete too, and the handler ignores them.
        assert result.watermarks["R2G_LOG_SRC"].events == 1
        assert result.watermarks["R2G_AUDIT"].events == 1
        assert result.watermarks["R2G_SNAP"].events == 3
        assert listener.handler.stats.insert_only_skipped == skipped + 2

    def test_4_a_stream_of_the_other_mode_is_refused(self, sf, arango_db, schema):
        lst, writer = _listener(sf, arango_db, schema, _mapping(insert_only=False))
        try:
            # The first of the two APPEND_ONLY streams setup reaches.
            with pytest.raises(SnowflakeStreamError, match=(
                    r"Stream R2G_(LOG_SRC|AUDIT) is APPEND_ONLY, but r2g reads (LOG_SRC|AUDIT) "
                    "through a DEFAULT stream: its mapping is not insert-only")):
                lst.setup()
        finally:
            lst.close()
            writer.close()

    def test_5_a_recreated_stream_is_append_only_and_the_resync_sweeps_nothing(
        self, listener, sf, arango_db,
    ):
        cur, schema_name = sf
        _, db = arango_db
        # Recreating the table drops the stream's history (091901): row 3 is gone
        # from the new table and row 4 is new.
        cur.execute("CREATE OR REPLACE TABLE LOG_SRC (ID NUMBER(38,0), NOTE VARCHAR)")
        cur.execute("INSERT INTO LOG_SRC VALUES (1, 'one'), (4, 'four')")

        result = listener.poll_once()

        wm = result.watermarks["R2G_LOG_SRC"]
        assert (wm.resynced, wm.swept) == (True, 0)
        assert wm.not_swept == [
            "Log: LOG_SRC is insert-only, so rows deleted at the source keep their documents"]
        assert _notes(db, "Log") == {"1": "one", "2": "two", "3": "three", "4": "four"}
        assert _modes(cur, schema_name)["R2G_LOG_SRC"] == "APPEND_ONLY"
        cur.execute("INSERT INTO LOG_SRC VALUES (5, 'five')")
        listener.poll_once()
        assert _notes(db, "Log")["5"] == "five"
