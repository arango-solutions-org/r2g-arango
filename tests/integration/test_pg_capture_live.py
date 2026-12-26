"""PostgreSQL change capture against a real replication slot and a real ArangoDB.

The rule each test holds: once a change has been captured, the graph is what loading the
changed table afresh would give. Mocks missed everything here, because a mocked slot returns
what its author expected the plugin to print.

Needs ``wal_level=logical``, which docker-compose.yml sets. A stack started before it did is
skipped; run ``docker compose up -d`` to recreate it.
"""

from __future__ import annotations

import os
import uuid
from urllib.parse import urlsplit, urlunsplit

import pytest

from r2g.cdc.handler import CDCHandler
from r2g.cdc.pg_listener import PGReplicationListener
from r2g.config import ConfigManager
from r2g.connectors.arango_writer import ArangoWriter
from r2g.connectors.postgres import PostgresConnector
from r2g.streaming.pipeline import StreamingPipeline

from .conftest import (
    ARANGO_ENDPOINT,
    ARANGO_PASSWORD,
    ARANGO_USER,
    PG_CONN,
    requires_arango,
    requires_pg,
)

pytestmark = [requires_arango, requires_pg]


@pytest.fixture
def source():
    """A connection string for an empty database of its own, dropped afterwards."""
    import psycopg

    name = f"r2g_capture_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(PG_CONN, autocommit=True) as admin:
        level = admin.execute("SHOW wal_level").fetchone()[0]
        if level != "logical" and not os.getenv("CI"):  # in CI the compose file must set it
            pytest.skip(f"PostgreSQL has wal_level={level}; capture needs logical")
        admin.execute(f'CREATE DATABASE "{name}"')
        try:
            yield urlunsplit(urlsplit(PG_CONN)._replace(path=f"/{name}"))
        finally:
            admin.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                          "WHERE database = %s", (name,))
            admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


@pytest.fixture
def writer(arango_test_db):
    w = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=arango_test_db[0], username=ARANGO_USER,
                     password=ARANGO_PASSWORD)
    w.connect()
    yield w
    w.close()


def _documents(db, config) -> dict[str, list[dict]]:
    names = {c.target_collection for c in config.collections.values()}
    names |= {e.edge_collection for e in config.edges}
    return {
        name: sorted(({k: v for k, v in doc.items() if k not in ("_id", "_rev")}
                      for doc in db.collection(name).all()), key=lambda d: d["_key"])
        for name in sorted(names) if db.has_collection(name)
    }


def captured_and_reloaded(source, writer, arango_test_db, ddl: str, changes: list[str],
                          plugin: str = "test_decoding", configure=lambda config: None):
    """Load the tables *ddl* makes, capture *changes*, then load again from scratch.

    Returns ``(documents after capture, documents after the fresh load, capture stats)``.
    """
    import psycopg

    db = arango_test_db[1]
    with psycopg.connect(source, autocommit=True) as conn:
        conn.execute(ddl)
        schema = PostgresConnector(source).get_schema()
        config = ConfigManager.generate_default_config(schema)
        configure(config)

        def load() -> None:
            StreamingPipeline(arango_writer=writer, schema=schema, config=config,
                              pg_conn_string=source, drop_collections=True).run()

        handler = CDCHandler(writer, schema, config)
        listener = PGReplicationListener(source, handler, plugin=plugin,
                                         slot_name=f"r2g_{uuid.uuid4().hex[:10]}")
        try:
            listener.setup()
        except psycopg.Error as err:
            if plugin == "test_decoding":
                raise
            pytest.skip(f"{plugin} is not usable on this server: {err}")
        try:
            load()
            for change in changes:
                conn.execute(change)
            handler.handle_events(listener.poll_once())
        finally:
            listener.teardown()
        captured = _documents(db, config)
        load()
        return captured, _documents(db, config), handler.stats


def test_quoted_table_and_column_names(source, writer, arango_test_db):
    """PostgreSQL prints a mixed-case or reserved name in quotes. The quotes were read as part
    of the name, so nothing matched the mapping: a table's changes were all ignored, and a
    column was left out of the updated document."""
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE "Order" (id int PRIMARY KEY, "Name" text, "user" text, "we ird" text, plain text);
        CREATE TABLE plain (id int PRIMARY KEY, "Name" text, "order" int REFERENCES "Order");
        INSERT INTO "Order" VALUES (1, 'a', 'a', 'a', 'a'), (2, 'gone', 'x', 'x', 'x');
        INSERT INTO plain VALUES (1, 'old', NULL);
    """, [
        """UPDATE "Order" SET "Name" = 'b', "user" = 'b', "we ird" = 'b', plain = 'b' WHERE id = 1""",
        """DELETE FROM "Order" WHERE id = 2""",
        """INSERT INTO "Order" VALUES (3, 'new', 'new', 'new', 'new')""",
        """UPDATE plain SET "Name" = 'new', "order" = 3 WHERE id = 1""",
    ])
    assert captured == fresh
    assert stats.events_received == 4 and stats.deltas_failed == 0


def test_arrays_and_bits(source, writer, arango_test_db):
    captured, fresh, _ = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE post (id int PRIMARY KEY, tags text[], nums int[], grid int[], flags bool[],
                           bits bit(4), vbits varbit,
                           none int[]);
        INSERT INTO post (id) VALUES (1);
    """, [
        """UPDATE post SET tags = '{a,"b c",NULL,"NULL","x,y","q\\"z",""}', nums = '{1,NULL,2}',
           grid = '{{1,2},{3,4}}', flags = '{t,f}', bits = B'0101', vbits = B'1',
           none = '{}' WHERE id = 1""",
    ])
    assert captured == fresh


def test_text_that_looks_like_the_plugins_own_syntax(source, writer, arango_test_db):
    text = "new-tuple: id[integer]:9 it''s [x]: \"y\" \\ "
    captured, fresh, _ = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE note (id int PRIMARY KEY, body text, tail text);
        ALTER TABLE note REPLICA IDENTITY FULL;
        INSERT INTO note VALUES (1, 'old', 'old');
    """, [
        f"UPDATE note SET body = '{text}', tail = 'x' WHERE id = 1",
        "UPDATE note SET tail = 'new' WHERE id = 1",  # the text is now in the old row too
    ])
    assert captured == fresh


def _big(seed: str) -> str:
    """SQL for 9600 characters, which PostgreSQL stores apart from the row."""
    return f"(SELECT string_agg(md5('{seed}' || i::text), '') FROM generate_series(1, 300) i)"


ARTICLE = f"""
    CREATE TABLE article (id int PRIMARY KEY, title text, body text, tags text[]);
    ALTER TABLE article ALTER body SET STORAGE EXTERNAL, ALTER tags SET STORAGE EXTERNAL;
    INSERT INTO article SELECT 1, 'old', {_big('a')}, ARRAY[{_big('b')}, 'x'];
"""


@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
@pytest.mark.parametrize("identity", ["DEFAULT", "FULL"])
def test_a_large_value_the_source_does_not_resend(source, writer, arango_test_db, plugin, identity):
    """PostgreSQL leaves a large unchanged value out of an UPDATE. The document's copy was
    replaced by the text unchanged-toast-datum, or lost with wal2json."""
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, f"""
        {ARTICLE}
        ALTER TABLE article REPLICA IDENTITY {identity};
    """, [
        "UPDATE article SET title = 'new' WHERE id = 1",
        f"UPDATE article SET body = {_big('c')} WHERE id = 1",
        "UPDATE article SET title = 'newer' WHERE id = 1",
        "INSERT INTO article VALUES (2, 'unchanged-toast-datum', 'unchanged-toast-datum', NULL)",
    ], plugin=plugin)
    assert captured == fresh
    assert len(captured["article"][0]["body"]) == 9600 and stats.deltas_failed == 0


def test_fields_made_from_a_large_value_are_kept(source, writer, arango_test_db):
    from r2g.types import FieldExpression

    def configure(config):
        article = config.collections["article"]
        article.field_mappings = {"tags": "keywords"}
        article.field_expressions = [
            FieldExpression(target="body_hash", expression="MD5(@body)", sources=["body"])]

    captured, fresh, _ = captured_and_reloaded(source, writer, arango_test_db, ARTICLE, [
        "UPDATE article SET title = 'new' WHERE id = 1",
    ], configure=configure)
    assert captured == fresh
    assert captured["article"][0]["body_hash"] and captured["article"][0]["keywords"]
