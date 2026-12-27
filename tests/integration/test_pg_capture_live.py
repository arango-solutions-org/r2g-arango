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

from r2g.cdc.conflict import ConflictPolicy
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
                          plugin: str = "test_decoding", configure=lambda config: None,
                          policy: ConflictPolicy = ConflictPolicy.SOURCE_WINS,
                          apply=lambda handler, events: handler.handle_events(events)):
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

        handler = CDCHandler(writer, schema, config, conflict_policy=policy)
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
            apply(handler, listener.poll_once())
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


@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
def test_a_truncate_is_logged(source, writer, arango_test_db, monkeypatch, plugin):
    """It is not carried, so the log is the only sign that the graph keeps the old rows."""
    warned: list[tuple[str, str]] = []
    monkeypatch.setattr("r2g.cdc.parsers.logger.warning",
                        lambda event, **k: warned.append((event, k.get("table"))))
    captured, _, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE "B b" (id int PRIMARY KEY);
        CREATE TABLE child (id int PRIMARY KEY, a_id int REFERENCES a);
        INSERT INTO a VALUES (1); INSERT INTO "B b" VALUES (1);
    """, [
        'TRUNCATE a, "B b" CASCADE',  # empties child too
        'BEGIN; INSERT INTO a VALUES (2); TRUNCATE "B b"; INSERT INTO a VALUES (3); COMMIT',
    ], plugin=plugin)
    assert warned == [("cdc_truncate_not_carried", t) for t in ("a", "B b", "child", "B b")]
    assert [d["_key"] for d in captured["a"]] == ["1", "2", "3"] and stats.deltas_failed == 0


@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
def test_last_write_wins_ignores_changes_that_arrive_late(source, writer, arango_test_db, plugin):
    """All but each row's newest change is sent again, after it. The graph went back to the
    older rows: only an insert was compared with the stored document."""
    def apply(handler, events):
        handler.handle_batch(events)
        handler.handle_batch(events[:-2])  # the last statement changed both rows

    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE author (id int PRIMARY KEY, name text);
        CREATE TABLE book (id int PRIMARY KEY, title text, author_id int NOT NULL REFERENCES author);
        INSERT INTO author VALUES (1, 'a'); INSERT INTO book VALUES (1, 'loaded', 1);
    """, [
        "INSERT INTO book VALUES (2, 'first', 1)",
        "UPDATE book SET title = 'second'",
        "DELETE FROM book WHERE id = 2",
        "INSERT INTO book VALUES (2, 'again', 1)",
        "UPDATE book SET title = title || '!'",
    ], plugin=plugin, policy=ConflictPolicy.LAST_WRITE_WINS, apply=apply)
    assert [d["title"] for d in captured["book"]] == ["second!", "again!"]
    written = [d for name, docs in captured.items() if name != "author" for d in docs]
    assert len(written) == 4 and all(d.pop("_r2g_lsn") for d in written)  # two books, two edges
    assert captured == fresh
    assert stats.deltas_skipped > 0 and stats.deltas_failed == 0


@pytest.mark.parametrize("policy", [ConflictPolicy.SOURCE_WINS, ConflictPolicy.LAST_WRITE_WINS])
def test_an_update_writes_what_was_not_there_yet(source, writer, arango_test_db, policy):
    """A foreign key that was NULL has no edge to replace, and a new primary key no document.
    last_write_wins skipped both as missing."""
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE author (id int PRIMARY KEY, name text);
        CREATE TABLE book (id int PRIMARY KEY, author_id int REFERENCES author);
        INSERT INTO author VALUES (1, 'a'), (2, 'b'); INSERT INTO book VALUES (1, NULL);
    """, [
        "UPDATE book SET author_id = 1",
        "UPDATE author SET id = 3 WHERE id = 2",
    ], policy=policy)
    for doc in (d for docs in captured.values() for d in docs):
        doc.pop("_r2g_lsn", None)
    assert [d for d in captured["author"] if d["_key"] != "2"] == fresh["author"]  # 2 stays under every policy
    captured.pop("author"), fresh.pop("author")
    assert captured == fresh and all(captured.values()) and stats.deltas_skipped == 0


#: A value of each type whose text can differ from what the driver returns, and some of the rest.
KEYS = {
    "num": ("numeric(10,2)", "1.50", "20.00"), "tiny": ("numeric", "0.00000001", "3"),
    "big": ("numeric(30,0)", "123456789012345678901", "5"),
    "dbl": ("double precision", "1", "1e20"), "rl": ("real", "1.1", "2"),
    "bool": ("boolean", "true", "false"), "i8": ("bigint", "9007199254740993", "7"),
    "tstz": ("timestamptz", "'2026-01-02 03:04:05.5+00'", "'2026-07-02 03:04:05+00'"),
    "ts": ("timestamp", "'2026-01-02 03:04:05.25'", "'2026-01-02'"),
    "tm": ("time", "'03:04:05.5'", "'03:04'"), "day": ("date", "'2026-01-02'", "'2026-01-03'"),
    "iv": ("interval", "'1 day 2 hours'", "'1 mon'"),
    "u": ("uuid", f"'{uuid.UUID(int=1)}'", f"'{uuid.UUID(int=2)}'"),
    "by": ("bytea", "'\\xdead'", "'\\x00'"), "ip": ("inet", "'10.0.0.1'", "'10.0.0.0/8'"),
    "vc": ("varchar(20)", "'1.50'", "'a b'"), "ch": ("char(3)", "'ab'", "'c'"),
    "bits": ("bit(4)", "B'0101'", "B'1111'"),
}


def _every_type() -> tuple[str, list[str]]:
    """Two tables per type, one keyed by it and one pointing at that, and a table without a
    key, which is keyed by every column."""
    ddl, changes = [], []
    for name, (kind, one, two) in KEYS.items():
        ddl += [f"CREATE TABLE p_{name} (k {kind} PRIMARY KEY, v text)",
                f"CREATE TABLE c_{name} (id int PRIMARY KEY, k {kind} REFERENCES p_{name})",
                f"INSERT INTO p_{name} VALUES ({one}, 'old'), ({two}, 'gone')",
                f"INSERT INTO c_{name} VALUES (1, {one})"]
        changes += [f"UPDATE p_{name} SET v = 'new' WHERE k = {one}",
                    f"UPDATE c_{name} SET k = k WHERE id = 1",
                    f"DELETE FROM p_{name} WHERE k = {two}"]
    columns = ", ".join(f"{n} {kind}" for n, (kind, _, _) in KEYS.items())
    ddl += [f"CREATE TABLE keyless ({columns}, arr numeric(4,1), js jsonb)",
            "ALTER TABLE keyless REPLICA IDENTITY FULL"]
    ones, twos = (", ".join(v[i] for v in KEYS.values()) for i in (1, 2))
    ddl += [f"INSERT INTO keyless VALUES ({ones}, 1, '{{\"a\": 1.5}}'), ({twos}, NULL, '[]')"]
    changes += ["DELETE FROM keyless WHERE num = 1.50",
                f"INSERT INTO keyless VALUES ({ones}, 2.5, '{{\"a\": [true]}}')"]
    return ";".join(ddl), changes


@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
@pytest.mark.parametrize("zone", ["UTC", "Asia/Kolkata"])
def test_every_key_type_has_one_key(source, writer, arango_test_db, monkeypatch, plugin, zone):
    """An update of a row keyed by ``1.50`` wrote a second document, ``1.5``, and its delete
    found none."""
    monkeypatch.setenv("PGTZ", zone)
    ddl, changes = _every_type()
    captured, fresh, stats = captured_and_reloaded(
        source, writer, arango_test_db, ddl, changes, plugin=plugin)
    assert captured == fresh
    assert stats.deltas_failed == 0 and len(fresh["keyless"]) == 2
    assert all(len(fresh[f"p_{n}"]) == 1 for n in KEYS)


def test_transform_all_writes_the_same_keys(source, writer, arango_test_db, tmp_path):
    import json

    import psycopg
    from typer.testing import CliRunner

    from r2g.main import app

    with psycopg.connect(source, autocommit=True) as conn:
        conn.execute(_every_type()[0])
    connector = PostgresConnector(source)
    schema = connector.get_schema()
    config = ConfigManager.generate_default_config(schema)
    StreamingPipeline(arango_writer=writer, schema=schema, config=config, pg_conn_string=source,
                      drop_collections=True).run()
    with connector.open_session() as session:
        for table in schema.tables:
            session.dump_table_to_csv(table, tmp_path / "in" / f"{table}.csv")
    schema.save_to_file(str(tmp_path / "schema.json"))
    ConfigManager.save_config(config, str(tmp_path / "mapping.yaml"))
    result = CliRunner().invoke(app, [
        "transform-all", "--schema", str(tmp_path / "schema.json"), "--config",
        str(tmp_path / "mapping.yaml"), "--input-dir", str(tmp_path / "in"),
        "--output-dir", str(tmp_path / "out")])
    assert result.exit_code == 0, result.output
    ends = ("_key", "_from", "_to")
    streamed = {name: sorted([d.get(e) for e in ends] for d in docs)
                for name, docs in _documents(arango_test_db[1], config).items()}
    written = {name: sorted([d.get(e) for e in ends] for d in map(
        json.loads, (tmp_path / "out" / f"{name}.jsonl").read_text().splitlines()))
        for name in streamed}
    assert written == streamed
