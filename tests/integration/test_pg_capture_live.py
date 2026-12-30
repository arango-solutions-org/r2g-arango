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
from r2g.temporal.models import NEVER_EXPIRES, TemporalConfig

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
    if config.graph_layout == "lpg":
        names = {config.lpg.node_collection, config.lpg.edge_collection}
    return {
        name: sorted(({k: v for k, v in doc.items() if k not in ("_id", "_rev")}
                      for doc in db.collection(name).all()), key=lambda d: d["_key"])
        for name in sorted(names) if db.has_collection(name)
    }


def captured_and_reloaded(source, writer, arango_test_db, ddl: str, changes: list[str],
                          plugin: str = "test_decoding", configure=lambda config: None,
                          policy: ConflictPolicy = ConflictPolicy.SOURCE_WINS,
                          temporal: bool = False, smart_field: str | None = None,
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

        handler = CDCHandler(writer, schema, config, conflict_policy=policy, temporal=temporal,
                             temporal_config=TemporalConfig(smart_field=smart_field))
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
def test_a_temporal_version_has_the_large_values(source, writer, arango_test_db, plugin):
    """Each UPDATE wrote a version without them, whether the row was loaded before capture
    started (1, 2) or captured (3, 4), and whether or not its key changed (2, 4)."""
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, f"""
        {ARTICLE}
        INSERT INTO article SELECT 2, 'old', {_big('c')}, NULL;
    """, [
        f"INSERT INTO article SELECT i, 'old', {_big('d')} || i, NULL FROM generate_series(3, 4) i",
        "UPDATE article SET title = 'new'",
        "UPDATE article SET id = id * 10 WHERE id IN (2, 4)",
        "UPDATE article SET title = 'newer'",
    ], plugin=plugin, temporal=True)
    versions = [d for d in captured["article"] if "_proxy" in d]
    assert len(versions) == 14 and all(len(v["body"]) >= 9600 for v in versions)
    added = {"_key", "_proxy", "_version", "created", "expired"}
    live = {v["_proxy"]: {k: x for k, x in v.items() if k not in added}
            for v in versions if "ttlExpireAt" not in v}
    assert live == {d.pop("_key"): d for d in fresh["article"]}
    assert stats.deltas_failed == 0


@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
def test_a_temporal_row_that_comes_back(source, writer, arango_test_db, plugin):
    """A row deleted and inserted again, or whose key changed and changed back, vanished: its
    version 0 was there already, so the new one was not written."""
    captured, fresh, stats = captured_and_reloaded(
        source, writer, arango_test_db, "CREATE TABLE t (id int PRIMARY KEY, name text)", [
            "INSERT INTO t SELECT i, 'old' FROM generate_series(1, 4) i",
            "DELETE FROM t WHERE id IN (1, 4)",
            "INSERT INTO t VALUES (1, 'back')",
            "UPDATE t SET id = 20 WHERE id = 2",
            "UPDATE t SET id = 2 WHERE id = 20",
            "BEGIN; DELETE FROM t WHERE id = 3; INSERT INTO t VALUES (3, 'at once'); COMMIT",
            "UPDATE t SET name = name || '!'",
        ], plugin=plugin, temporal=True)
    live = {d["_proxy"]: d["name"] for d in captured["t"] if "ttlExpireAt" not in d}
    assert live == {d["_key"]: d["name"] for d in fresh["t"]}
    assert live == {"1": "back!", "2": "old!", "3": "at once!"} and stats.deltas_failed == 0


@pytest.mark.parametrize("in_one_transaction", [False, True])
@pytest.mark.parametrize("smart_field", [None, "tenant"])
@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
def test_a_temporal_graph_of_loaded_rows(
    source, writer, arango_test_db, plugin, smart_field, in_one_transaction
):
    """A row loaded before capture started stayed in the graph when it was deleted, whether or
    not it had changed. A new relationship to one led to a document that was not there."""
    changes = [
        "DELETE FROM b WHERE id = 1",
        "UPDATE b SET name = 'new' WHERE id IN (2, 3)",
        "DELETE FROM b WHERE id = 2",
        "DELETE FROM a WHERE id = 1",
        "UPDATE b SET a_id = 4 WHERE id = 4",
        "INSERT INTO b VALUES (7, 'acme', 'captured', 5)",
        "UPDATE b SET id = 50 WHERE id = 5",
        "DELETE FROM b WHERE id = 6; INSERT INTO b VALUES (6, 'acme', 'back', 6)",
    ]
    if in_one_transaction:
        changes = [f"BEGIN; {'; '.join(changes)}; COMMIT"]
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE a (id int PRIMARY KEY, tenant text);
        CREATE TABLE b (id int PRIMARY KEY, tenant text, name text, a_id int REFERENCES a);
        INSERT INTO a SELECT i, 'acme' FROM generate_series(1, 8) i;
        INSERT INTO b SELECT i, 'acme', 'loaded', i FROM generate_series(1, 6) i;
        INSERT INTO b VALUES (8, 'acme', 'loaded', 8);
    """, changes, plugin=plugin, temporal=True, smart_field=smart_field)

    shard = "acme:" if smart_field else ""

    def row(end: str) -> str:
        """The row that a relationship's end, a proxy or a loaded document, stands for."""
        return end.replace("ProxyIn/", "/").replace("ProxyOut/", "/").replace(shard, "")

    live = {}
    for table in ("a", "b"):
        for d in captured[table]:
            if d.get("expired", NEVER_EXPIRES) >= NEVER_EXPIRES:
                key = row(f"{table}/{d.get('_proxy', d['_key'])}")
                assert key not in live, "it is live twice"
                live[key] = d.get("name")
    assert live == {f"{t}/{d['_key']}": d.get("name") for t in ("a", "b") for d in fresh[t]}

    edges = [(row(e["_from"]), row(e["_to"])) for e in captured["b_to_a"]]
    assert {e for e in edges if e[0] in live} >= {(e["_from"], e["_to"]) for e in fresh["b_to_a"]}
    versioned = {row(f"{t}/{d['_proxy']}") for t in ("a", "b") for d in captured[t] if "_proxy" in d}
    for e in captured["b_to_a"]:  # one that has versions is reached through its proxies
        for end in (e["_from"], e["_to"]):
            assert ("Proxy" in end) == (row(end) in versioned), end
    assert stats.deltas_failed == 0


@pytest.mark.parametrize("smart_field", [None, "tenant"])
@pytest.mark.parametrize("drop", [False, True], ids=["over", "drop-collections"])
def test_a_temporal_graph_loaded_again_after_changes_were_missed(
    source, writer, arango_test_db, drop, smart_field
):
    """The rows that had versions stayed as they were before the load."""
    import psycopg

    db = arango_test_db[1]
    with psycopg.connect(source, autocommit=True) as conn:
        conn.execute("""
            CREATE TABLE a (id int PRIMARY KEY, tenant text, name text);
            INSERT INTO a SELECT i, 'acme', 'loaded' FROM generate_series(1, 5) i;
        """)
        schema = PostgresConnector(source).get_schema()
        config = ConfigManager.generate_default_config(schema)

        def load(drop_collections: bool) -> None:
            StreamingPipeline(arango_writer=writer, schema=schema, config=config,
                              pg_conn_string=source, drop_collections=drop_collections).run()

        def capture(*changes: str) -> int:
            handler = CDCHandler(writer, schema, config, temporal=True,
                                 temporal_config=TemporalConfig(smart_field=smart_field))
            listener = PGReplicationListener(source, handler, slot_name=f"r2g_{uuid.uuid4().hex[:10]}")
            listener.setup()
            try:
                adopted = handler.adopt_reloaded()
                for change in changes:
                    conn.execute(change)
                handler.handle_events(listener.poll_once())
            finally:
                listener.teardown()
            assert handler.stats.deltas_failed == 0
            return adopted

        load(True)
        assert capture("UPDATE a SET name = 'captured' WHERE id IN (1, 2, 3)", "DELETE FROM a WHERE id = 4") == 0
        conn.execute("UPDATE a SET name = 'missed' WHERE id IN (1, 5)")
        conn.execute("INSERT INTO a VALUES (4, 'acme', 'missed')")
        load(drop)
        assert capture("UPDATE a SET name = 'next' WHERE id = 3") == 4

    documents = list(db.collection("a").all())
    live = {d.get("_proxy", d["_key"]).removeprefix("acme:"): d["name"] for d in documents
            if d.get("expired", NEVER_EXPIRES) >= NEVER_EXPIRES}
    assert live == {"1": "missed", "2": "captured", "3": "next", "4": "missed", "5": "missed"}
    assert [d["_key"] for d in documents if "_proxy" not in d] == ["5"], "it never had a version"


@pytest.mark.parametrize("identity", ["DEFAULT", "FULL"])
@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
def test_a_temporal_graph_with_a_smart_field(source, writer, arango_test_db, plugin, identity):
    """Neither a delete nor a foreign key says its row's tenant, which the proxies' keys start
    with: so deleted rows stayed live, and every relationship led to a missing document. A row
    that changed tenant was live twice, and one whose tenant is not legal in a key was refused."""
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, f"""
        CREATE TABLE ref (id int PRIMARY KEY, name text);
        CREATE TABLE a (id int PRIMARY KEY, tenant text, name text);
        CREATE TABLE b (id int PRIMARY KEY, tenant text, name text,
                        a_id int REFERENCES a ON UPDATE CASCADE DEFERRABLE,
                        ref_id int REFERENCES ref);
        ALTER TABLE a REPLICA IDENTITY {identity}; ALTER TABLE b REPLICA IDENTITY {identity};
        INSERT INTO a VALUES (9, 'acme', 'loaded');
    """, [
        "INSERT INTO ref VALUES (1, 'in no tenant')",
        "INSERT INTO a SELECT i, 'acme', 'old' FROM generate_series(1, 4) i",
        "INSERT INTO b SELECT i, 'acme', 'old', i, 1 FROM generate_series(1, 4) i",
        "INSERT INTO a VALUES (5, 'a b/c:d', 'x'), (6, NULL, 'x')",
        "INSERT INTO b VALUES (5, 'a b/c:d', 'x', 5, 1), (6, NULL, 'x', 6, 1), (9, 'acme', 'x', 9, 1)",
        "DELETE FROM b WHERE id IN (1, 5)",
        "INSERT INTO b VALUES (1, 'globex', 'back', 2, 1)",
        "UPDATE a SET tenant = 'globex' WHERE id = 2",
        "UPDATE b SET tenant = 'globex' WHERE id = 3",
        "UPDATE b SET tenant = NULL, id = 40 WHERE id = 4",
        "UPDATE a SET id = 30 WHERE id = 3",
        "BEGIN; SET CONSTRAINTS ALL DEFERRED; INSERT INTO b VALUES (7, 'acme', 'first', 7, 1); "
        "INSERT INTO a VALUES (7, 'acme', 'after what refers to it'); COMMIT",
        "UPDATE a SET name = name || '!'",
        "UPDATE b SET name = name || '!'",
    ], plugin=plugin, temporal=True, smart_field="tenant")
    db = arango_test_db[1]
    rows = {f"{t}ProxyIn/{p['_key']}": f"{t}/{p['_row']}"
            for t in ("a", "b", "ref") for p in db.collection(f"{t}ProxyIn").all()}
    live = {}
    for table in ("a", "b", "ref"):
        for d in captured[table]:
            if "_proxy" in d and "ttlExpireAt" not in d:
                row = rows[f"{table}ProxyIn/{d['_proxy']}"]
                assert row not in live, "it is live twice"
                live[row] = (d.get("tenant"), d["name"])
    assert live == {f"{t}/{d['_key']}": (d.get("tenant"), d["name"])
                    for t in ("a", "b", "ref") for d in fresh[t]}
    for name in ("b_to_a", "b_to_ref"):  # the edges of rows no longer live are kept
        ends = {(rows[e["_from"].replace("ProxyOut/", "ProxyIn/")], rows[e["_to"]])
                for e in captured[name]}
        assert {(f, t) for f, t in ends if f in live} >= {
            (e["_from"], e["_to"]) for e in fresh[name]}
    assert stats.deltas_failed == 0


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
    older rows: only an insert was compared with the stored document. An edge that a change
    removed leaves no position, so the document's says whether the late edge is written."""
    def apply(handler, events):
        handler.handle_batch(events)
        handler.handle_batch(events[:-2])  # the last statement changed both rows

    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE author (id int PRIMARY KEY, name text);
        CREATE TABLE book (id int PRIMARY KEY, title text, author_id int NOT NULL REFERENCES author);
        INSERT INTO author VALUES (1, 'a'), (2, 'b'); INSERT INTO book VALUES (1, 'loaded', 1);
    """, [
        "INSERT INTO book VALUES (2, 'first', 1)",
        "UPDATE book SET title = 'second'",
        "DELETE FROM book WHERE id = 2",
        "INSERT INTO book VALUES (2, 'again', 1)",
        "UPDATE book SET author_id = 2",
        "UPDATE book SET title = title || '!'",
    ], plugin=plugin, policy=ConflictPolicy.LAST_WRITE_WINS, apply=apply)
    assert [d["title"] for d in captured["book"]] == ["second!", "again!"]
    written = [d for name, docs in captured.items() if name != "author" for d in docs]
    assert len(written) == 4 and all(d.pop("_r2g_lsn") for d in written)  # two books, two edges
    assert captured == fresh
    assert stats.deltas_skipped > 0 and stats.deltas_failed == 0


@pytest.mark.parametrize("policy", list(ConflictPolicy))
def test_an_update_writes_what_was_not_there_yet(source, writer, arango_test_db, policy):
    """A foreign key that was NULL has no edge to replace, and a new primary key no document.
    last_write_wins skipped both as missing, and so did log_and_skip."""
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
    assert captured == fresh and all(captured.values()) and stats.deltas_skipped == 0


MOVES = f"""
    CREATE TABLE author (id int PRIMARY KEY, name text);
    CREATE TABLE book (id int PRIMARY KEY, title text, body text, gone boolean,
                       author_id int REFERENCES author ON UPDATE CASCADE,
                       editor_id int REFERENCES author ON UPDATE CASCADE);
    CREATE TABLE page (book_id int REFERENCES book ON UPDATE CASCADE, no int, seen_by int
                       REFERENCES author ON UPDATE CASCADE, PRIMARY KEY (book_id, no));
    ALTER TABLE book ALTER body SET STORAGE EXTERNAL;
    INSERT INTO author SELECT i, 'a' || i FROM generate_series(1, 4) i;
    INSERT INTO book SELECT i, 't' || i, {_big('a')}, false, 1, 2 FROM generate_series(1, 9) i;
    INSERT INTO page SELECT b, n, 1 FROM generate_series(1, 9) b, generate_series(1, 2) n;
"""

MOVED = [
    "UPDATE book SET author_id = 2 WHERE id = 1",
    "UPDATE book SET author_id = NULL WHERE id = 2",
    "UPDATE book SET author_id = NULL, editor_id = 3 WHERE id = 3",
    "UPDATE book SET author_id = 2, editor_id = 1 WHERE id = 4",  # the two change places
    "UPDATE book SET id = 50 WHERE id = 5",  # its pages follow
    "UPDATE book SET id = 60, author_id = 3, title = 'moved' WHERE id = 6",
    "UPDATE author SET id = 40 WHERE id = 4",
    "UPDATE page SET no = 9, seen_by = NULL WHERE book_id = 1 AND no = 1",
    "UPDATE page SET seen_by = 2 WHERE book_id = 1 AND no = 2",
    "DELETE FROM page WHERE book_id = 7", "DELETE FROM book WHERE id = 7",
    "UPDATE book SET gone = true, author_id = 3 WHERE id = 8",
    "UPDATE book SET title = 'same' WHERE id = 9",
]


def _one_edge_collection(config):
    from r2g.types import SoftDelete

    config.collections["book"].soft_delete = SoftDelete(column="gone")
    for edge in config.edges:
        if edge.from_collection == "book":
            edge.edge_collection = "book_people"


def _lpg(config):
    _one_edge_collection(config)
    config.graph_layout = "lpg"


@pytest.mark.parametrize("policy", list(ConflictPolicy))
@pytest.mark.parametrize("identity", ["DEFAULT", "FULL"])
@pytest.mark.parametrize("plugin", ["test_decoding", "wal2json"])
@pytest.mark.parametrize("configure", [lambda config: None, _one_edge_collection, _lpg],
                         ids=["plain", "shared", "lpg"])
def test_what_an_old_key_wrote_is_removed(
        source, writer, arango_test_db, configure, plugin, identity, policy):
    """An update that changed a foreign key left the old edge beside the new one, and one that
    changed a primary key left the old document and its edges."""
    captured, fresh, stats = captured_and_reloaded(
        source, writer, arango_test_db,
        MOVES + "".join(f"ALTER TABLE {t} REPLICA IDENTITY {identity};" for t in ("author", "book", "page")),
        MOVED, plugin=plugin, configure=configure, policy=policy,
        apply=lambda handler, events: handler.handle_batch(events))
    for doc in (d for docs in captured.values() for d in docs):
        doc.pop("_r2g_lsn", None)
    assert captured == fresh and all(captured.values())
    assert stats.deltas_failed == 0


@pytest.mark.parametrize("identity", ["DEFAULT", "FULL"])
def test_rows_that_trade_keys(source, writer, arango_test_db, identity):
    """A row can take a key before the row that had it moves away, where the key is checked at
    the end. Deleting the old document for the second one would delete the first."""
    # PostgreSQL sends no old key at all for a DEFERRABLE key without FULL.
    late = identity == "FULL"
    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, f"""
        CREATE TABLE author (id int PRIMARY KEY);
        CREATE TABLE book (id int PRIMARY KEY {"DEFERRABLE" if late else ""}, body text,
                           author_id int REFERENCES author);
        ALTER TABLE book ALTER body SET STORAGE EXTERNAL;
        ALTER TABLE book REPLICA IDENTITY {identity};
        INSERT INTO author VALUES (1), (2);
        INSERT INTO book SELECT i, i || {_big('a')}, 1 + i % 2 FROM generate_series(1, 4) i;
        INSERT INTO book SELECT i, i || {_big('a')}, 1 FROM generate_series(11, 14) i;
        INSERT INTO book VALUES (21, 'twice', 1), (31, 'x', 1), (32, 'y', 2);
    """, [
        *(["UPDATE book SET id = id + 1 WHERE id < 20",  # 1 takes 2 before 2 takes 3
           "UPDATE book SET id = 63 - id WHERE id IN (31, 32)"] if late else []),
        "BEGIN; UPDATE book SET id = 0 WHERE id = 3; UPDATE book SET id = 3 WHERE id = 4; "
        "UPDATE book SET id = 4 WHERE id = 0; COMMIT",
        "BEGIN; UPDATE book SET id = 22 WHERE id = 21; UPDATE book SET id = 23 WHERE id = 22; COMMIT",
        "BEGIN; INSERT INTO book VALUES (41, 'a', 1); UPDATE book SET id = 42 WHERE id = 41; COMMIT",
    ], apply=lambda handler, events: handler.handle_batch(events))
    assert captured == fresh and stats.deltas_failed == 0


def test_keys_that_are_not_the_primary_key(source, writer, arango_test_db):
    """A table without a primary key is keyed by every column, and a mapping can select a
    UNIQUE key: any update can then change the key."""
    def configure(config):
        config.collections["person"].key_fields = ["email"]

    captured, fresh, stats = captured_and_reloaded(source, writer, arango_test_db, """
        CREATE TABLE city (id int PRIMARY KEY);
        CREATE TABLE person (id int PRIMARY KEY, email text UNIQUE DEFERRABLE, city_id int REFERENCES city);
        CREATE TABLE visit (city_id int REFERENCES city, note text);
        ALTER TABLE person REPLICA IDENTITY FULL; ALTER TABLE visit REPLICA IDENTITY FULL;
        INSERT INTO city VALUES (1), (2);
        INSERT INTO person VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 1);
        INSERT INTO visit VALUES (1, 'x'), (1, 'y');
    """, [
        "UPDATE person SET email = CASE email WHEN 'a' THEN 'b' ELSE 'a' END WHERE id < 3",
        "UPDATE person SET email = 'd', city_id = 2 WHERE id = 3",
        "UPDATE visit SET note = 'z' WHERE note = 'x'", "UPDATE visit SET city_id = 2 WHERE note = 'y'",
    ], configure=configure, apply=lambda handler, events: handler.handle_batch(events))
    assert captured == fresh and all(captured.values()) and stats.deltas_failed == 0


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
