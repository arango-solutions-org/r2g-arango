"""Delta Lake change capture against a real ArangoDB (PRD P6.19, r2g-arango#145).

Delta tables are written with delta-rs in a temporary directory, so only ArangoDB is
needed (``ARANGO_ENDPOINT``; skipped when it is unreachable). The unit tests in
``tests/test_cdc_delta_listener.py`` cover the rules; this checks that python-arango
accepts what the listener writes: documents and edges through ``ArangoWriter``, the
upsert after a duplicate insert, the sweep's AQL, the system collections, and a state
document keyed from a location with a slash, a space and a non-ASCII letter.
"""

from __future__ import annotations

import os

import pytest

pa = pytest.importorskip("pyarrow")
deltalake = pytest.importorskip("deltalake")

from r2g.cdc.delta_listener import (  # noqa: E402
    CURSOR_FIELD,
    WRITTEN_BY,
    DeltaLakeListener,
    table_location,
)
from r2g.cdc.handler import CDCHandler  # noqa: E402
from r2g.cdc.polled_capture import STREAM_STATE_COLLECTION, state_key  # noqa: E402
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

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER, requires_arango  # noqa: E402

pytestmark = [requires_arango]

FEED_ON = {"delta.enableChangeDataFeed": "true"}


def _customers(ids, names):
    return pa.table({"id": pa.array(ids, pa.int64()), "name": pa.array(names, pa.string())})


def _orders(ids, customer_ids, statuses):
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "customer_id": pa.array(customer_ids, pa.int64()),
        "status": pa.array(statuses, pa.string()),
    })


SCHEMA = Schema(tables={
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

MAPPING = MappingConfig(
    collections={
        "customers": CollectionMapping(source_table="customers", target_collection="Customer"),
        "orders": CollectionMapping(source_table="orders", target_collection="Order"),
    },
    edges=[EdgeDefinition(
        edge_collection="placedBy", from_collection="orders", to_collection="customers",
        from_field="customer_id", to_field="id",
    )],
)


@pytest.fixture
def listener(tmp_path, arango_test_db):
    db_name, db = arango_test_db
    root = str(tmp_path / "lake ü")
    deltalake.write_deltalake(os.path.join(root, "customers"), _customers([1, 2], ["Ann", "Bo"]),
                              configuration=FEED_ON)
    deltalake.write_deltalake(os.path.join(root, "orders"),
                              _orders([10, 20], [1, 2], ["open", "open"]), configuration=FEED_ON)
    writer = ArangoWriter(
        endpoint=ARANGO_ENDPOINT, database=db_name, username=ARANGO_USER, password=ARANGO_PASSWORD,
    )
    writer.connect()
    handler = CDCHandler(writer, SCHEMA, MAPPING)
    lst = DeltaLakeListener(root, handler, SCHEMA, MAPPING, poll_interval=0.0)
    try:
        yield lst, db, root
    finally:
        lst.close()
        writer.close()


def _keys(db, collection):
    return set(db.aql.execute("FOR d IN @@c RETURN d._key", bind_vars={"@c": collection}))


def _edges(db):
    return set(map(tuple, db.aql.execute("FOR e IN placedBy RETURN [e._from, e._to]")))


def test_a_copy_follows_its_delta_tables_through_changes_and_lost_history(listener):
    lst, db, root = listener

    # First sync: a snapshot of each table, and the cursor at its version.
    lst.poll_once()
    assert _keys(db, "Order") == {"10", "20"}
    assert _edges(db) == {("Order/10", "Customer/1"), ("Order/20", "Customer/2")}
    orders_state_key = state_key(table_location(root, "orders"))
    state = db.collection(STREAM_STATE_COLLECTION).get(orders_state_key)
    assert state[CURSOR_FIELD] == 0
    stamp = db.collection(FRESHNESS_COLLECTION).get("Order")
    assert stamp["written_by"] == WRITTEN_BY
    first_stamp = stamp["ingested_at"]

    # Changes: an update in place (an upsert over the removed key), an update that
    # moves the key, a delete and an insert.
    orders = deltalake.DeltaTable(os.path.join(root, "orders"))
    orders.update(updates={"status": "'shipped'"}, predicate="id = 10")     # v1
    orders.update(updates={"id": "id + 1000"}, predicate="id = 20")         # v2
    deltalake.write_deltalake(os.path.join(root, "orders"),
                              _orders([30], [1], ["open"]), mode="append")  # v3
    deltalake.DeltaTable(os.path.join(root, "orders")).delete("id = 10")    # v4
    lst.poll_once()
    assert _keys(db, "Order") == {"1020", "30"}
    assert _edges(db) == {("Order/1020", "Customer/2"), ("Order/30", "Customer/1")}
    assert db.collection(STREAM_STATE_COLLECTION).get(orders_state_key)[CURSOR_FIELD] == 4
    assert db.collection(FRESHNESS_COLLECTION).get("Order")["ingested_at"] > first_stamp

    # History lost: an overwrite whose replaced files VACUUM removes. The table is
    # resynced, and what it no longer holds is swept.
    path = os.path.join(root, "orders")
    deltalake.write_deltalake(path, _orders([40], [2], ["new"]), mode="overwrite")
    deltalake.DeltaTable(path).vacuum(retention_hours=0, enforce_retention_duration=False,
                                      dry_run=False)
    result = lst.poll_once()
    assert result.watermarks[table_location(root, "orders")].resynced
    assert _keys(db, "Order") == {"40"}
    assert _edges(db) == {("Order/40", "Customer/2")}
    state = db.collection(STREAM_STATE_COLLECTION).get(orders_state_key)
    # VACUUM commits versions of its own, so the cursor is the table's latest version.
    assert state[CURSOR_FIELD] == deltalake.DeltaTable(path).version()
    assert "resync_pending" not in state


def test_cdc_start_keeps_a_copy_current_from_a_delta_source(tmp_path, monkeypatch, arango_test_db):
    """``r2g cdc-start --source <delta source> --once --r2rml``, from the command line to ArangoDB.

    The first sync is a resync through the checked R2RML, so it grants the fingerprint
    (PRD P6.19, decided 2026-12-08); the next run reads changes and keeps it.
    """
    import structlog
    from typer.testing import CliRunner

    from r2g.catalog import CatalogManager
    from r2g.config import ConfigManager
    from r2g.main import app
    from r2g.mapping_provenance import read_r2rml
    from r2g.r2rml import mapping_to_r2rml

    db_name, db = arango_test_db
    root = str(tmp_path / "lake")
    deltalake.write_deltalake(os.path.join(root, "customers"), _customers([1, 2], ["Ann", "Bo"]),
                              configuration=FEED_ON)
    deltalake.write_deltalake(os.path.join(root, "orders"),
                              _orders([10, 20], [1, 2], ["open", "open"]), configuration=FEED_ON)
    monkeypatch.chdir(tmp_path)  # the command loads a .env from the working directory
    monkeypatch.setattr("r2g.main.setup_logging", lambda **_: None)  # keep loggers off CliRunner's stream
    structlog.reset_defaults()
    catalog = CatalogManager(str(tmp_path / "catalog"))
    catalog.add_source("lake", "delta", root)
    monkeypatch.setattr("r2g.main._get_catalog", lambda: catalog)
    SCHEMA.save_to_file(str(tmp_path / "schema.json"))
    ConfigManager.save_config(MAPPING, str(tmp_path / "mapping.yaml"))
    r2rml = tmp_path / "mapping.ttl"
    r2rml.write_text(mapping_to_r2rml(MAPPING, SCHEMA), encoding="utf-8")
    sha = read_r2rml(r2rml).sha256

    def cycle():
        result = CliRunner().invoke(app, [
            "cdc-start", "--source", "lake", str(tmp_path / "schema.json"),
            str(tmp_path / "mapping.yaml"), "--once", "--endpoint", ARANGO_ENDPOINT,
            "--database", db_name, "--username", ARANGO_USER, "--password", ARANGO_PASSWORD,
            "--r2rml", str(r2rml),
        ])
        assert result.exit_code == 0, result.output
        return result.output

    try:
        out = cycle()
        assert "Granted the mapping fingerprint to Customer, Order, placedBy" in out
        assert _keys(db, "Order") == {"10", "20"}
        deltalake.write_deltalake(os.path.join(root, "orders"), _orders([30], [2], ["open"]),
                                  mode="append")
        deltalake.DeltaTable(os.path.join(root, "orders")).delete("id = 10")
        cycle()
        assert _keys(db, "Order") == {"20", "30"}
        assert _edges(db) == {("Order/20", "Customer/2"), ("Order/30", "Customer/2")}
        state = db.collection(STREAM_STATE_COLLECTION).get(state_key(table_location(root, "orders")))
        assert state[CURSOR_FIELD] == 2
        for coll in ("Customer", "Order", "placedBy"):
            stamp = db.collection(FRESHNESS_COLLECTION).get(coll)
            assert stamp["written_by"] == WRITTEN_BY and stamp["mapping_sha256"] == sha, coll
    finally:
        structlog.reset_defaults()
