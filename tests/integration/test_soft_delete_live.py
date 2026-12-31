"""Soft deletes against a real ArangoDB (PRD P6.20).

The unit tests check which keys are loaded and removed; this checks what the
collections hold afterwards, through the real writer, AQL removal and CDC handler.
"""

from __future__ import annotations

import pytest

from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.connectors.arango_writer import ArangoWriter
from r2g.streaming.pipeline import StreamingPipeline
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    ForeignKey,
    MappingConfig,
    Schema,
    SoftDelete,
    Table,
)

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER, requires_arango

pytestmark = requires_arango

SCHEMA = Schema(tables={
    "ACCOUNT": Table(name="ACCOUNT", primary_key=["ID"], columns=[
        Column(name="ID", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="NAME", data_type="text"),
        Column(name="IS_DELETED", data_type="boolean"),
    ]),
    "CASES": Table(name="CASES", primary_key=["ID"], columns=[
        Column(name="ID", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="ACCOUNT_ID", data_type="integer"),
        Column(name="IS_DELETED", data_type="boolean"),
    ], foreign_keys=[ForeignKey(column="ACCOUNT_ID", foreign_table="ACCOUNT",
                                foreign_column="ID", constraint_name="fk")]),
})
FLAG = SoftDelete(column="IS_DELETED")
MAPPING = MappingConfig(
    collections={
        "Account": CollectionMapping(source_table="ACCOUNT", target_collection="Account",
                                     soft_delete=FLAG),
        "Case": CollectionMapping(source_table="CASES", target_collection="Case",
                                  soft_delete=FLAG),
    },
    edges=[EdgeDefinition(edge_collection="case_account", from_collection="CASES",
                          to_collection="ACCOUNT", from_field="ACCOUNT_ID", to_field="ID")],
)


class _Session:
    def __init__(self, tables):
        self.tables = tables

    def count_rows(self, table, **_):
        return len(self.tables[table])

    def stream_rows(self, table, **_):
        yield from self.tables[table]

    def close(self):
        pass


class _Connector:
    connection_string = "fake://"
    schema_name = "public"

    def __init__(self, tables):
        self.tables = tables

    def open_session(self):
        return _Session(self.tables)


@pytest.fixture
def writer(arango_test_db):
    db_name, _ = arango_test_db
    w = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=db_name, username=ARANGO_USER,
                     password=ARANGO_PASSWORD)
    w.connect()
    yield w
    w.close()


def _load(writer, tables, **kw):
    return StreamingPipeline(source_connector=_Connector(tables), arango_writer=writer,
                             schema=SCHEMA, config=MAPPING, **kw).run()


def _keys(db, coll):
    return sorted(db.collection(coll).keys()) if db.has_collection(coll) else []


def _edge_ends(db):
    return sorted((e["_from"], e["_to"]) for e in db.collection("case_account").all())


def test_a_load_onto_an_existing_copy_removes_what_a_flagged_row_left(writer, arango_test_db):
    _, db = arango_test_db
    rows = {
        "ACCOUNT": [{"ID": 1, "NAME": "a", "IS_DELETED": False},
                    {"ID": 2, "NAME": "b", "IS_DELETED": True}],
        "CASES": [{"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": False},
                  {"ID": 6, "ACCOUNT_ID": 1, "IS_DELETED": False}],
    }
    _load(writer, rows)
    assert _keys(db, "Account") == ["1"]
    assert _keys(db, "Case") == ["5", "6"]
    assert len(_edge_ends(db)) == 2

    # Case 6 is flagged at the source; the next load (not a fresh one) removes it.
    rows["CASES"][1]["IS_DELETED"] = True
    result = _load(writer, rows)
    assert _keys(db, "Case") == ["5"]
    assert _edge_ends(db) == [("Case/5", "Account/1")]
    assert result["soft_deleted"] == {"Account": 1, "Case": 1, "case_account": 1}


def test_change_capture_deletes_on_the_flag_and_restores_when_it_clears(writer, arango_test_db):
    _, db = arango_test_db
    _load(writer, {
        "ACCOUNT": [{"ID": 1, "NAME": "a", "IS_DELETED": False}],
        "CASES": [{"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": False}],
    })
    handler = CDCHandler(writer, SCHEMA, MAPPING, skip_noop_updates=True)

    def update(new, old):
        handler.handle_event(ChangeEvent(operation=ChangeOperation.UPDATE, schema_name="PUBLIC",
                                         table_name="CASES", new_row=new, old_row=old))

    live = {"ID": 5, "ACCOUNT_ID": 1, "IS_DELETED": False}
    gone = {**live, "IS_DELETED": True}
    update(gone, live)
    assert _keys(db, "Case") == [] and _edge_ends(db) == []

    update(live, gone)
    assert _keys(db, "Case") == ["5"]
    assert db.collection("Case").get("5")["IS_DELETED"] is False
    assert _edge_ends(db) == [("Case/5", "Account/1")]
    assert handler.stats.deltas_failed == 0
