"""Keys holding a percent-escape, against a real ArangoDB (r2g-arango#103).

``sanitize_key_component`` writes a space, ``/``, ``%`` or any non-ASCII
character as a percent-escape. python-arango puts a key into the URL path
unescaped and the server decodes it there, so a by-key call through python-arango
looks for a different document. These tests run the writer and the CDC handler
against a server, since a mock cannot show what the server decodes.
"""

from __future__ import annotations

import pytest

from r2g.cdc.conflict import ConflictPolicy
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ChangeEvent, ChangeOperation
from r2g.connectors.arango_writer import ArangoWriter
from r2g.keys import sanitize_key_component
from r2g.types import CollectionMapping, Column, MappingConfig, Schema, Table

from .conftest import ARANGO_ENDPOINT, ARANGO_PASSWORD, ARANGO_USER, requires_arango

pytestmark = requires_arango

#: The issue's reproduction: a timestamp in a primary key.
RAW = "2022-01-24 21:40:19+00"
KEY = sanitize_key_component(RAW)

SCHEMA = Schema(tables={
    "PAYMENT": Table(name="PAYMENT", primary_key=["PAID_AT"], columns=[
        Column(name="PAID_AT", data_type="text", is_nullable=False, is_primary_key=True),
        Column(name="AMOUNT", data_type="integer"),
    ]),
})
MAPPING = MappingConfig(collections={
    "Payment": CollectionMapping(source_table="PAYMENT", target_collection="Payment"),
})


@pytest.fixture
def writer(arango_test_db):
    db_name, db = arango_test_db
    w = ArangoWriter(endpoint=ARANGO_ENDPOINT, database=db_name, username=ARANGO_USER,
                     password=ARANGO_PASSWORD)
    w.connect()
    db.create_collection("Payment")
    yield w
    w.close()


def test_the_key_holds_an_escape():
    assert KEY == "2022-01-24%2021:40:19+00"


def test_the_writer_replaces_reads_and_deletes_an_escaped_key(writer, arango_test_db):
    _, db = arango_test_db
    writer.insert_document("Payment", {"_key": KEY, "amount": 1})

    meta = writer.replace_document("Payment", {"_key": KEY, "amount": 2})
    assert meta["_key"] == KEY and meta["_old_rev"] != meta["_rev"]
    assert writer.get_document("Payment", KEY)["amount"] == 2

    assert writer.delete_document("Payment", KEY) is True
    assert db.collection("Payment").count() == 0
    assert writer.get_document("Payment", KEY) is None


def test_the_writer_says_when_there_was_nothing_to_delete(writer):
    assert writer.delete_document("Payment", KEY) is False


def test_replacing_a_missing_key_still_raises_not_found(writer):
    # The conflict resolver tells "missing" from other failures by this error.
    with pytest.raises(Exception, match="1202"):
        writer.replace_document("Payment", {"_key": KEY, "amount": 2})


def test_the_writer_finds_the_edges_leaving_a_document(writer, arango_test_db):
    _, db = arango_test_db
    db.create_collection("paid", edge=True).import_bulk([
        {"_key": k, "_from": f"Payment/{f}", "_to": "x/1", "table": t}
        for k, f, t in (("a", KEY, "t"), ("b", KEY, "t"), ("c", KEY, "u"), ("d", RAW[:4], "t"))])
    found = writer.edge_keys_from
    assert sorted(found("paid", f"Payment/{KEY}")) == ["a", "b", "c"]
    assert found("paid", f"Payment/{KEY}", keep=["a"], match={"table": "t"}) == ["b"]


@pytest.mark.parametrize("policy", [
    ConflictPolicy.SOURCE_WINS, ConflictPolicy.LAST_WRITE_WINS, ConflictPolicy.LOG_AND_SKIP,
])
def test_change_capture_updates_and_deletes_a_row_with_an_escaped_key(
    writer, arango_test_db, policy,
):
    _, db = arango_test_db
    handler = CDCHandler(writer, SCHEMA, MAPPING, conflict_policy=policy)

    def event(op, new=None, old=None, lsn=None):
        handler.handle_event(ChangeEvent(operation=op, schema_name="public",
                                         table_name="PAYMENT", new_row=new, old_row=old,
                                         lsn=lsn))

    row = {"PAID_AT": RAW, "AMOUNT": 1}
    event(ChangeOperation.INSERT, new=row, lsn="0/100")
    docs = list(db.collection("Payment").all())
    assert [d["_key"] for d in docs] == [KEY]

    event(ChangeOperation.UPDATE, new={**row, "AMOUNT": 2}, old=row, lsn="0/200")
    assert [d["AMOUNT"] for d in db.collection("Payment").all()] == [2]

    event(ChangeOperation.DELETE, old={**row, "AMOUNT": 2}, lsn="0/300")
    assert db.collection("Payment").count() == 0
    assert handler.stats.deltas_failed == 0


def test_last_write_wins_reads_the_stored_version_of_an_escaped_key(writer, arango_test_db):
    # A replayed insert older than the stored version is skipped. The stored
    # version is read by key: read through the URL, it was never found, so the
    # stale insert overwrote the newer row.
    _, db = arango_test_db
    handler = CDCHandler(writer, SCHEMA, MAPPING, conflict_policy=ConflictPolicy.LAST_WRITE_WINS)

    def event(op, new=None, old=None, lsn=None):
        handler.handle_event(ChangeEvent(operation=op, schema_name="public",
                                         table_name="PAYMENT", new_row=new, old_row=old,
                                         lsn=lsn))

    writer.insert_document("Payment", {"_key": KEY, "PAID_AT": RAW, "AMOUNT": 3,
                                       "_r2g_lsn": "0/300"})
    event(ChangeOperation.INSERT, new={"PAID_AT": RAW, "AMOUNT": 2}, lsn="0/200")

    assert [(d["AMOUNT"], d.get("_r2g_lsn")) for d in db.collection("Payment").all()] == [(3, "0/300")]
    assert handler.resolver.log.events[-1].resolution == "skipped (stale LSN)"
