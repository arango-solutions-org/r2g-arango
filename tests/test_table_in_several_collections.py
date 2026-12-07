"""A source table mapped to more than one collection (r2g-arango#179).

``transform-all`` writes a row of such a table to every collection it is mapped to. The
streaming load and change capture kept one mapping per table, the last one mapped, so
the table's other collections were never written (streaming) or went stale after the
first change (CDC), and a relationship naming one of them (P1.10) could point at a
document that was never loaded. A resync swept only one of the collections, and its
guard against sweeping after a mapping fault looked at only the first.

Every check runs with the two collections in both orders, so code that still keeps
the first or the last one mapped fails here whichever it keeps.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.cdc.handler import CDCHandler
from r2g.cdc.models import ArangoOperation, ChangeEvent, ChangeOperation
from r2g.cdc.polled_capture import ChangeCaptureError, apply_rows_as_inserts, sweep_owned
from r2g.connectors.arango_writer import ArangoWriter
from r2g.types import Column, ForeignKey, MappingConfig, Schema, Table

ORDERS = (["accounts", "profiles", "orders"], ["profiles", "accounts", "orders"])
BOTH = {"accounts", "profiles"}
ROW = {"id": 1, "name": "Ada"}


def _schema() -> Schema:
    users = Table(name="users", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="name", data_type="text")])
    orders = Table(name="orders", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="user_id", data_type="integer", is_nullable=False)],
        foreign_keys=[ForeignKey(column="user_id", foreign_table="users", foreign_column="id")])
    return Schema(tables={"users": users, "orders": orders})


def _config(order: list[str], *, lpg: bool = False) -> MappingConfig:
    """``users`` mapped to ``accounts`` and ``profiles``; orders -> users names accounts."""
    collections = {
        "accounts": {"source_table": "users", "target_collection": "accounts"},
        "profiles": {"source_table": "users", "target_collection": "profiles"},
        "orders": {"source_table": "orders", "target_collection": "orders"},
    }
    return MappingConfig.model_validate({
        "collections": {k: collections[k] for k in order},
        "edges": [{"edge_collection": "placed_by", "from_collection": "orders",
                   "to_collection": "users", "to_target_collection": "accounts",
                   "from_field": "user_id", "to_field": "id"}],
        "graph_layout": "lpg" if lpg else "pg",
    })


def _event(op: ChangeOperation, row: dict[str, Any] = ROW) -> ChangeEvent:
    if op == ChangeOperation.DELETE:
        return ChangeEvent(operation=op, table_name="users", old_row=row)
    return ChangeEvent(operation=op, table_name="users", new_row=row)


class FakeDB:
    """The slice of python-arango's database the resync sweep reads."""

    def __init__(self, docs: dict[str, set[str]]) -> None:
        self.docs = docs
        db = self

        class _Aql:
            def execute(self, query, bind_vars, stream=False):
                return iter(sorted(db.docs.get(bind_vars["@c"], set())))

        self.aql = _Aql()

    def has_collection(self, name):
        return name in self.docs


def _handler(config: MappingConfig, docs: dict[str, set[str]] | None = None) -> CDCHandler:
    writer = MagicMock(spec=ArangoWriter)
    writer.insert_document = MagicMock(return_value={"_key": "1"})
    writer.delete_document = MagicMock(return_value=True)
    writer.db = FakeDB(docs or {})
    return CDCHandler(writer, _schema(), config)


@pytest.mark.parametrize("order", ORDERS, ids=["accounts-first", "profiles-first"])
class TestChangeCapture:
    @pytest.mark.parametrize("op, written_as", [
        (ChangeOperation.INSERT, ArangoOperation.INSERT),
        (ChangeOperation.UPDATE, ArangoOperation.REPLACE),
    ])
    def test_a_changed_row_is_written_to_every_collection(self, order, op, written_as):
        deltas = DeltaTransformer(_schema(), _config(order)).transform(_event(op))
        assert {d.collection for d in deltas} == BOTH
        for d in deltas:
            assert d.operation == written_as
            assert (d.key, d.document["name"]) == ("1", "Ada")

    def test_a_deleted_row_is_deleted_from_every_collection(self, order):
        deltas = DeltaTransformer(_schema(), _config(order)).transform(
            _event(ChangeOperation.DELETE))
        assert sorted((d.operation, d.collection, d.key) for d in deltas) == [
            (ArangoOperation.DELETE, "accounts", "1"),
            (ArangoOperation.DELETE, "profiles", "1")]

    def test_under_lpg_each_collection_keeps_its_own_document_and_delete_finds_it(self, order):
        """Both land in the shared node collection, keyed apart by their collection; a
        delete has to address each by the key its insert wrote."""
        transformer = DeltaTransformer(_schema(), _config(order, lpg=True))
        inserted = {d.key for d in transformer.transform(_event(ChangeOperation.INSERT))}
        deleted = transformer.transform(_event(ChangeOperation.DELETE))
        assert len(inserted) == 2
        assert {d.key for d in deleted} == inserted
        assert {d.collection for d in deleted} == {"nodes"}

    def test_the_collections_a_change_can_write_name_both(self, order):
        transformer = DeltaTransformer(_schema(), _config(order))
        assert transformer.collections_for_table("users") == BOTH
        assert transformer.collections_for_table("orders") == {"orders", "placed_by"}

    def test_the_table_owns_a_scope_in_each_collection(self, order):
        scopes = DeltaTransformer(_schema(), _config(order)).owned_scopes("users")
        assert {(s.collection, s.is_edge, s.shared_with) for s in scopes} == {
            ("accounts", False, ()), ("profiles", False, ())}

    def test_under_lpg_one_scope_matched_on_the_source_table_still_covers_both(self, order):
        (scope,) = DeltaTransformer(_schema(), _config(order, lpg=True)).owned_scopes("users")
        assert (scope.collection, scope.match_value) == ("nodes", "users")

    def test_a_table_mapped_once_is_unchanged(self, order):
        deltas = DeltaTransformer(_schema(), _config(order)).transform(ChangeEvent(
            operation=ChangeOperation.INSERT, table_name="orders",
            new_row={"id": 10, "user_id": 1}))
        assert [(d.collection, d.key) for d in deltas if not d.is_edge] == [("orders", "10")]
        assert [d.document["_to"] for d in deltas if d.is_edge] == ["accounts/1"]


@pytest.mark.parametrize("order", ORDERS, ids=["accounts-first", "profiles-first"])
class TestResync:
    def test_the_current_rows_are_written_to_both(self, order):
        rows_read, written = apply_rows_as_inserts(_handler(_config(order)), "users", "public", [ROW])
        assert (rows_read, written) == (1, {"accounts": {"1"}, "profiles": {"1"}})

    def test_a_gone_row_is_swept_from_both(self, order):
        handler = _handler(_config(order), {"accounts": {"1", "9"}, "profiles": {"1", "9"}})
        swept, not_swept = sweep_owned(
            handler, "users", {"accounts": {"1"}, "profiles": {"1"}}, 1)
        assert (swept, not_swept) == (2, [])
        assert sorted(c.args for c in handler.writer.delete_document.call_args_list) == [
            ("accounts", "9"), ("profiles", "9")]

    @pytest.mark.parametrize("missing", sorted(BOTH))
    def test_rows_that_reach_only_one_collection_refuse_the_sweep(self, order, missing):
        """The guard against sweeping after a mapping fault covers every collection,
        not only the first one mapped."""
        handler = _handler(_config(order), {"accounts": {"1"}, "profiles": {"1"}})
        written = {c: {"1"} for c in BOTH - {missing}}
        with pytest.raises(ChangeCaptureError, match=f"wrote no document to {missing}"):
            sweep_owned(handler, "users", written, 1)
        handler.writer.delete_document.assert_not_called()


@pytest.mark.parametrize("order", ORDERS, ids=["accounts-first", "profiles-first"])
class TestStreaming:
    def test_the_row_is_loaded_into_both_and_the_named_end_exists(self, order):
        from r2g.streaming.pipeline import StreamingPipeline

        rows = {"users": [ROW], "orders": [{"id": 10, "user_id": 1}]}
        connector = MagicMock()
        session = connector.open_session.return_value
        session.count_rows.side_effect = lambda t, **_: len(rows[t])
        session.stream_rows.side_effect = lambda t, **_: iter(rows[t])
        written: dict[str, list[dict]] = {}
        writer = MagicMock(spec=ArangoWriter)
        writer.import_batch.side_effect = lambda c, docs, *a, **k: written.setdefault(
            c, []).extend(docs) or {"created": len(docs), "errors": 0}
        StreamingPipeline(source_connector=connector, arango_writer=writer, schema=_schema(),
                          config=_config(order)).run()
        for coll in BOTH:
            assert [d["_key"] for d in written[coll]] == ["1"]
        # The relationship names accounts; the document it points at was loaded.
        (edge,) = written["placed_by"]
        to_coll, to_key = edge["_to"].split("/")
        assert to_key in {d["_key"] for d in written[to_coll]}


@pytest.mark.parametrize("order", ORDERS, ids=["accounts-first", "profiles-first"])
def test_the_r2rml_hash_reaches_both_collections(order):
    """With change capture writing both, the provenance hash is recorded on both when
    the R2RML covers both, rather than withheld from the one not looked up."""
    from r2g.mapping_provenance import Coverage, hashed_collections

    config = _config(order)
    transformer = DeltaTransformer(_schema(), config)
    writes = {t: transformer.collections_for_table(t) for t in ("users", "orders")}
    coverage = Coverage(covered=("accounts", "orders", "placed_by", "profiles"), unchecked=())
    assert hashed_collections(coverage, config, writes) == {
        "accounts", "orders", "placed_by", "profiles"}


# --- What reads a table's level or key, with the collections in both orders ------------
#
# Found by the security review that lifted the one-collection-per-table refusal: these
# kept one collection per table, the last one mapped, so their output turned on order.


def _people_schema() -> Schema:
    from r2g.types import Classification

    return Schema(tables={
        "people": Table(name="people", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="email", data_type="text"),
            Column(name="ssn", data_type="text",
                   classification=Classification(tags=["PII.Sensitive"]))]),
        "orders": Table(name="orders", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="person_id", data_type="integer")]),
    })


FULL = {"source_table": "people", "target_collection": "people_full",
        "field_mappings": {"email": "contact_email"}}
PUBLIC = {"source_table": "people", "target_collection": "people_public",
          "exclude_fields": ["ssn", "email"]}
PEOPLE_ORDERS = ({"full": FULL, "public": PUBLIC}, {"public": PUBLIC, "full": FULL})


@pytest.mark.parametrize("people", PEOPLE_ORDERS, ids=["full-first", "public-first"])
def test_an_edge_takes_the_level_of_the_collection_it_names(people):
    """placed_by names people_full, which keeps ssn, so it is restricted whatever the
    order; the table's own level is the higher of its two collections."""
    from r2g.governance import build_entitlement_report

    config = MappingConfig.model_validate({
        "collections": {**people, "orders": {"source_table": "orders",
                                             "target_collection": "orders"}},
        "edges": [{"edge_collection": "placed_by", "from_collection": "orders",
                   "to_collection": "people", "to_target_collection": "people_full",
                   "from_field": "person_id", "to_field": "id"}]})
    report = build_entitlement_report(config, _people_schema(), threshold="confidential")
    assert report.edge_levels == {"placed_by": "restricted"}
    assert report.collection_levels["people"] == "restricted"
    # Named the other way, the edge joins only public data.
    config.edges[0].to_target_collection = "people_public"
    assert build_entitlement_report(config, _people_schema()).edge_levels == {
        "placed_by": "public"}


@pytest.mark.parametrize("people", PEOPLE_ORDERS, ids=["full-first", "public-first"])
def test_a_join_key_binds_the_collection_that_stores_it(people):
    """people_public excludes email, so the email join key binds people_full, by its
    stored name, whatever the order; another source's table stays unresolved."""
    from r2g.csi import mapping_to_csi

    config = MappingConfig.model_validate({
        "collections": people, "edges": [],
        "shared_keys": [{"key": "email", "concept": "Email", "bindings": [
            {"source": "src", "table": "people", "column": "email"},
            {"source": "crm", "table": "contacts", "column": "email"}]}]})
    (key,) = mapping_to_csi(config, _people_schema())["conceptualModel"]["joinKeys"]
    assert key["bindings"] == [
        {"source": "src", "table": "people", "column": "email",
         "entity": "PeopleFull", "field": "contact_email"},
        {"source": "crm", "table": "contacts", "column": "email"}]


@pytest.mark.parametrize("people", PEOPLE_ORDERS, ids=["full-first", "public-first"])
def test_a_join_key_both_collections_store_binds_both(people):
    from r2g.csi import mapping_to_csi

    both = {k: {**v, "exclude_fields": ["ssn"]} for k, v in people.items()}
    config = MappingConfig.model_validate({
        "collections": both, "edges": [],
        "shared_keys": [{"key": "email", "concept": "Email", "bindings": [
            {"source": "src", "table": "people", "column": "email"}]}]})
    (key,) = mapping_to_csi(config, _people_schema())["conceptualModel"]["joinKeys"]
    assert sorted((b["entity"], b["field"]) for b in key["bindings"]) == [
        ("PeopleFull", "contact_email"), ("PeoplePublic", "email")]
