"""A mapping's selected identity, ``CollectionMapping.key_fields`` (P6.13, r2g-arango#157).

The ontology import selects each collection's identity: the declared key, else the primary
key, else the table's single UNIQUE key. It was not a mapping field, so pydantic dropped it
and every loader keyed a view by all its columns. These tests hold every place that builds
or reads a document key to that identity, and check the identity is one the table has.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from r2g.cdc.delta_transformer import DeltaTransformer
from r2g.config import (
    UnreachableEdgeError,
    key_field_issues,
    loader_key,
    refuse_unreachable_edges,
    unreachable_edges,
)
from r2g.generators.arangoimport import CsvDirectUnsupportedError, CsvImportGenerator
from r2g.governance import key_exposures, key_remedies
from r2g.keys import approved_keys, row_key, row_key_columns
from r2g.r2rml import mapping_to_r2rml
from r2g.transformers.node_transformer import NodeTransformer
from r2g.types import (
    Classification,
    CollectionMapping,
    Column,
    EdgeDefinition,
    MappingConfig,
    Schema,
    Table,
)

SRC = Path(__file__).resolve().parents[1] / "src" / "r2g"


def _schema() -> Schema:
    return Schema(tables={
        "accounts": Table(name="accounts", primary_key=["account_id"], columns=[
            Column(name="account_id", data_type="text", is_primary_key=True),
            Column(name="contact_id", data_type="text", is_nullable=True)]),
        "contacts_v": Table(name="contacts_v", is_view=True, unique_constraints=[["contact_id"]],
                            columns=[Column(name="contact_id", data_type="text"),
                                     Column(name="email", data_type="text"),
                                     Column(name="region", data_type="text")]),
    })


def _config(key_fields: list[str] | None = None, *, to_fields=("contact_id",)) -> MappingConfig:
    return MappingConfig(
        collections={
            "accounts": CollectionMapping(source_table="accounts", target_collection="Account"),
            "contacts_v": CollectionMapping(source_table="contacts_v", target_collection="Contact",
                                            key_fields=list(key_fields or [])),
        },
        edges=[EdgeDefinition(edge_collection="hasContact", from_collection="accounts",
                              to_collection="contacts_v", from_fields=["contact_id"],
                              to_fields=list(to_fields))],
    )


ROW = {"contact_id": "C-9", "email": "a@example.org", "region": "EU"}


class TestTheKey:
    def test_a_selected_identity_keys_the_document(self):
        table = _schema().tables["contacts_v"]
        assert row_key(table, ROW, "_", key_fields=["contact_id"]) == "C-9"
        assert row_key_columns(table, key_fields=["contact_id"]) == ["contact_id"]

    def test_without_one_a_keyless_view_is_keyed_by_every_column(self):
        table = _schema().tables["contacts_v"]
        assert row_key(table, ROW, "_", key_fields=None) == "C-9_a@example.org_EU"

    def test_a_null_identity_value_cannot_be_keyed(self):
        table = _schema().tables["contacts_v"]
        with pytest.raises(ValueError, match="contact_id"):
            row_key(table, {**ROW, "contact_id": None}, "_", key_fields=["contact_id"])

    def test_the_node_transformer_keys_by_it(self):
        schema, config = _schema(), _config(["contact_id"])
        doc = NodeTransformer(schema.tables["contacts_v"],
                              collection_mapping=config.collections["contacts_v"]).transform_row(ROW)
        assert doc["_key"] == "C-9"

    def test_changing_another_column_keeps_the_key(self):
        """A view keyed by all its columns got a new document when any value changed, so a
        reload or CDC wrote a second document instead of updating the first."""
        schema, config = _schema(), _config(["contact_id"])
        nt = NodeTransformer(schema.tables["contacts_v"],
                             collection_mapping=config.collections["contacts_v"])
        assert nt.transform_row(ROW)["_key"] == nt.transform_row({**ROW, "region": "US"})["_key"]

    def test_the_mapping_keeps_its_bytes_without_one(self):
        cm = CollectionMapping(source_table="t", target_collection="t")
        assert "key_fields" not in cm.model_dump()
        assert CollectionMapping(source_table="t", target_collection="t",
                                 key_fields=["k"]).model_dump()["key_fields"] == ["k"]


class TestApproval:
    def test_approved_keys_are_the_primary_key_and_the_unique_ones(self):
        table = Table(name="t", primary_key=["id"], unique_constraints=[["a", "b"]], columns=[
            Column(name="id", data_type="int"), Column(name="a", data_type="int"),
            Column(name="b", data_type="int"), Column(name="ref", data_type="int", is_unique=True)])
        assert approved_keys(table) == [["id"], ["a", "b"], ["ref"]]

    def test_an_identity_that_is_not_an_approved_key_is_refused_on_every_load_path(self):
        """Rows sharing a region would collapse into one document."""
        schema, config = _schema(), _config(["region"])
        [issue] = key_field_issues(schema, config)
        assert "contacts_v by (region)" in issue and "(contact_id)" in issue
        with pytest.raises(UnreachableEdgeError, match="region"):
            refuse_unreachable_edges(schema, config)

    def test_a_reordered_composite_key_is_not_the_approved_one(self):
        table = Table(name="t", unique_constraints=[["a", "b"]], columns=[
            Column(name="a", data_type="int"), Column(name="b", data_type="int")])
        config = MappingConfig(collections={"t": CollectionMapping(
            source_table="t", target_collection="t", key_fields=["b", "a"])})
        assert key_field_issues(Schema(tables={"t": table}), config)

    def test_two_mappings_of_one_table_must_agree(self):
        schema = _schema()
        schema.tables["contacts_v"].unique_constraints.append(["email"])
        config = _config(["contact_id"])
        config.collections["contacts_by_email"] = CollectionMapping(
            source_table="contacts_v", target_collection="ContactByEmail", key_fields=["email"])
        assert any("one table has one identity" in i for i in key_field_issues(schema, config))

    def test_an_edge_collection_has_no_identity_to_select(self):
        config = _config()
        config.collections["accounts"].collection_type = "edge"
        config.collections["accounts"].key_fields = ["account_id"]
        assert any("edge collection" in i for i in key_field_issues(_schema(), config))


class TestEdges:
    def test_an_edge_into_a_view_by_its_identity_is_reachable(self):
        schema, config = _schema(), _config(["contact_id"])
        assert unreachable_edges(schema, config) == []
        assert loader_key(schema, config, "contacts_v") == ["contact_id"]

    def test_without_the_identity_the_same_edge_points_at_no_document(self):
        assert unreachable_edges(_schema(), _config())

    def test_an_edge_by_another_key_than_the_selected_one_is_refused(self):
        schema = _schema()
        schema.tables["contacts_v"].unique_constraints.append(["email"])
        assert unreachable_edges(schema, _config(["contact_id"], to_fields=("email",)))

    def test_an_edges_from_names_its_sources_selected_identity(self):
        """``_from`` is the starting row's own document key, so it must follow that
        table's identity too, through the same mapping lookup the loaders use."""
        from r2g.config import selected_keys
        from r2g.transformers.edge_transformer import EdgeTransformer

        schema, config = _schema(), _config(["contact_id"])
        edge = EdgeDefinition(edge_collection="inRegion", from_collection="contacts_v",
                              to_collection="accounts", from_fields=["region"],
                              to_fields=["account_id"])
        out = EdgeTransformer(edge, schema.tables["contacts_v"], from_name="Contact",
                              source_key_fields=selected_keys(config).get("contacts_v"),
                              ).transform_row(ROW)
        assert out["_from"] == "Contact/C-9"


class TestEveryBuilder:
    def test_cdc_addresses_a_deleted_document_by_its_identity(self):
        """A delete carries only the old row; with the identity, its key column is enough."""
        dt = DeltaTransformer(_schema(), _config(["contact_id"]))
        assert dt._document_key_from_row("contacts_v", {"contact_id": "C-9"}) == "C-9"
        assert DeltaTransformer(_schema(), _config())._document_key_from_row(
            "contacts_v", {"contact_id": "C-9"}) is None

    def test_csv_direct_refuses_a_selected_identity(self):
        """arangoimport keys documents by the primary key and turns a NULL into ""."""
        gen = CsvImportGenerator(_config(["contact_id"]), _schema())
        with pytest.raises(CsvDirectUnsupportedError, match="selected identity"):
            gen._refuse_unfaithful_mapping()

    def test_the_r2rml_subject_follows_the_document_key(self):
        ttl = mapping_to_r2rml(_config(["contact_id"]), _schema())
        assert "Contact/{contact_id}" in ttl and "{email}" not in ttl.split("Contact/", 1)[1][:40]

    def test_a_sensitive_identity_is_a_key_exposure_and_says_how_to_avoid_it(self):
        schema = _schema()
        pii = Classification(tags=["PII.Sensitive"])
        schema.tables["contacts_v"].columns[0].classification = pii  # contact_id
        schema.tables["contacts_v"].columns[1].classification = pii  # email
        config = _config(["contact_id"])
        found = key_exposures(config, schema)
        assert {(e.source_table, e.column) for e in found if e.collection == "Contact"} == {
            ("contacts_v", "contact_id")}  # not email: it is no longer in the key
        lines = key_remedies(found, schema, config=config)
        assert any("its mapping keys it by (contact_id)" in line for line in lines)

    def test_a_sensitive_declared_primary_key_is_told_about_a_unique_key(self):
        table = Table(name="person", primary_key=["ssn"], columns=[
            Column(name="ssn", data_type="text", classification=Classification(
                tags=["PII.Sensitive"])),
            Column(name="pid", data_type="int", is_unique=True)])
        schema = Schema(tables={"person": table})
        config = MappingConfig(collections={"person": CollectionMapping(
            source_table="person", target_collection="person")})
        [line] = key_remedies(key_exposures(config, schema), schema, config=config)
        assert "key_fields" in line and "(pid)" in line


def _calls(name: str):
    for path in sorted(SRC.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == name:
                yield path.relative_to(SRC), node


def test_every_edge_transformer_names_its_sources_identity():
    """Tripwire: ``_from`` is the starting row's document key, so a construction that
    leaves out ``source_key_fields`` keys it differently from the document it names."""
    missing = [f"{p}:{n.lineno}" for p, n in _calls("EdgeTransformer")
               if "source_key_fields" not in {k.arg for k in n.keywords}]
    assert missing == []


def test_every_node_transformer_gets_its_mapping():
    """Tripwire: a node transformer without its mapping keys by the primary key."""
    missing = [f"{p}:{n.lineno}" for p, n in _calls("NodeTransformer")
               if "collection_mapping" not in {k.arg for k in n.keywords}]
    assert missing == []


class TestIdentityConsumers:
    def test_stream_r2rml_refuses_a_subject_that_is_not_the_selected_identity(self, tmp_path):
        """An R2RML exported before the identity was selected builds the view's subject
        from every column; documents are keyed by contact_id, so they would not match."""
        from r2g.mapping_provenance import MappingProvenanceError, check_coverage, read_r2rml

        path = tmp_path / "m.ttl"
        path.write_text(mapping_to_r2rml(_config(), _schema()), encoding="utf-8")
        with pytest.raises(MappingProvenanceError, match=r"keys documents by \(contact_id\)"):
            check_coverage(read_r2rml(path), _config(["contact_id"]), _schema())
        path.write_text(mapping_to_r2rml(_config(["contact_id"]), _schema()), encoding="utf-8")
        assert "Contact" in check_coverage(read_r2rml(path), _config(["contact_id"]), _schema()).covered

    def test_the_csi_treats_the_identity_as_what_key_carries(self):
        from r2g.csi import _structural_columns

        pk, _ = _structural_columns(_config(["contact_id"]), _schema())
        assert ("contacts_v", "contact_id") in pk
        pk, _ = _structural_columns(_config(), _schema())
        assert ("contacts_v", "contact_id") not in pk
