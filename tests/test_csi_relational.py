"""Relational source of a CSI entity mapping: ``relation``, ``columns[]``, ``columns[].property``.

The contract is arango-schema-analyzer #81: ``columns[].name`` is the physical column,
``property`` the *final* key in the sibling ``properties`` (after curated labels and
collision resolution), and ``properties.<key>.field`` the stored attribute. Three names,
three meanings; these tests keep them apart. At most one column names a property: a field
several columns feed (a concat) is named by none of them. A column names the one field it
alone feeds, even when an expression also reads it into such a value, and names nothing
when it alone feeds two fields (Arthur's review of #201). ``relation`` records the SQL
schema only outside the default ``public``, as a snapshot does.
"""

from __future__ import annotations

import json
import warnings
from pathlib import Path

import pytest

# Autouse: restores structlog after the CliRunner tests below close its stream.
from test_csi import _reset_structlog  # noqa: F401
from test_project_exports import _csi, _files, _mapping_path, _shop_mapping, shop  # noqa: F401
from typer.testing import CliRunner

from r2g.catalog import CatalogManager
from r2g.config import ConfigManager
from r2g.csi import mapping_to_csi, validate_csi
from r2g.csi_identities import CollapsedMappingWarning, CsiIdentityError
from r2g.main import app
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    FieldExpression,
    ForeignKey,
    MappingConfig,
    Schema,
    Table,
)

TS = "2026-01-01T00:00:00Z"
PUBLISHER = "https://publisher.example/r2g"


def _customers(*extra: Column, schema_name: str | None = None, is_view: bool = False) -> Table:
    return Table(
        name="customers",
        schema_name=schema_name,
        is_view=is_view,
        primary_key=["id"],
        columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="customer_name", data_type="varchar(200)", is_nullable=True),
            Column(name="email", data_type="text"),
            *extra,
        ],
    )


def _doc(cm: CollectionMapping, table: Table, **kwargs) -> dict:
    kwargs.setdefault("generated_at", TS)
    kwargs.setdefault("producer_version", "test")
    config = MappingConfig(source_schema="crm", collections={"customers": cm})
    doc = mapping_to_csi(config, Schema(tables={table.name: table}), **kwargs)
    validate_csi(doc)
    return doc


def _spec(doc: dict, entity: str = "Customer", mapping: str = "arangoPhysicalMapping") -> dict:
    return doc[mapping]["entities"][entity]


def _column(doc: dict, name: str, entity: str = "Customer") -> dict:
    return next(c for c in _spec(doc, entity)["columns"] if c["name"] == name)


def _analyzer_issues(doc: dict) -> list:
    """The released contract's own checks, beyond JSON Schema: a ``property`` names a key
    of the sibling ``properties``, and no two columns name one."""
    csi = pytest.importorskip("schema_analyzer.csi")
    return csi.validate_csi(doc)


# ── relation ─────────────────────────────────────────────────────────


def test_relation_names_the_source_table_not_the_collection():
    doc = _doc(CollectionMapping(source_table="customers", target_collection="clients"), _customers())
    assert _spec(doc, "Client")["collectionName"] == "clients"
    assert _spec(doc, "Client")["relation"] == {"kind": "table", "name": "customers"}


def test_relation_carries_a_non_default_sql_schema_and_a_view():
    table = _customers(schema_name="sales", is_view=True)
    doc = _doc(CollectionMapping(source_table="customers", target_collection="customers"), table)
    assert _spec(doc)["relation"] == {"kind": "view", "name": "customers", "schema": "sales"}


def _reloaded(table: Table, tmp_path: Path) -> Table:
    """``table`` after a snapshot save and reload, as ``export-csi --project`` reads it."""
    path = tmp_path / "schema.json"
    Schema(tables={table.name: table}).save_to_file(str(path))
    return Schema.load_from_file(str(path)).tables[table.name]


@pytest.mark.parametrize("schema_name", [None, "public"])
def test_the_default_schema_exports_alike_live_and_after_a_snapshot_reload(tmp_path, schema_name):
    """A snapshot records a schema only outside ``public`` (``Table`` serializer), and
    ``qualified_name`` treats ``None`` and ``public`` alike; so does ``relation``. A live
    Postgres capture sets ``public``: its export must equal the reloaded one."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "buyer"})
    live = _doc(cm, _customers(schema_name=schema_name), publisher_uri=PUBLISHER)
    reloaded = _doc(cm, _reloaded(_customers(schema_name=schema_name), tmp_path),
                    publisher_uri=PUBLISHER)
    assert _spec(live)["relation"] == {"kind": "table", "name": "customers"}
    assert _spec(live) == _spec(reloaded)   # relation, columns, properties and ids alike
    assert _column(live, "customer_name")["property"] == "buyer"


def test_a_non_default_schema_is_recorded_live_and_after_a_snapshot_reload(tmp_path):
    cm = CollectionMapping(source_table="customers", target_collection="customers")
    live = _doc(cm, _customers(schema_name="sales"))
    reloaded = _doc(cm, _reloaded(_customers(schema_name="sales"), tmp_path))
    assert _spec(live)["relation"] == {"kind": "table", "name": "customers", "schema": "sales"}
    assert _spec(live) == _spec(reloaded)


def test_without_a_schema_nothing_relational_is_claimed():
    config = MappingConfig(collections={"customers": CollectionMapping(
        source_table="customers", target_collection="customers")})
    spec = _spec(mapping_to_csi(config, generated_at=TS))
    assert "relation" not in spec and "columns" not in spec


# ── columns ──────────────────────────────────────────────────────────


def test_columns_keep_the_physical_name_type_and_nullability_in_table_order():
    doc = _doc(CollectionMapping(source_table="customers", target_collection="customers"), _customers())
    assert _spec(doc)["columns"] == [
        {"name": "id", "sqlType": "integer", "nullable": False, "property": "id"},
        {"name": "customer_name", "sqlType": "varchar(200)", "nullable": True,
         "property": "customerName"},
        {"name": "email", "sqlType": "text", "nullable": False, "property": "email"},
    ]
    assert _analyzer_issues(doc) == []


def test_excluded_and_unincluded_columns_are_not_listed():
    excluded = _doc(CollectionMapping(source_table="customers", target_collection="customers",
                                      exclude_fields=["email"]), _customers())
    assert [c["name"] for c in _spec(excluded)["columns"]] == ["id", "customer_name"]
    included = _doc(CollectionMapping(source_table="customers", target_collection="customers",
                                      include_fields=["id"]), _customers())
    assert [c["name"] for c in _spec(included)["columns"]] == ["id"]


# ── column → property: the three names stay apart ─────────────────────


def test_a_renamed_stored_field_keeps_the_physical_column():
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "buyer"})
    doc = _doc(cm, _customers())
    assert _column(doc, "customer_name")["property"] == "buyer"
    assert _spec(doc)["properties"]["buyer"] == {"field": "buyer"}


def test_column_property_and_field_are_three_distinct_names():
    """customers.customer_name → Customer.name, stored as ``buyer``."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "buyer"})
    labels = {"curatedLabelsVersion": "1",
              "properties": [{"entity": "Customer", "name": "buyer", "label": "Name"}]}
    doc = _doc(cm, _customers(), curated_labels=labels)
    column = _column(doc, "customer_name")
    assert column["property"] == "name"
    assert _spec(doc)["properties"]["name"] == {"field": "buyer"}
    assert "buyer" not in _spec(doc)["properties"]
    assert _analyzer_issues(doc) == []


def test_a_collision_qualified_property_is_the_one_referenced():
    """Both tables have ``renewal_date``; the default policy qualifies each, and each column
    references its own entity's qualified key, not the generated one."""
    def table(name: str) -> Table:
        return Table(name=name, primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="renewal_date", data_type="date")])

    config = MappingConfig(collections={
        t: CollectionMapping(source_table=t, target_collection=t)
        for t in ("contracts", "opportunities")})
    doc = mapping_to_csi(config, Schema(tables={t: table(t) for t in ("contracts", "opportunities")}),
                         generated_at=TS)
    validate_csi(doc)
    assert _column(doc, "renewal_date", "Contract")["property"] == "contractRenewalDate"
    assert _column(doc, "renewal_date", "Opportunity")["property"] == "opportunityRenewalDate"
    assert _analyzer_issues(doc) == []


def test_publisher_property_ids_are_unchanged_and_resolve_every_reference():
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "buyer"})
    labels = {"curatedLabelsVersion": "1",
              "properties": [{"entity": "Customer", "name": "buyer", "label": "Name"}]}
    doc = _doc(cm, _customers(), curated_labels=labels, publisher_uri=PUBLISHER)
    spec = _spec(doc)
    assert spec["propertyIds"]["name"] == f"{PUBLISHER}/mapping/entity/Customer/property/name"
    for column in spec["columns"]:
        assert column["property"] in spec["propertyIds"]
    # The alias is the same mapping, columns included.
    assert _spec(doc, mapping="physicalMapping") == spec
    assert _analyzer_issues(doc) == []


def test_relational_fields_change_no_identity():
    """Ids are minted from the final names alone: one per property key, none per column."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "buyer"})
    spec = _spec(_doc(cm, _customers(), publisher_uri=PUBLISHER))
    assert spec["id"] == f"{PUBLISHER}/mapping/entity/Customer"
    assert spec["propertyIds"] == {
        key: f"{PUBLISHER}/mapping/entity/Customer/property/{key}" for key in spec["properties"]}
    assert all("id" not in column for column in spec["columns"])


# ── field expressions ────────────────────────────────────────────────


def test_a_single_source_expression_references_its_target():
    cm = CollectionMapping(
        source_table="customers", target_collection="customers", exclude_fields=["email"],
        field_expressions=[FieldExpression(target="contact", sources=["email"],
                                           expression="LOWER(@email)")])
    doc = _doc(cm, _customers())
    assert _column(doc, "email")["property"] == "contact"


def test_an_excluded_column_an_expression_reads_is_listed_with_the_property_it_feeds():
    """Mapping exclusion keeps ``ssn`` out of ``properties``, but the mapping still reads it
    to compute ``ssnLast4``, so the relational source lists it (P12.18). This is mapping
    metadata, not a consent withhold: dropping a column before export is r2g-arango#115."""
    cm = CollectionMapping(
        source_table="customers", target_collection="customers", exclude_fields=["ssn"],
        field_expressions=[FieldExpression(target="ssnLast4", sources=["ssn"],
                                           expression="RIGHT(@ssn, 4)")])
    doc = _doc(cm, _customers(Column(name="ssn", data_type="char(11)", is_nullable=False)))
    assert _column(doc, "ssn") == {"name": "ssn", "sqlType": "char(11)", "nullable": False,
                                   "property": "ssnLast4"}
    assert "ssn" not in _spec(doc)["properties"]
    assert _spec(doc)["properties"]["ssnLast4"]["field"] == "ssnLast4"
    assert _analyzer_issues(doc) == []


def test_a_masked_column_still_references_its_own_property():
    """A pass-through mask keeps the column's own name, so the column still feeds one field."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_expressions=[FieldExpression(target="email", sources=["email"],
                                                              expression="'***'")])
    assert _column(_doc(cm, _customers()), "email")["property"] == "email"


def test_a_multi_source_expression_lists_its_columns_without_a_property():
    cm = CollectionMapping(
        source_table="customers", target_collection="customers",
        exclude_fields=["customer_name", "email"],
        field_expressions=[FieldExpression(target="label", sources=["customer_name", "email"],
                                           expression="CONCAT(@customer_name, @email)")])
    doc = _doc(cm, _customers())
    assert "property" not in _column(doc, "customer_name")
    assert "property" not in _column(doc, "email")
    assert "label" in _spec(doc)["properties"]
    assert _analyzer_issues(doc) == []


def _split_name(*kept_extra: str, **cm_kwargs) -> dict:
    """``customers(first, last)`` both stored as themselves, plus ``fullName`` from both."""
    first = Column(name="first", data_type="text")
    last = Column(name="last", data_type="text")
    cm = CollectionMapping(
        source_table="customers", target_collection="customers",
        field_expressions=[FieldExpression(target="fullName", sources=["first", "last"],
                                           expression="CONCAT(@first, ' ', @last)"),
                           *cm_kwargs.pop("extra_expressions", [])],
        **cm_kwargs)
    return _doc(cm, _customers(first, last))


def test_a_kept_column_also_read_by_a_multi_source_expression_keeps_its_own_property():
    """ASA #81 limits each *property* to one column, not each column to one property:
    ``first`` alone feeds ``first``, so it names it; only ``fullName``, fed by two
    columns, goes unnamed (Arthur's review of #201)."""
    doc = _split_name()
    assert _column(doc, "first")["property"] == "first"
    assert _column(doc, "last")["property"] == "last"
    assert all(c.get("property") != "fullName" for c in _spec(doc)["columns"])
    assert "fullName" in _spec(doc)["properties"]
    assert _analyzer_issues(doc) == []


def test_a_column_alone_feeding_two_fields_still_names_neither_beside_a_concat():
    """Negative control for the rule above: ``first`` alone feeds ``first`` and
    ``givenName``, two candidates, so it names neither; ``last`` is unaffected."""
    doc = _split_name(extra_expressions=[
        FieldExpression(target="givenName", sources=["first"], expression="@first")])
    assert "property" not in _column(doc, "first")
    assert _column(doc, "last")["property"] == "last"
    assert _analyzer_issues(doc) == []


def test_a_renamed_kept_column_read_by_a_concat_names_its_final_property():
    """Positive control through a rename: ``first`` is stored as ``given``; the concat
    does not hide that ``first`` alone feeds it."""
    doc = _split_name(field_mappings={"first": "given"})
    assert _column(doc, "first")["property"] == "given"
    assert _spec(doc)["properties"]["given"]["field"] == "given"


def test_a_column_feeding_two_fields_references_neither():
    """``email`` is stored as itself and read into ``domain``: it feeds no single property."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_expressions=[FieldExpression(target="domain", sources=["email"],
                                                              expression="SPLIT(@email, '@')[1]")])
    doc = _doc(cm, _customers())
    assert "property" not in _column(doc, "email")
    assert {"domain", "email"} <= set(_spec(doc)["properties"])


def test_a_computed_property_with_no_column_invents_none():
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_expressions=[FieldExpression(target="tier", engine="python",
                                                              expression="compute_tier(row)")])
    doc = _doc(cm, _customers())
    assert [c["name"] for c in _spec(doc)["columns"]] == ["id", "customer_name", "email"]
    assert all(c.get("property") != "tier" for c in _spec(doc)["columns"])
    assert "tier" in _spec(doc)["properties"]


# ── missing and ambiguous mappings ───────────────────────────────────


def test_two_columns_mapped_to_one_field_reference_nothing_rather_than_pick_one():
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"customer_name": "contact", "email": "contact"})
    doc = _doc(cm, _customers())
    assert "property" not in _column(doc, "customer_name")
    assert "property" not in _column(doc, "email")
    assert _analyzer_issues(doc) == []


def test_a_mapping_naming_no_column_of_the_table_lists_none():
    """``field_mappings`` for a column the snapshot lacks: the column is not invented."""
    cm = CollectionMapping(source_table="customers", target_collection="customers",
                           field_mappings={"dropped_col": "legacy"})
    doc = _doc(cm, _customers())
    assert "dropped_col" not in {c["name"] for c in _spec(doc)["columns"]}
    assert all(c.get("property") != "legacy" for c in _spec(doc)["columns"])


# ── multiple sources ─────────────────────────────────────────────────


def test_two_collections_from_one_table_each_carry_their_own_columns():
    config = MappingConfig(collections={
        "a": CollectionMapping(source_table="customers", target_collection="buyers",
                               include_fields=["id", "customer_name"]),
        "b": CollectionMapping(source_table="customers", target_collection="contacts",
                               include_fields=["id", "email"]),
    })
    doc = mapping_to_csi(config, Schema(tables={"customers": _customers()}), generated_at=TS)
    validate_csi(doc)
    buyers, contacts = _spec(doc, "Buyer"), _spec(doc, "Contact")
    assert buyers["relation"] == contacts["relation"] == {"kind": "table", "name": "customers"}
    assert [c["name"] for c in buyers["columns"]] == ["id", "customer_name"]
    assert [c["name"] for c in contacts["columns"]] == ["id", "email"]


def test_a_collapsed_source_lends_no_columns_to_the_mapping_that_replaced_it():
    def table(name: str, column: str) -> Table:
        return Table(name=name, primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name=column, data_type="text")])

    config = MappingConfig(collections={
        t: CollectionMapping(source_table=t, target_collection=t) for t in ("customer", "customers")})
    schema = Schema(tables={"customer": table("customer", "only_in_customer"),
                            "customers": table("customers", "only_in_customers")})
    with pytest.warns(CollapsedMappingWarning):
        doc = mapping_to_csi(config, schema, generated_at=TS)
    spec = _spec(doc)
    survivor = spec["relation"]["name"]
    expected = {"customer": "only_in_customer", "customers": "only_in_customers"}[survivor]
    assert {c["name"] for c in spec["columns"]} == {"id", expected}
    assert set(spec["properties"]) >= {c["property"] for c in spec["columns"]}
    with pytest.raises(CsiIdentityError):
        mapping_to_csi(config, schema, generated_at=TS, publisher_uri=PUBLISHER)


# ── join tables and relationships ────────────────────────────────────


def _join_schema() -> Schema:
    def parent(name: str) -> Table:
        return Table(name=name, primary_key=["id"],
                     columns=[Column(name="id", data_type="integer", is_primary_key=True)])

    return Schema(tables={
        "posts": parent("posts"), "tags": parent("tags"),
        "post_tags": Table(
            name="post_tags", primary_key=["post_id", "tag_id"],
            columns=[Column(name="post_id", data_type="integer"),
                     Column(name="tag_id", data_type="integer"),
                     Column(name="created_at", data_type="timestamp", is_nullable=True)],
            foreign_keys=[ForeignKey(column="post_id", foreign_table="posts", foreign_column="id"),
                          ForeignKey(column="tag_id", foreign_table="tags", foreign_column="id")]),
    })


def test_a_join_table_entity_carries_its_own_table_and_columns():
    config = MappingConfig(
        collections={
            "posts": CollectionMapping(source_table="posts", target_collection="posts"),
            "tags": CollectionMapping(source_table="tags", target_collection="tags"),
            "post_tags": CollectionMapping(source_table="post_tags", target_collection="post_tags",
                                           is_join_table=True),
        },
        edges=[EdgeDefinition(edge_collection="post_tags_to_posts", from_collection="post_tags",
                              to_collection="posts", from_fields=["post_id"], to_fields=["id"])],
    )
    doc = mapping_to_csi(config, _join_schema(), generated_at=TS)
    validate_csi(doc)
    spec = _spec(doc, "PostTag")
    assert spec["relation"] == {"kind": "table", "name": "post_tags"}
    assert [c["name"] for c in spec["columns"]] == ["post_id", "tag_id", "created_at"]
    assert _column(doc, "created_at", "PostTag")["property"] == "createdAt"


def test_relationships_carry_no_relational_source():
    """ASA #81 allows ``relation`` only on a join-table-backed relationship, and has no way
    to say which columns hold a foreign key. r2g's relationships are foreign-key edges, so
    claiming a table for one would misstate where the link lives."""
    config = MappingConfig(
        collections={t: CollectionMapping(source_table=t, target_collection=t)
                     for t in ("posts", "tags", "post_tags")},
        edges=[EdgeDefinition(edge_collection="tagged", from_collection="post_tags",
                              to_collection="tags", from_fields=["tag_id"], to_fields=["id"])],
    )
    doc = mapping_to_csi(config, _join_schema(), generated_at=TS)
    validate_csi(doc)
    for spec in doc["arangoPhysicalMapping"]["relationships"].values():
        assert "relation" not in spec and "columns" not in spec


# ── legacy documents ─────────────────────────────────────────────────


def test_the_golden_exports_validate_and_every_reference_resolves():
    """The golden exports carry the relational fields; they validate, and the released
    contract finds each ``property`` naming a key of its ``properties``, none twice."""
    fixtures = Path(__file__).parent / "fixtures"
    for path in (fixtures / "csi_identity" / "legacy_no_publisher.json",
                 fixtures / "serialization_compat" / "reference.csi.json"):
        doc = json.loads(path.read_text(encoding="utf-8"))
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            validate_csi(doc)
        assert any("columns" in spec for spec in doc["arangoPhysicalMapping"]["entities"].values())
        assert _analyzer_issues(doc) == []


# ── the real project export ──────────────────────────────────────────


def test_project_export_keeps_a_renamed_column_through_to_the_published_file(
        shop: CatalogManager, tmp_path):  # noqa: F811
    """``export-csi --project``: the published CSI says users.customer_name feeds
    ``User.name``, stored as ``buyer``, and the analyzer accepts it."""
    shop.create_snapshot("src", Schema(tables={
        "users": Table(name="users", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="customer_name", data_type="text", is_nullable=True)]),
        "orders": Table(name="orders", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="user_id", data_type="integer")]),
    }))
    mapping = _shop_mapping(collections={
        "users": {"source_table": "users", "target_collection": "users",
                  "field_mappings": {"customer_name": "buyer"}},
        "orders": {"source_table": "orders", "target_collection": "orders"},
    })
    ConfigManager.save_config(mapping, _mapping_path(shop))
    labels = tmp_path / "labels.json"
    labels.write_text(json.dumps({"curatedLabelsVersion": "1", "properties": [
        {"entity": "User", "name": "buyer", "label": "Name"}]}), encoding="utf-8")

    result = _csi("--curated-labels", str(labels), "--publisher-uri", PUBLISHER)
    assert result.exit_code == 0, result.output
    doc = json.loads((_files(shop) / "mapping.csi.json").read_text(encoding="utf-8"))
    validate_csi(doc)
    assert _analyzer_issues(doc) == []
    spec = _spec(doc, "User")
    assert spec["relation"] == {"kind": "table", "name": "users"}
    column = next(c for c in spec["columns"] if c["name"] == "customer_name")
    assert column["property"] == "name"
    assert spec["properties"]["name"] == {"field": "buyer"}
    assert spec["propertyIds"]["name"] == f"{PUBLISHER}/mapping/entity/User/property/name"


def test_the_path_export_writes_the_same_relational_fields(tmp_path):
    """``export-csi -c -s``: the CLI without a project emits the fields too."""
    config = MappingConfig(collections={"customers": CollectionMapping(
        source_table="customers", target_collection="customers",
        field_mappings={"customer_name": "buyer"})})
    mapping, schema, out = tmp_path / "m.yaml", tmp_path / "s.json", tmp_path / "out.json"
    ConfigManager.save_config(config, mapping)
    Schema(tables={"customers": _customers()}).save_to_file(str(schema))
    result = CliRunner().invoke(app, ["export-csi", "-c", str(mapping), "-s", str(schema),
                                      "-o", str(out)])
    assert result.exit_code == 0, result.output
    doc = json.loads(out.read_text(encoding="utf-8"))
    assert _column(doc, "customer_name")["property"] == "buyer"
