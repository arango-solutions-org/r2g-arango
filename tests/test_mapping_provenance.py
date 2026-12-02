"""Tests for reading an R2RML file and checking it covers a load (r2g-arango#144)."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from r2g.mapping_provenance import (
    MappingProvenanceError,
    check_coverage,
    column_name,
    hashed_collections,
    read_r2rml,
    table_name,
    template_columns,
)
from r2g.r2rml import mapping_to_r2rml
from r2g.types import (
    CollectionMapping,
    Column,
    EdgeDefinition,
    FieldExpression,
    MappingConfig,
    Schema,
    Table,
)

PREFIX = "@prefix rr: <http://www.w3.org/ns/r2rml#> .\n@prefix ex: <http://ex.test/> .\n"


def _config() -> MappingConfig:
    return MappingConfig(
        collections={
            "users": CollectionMapping(
                source_table="users",
                target_collection="User",
                field_mappings={"full_name": "name"},
                exclude_fields=["secret"],
            ),
            "orders": CollectionMapping(
                source_table="orders",
                target_collection="Order",
                field_expressions=[
                    FieldExpression(target="total_cents", sources=["total"], expression="total*100"),
                ],
            ),
            "user_orders": CollectionMapping(
                source_table="user_orders",
                target_collection="placed",
                collection_type="edge",
                is_join_table=True,
            ),
        },
        edges=[
            EdgeDefinition(
                edge_collection="placed_by",
                from_collection="orders",
                to_collection="users",
                from_fields=["user_id"],
                to_fields=["id"],
            ),
            EdgeDefinition(
                edge_collection="ordered_via",
                from_collection="orders",
                to_collection="user_orders",
                from_fields=["id"],
                to_fields=["order_id"],
            ),
        ],
    )


def _schema(orders_schema: str | None = None) -> Schema:
    return Schema(
        tables={
            "users": Table(
                name="users",
                columns=[
                    Column(name="id", data_type="integer", is_primary_key=True),
                    Column(name="full_name", data_type="text"),
                    Column(name="secret", data_type="text"),
                ],
                primary_key=["id"],
            ),
            "orders": Table(
                name="orders",
                schema_name=orders_schema,
                columns=[
                    Column(name="id", data_type="integer", is_primary_key=True),
                    Column(name="user_id", data_type="integer"),
                    Column(name="total", data_type="numeric"),
                ],
                primary_key=["id"],
            ),
        }
    )


def _write(tmp_path: Path, text: str, name: str = "mapping.ttl") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def _exported(tmp_path: Path, **kwargs) -> Path:
    schema = kwargs.pop("schema", None) or _schema()
    return _write(tmp_path, mapping_to_r2rml(_config(), schema, **kwargs))


# -- the exporter's own output is covered --------------------------------------


def test_exported_r2rml_covers_its_own_mapping(tmp_path):
    ref = read_r2rml(_exported(tmp_path))
    coverage = check_coverage(ref, _config(), _schema())
    assert coverage.covered == ("Order", "User", "placed_by")
    # The join-table edge collection and an edge to it are not in the R2RML.
    assert coverage.unchecked == ("ordered_via", "placed")


def test_hash_is_the_sha256_of_the_files_bytes(tmp_path):
    path = _exported(tmp_path)
    assert read_r2rml(path).sha256 == hashlib.sha256(path.read_bytes()).hexdigest()


def test_export_options_change_the_hash_but_not_the_coverage(tmp_path):
    a_dir, b_dir = tmp_path / "a", tmp_path / "b"
    a_dir.mkdir()
    b_dir.mkdir()
    a = read_r2rml(_exported(a_dir))
    b = read_r2rml(_exported(b_dir, concept_base="http://other.test/concept#"))
    assert a.sha256 != b.sha256
    assert check_coverage(b, _config(), _schema()).covered == ("Order", "User", "placed_by")


def test_schema_qualified_table_is_matched(tmp_path):
    schema = _schema(orders_schema="sales")
    ref = read_r2rml(_exported(tmp_path, schema=schema))
    assert ("sales", "orders") in ref.columns
    assert check_coverage(ref, _config(), schema).covered == ("Order", "User", "placed_by")


def test_excluded_and_computed_columns_are_not_required(tmp_path):
    # `secret` is excluded and `total_cents` is computed; neither is in the R2RML.
    ref = read_r2rml(_exported(tmp_path))
    assert "secret" not in ref.columns[("users",)]
    check_coverage(ref, _config(), _schema())


# -- refusals name what is missing ---------------------------------------------

_USERS_ONLY = PREFIX + """
ex:Users rr:logicalTable [ rr:tableName "users" ] ;
    rr:subjectMap [ rr:template "http://r/User/{id}" ] ;
    rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "full_name" ] ] .
"""


def test_missing_table_is_refused_by_name(tmp_path):
    ref = read_r2rml(_write(tmp_path, _USERS_ONLY))
    with pytest.raises(MappingProvenanceError) as exc:
        check_coverage(ref, _config(), _schema())
    message = str(exc.value)
    assert "collection Order: table orders is not in the R2RML" in message
    # Every problem in one message: the edge to orders cannot be found either.
    assert "edge collection placed_by" in message


def test_missing_column_is_refused_by_name(tmp_path):
    text = _USERS_ONLY.replace('rr:column "full_name"', 'rr:column "nickname"')
    ref = read_r2rml(_write(tmp_path, text))
    with pytest.raises(MappingProvenanceError, match=r"column\(s\) full_name of users"):
        check_coverage(ref, _config(), _schema(), collections={"User"})


def test_missing_join_is_refused_by_name(tmp_path):
    path = _exported(tmp_path)
    text = path.read_text(encoding="utf-8").replace('rr:child "user_id"', 'rr:child "id"')
    ref = read_r2rml(_write(tmp_path, text, "edited.ttl"))
    with pytest.raises(MappingProvenanceError, match=r"placed_by: join\(s\) orders.user_id -> users.id"):
        check_coverage(ref, _config(), _schema())


def test_scope_checks_only_the_collections_written(tmp_path):
    ref = read_r2rml(_write(tmp_path, _USERS_ONLY))
    coverage = check_coverage(ref, _config(), _schema(), collections={"User"})
    assert coverage.covered == ("User",)
    assert coverage.unchecked == ()


def test_table_missing_from_the_schema_is_reported(tmp_path):
    schema = _schema()
    del schema.tables["orders"]
    ref = read_r2rml(_exported(tmp_path))
    with pytest.raises(MappingProvenanceError, match="source table 'orders' is not in the schema"):
        check_coverage(ref, _config(), schema)


# -- files that cannot be checked ----------------------------------------------


def test_missing_file_is_refused(tmp_path):
    with pytest.raises(MappingProvenanceError, match="cannot read"):
        read_r2rml(tmp_path / "absent.ttl")


def test_invalid_turtle_is_refused(tmp_path):
    with pytest.raises(MappingProvenanceError, match="not valid Turtle"):
        read_r2rml(_write(tmp_path, "this is not turtle ."))


def test_file_without_triples_maps_is_refused(tmp_path):
    with pytest.raises(MappingProvenanceError, match="defines no TriplesMap"):
        read_r2rml(_write(tmp_path, PREFIX + "ex:a ex:b ex:c .\n"))


def test_sql_query_logical_table_is_refused(tmp_path):
    text = PREFIX + """
ex:Q rr:logicalTable [ rr:sqlQuery "SELECT id FROM users" ] ;
    rr:subjectMap [ rr:template "http://r/{id}" ] .
"""
    with pytest.raises(MappingProvenanceError, match="rr:sqlQuery"):
        read_r2rml(_write(tmp_path, text))


def test_logical_table_without_a_name_is_refused(tmp_path):
    text = PREFIX + 'ex:Q rr:logicalTable [ ex:other "x" ] ; rr:subjectMap [ rr:constant ex:c ] .\n'
    with pytest.raises(MappingProvenanceError, match="no rr:tableName"):
        read_r2rml(_write(tmp_path, text))


def test_parent_that_is_not_a_triples_map_is_refused(tmp_path):
    text = _USERS_ONLY.replace(
        "rr:objectMap [ rr:column \"full_name\" ] ]",
        "rr:objectMap [ rr:column \"full_name\" ] ] ;\n"
        "    rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:parentTriplesMap ex:Nowhere ;"
        ' rr:joinCondition [ rr:child "id" ; rr:parent "id" ] ] ]',
    )
    with pytest.raises(MappingProvenanceError, match="ex.test/Nowhere is not a TriplesMap"):
        read_r2rml(_write(tmp_path, text))


def test_columns_are_collected_from_every_term_map(tmp_path):
    text = PREFIX + """
ex:T rr:logicalTable [ rr:tableName "\\"Sales\\".\\"Order Lines\\"" ] ;
    rr:subjectMap [ rr:template "http://r/{\\"Line Id\\"}" ;
                    rr:graphMap [ rr:column "tenant" ] ] ;
    rr:predicateObjectMap [ rr:predicateMap [ rr:template "http://p/{kind}" ] ;
                            rr:objectMap [ rr:column "\\"Amount\\"" ] ] .
"""
    ref = read_r2rml(_write(tmp_path, text))
    assert ref.columns == {("Sales", "Order Lines"): frozenset({"Line Id", "tenant", "kind", "Amount"})}


# -- identifiers and templates -------------------------------------------------


@pytest.mark.parametrize(
    "text, expected",
    [
        ("orders", ("orders",)),
        ('"public"."orders"', ("orders",)),
        ("public.orders", ("orders",)),
        ('"Sales"."Orders"', ("Sales", "Orders")),
        ('"a.b"."c""d"', ("a.b", 'c"d')),
        ("DB.SCHEMA.T", ("DB", "SCHEMA", "T")),
    ],
)
def test_table_name_normalizes_delimiters_and_the_default_schema(text, expected):
    assert table_name(text) == expected


@pytest.mark.parametrize("text", ['"unterminated', "a..b", ""])
def test_table_name_refuses_malformed_names(text):
    with pytest.raises(ValueError):
        table_name(text)


def test_column_name_keeps_a_quoted_dot_and_refuses_a_qualified_one():
    assert column_name('"a.b"') == "a.b"
    with pytest.raises(ValueError, match="not a single column name"):
        column_name("t.c")


@pytest.mark.parametrize(
    "template, expected",
    [
        ("http://r/{id}", ["id"]),
        ("http://r/{a}/{b}", ["a", "b"]),
        ('http://r/{"Weird Col"}', ["Weird Col"]),
        ("http://r/\\{literal\\}/{id}", ["id"]),
        ("http://r/no-columns", []),
        ("http://r/{ünï}", ["ünï"]),
    ],
)
def test_template_columns(template, expected):
    assert template_columns(template) == expected


@pytest.mark.parametrize("template", ["http://r/{a", "http://r/a}", "http://r/{a{b}}"])
def test_template_columns_refuses_malformed_templates(template):
    with pytest.raises(ValueError):
        template_columns(template)


# -- which physical collections get the hash -----------------------------------


def _coverage(covered, unchecked=()):
    from r2g.mapping_provenance import Coverage

    return Coverage(covered=tuple(covered), unchecked=tuple(unchecked))


def test_pg_layout_hashes_each_covered_collection():
    writes = {"users": {"User"}, "orders": {"Order", "placed_by", "ordered_via"}}
    hashed = hashed_collections(
        _coverage(["Order", "User", "placed_by"], ["ordered_via"]), _config(), writes
    )
    assert hashed == {"User", "Order", "placed_by"}


def test_lpg_shared_collection_needs_every_writer_covered():
    config = _config().model_copy(update={"graph_layout": "lpg"})
    writes = {"users": {"nodes"}, "orders": {"nodes", "edges"}}
    hashed = hashed_collections(
        _coverage(["Order", "User", "placed_by"], ["ordered_via"]), config, writes
    )
    # Both node writers are covered; one edge writer (ordered_via) is not.
    assert hashed == {"nodes"}


def test_a_join_table_collection_never_gets_the_hash():
    writes = {"user_orders": {"placed"}}
    assert hashed_collections(_coverage([], ["placed"]), _config(), writes) == frozenset()


def test_an_unattributed_write_is_not_covered():
    writes = {"users": {"User", "something_else"}}
    assert hashed_collections(_coverage(["User"]), _config(), writes) == {"User"}
    writes = {"unmapped_table": {"User"}}
    assert hashed_collections(_coverage(["User"]), _config(), writes) == frozenset()


def test_lpg_shared_node_collection_with_one_uncovered_table_gets_no_hash():
    config = _config().model_copy(update={"graph_layout": "lpg"})
    writes = {"users": {"nodes"}, "orders": {"nodes", "edges"}}
    # Order is covered and User is not: the shared `nodes` holds rows from both.
    hashed = hashed_collections(_coverage(["Order", "placed_by"]), config, writes)
    assert "nodes" not in hashed
