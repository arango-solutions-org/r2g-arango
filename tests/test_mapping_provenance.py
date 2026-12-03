"""Tests for reading an R2RML file and checking it covers a load (r2g-arango#144)."""

from __future__ import annotations

import hashlib
import re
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
    assert ("sales", "orders") in ref.property_columns
    assert check_coverage(ref, _config(), schema).covered == ("Order", "User", "placed_by")


def test_excluded_and_added_computed_columns_are_not_required(tmp_path):
    # `secret` is excluded from both; `total_cents` is a new computed property the
    # R2RML leaves out (it reads `total`, which is loaded and mapped as itself).
    ref = read_r2rml(_exported(tmp_path))
    assert "secret" not in ref.property_columns[("users",)]
    assert check_coverage(ref, _config(), _schema()).covered == ("Order", "User", "placed_by")


# -- refusals name what is missing ---------------------------------------------

_USERS_ONLY = PREFIX + """
ex:Users rr:logicalTable [ rr:tableName "users" ] ;
    rr:subjectMap [ rr:template "http://r/User/{id}" ] ;
    rr:predicateObjectMap [ rr:predicate ex:id ; rr:objectMap [ rr:column "id" ] ] ;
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
    with pytest.raises(MappingProvenanceError) as exc:
        check_coverage(ref, _config(), _schema(), collections={"User"})
    assert "column(s) full_name of users are loaded but not in the R2RML" in str(exc.value)
    assert "the R2RML maps column(s) nickname of users, which this load does not write" in str(
        exc.value
    )


def test_missing_join_is_refused_by_name(tmp_path):
    path = _exported(tmp_path)
    text = path.read_text(encoding="utf-8").replace('rr:child "user_id"', 'rr:child "id"')
    ref = read_r2rml(_write(tmp_path, text, "edited.ttl"))
    with pytest.raises(MappingProvenanceError) as exc:
        check_coverage(ref, _config(), _schema())
    assert "placed_by: no R2RML reference joins orders to users on exactly (user_id = id)" in str(
        exc.value
    )
    # The edited join is now one the load does not write.
    assert "joins orders to users on (id = id), which this load does not write" in str(exc.value)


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


def test_subject_and_property_columns_are_kept_apart(tmp_path):
    text = PREFIX + """
ex:T rr:logicalTable [ rr:tableName "\\"Sales\\".\\"Order Lines\\"" ] ;
    rr:subjectMap [ rr:template "http://r/{\\"Line Id\\"}" ;
                    rr:graphMap [ rr:column "tenant" ] ] ;
    rr:predicateObjectMap [ rr:predicateMap [ rr:template "http://p/{kind}" ] ;
                            rr:objectMap [ rr:column "\\"Amount\\"" ] ] .
"""
    ref = read_r2rml(_write(tmp_path, text))
    table = ("Sales", "Order Lines")
    # Only object-map columns are property values; the subject, graph and predicate
    # maps say where a value goes, not what it is.
    assert ref.property_columns == {table: frozenset({"Amount"})}
    assert ref.subject_columns == {table: frozenset({("Line Id",)})}


# -- the load and the R2RML must agree both ways (review of #146) -------------


def _users_config(**users_kw) -> MappingConfig:
    return MappingConfig(collections={"users": CollectionMapping(
        source_table="users", target_collection="User", **users_kw,
    )})


def _users_r2rml(tmp_path, **users_kw) -> Path:
    return _write(tmp_path, mapping_to_r2rml(_users_config(**users_kw), _schema()), "u.ttl")


def test_a_mapped_column_the_load_leaves_out_is_refused(tmp_path):
    # The sensitivity gate excludes columns the same way, after the R2RML was exported.
    ref = read_r2rml(_users_r2rml(tmp_path))
    expected = r"maps column\(s\) secret of users, which this load does not write"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, _users_config(exclude_fields=["secret"]), _schema())


@pytest.mark.parametrize("expression", [
    FieldExpression(target="secret", sources=["secret"], expression="'***'"),  # a mask
    FieldExpression(target="secret", sources=["full_name"]),  # a rename from another column
])
def test_a_mapped_column_replaced_by_a_computed_value_is_refused(tmp_path, expression):
    config = _users_config(field_expressions=[expression])
    ref = read_r2rml(_users_r2rml(tmp_path, field_expressions=[expression]))
    with pytest.raises(MappingProvenanceError, match=r"column\(s\) secret of users are written as computed values"):
        check_coverage(ref, config, _schema())


def test_an_identity_expression_on_its_own_column_is_accepted(tmp_path):
    expression = FieldExpression(target="secret", sources=["secret"])
    config = _users_config(field_expressions=[expression])
    ref = read_r2rml(_users_r2rml(tmp_path, field_expressions=[expression]))
    assert check_coverage(ref, config, _schema()).covered == ("User",)


def test_a_column_only_in_the_subject_iri_is_not_a_property(tmp_path):
    text = PREFIX + 'ex:U rr:logicalTable [ rr:tableName "users" ] ;\n' \
        '    rr:subjectMap [ rr:template "http://r/{id}/{full_name}/{secret}" ] .\n'
    ref = read_r2rml(_write(tmp_path, text))
    with pytest.raises(MappingProvenanceError) as exc:
        check_coverage(ref, _users_config(), _schema())
    assert "column(s) full_name, id, secret of users are loaded but not in the R2RML" in str(exc.value)
    assert "builds its subject IRI from (id, full_name, secret)" in str(exc.value)  # template order


def test_a_column_only_as_another_tables_join_parent_is_not_a_property(tmp_path):
    text = PREFIX + """
ex:U rr:logicalTable [ rr:tableName "users" ] ; rr:subjectMap [ rr:template "http://r/U/{id}" ] ;
    rr:predicateObjectMap [ rr:predicate ex:id ; rr:objectMap [ rr:column "id" ] ] .
ex:X rr:logicalTable [ rr:tableName "x" ] ; rr:subjectMap [ rr:template "http://r/X/{k}" ] ;
    rr:predicateObjectMap [ rr:predicate ex:p ; rr:objectMap [ rr:parentTriplesMap ex:U ;
        rr:joinCondition [ rr:child "a" ; rr:parent "full_name" ] ;
        rr:joinCondition [ rr:child "b" ; rr:parent "secret" ] ] ] .
"""
    ref = read_r2rml(_write(tmp_path, text))
    expected = r"column\(s\) full_name, secret of users are loaded but not in the R2RML"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, _users_config(), _schema())


def test_a_subject_iri_not_built_from_the_primary_key_is_refused(tmp_path):
    text = mapping_to_r2rml(_users_config(), _schema()).replace("/{id}", "/{full_name}")
    ref = read_r2rml(_write(tmp_path, text))
    expected = r"subject IRI from \(full_name\), but the load keys documents by the primary key \(id\)"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, _users_config(), _schema())


def _composite():
    schema = Schema(tables={
        "lines": Table(name="lines", primary_key=["n"], columns=[
            Column(name="n", data_type="integer", is_primary_key=True),
            Column(name="o", data_type="integer"), Column(name="p", data_type="integer"),
        ]),
        "op": Table(name="op", primary_key=["o", "p"], columns=[
            Column(name="o", data_type="integer", is_primary_key=True),
            Column(name="p", data_type="integer", is_primary_key=True),
        ]),
    })
    config = MappingConfig(
        collections={
            "lines": CollectionMapping(source_table="lines", target_collection="Line"),
            "op": CollectionMapping(source_table="op", target_collection="OP"),
        },
        edges=[EdgeDefinition(edge_collection="line_op", from_collection="lines",
                              to_collection="op", from_fields=["o", "p"], to_fields=["o", "p"])],
    )
    return schema, config


def test_a_composite_key_must_match_one_reference(tmp_path):
    schema, config = _composite()
    exported = mapping_to_r2rml(config, schema)
    assert check_coverage(read_r2rml(_write(tmp_path, exported)), config, schema).covered == (
        "Line", "OP", "line_op",
    )
    # The same two join conditions split over two references: two other relationships.
    parent = re.search(r"rr:parentTriplesMap (<#\w+>)", exported).group(1)
    split = exported.replace(
        'rr:joinCondition [ rr:child "p" ; rr:parent "p" ] ;\n',
        "] ;\n    ] ;\n    rr:predicateObjectMap [\n        rr:predicate <urn:x:p> ;\n"
        f"        rr:objectMap [\n            rr:parentTriplesMap {parent} ;\n"
        '            rr:joinCondition [ rr:child "p" ; rr:parent "p" ] ;\n',
    )
    assert split != exported
    ref = read_r2rml(_write(tmp_path, split, "split.ttl"))
    expected = r"line_op: no R2RML reference joins lines to op on exactly \(o = o, p = p\)"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, config, schema)


@pytest.mark.parametrize("from_fields, to_fields", [(["o", "p"], []), (["o", "p"], ["o"]), ([], [])])
def test_an_edge_with_empty_or_unequal_field_lists_is_refused(tmp_path, from_fields, to_fields):
    schema, config = _composite()
    ref = read_r2rml(_write(tmp_path, mapping_to_r2rml(config, schema)))
    bad = EdgeDefinition.model_construct(
        edge_collection="line_op", from_collection="lines", to_collection="op",
        from_fields=from_fields, to_fields=to_fields,
    )
    config = config.model_copy(update={"edges": [bad]})
    with pytest.raises(MappingProvenanceError, match="must be non-empty and the same length"):
        check_coverage(ref, config, schema)


def test_an_edge_not_pointing_at_the_parents_primary_key_is_refused(tmp_path):
    schema, config = _composite()
    ref = read_r2rml(_write(tmp_path, mapping_to_r2rml(config, schema)))
    swapped = config.edges[0].model_copy(update={"from_fields": ["p", "o"], "to_fields": ["p", "o"]})
    config = config.model_copy(update={"edges": [swapped]})
    expected = r"points at \(p, o\) of op, but the loader points an edge at the parent's primary key \(o, p\)"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, config, schema)


def test_a_join_the_load_does_not_write_is_refused(tmp_path):
    schema, config = _composite()
    ref = read_r2rml(_write(tmp_path, mapping_to_r2rml(config, schema)))
    expected = r"joins lines to op on \(o = o, p = p\), which this load does not write as an edge"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, config.model_copy(update={"edges": []}), schema)


def test_a_shared_edge_collection_with_an_unchecked_writer_is_unchecked(tmp_path):
    # placed_by (covered) and a second definition into the same collection whose
    # endpoint is the join table: the name is not covered.
    config = _config()
    second = config.edges[1].model_copy(update={"edge_collection": "placed_by"})
    config = config.model_copy(update={"edges": [config.edges[0], second]})
    ref = read_r2rml(_exported(tmp_path))
    coverage = check_coverage(ref, config, _schema())
    assert "placed_by" not in coverage.covered
    assert "placed_by" in coverage.unchecked


def test_collections_must_be_names_of_this_mapping(tmp_path):
    ref = read_r2rml(_exported(tmp_path))
    with pytest.raises(TypeError):
        check_coverage(ref, _config(), _schema(), collections="User")
    with pytest.raises(MappingProvenanceError, match="not collections of this mapping: users"):
        check_coverage(ref, _config(), _schema(), collections={"users"})


@pytest.mark.parametrize("extra", [
    '; rr:logicalTable [ rr:tableName "orders" ] ',
    '; rr:subjectMap [ rr:template "http://r/{full_name}" ] ',
])
def test_two_values_where_r2rml_allows_one_are_refused(tmp_path, extra):
    text = _USERS_ONLY.replace(' ;\n    rr:subjectMap', f' {extra};\n    rr:subjectMap', 1)
    assert text != _USERS_ONLY
    with pytest.raises(MappingProvenanceError, match="where R2RML allows one"):
        read_r2rml(_write(tmp_path, text))


def test_two_columns_on_one_object_map_are_refused(tmp_path):
    text = _USERS_ONLY.replace('rr:column "full_name"', 'rr:column "full_name", "secret"')
    with pytest.raises(MappingProvenanceError, match="2 values for column"):
        read_r2rml(_write(tmp_path, text))


# -- recheck of #146: more ways a copy could answer differently --------------


def test_a_type_override_that_changes_a_loaded_columns_type_is_refused(tmp_path):
    config = _users_config().model_copy(update={"type_overrides": {"secret": "integer"}})
    ref = read_r2rml(_users_r2rml(tmp_path))
    expected = r"column\(s\) secret \(string -> integer\) of users are converted by type_overrides"
    with pytest.raises(MappingProvenanceError, match=expected):
        check_coverage(ref, config, _schema())


def test_a_type_override_that_changes_nothing_is_accepted(tmp_path):
    config = _users_config().model_copy(update={"type_overrides": {"secret": "string"}})
    ref = read_r2rml(_users_r2rml(tmp_path))
    assert check_coverage(ref, config, _schema()).covered == ("User",)


def test_a_sourceless_pass_through_on_a_renamed_property_is_refused(tmp_path):
    # With no sources the loader reads the property's own name as a column: "name"
    # is not a column of users, so the copy would hold nulls.
    config = _users_config(field_mappings={"full_name": "name"},
                           field_expressions=[FieldExpression(target="name")])
    ref = read_r2rml(_users_r2rml(tmp_path, field_mappings={"full_name": "name"}))
    with pytest.raises(MappingProvenanceError, match=r"column\(s\) full_name of users are written as computed values"):
        check_coverage(ref, config, _schema())


def test_a_constant_subject_is_refused(tmp_path):
    text = PREFIX + 'ex:U rr:logicalTable [ rr:tableName "users" ] ; rr:subject ex:same ;\n' + "".join(
        f'    rr:predicateObjectMap [ rr:predicate ex:{c} ; rr:objectMap [ rr:column "{c}" ] ] ;\n'
        for c in ("id", "full_name", "secret")
    ).rstrip(" ;\n") + " .\n"
    ref = read_r2rml(_write(tmp_path, text))
    with pytest.raises(MappingProvenanceError, match=r"subject IRI from \(no column\)"):
        check_coverage(ref, _users_config(), _schema())


def test_a_subject_in_another_key_order_is_refused(tmp_path):
    schema, config = _composite()
    text = mapping_to_r2rml(config, schema).replace("/{o}/{p}", "/{p}/{o}")
    assert "/{p}/{o}" in text
    ref = read_r2rml(_write(tmp_path, text))
    with pytest.raises(MappingProvenanceError, match=r"subject IRI from \(p, o\).*\(o, p\), in that order"):
        check_coverage(ref, config, schema)


@pytest.mark.parametrize("object_map", ['rr:template "{id}-{full_name}"', "rr:constant \"x\""])
def test_an_object_map_a_copy_cannot_store_is_refused(tmp_path, object_map):
    text = mapping_to_r2rml(_users_config(), _schema()).rstrip().rstrip(".") + (
        f" ;\n    rr:predicateObjectMap [ rr:predicate <urn:x:label> ; rr:objectMap [ {object_map} ] ] .\n"
    )
    ref = read_r2rml(_write(tmp_path, text))
    with pytest.raises(MappingProvenanceError, match="which a copy does not store"):
        check_coverage(ref, _users_config(), _schema())


# -- r2g's own export of other shapes is accepted ------------------------------


def _round_trip(tmp_path, config, schema, **kw):
    ref = read_r2rml(_write(tmp_path, mapping_to_r2rml(config, schema), "rt.ttl"))
    return check_coverage(ref, config, schema, **kw)


def test_round_trip_of_a_table_without_a_primary_key(tmp_path):
    schema = Schema(tables={"log": Table(name="log", columns=[
        Column(name="at", data_type="timestamp"), Column(name="msg", data_type="text"),
    ])})
    config = MappingConfig(collections={"log": CollectionMapping(source_table="log", target_collection="Log")})
    assert _round_trip(tmp_path, config, schema).covered == ("Log",)


def test_round_trip_of_include_fields_self_reference_and_two_keys_to_one_parent(tmp_path):
    from r2g.config import ConfigManager
    from r2g.types import ForeignKey

    schema = Schema(tables={
        "airports": Table(name="airports", primary_key=["code"], columns=[
            Column(name="code", data_type="text", is_primary_key=True),
            Column(name="name", data_type="text"), Column(name="noise", data_type="text"),
        ]),
        "flights": Table(name="flights", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True),
            Column(name="origin", data_type="text"), Column(name="dest", data_type="text"),
            Column(name="next_id", data_type="integer"),
        ], foreign_keys=[
            ForeignKey(column="origin", foreign_table="airports", foreign_column="code"),
            ForeignKey(column="dest", foreign_table="airports", foreign_column="code"),
            ForeignKey(column="next_id", foreign_table="flights", foreign_column="id"),
        ]),
    })
    config = ConfigManager.generate_default_config(schema)
    for cm in config.collections.values():
        if cm.source_table == "airports":
            cm.include_fields = ["code", "name"]
    coverage = _round_trip(tmp_path, config, schema)
    assert len([e for e in config.edges if e.from_collection == "flights"]) == 3
    assert set(coverage.covered) >= {e.edge_collection for e in config.edges}


def test_round_trip_of_a_join_table_loaded_as_a_document(tmp_path):
    from r2g.config import ConfigManager
    from r2g.types import ForeignKey

    schema = _schema()
    schema.tables["user_orders"] = Table(name="user_orders", columns=[
        Column(name="user_id", data_type="integer"), Column(name="order_id", data_type="integer"),
    ], foreign_keys=[
        ForeignKey(column="user_id", foreign_table="users", foreign_column="id"),
        ForeignKey(column="order_id", foreign_table="orders", foreign_column="id"),
    ])
    config = ConfigManager.generate_default_config(schema)
    assert any(cm.source_table == "user_orders" and cm.collection_type == "document"
               for cm in config.collections.values())
    coverage = _round_trip(tmp_path, config, schema)
    assert coverage.unchecked == ()


def test_scope_must_name_a_tables_edges_but_not_others(tmp_path):
    ref = read_r2rml(_exported(tmp_path))
    # orders alone: its reference to users is an edge this run does not write.
    with pytest.raises(MappingProvenanceError, match="joins orders to users"):
        check_coverage(ref, _config(), _schema(), collections={"Order"})
    # users alone: the reference from orders is not this run's to write.
    assert check_coverage(ref, _config(), _schema(), collections={"User"}).covered == ("User",)
    assert check_coverage(ref, _config(), _schema(), collections={"Order", "placed_by"}).covered == (
        "Order", "placed_by",
    )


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
