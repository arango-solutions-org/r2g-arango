"""A relationship from or to a table mapped to more than one collection (r2g-arango#176).

``EdgeDefinition.from_collection`` / ``to_collection`` name source tables. When a mapping
maps one table to two collections, that does not say which collection a relationship
starts or ends at. The loader, the named graph, CDC, the CSI export and the arangoimport
script each kept one of them (the last mapped, or the first), so which collection got the
edges depended on the order of the mapping, while the permission check counted every one.

The rule decided in #176 (option B): such a relationship names the collection it uses in
``from_target_collection`` / ``to_target_collection``, a mapping that leaves it unnamed is
refused, and every reader resolves an end the same way (``r2g.config.edge_end_mapping``).

Every reader is checked with the collections in both orders, so a reader that still
keeps the first or the last one mapped fails here whichever it keeps.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock

import pytest

from r2g.config import (
    AmbiguousEdgeEndError,
    ConfigManager,
    UnreachableEdgeError,
    edge_end_problems,
    refuse_unreachable_edges,
    validate_config,
)
from r2g.types import Column, ForeignKey, MappingConfig, Schema, Table

ORDERS = (["accounts", "profiles", "orders"], ["profiles", "accounts", "orders"])
EX = "https://example.org/"


def _schema() -> Schema:
    users = Table(name="users", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="name", data_type="text")])
    orders = Table(name="orders", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
        Column(name="user_id", data_type="integer", is_nullable=False)],
        foreign_keys=[ForeignKey(column="user_id", foreign_table="users", foreign_column="id")])
    return Schema(tables={"users": users, "orders": orders})


def _config(order: list[str] | None = None, **edge: Any) -> MappingConfig:
    """``users`` mapped to ``accounts`` and ``profiles``; one relationship, orders -> users."""
    collections = {
        "accounts": {"source_table": "users", "target_collection": "accounts",
                     "term": EX + "Account", "extra_labels": ["Holder"]},
        "profiles": {"source_table": "users", "target_collection": "profiles",
                     "term": EX + "Profile"},
        "orders": {"source_table": "orders", "target_collection": "orders",
                   "term": EX + "Order"},
    }
    return MappingConfig.model_validate({
        "collections": {k: collections[k] for k in (order or ORDERS[0])},
        "edges": [{"edge_collection": "placed_by", "from_collection": "orders",
                   "to_collection": "users", "from_field": "user_id", "to_field": "id",
                   **edge}],
    })


def _reversed(**edge: Any) -> MappingConfig:
    """The same relationship the other way, users -> orders, so the FROM end is ambiguous."""
    config = _config(**edge)
    e = config.edges[0]
    e.from_collection, e.to_collection = e.to_collection, e.from_collection
    e.from_fields, e.to_fields = e.to_fields, e.from_fields
    return config


def _entity(collection: str) -> str:
    """The entity (and class) name each fixture collection exports as."""
    return {"accounts": "Account", "profiles": "Profile"}[collection]


@pytest.fixture
def _cli_logging(monkeypatch):
    """Keep r2g's logger off CliRunner's stream, which closes after the invocation and
    would fail the next test that logs."""
    import sys

    import structlog

    def _stderr(*_args, **_kwargs) -> None:
        structlog.configure(
            wrapper_class=structlog.make_filtering_bound_logger(0),
            logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
            cache_logger_on_first_use=False,
        )

    monkeypatch.setattr("r2g.log.setup_logging", _stderr)
    monkeypatch.setattr("r2g.main.setup_logging", _stderr)
    _stderr()
    monkeypatch.setattr("r2g.main.log", structlog.get_logger("r2g.main"))
    yield
    structlog.reset_defaults()


# --- The rule ---------------------------------------------------------------------------


class TestTheRule:
    def test_an_unnamed_end_on_a_table_mapped_twice_is_refused_naming_both(self):
        problems = edge_end_problems(_config())
        assert len(problems) == 1
        assert "placed_by" in problems[0] and "users" in problems[0]
        assert "accounts, profiles" in problems[0] and "to_target_collection" in problems[0]

    def test_every_load_path_refuses_it_and_validate_config_reports_it(self):
        with pytest.raises(UnreachableEdgeError, match="to_target_collection"):
            refuse_unreachable_edges(_schema(), _config())
        assert any("to_target_collection" in p for p in validate_config(_schema(), _config()))

    def test_the_from_end_is_held_to_the_same_rule(self):
        assert "from_target_collection" in edge_end_problems(_reversed())[0]
        assert edge_end_problems(_reversed(from_target_collection="profiles")) == []

    def test_naming_one_of_the_tables_collections_is_accepted(self):
        for name in ("accounts", "profiles"):
            config = _config(to_target_collection=name)
            assert edge_end_problems(config) == []
            refuse_unreachable_edges(_schema(), config)  # does not raise

    def test_naming_a_collection_not_mapped_from_the_table_is_refused(self):
        problems = edge_end_problems(_config(to_target_collection="orders"))
        assert problems == [
            "Relationship 'placed_by' (orders -> users) sets to_target_collection to "
            "'orders', which is not a collection mapped from users; it is mapped to "
            "accounts, profiles"]

    def test_a_table_mapped_once_may_name_its_collection_but_only_that_one(self):
        assert edge_end_problems(
            _config(from_target_collection="orders", to_target_collection="accounts")) == []
        (problem,) = edge_end_problems(
            _config(from_target_collection="profiles", to_target_collection="accounts"))
        assert "from_target_collection to 'profiles'" in problem
        assert "not a collection mapped from orders; it is mapped to orders" in problem

    def test_a_mapping_with_each_table_mapped_once_needs_nothing_named(self):
        config = _config(["accounts", "orders"])
        assert edge_end_problems(config) == []
        assert ConfigManager.edge_ends(config, config.edges[0]) == ("orders", "accounts")

    def test_a_reader_refuses_rather_than_picking_one(self):
        config = _config()
        with pytest.raises(AmbiguousEdgeEndError, match="accounts, profiles"):
            ConfigManager.edge_ends(config, config.edges[0])


class TestTheMappingFile:
    def test_unset_fields_are_not_written_so_existing_files_do_not_change(self):
        dumped = _config(["accounts", "orders"]).model_dump()["edges"][0]
        assert "from_target_collection" not in dumped and "to_target_collection" not in dumped

    def test_set_fields_round_trip_through_the_yaml_file(self, tmp_path):
        path = str(tmp_path / "m.yaml")
        ConfigManager.save_config(_config(to_target_collection="profiles"), path)
        assert ConfigManager.load_config(path).edges[0].to_target_collection == "profiles"

    def test_a_naming_convention_recases_them_with_the_collections(self):
        from r2g.naming import apply_naming_convention
        from r2g.types import NamingConvention

        config = apply_naming_convention(
            _config(to_target_collection="profiles"),
            NamingConvention(collections="pascal"))
        assert config.collections["profiles"].target_collection == "Profiles"
        assert config.edges[0].to_target_collection == "Profiles"
        assert edge_end_problems(config) == []


# --- Every reader, with the collections in both orders ----------------------------------


@pytest.mark.parametrize("order", ORDERS, ids=["accounts-first", "profiles-first"])
@pytest.mark.parametrize("named", ["accounts", "profiles"])
class TestEveryReaderUsesTheNamedCollection:
    def test_the_named_graph(self, order, named):
        config = _config(order, to_target_collection=named)
        assert ConfigManager.graph_edge_definitions(config) == [{
            "edge_collection": "placed_by", "from_vertex_collections": ["orders"],
            "to_vertex_collections": [named]}]

    def test_the_bulk_load(self, order, named, tmp_path, _cli_logging):
        from typer.testing import CliRunner

        from r2g.main import app

        dumps = tmp_path / "in"
        dumps.mkdir()
        (dumps / "users.csv").write_text("id,name\n1,Ada\n")
        (dumps / "orders.csv").write_text("id,user_id\n10,1\n")
        _schema().save_to_file(str(tmp_path / "s.json"))
        ConfigManager.save_config(_config(order, to_target_collection=named),
                                  str(tmp_path / "m.yaml"))
        result = CliRunner().invoke(app, [
            "transform-all", "-s", str(tmp_path / "s.json"), "-c", str(tmp_path / "m.yaml"),
            "--input-dir", str(dumps), "--output-dir", str(tmp_path / "out")],
            env={"TERM": "dumb"})
        assert result.exit_code == 0, result.output
        edges = [json.loads(line) for line in
                 (tmp_path / "out" / "placed_by.jsonl").read_text().splitlines()]
        assert [(e["_from"], e["_to"]) for e in edges] == [("orders/10", f"{named}/1")]
        # Both collections still get the row: only the relationship is narrowed.
        for coll in ("accounts", "profiles"):
            assert (tmp_path / "out" / f"{coll}.jsonl").read_text().count("\n") == 1

    def test_streaming(self, order, named):
        from r2g.connectors.arango_writer import ArangoWriter
        from r2g.streaming.pipeline import StreamingPipeline

        rows = {"users": [{"id": 1, "name": "Ada"}], "orders": [{"id": 10, "user_id": 1}]}
        connector = MagicMock()
        session = connector.open_session.return_value
        session.count_rows.side_effect = lambda t, **_: len(rows[t])
        session.stream_rows.side_effect = lambda t, **_: iter(rows[t])
        written: dict[str, list[dict]] = {}
        writer = MagicMock(spec=ArangoWriter)
        writer.import_batch.side_effect = lambda c, docs, *a, **k: written.setdefault(
            c, []).extend(docs) or {"created": len(docs), "errors": 0}
        StreamingPipeline(source_connector=connector, arango_writer=writer, schema=_schema(),
                          config=_config(order, to_target_collection=named)).run()
        assert [(e["_from"], e["_to"]) for e in written["placed_by"]] == [
            ("orders/10", f"{named}/1")]

    def test_cdc(self, order, named):
        from r2g.cdc.delta_transformer import DeltaTransformer
        from r2g.cdc.models import ChangeEvent, ChangeOperation

        deltas = DeltaTransformer(_schema(), _config(order, to_target_collection=named)).transform(
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="orders",
                        new_row={"id": 10, "user_id": 1}))
        edge = [d for d in deltas if d.is_edge]
        assert [(d.collection, d.document["_to"]) for d in edge] == [
            ("placed_by", f"{named}/1")]

    def test_the_cdc_edge_carries_the_named_collections_labels(self, order, named):
        """Under the LPG layout an edge copies its ends' labels (P13.13); they are the
        named collection's, not the first or last one mapped from the table."""
        from r2g.cdc.delta_transformer import DeltaTransformer
        from r2g.cdc.models import ChangeEvent, ChangeOperation

        config = _config(order, to_target_collection=named)
        config.graph_layout = "lpg"
        deltas = DeltaTransformer(_schema(), config).transform(
            ChangeEvent(operation=ChangeOperation.INSERT, table_name="orders",
                        new_row={"id": 10, "user_id": 1}))
        edge = next(d for d in deltas if d.is_edge)
        labels = json.dumps(edge.document)
        assert ("Holder" in labels) == (named == "accounts")

    def test_the_csi_export(self, order, named):
        from r2g.csi import mapping_to_csi

        csi = mapping_to_csi(_config(order, to_target_collection=named), _schema())
        assert csi["conceptualModel"]["relationships"] == [
            {"type": "placedBy", "fromEntity": "Order", "toEntity": _entity(named)}]

    def test_the_r2rml_export(self, order, named):
        from r2g.r2rml import mapping_to_r2rml

        ttl = mapping_to_r2rml(_config(order, to_target_collection=named), _schema())
        other = "profiles" if named == "accounts" else "accounts"
        assert f"rr:parentTriplesMap <#{_entity(named)}>" in ttl
        assert f"rr:parentTriplesMap <#{_entity(other)}>" not in ttl

    def test_the_arangoimport_script(self, order, named):
        from r2g.generators.arangoimport import ArangoImportGenerator, _graph_relations

        config = _config(order, to_target_collection=named)
        (spec,) = ArangoImportGenerator(config, database="graphdb").build_edge_specs()
        assert (spec.from_collection, spec.to_collection) == ("orders", named)
        assert _graph_relations(config) == [
            f'  graph._relation("placed_by", ["orders"], ["{named}"])']

    def test_the_permission_check(self, order, named):
        from r2g.mapping_changes import start_classes

        config = _reversed(from_target_collection=named)
        assert start_classes(config, config.edges[0]) == (EX + _entity(named),)

    def test_the_visualizer(self, order, named):
        from r2g.generators.visualizer import MappingVisualizer

        graph = MappingVisualizer(_schema(), _config(order, to_target_collection=named)
                                  )._build_graph_data()
        assert [(lk["source"], lk["target"]) for lk in graph["links"]] == [("orders", named)]


class TestUntilTheMappingIsFixed:
    def test_the_permission_check_counts_every_collection_of_an_unnamed_end(self):
        """An ambiguous mapping is refused at load; a change to it before then is checked
        against every class it could mean, never fewer."""
        from r2g.mapping_changes import start_classes

        config = _reversed()
        assert set(start_classes(config, config.edges[0])) == {EX + "Account", EX + "Profile"}

    def test_streaming_refuses_it(self):
        from r2g.streaming.pipeline import StreamingPipeline

        connector = MagicMock()
        session = connector.open_session.return_value
        session.count_rows.side_effect = lambda t, **_: 1
        session.stream_rows.side_effect = lambda t, **_: iter(
            [{"id": 10, "user_id": 1}] if t == "orders" else [{"id": 1, "name": "Ada"}])
        with pytest.raises(UnreachableEdgeError, match="to_target_collection"):
            StreamingPipeline(source_connector=connector, arango_writer=MagicMock(),
                              schema=_schema(), config=_config()).run()

    def test_the_r2rml_export_refuses_it(self):
        from r2g.r2rml import R2RMLError, mapping_to_r2rml

        with pytest.raises(R2RMLError, match="to_target_collection"):
            mapping_to_r2rml(_config(), _schema())

    def test_the_visualizer_draws_every_candidate_rather_than_failing(self):
        from r2g.generators.visualizer import MappingVisualizer

        graph = MappingVisualizer(_schema(), _config())._build_graph_data()
        assert sorted(lk["target"] for lk in graph["links"]) == ["accounts", "profiles"]


class TestChangesToTheNamedCollection:
    def test_naming_another_collection_reloads_the_relationship(self):
        from r2g.mapping_diff import diff_mappings

        plan = diff_mappings(_config(to_target_collection="accounts"),
                             _config(to_target_collection="profiles"), _schema())
        assert [c.change_type for c in plan.changes] == ["edge_modified"]
        assert ("drop_edge", "placed_by") in {(a.action_type, a.collection) for a in plan.actions}

    def test_two_relationships_differing_only_in_the_collection_are_two_identities(self):
        from r2g.mapping_changes import edge_where

        a, b = (_config(to_target_collection=n).edges[0] for n in ("accounts", "profiles"))
        assert edge_where(a) != edge_where(b)
        # An identity written before #176 is unchanged.
        plain = _config(["accounts", "orders"]).edges[0]
        assert edge_where(plain) == "edges/placed_by(orders.user_id -> users.id)"


# --- The Studio ----------------------------------------------------------------------------


class TestTheStudioEdgeEditor:
    """The editor offers collections. It stores an end as the backend reads it: the source
    table, plus the collection where that table is mapped to more than one. Run under node,
    with the page's own functions."""

    COLLECTIONS = {
        "accounts": {"sourceTable": "users", "targetCollection": "accounts"},
        "profiles": {"sourceTable": "users", "targetCollection": "profiles"},
        "orders": {"sourceTable": "orders", "targetCollection": "Orders"},
    }

    def _run(self, body: str) -> Any:
        import shutil
        import subprocess
        from pathlib import Path

        node = shutil.which("node")
        assert node, "node is required: this test runs the Studio's JavaScript"
        page = (Path(__file__).resolve().parents[1] / "src" / "r2g" / "ui" / "static"
                / "index.html").read_text(encoding="utf-8")

        def function(name: str) -> str:
            start = page.index(f"\nfunction {name}(")
            return page[start:page.index("\n}\n", start) + 3]

        script = "".join(function(n) for n in (
            "getCollectionEntry", "_collKeysForTable", "_edgeEndName", "_edgeEndFromPick",
            "_edgeEndPick", "saveEdgeEditor"))
        script += f"""
const editState = {{ collections: {json.dumps(self.COLLECTIONS)}, edges: [] }};
let _edgeEditState = null;
const fields = {{}};
const document = {{ getElementById: (id) => fields[id] }};
const toast = () => {{}}, closeFloatingCard = () => {{}}, markDirty = () => {{}},
      renderMapper = () => {{}};
process.stdout.write(JSON.stringify((() => {{ {body} }})()));
"""
        out = subprocess.run([node, "-"], input=script, capture_output=True, text=True,
                             check=True, timeout=30).stdout
        return json.loads(out)

    def test_picking_a_collection_of_a_table_mapped_twice_names_it(self):
        assert self._run("return _edgeEndFromPick('profiles');") == {
            "table": "users", "target": "profiles"}

    def test_picking_a_collection_of_a_table_mapped_once_stores_only_its_table(self):
        """The editor used to store the collection's name, which the backend reads as a
        table: a renamed collection's edge then failed validation."""
        assert self._run("return _edgeEndFromPick('Orders');") == {
            "table": "orders", "target": None}

    def test_an_edge_shows_and_draws_at_the_collection_it_names(self):
        edge = {"fromCollection": "orders", "toCollection": "users",
                "toTargetCollection": "profiles"}
        assert self._run(f"const e = {json.dumps(edge)}; "
                         "return [_edgeEndName(e, 'to'), _edgeEndPick(e, 'to'), "
                         "_edgeEndPick(e, 'from')];") == ["profiles", "profiles", "Orders"]

    def test_saving_the_editor_writes_both_and_keeps_the_ontology_property(self):
        saved = self._run("""
editState.edges.push({ edgeCollection: 'placed_by', term: 'https://example.org/placedBy' });
_edgeEditState = { edgeColl: 'placed_by', idx: 0, isNew: false, edge: editState.edges[0] };
Object.assign(fields, {
  'edge-name': { value: 'placed_by' }, 'edge-from': { value: 'Orders' },
  'edge-to': { value: 'accounts' }, 'edge-from-field': { value: 'user_id' },
  'edge-to-field': { value: 'id' }, 'edge-is-join': { checked: false } });
saveEdgeEditor();
return editState.edges[0];
""")
        assert {k: saved[k] for k in ("fromCollection", "toCollection", "fromTargetCollection",
                                      "toTargetCollection", "term")} == {
            "fromCollection": "orders", "toCollection": "users", "fromTargetCollection": None,
            "toTargetCollection": "accounts", "term": "https://example.org/placedBy"}
