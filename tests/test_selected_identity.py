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

pytestmark = pytest.mark.usefixtures("named_database")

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
        from r2g.cdc.models import ChangeEvent, ChangeOperation

        event = ChangeEvent(operation=ChangeOperation.DELETE, table_name="contacts_v",
                            old_row={"contact_id": "C-9"})

        def deleted(config):
            return [d.key for d in DeltaTransformer(_schema(), config).transform(event)
                    if not d.is_edge]

        assert deleted(_config(["contact_id"])) == ["C-9"]
        assert deleted(_config()) == []

    def test_csv_direct_refuses_a_selected_identity(self):
        """arangoimport keys documents by the primary key and turns a NULL into ""."""
        gen = CsvImportGenerator(_config(["contact_id"]), _schema(), database="graphdb")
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
        # Following it refuses an edge that points at the table by its primary key.
        assert "points at it by its primary key is then refused" in line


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


# --- the review of #165 ------------------------------------------------------------------


class TestLoadable:
    def test_validate_config_does_not_call_a_keyed_view_keyless(self):
        """The Studio refuses a load on any validate_config issue, so the false "no primary
        key" warning refused the PR's own case (review of #165, must-fix 1)."""
        from r2g.config import validate_config

        def keyless(issues):
            return [i for i in issues if "no primary key" in i]

        assert keyless(validate_config(_schema(), _config(["contact_id"]))) == []
        assert keyless(validate_config(_schema(), _config()))

    def test_the_studio_loads_a_view_keyed_by_its_identity(self, tmp_path):
        from unittest.mock import patch

        from starlette.testclient import TestClient

        from r2g.catalog import CatalogManager
        from r2g.config import ConfigManager
        from r2g.ui.server import create_app

        cat = tmp_path / "catalog"
        cat.mkdir()
        mapping = str(tmp_path / "m.yaml")
        ConfigManager.save_config(_config(["contact_id"]), mapping)
        mgr = CatalogManager(str(cat))
        mgr.add_source("src", "postgresql", "postgresql://localhost/db")
        mgr.create_snapshot("src", _schema())
        mgr.create_project("proj", "src", mapping, arango_database="graphdb")
        with patch("r2g.ui.server.StreamingPipeline"), patch("r2g.ui.server.ArangoWriter"):
            r = TestClient(create_app(catalog_dir=str(cat)), base_url="http://localhost").post(
                "/api/projects/proj/load", json={})
        detail = r.json().get("detail")
        # Past validation: what stops it now is only that no target database is set up.
        assert not (isinstance(detail, dict) and "validation_errors" in detail), detail


def _with_pk() -> Schema:
    """``contacts_v`` with a primary key ``row_id``, and its UNIQUE ``contact_id`` selected."""
    schema = _schema()
    view = schema.tables["contacts_v"]
    view.primary_key = ["row_id"]
    view.columns.insert(0, Column(name="row_id", data_type="int", is_primary_key=True))
    return schema


class TestCdc:
    @staticmethod
    def _handler(schema, config):
        from unittest.mock import MagicMock

        from r2g.cdc.handler import CDCHandler
        from r2g.connectors.arango_writer import ArangoWriter

        return CDCHandler(MagicMock(spec=ArangoWriter), schema, config)

    def test_a_delete_that_lacks_the_identity_is_a_failure_not_nothing(self):
        """Under the default REPLICA IDENTITY a DELETE carries only the primary key, so a
        document keyed by contact_id cannot be found; it was dropped without a word."""
        from r2g.cdc.models import ChangeEvent, ChangeOperation

        handler = self._handler(_with_pk(), _config(["contact_id"]))
        deltas = handler.handle_event(ChangeEvent(
            operation=ChangeOperation.DELETE, table_name="contacts_v", old_row={"row_id": 1}))
        assert deltas == [] and handler.stats.deltas_failed == 1

    def test_a_null_identity_in_a_change_is_a_failure_and_the_stream_goes_on(self):
        from r2g.cdc.models import ChangeEvent, ChangeOperation

        handler = self._handler(_schema(), _config(["contact_id"]))
        handler.handle_event(ChangeEvent(operation=ChangeOperation.INSERT, table_name="contacts_v",
                                         new_row={**ROW, "contact_id": None}))
        assert handler.stats.deltas_failed == 1
        deltas = handler.handle_event(ChangeEvent(operation=ChangeOperation.INSERT,
                                                  table_name="contacts_v", new_row=ROW))
        assert deltas[0].key == "C-9"

    def test_cdc_start_refuses_a_keyed_table_without_full_replica_identity(
            self, tmp_path, monkeypatch, _cli_logging):
        from typer.testing import CliRunner

        from r2g.config import ConfigManager
        from r2g.main import app

        asked: list[list[str]] = []

        def short(conn, tables):
            asked.append([t.name for t in tables])
            return ["contacts_v"]

        monkeypatch.setattr("r2g.cdc.pg_listener.tables_without_full_replica_identity", short)

        def no_writer(*a, **k):
            raise AssertionError("nothing may be written before the refusal")

        monkeypatch.setattr("r2g.connectors.arango_writer.ArangoWriter", no_writer)
        schema_file, config_file = tmp_path / "s.json", tmp_path / "m.yaml"
        schema_file.write_text(_with_pk().model_dump_json(), encoding="utf-8")
        ConfigManager.save_config(_config(["contact_id"]), str(config_file))
        result = CliRunner().invoke(app, ["cdc-start", str(schema_file), str(config_file),
                                          "--pg-conn", "postgresql://localhost/db"],
                                    env={"TERM": "dumb"})
        assert result.exit_code == 1, result.output
        assert "REPLICA IDENTITY FULL" in result.output and asked == [["contacts_v"]]

    def test_the_replica_identity_check_reads_relreplident(self, monkeypatch):
        from r2g.cdc import pg_listener

        seen: list[str] = []

        class Conn:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, sql, params):
                seen.append(params[0])
                full = params[0] == '"sales"."b"'
                return type("R", (), {"fetchone": lambda self: ("f",) if full else ("d",)})()

        monkeypatch.setattr(pg_listener.psycopg, "connect", lambda *a, **k: Conn())
        tables = [Table(name="a", columns=[]), Table(name="b", schema_name="sales", columns=[])]
        assert pg_listener.tables_without_full_replica_identity("dsn", tables) == ["a"]
        assert seen == ['"public"."a"', '"sales"."b"']


class TestNullIdentity:
    """SQL UNIQUE allows any number of NULLs, so a row's identity can be NULL: the row is
    reported and the load goes on (review of #165, must-fix 3, option b)."""

    def test_the_stream_reports_the_row_and_loads_the_rest(self):
        from unittest.mock import MagicMock

        from r2g.connectors.arango_writer import ArangoWriter
        from r2g.streaming.pipeline import StreamingPipeline

        rows = {"accounts": [{"account_id": "A-1", "contact_id": "C-9"}],
                "contacts_v": [ROW, {**ROW, "contact_id": None}]}
        connector = MagicMock()
        session = connector.open_session.return_value
        session.count_rows.side_effect = lambda t, **_: len(rows[t])
        session.stream_rows.side_effect = lambda t, **_: iter(rows[t])
        written: dict[str, list[dict]] = {}
        writer = MagicMock(spec=ArangoWriter)
        writer.import_batch.side_effect = lambda c, docs, *a, **k: written.setdefault(
            c, []).extend(docs) or {"created": len(docs), "errors": 0}
        result = StreamingPipeline(source_connector=connector, arango_writer=writer,
                                   schema=_schema(), config=_config(["contact_id"])).run()
        assert [d["_key"] for d in written["Contact"]] == ["C-9"]
        assert "contact_id" in result["errors"]["Contact"][0]

    def test_transform_all_writes_the_rest_and_exits_1(self, tmp_path, _cli_logging):
        from typer.testing import CliRunner

        from r2g.config import ConfigManager
        from r2g.main import app

        dumps = tmp_path / "dumps"
        dumps.mkdir()
        (dumps / "contacts_v.csv").write_text(
            "contact_id,email,region\nC-9,a@x,EU\n,b@x,EU\n", encoding="utf-8")
        (dumps / "accounts.csv").write_text("account_id,contact_id\nA-1,C-9\n", encoding="utf-8")
        schema_file, config_file = tmp_path / "s.json", tmp_path / "m.yaml"
        schema_file.write_text(_schema().model_dump_json(), encoding="utf-8")
        ConfigManager.save_config(_config(["contact_id"]), str(config_file))
        result = CliRunner().invoke(app, [
            "transform-all", "-s", str(schema_file), "-c", str(config_file),
            "--input-dir", str(dumps), "--output-dir", str(tmp_path / "out"),
            "--file-pattern", "*.csv"], env={"TERM": "dumb"})
        assert result.exit_code == 1, result.output
        assert "1 row(s) not written" in result.output
        assert (tmp_path / "out" / "Contact.jsonl").read_text().count("\n") == 1


class TestReloadAndAgreement:
    def test_changing_the_identity_reloads_the_table_and_its_edges(self):
        """diff_mappings had no detector for key_fields, so selective-reload said "No
        changes detected" and old documents kept old keys (review of #165, must-fix 4)."""
        from r2g.mapping_diff import diff_mappings

        plan = diff_mappings(_config(), _config(["contact_id"]), _schema())
        assert [c.change_type for c in plan.changes] == ["key_fields_changed"]
        assert {(a.action_type, a.collection) for a in plan.actions} == {
            ("reload_collection", "Contact"), ("reload_edge", "hasContact")}
        assert diff_mappings(_config(["contact_id"]), _config(["contact_id"]), _schema()).actions == []

    def test_a_second_mapping_without_the_identity_disagrees(self):
        """Only mappings that set key_fields were compared, so a copy keyed by every column
        passed, and its edges pointed at no document (review of #165, should-fix 5)."""
        config = _config(["contact_id"])
        config.collections["contacts_copy"] = CollectionMapping(
            source_table="contacts_v", target_collection="ContactCopy")
        [issue] = key_field_issues(_schema(), config)
        assert "one table has one identity" in issue and "default key" in issue
        with pytest.raises(UnreachableEdgeError):
            refuse_unreachable_edges(_schema(), config)


@pytest.fixture
def _cli_logging(monkeypatch):
    """Keep r2g's logger off CliRunner's stream, which closes after the invocation."""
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
