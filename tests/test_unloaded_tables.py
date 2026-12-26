"""A table mapped with ``collection_type: edge`` is refused by every load.

Each load skipped it: a join table's links were left out, ``validate-config`` said "Config
valid!", and the run reported success. The exports use the setting on purpose, so they and
``validate_config`` still accept it.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from r2g.config import (
    ConfigManager,
    UnreachableEdgeError,
    refuse_unreachable_edges,
    validate_config,
)
from r2g.types import CollectionMapping, Column, ForeignKey, MappingConfig, Schema, Table

pytestmark = pytest.mark.usefixtures("_cli_logging", "named_database")


def _schema() -> Schema:
    def parent(name: str) -> Table:
        return Table(name=name, primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_primary_key=True)])

    enrol = Table(name="enrol", primary_key=["student_id", "course_id"], columns=[
        Column(name=c, data_type="integer", is_primary_key=True)
        for c in ("student_id", "course_id")], foreign_keys=[
        ForeignKey(column="student_id", foreign_table="students", foreign_column="id"),
        ForeignKey(column="course_id", foreign_table="courses", foreign_column="id")])
    return Schema(tables={"students": parent("students"), "courses": parent("courses"),
                          "enrol": enrol})


def _config(kind: str = "edge") -> MappingConfig:
    return MappingConfig(collections={
        t: CollectionMapping(source_table=t, target_collection=t, is_join_table=t == "enrol",
                             collection_type=kind if t == "enrol" else "document")
        for t in ("students", "courses", "enrol")})


@pytest.fixture
def files(tmp_path):
    _schema().save_to_file(str(tmp_path / "schema.json"))
    ConfigManager.save_config(_config(), str(tmp_path / "mapping.yaml"))
    for table, rows in {"students": "id\n1\n", "courses": "id\n7\n",
                        "enrol": "student_id,course_id\n1,7\n"}.items():
        (tmp_path / f"{table}.csv").write_text(rows, encoding="utf-8")
    return tmp_path


def _run(files, command: str, *args: str):
    from r2g.main import app

    result = CliRunner().invoke(app, [command, "--config", str(files / "mapping.yaml"), *args])
    return result.exit_code, " ".join(result.output.split())


def test_a_load_refuses_it_and_says_what_to_do():
    with pytest.raises(UnreachableEdgeError) as err:
        refuse_unreachable_edges(_schema(), _config())
    assert "Collection 'enrol'" in str(err.value) and "collection_type: document" in str(err.value)
    refuse_unreachable_edges(_schema(), _config("document"))


@pytest.mark.parametrize("command", [
    ["transform-all", "--input-dir", ".", "--output-dir", "out"],
    ["generate-csv-import", "--data-dir", ".", "--output", "import.sh"],
    ["generate-import", "--data-dir", ".", "--output", "import.sh"],
    ["stream", "--pg-conn", "postgresql://h/d", "--database", "x"],
], ids=lambda c: c[0])
def test_the_load_commands_refuse_it(files, monkeypatch, command):
    monkeypatch.chdir(files)
    schema = [] if command[0] == "generate-import" else ["--schema", str(files / "schema.json")]
    code, output = _run(files, *command, *schema)
    assert code == 1 and "leave out its rows" in output, output
    assert not (files / "import.sh").exists() and not (files / "out").exists()


def test_validate_config_accepts_it_with_a_warning(files):
    assert validate_config(_schema(), _config()) == []
    code, output = _run(files, "validate-config", "--schema", str(files / "schema.json"))
    assert code == 0 and "Config valid" in output
    assert "a load refuses it" in output and "'enrol'" in output


@pytest.mark.parametrize("command", ["export-csi", "export-r2rml"])
def test_the_exports_still_accept_it(files, command):
    code, output = _run(files, command, "--schema", str(files / "schema.json"),
                        "--output", str(files / "out.txt"))
    assert code == 0, output
    assert (files / "out.txt").read_text(encoding="utf-8")


class TestStudioAndMcp:
    @pytest.fixture
    def studio(self, files):
        from starlette.testclient import TestClient

        from r2g.catalog import CatalogManager
        from r2g.ui.server import create_app

        catalog = files / "catalog"
        catalog.mkdir()
        mgr = CatalogManager(str(catalog))
        mgr.add_source("src", "postgresql", "postgresql://localhost/db")
        mgr.create_snapshot("src", _schema())
        mgr.create_project("proj", "src", str(files / "mapping.yaml"), arango_database="graphdb")
        with patch("r2g.ui.server.StreamingPipeline"), patch("r2g.ui.server.ArangoWriter"):
            client = TestClient(create_app(catalog_dir=str(catalog)), base_url="http://localhost")
            client.mgr = mgr
            yield client

    def test_a_load_is_refused(self, studio):
        r = studio.post("/api/projects/proj/load", json={})
        assert r.status_code == 400
        assert "leave out its rows" in r.json()["detail"]["validation_errors"][0]

    def test_an_import_script_preview_is_refused(self, studio):
        r = studio.post("/api/projects/proj/arangoimport-preview", json={})
        assert r.status_code == 422 and "leave out its rows" in r.text

    def test_a_migration_is_refused(self, studio):
        studio.mgr.update_project("proj", loaded_mapping=_config("document").model_dump())
        r = studio.post("/api/projects/proj/migrate", json={})
        assert r.status_code == 400
        assert "leave out its rows" in r.json()["detail"]["validation_errors"][0]

    def test_validation_warns(self, studio):
        saved = studio.post("/api/projects/proj/validate").json()
        draft = studio.post("/api/projects/proj/validate-draft",
                            json=_config().model_dump()).json()
        for result in (saved, draft):
            assert result["valid"] is True and result["issues"] == []
            assert "'enrol'" in result["warnings"][0]

    def test_mcp_validation_warns(self, files):
        from r2g import mcp_server
        from r2g.catalog import CatalogManager

        mgr = CatalogManager(str(files))
        mgr.add_source("src", "postgresql", "postgresql://localhost/db")
        mgr.create_snapshot("src", _schema())
        with patch.object(mcp_server, "_get_catalog", return_value=mgr):
            result = mcp_server.validate_mapping("src", str(files / "mapping.yaml"))
        assert result["valid"] is True and "'enrol'" in result["warnings"][0]


def test_an_ontology_proposal_cannot_make_one():
    from r2g.llm.base import OntologyProposal, ProposedCollection
    from r2g.llm.ontology import proposal_to_mapping

    config, notes = proposal_to_mapping(OntologyProposal(collections=[ProposedCollection(
        source_table="enrol", target_collection="Enrolment", collection_type="edge",
        is_join_table=True)]), _schema())
    enrol = config.collections["enrol"]
    assert (enrol.collection_type, enrol.is_join_table) == ("document", True)
    assert enrol.target_collection == "Enrolment"
    assert any("Kept 'enrol' as documents" in n for n in notes)
